#!/usr/bin/env python3
"""
Kolkata-Delhi NH 19 Highway Corridor EV Intelligence & Toll Analytics Server
Production-ready for Render 24/7 hosting (uses $PORT env var, defaults to 8090).
Real-Time Cadence:
  - Live CPO Charger Polling (Statiq + 28 roamed CPOs, Tata Power, throttled ChargeZone): Every 25s
  - NHAI Toll Plaza Check (tis.nhai.gov.in): Every 24 hours (86400s)
  - Weighted 0-100 Site Opportunity Scoring & Station Economics Modeling via site_scorer
"""

import gzip
import json
import logging
import os
import threading
import time
import urllib.parse
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

import alert_manager
import nh19_poller
import site_scorer

PORT = int(os.environ.get("PORT", 8090))
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CORRIDOR_FILE = os.path.join(BASE_DIR, "data", "corridor.json")
STATIONS_FILE = os.path.join(BASE_DIR, "data", "nh19_real_stations.json")
TELEMETRY_FILE = os.path.join(BASE_DIR, "data", "live_telemetry.json")
HOST_VENUES_FILE = os.path.join(BASE_DIR, "data", "nh19_host_venues.json")

POLL_INTERVAL_SECONDS = 25
TOLL_SYNC_INTERVAL_SECONDS = 86400  # 24 hours

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

state_lock = threading.Lock()
corridor_base = {}
latest_telemetry = {}
latest_scored_bins = []
latest_recommended_sites = []
latest_calibration = {}
stations_master = []
host_venues_master = []
last_toll_sync_epoch = 0.0

STATIC_STATION_KEYS = frozenset({
    "station_id", "cpo_id", "api_source", "name", "cpo", "address",
    "lat", "lng", "dist_to_nh19_km", "chainage_km", "state",
    "type", "speed_tier", "connector_count", "telemetry_mode", "source",
})

def _build_station_deltas(stations):
    deltas = {}
    for st in stations:
        sid = st.get("station_id")
        if sid:
            deltas[sid] = {k: v for k, v in st.items() if k not in STATIC_STATION_KEYS}
    return deltas

def _build_sync_meta(telem):
    return {
        "charger_poll_cadence": f"Live every {POLL_INTERVAL_SECONDS}s",
        "last_charger_poll": telem.get("display_time", "Initializing..."),
        "cycle_seconds": telem.get("cycle_seconds", 0),
        "toll_sync": telem.get("toll_sync", {"cadence": "Every 24 hours"})
    }

def enrich_payload(telem):
    """Applies station economics, 24h calibration check, 0-100 corridor scores, and live 30km-gated top targets."""
    tolls = corridor_base.get("toll_plazas", [])
    waypoints = corridor_base.get("route_waypoints", [])
    stns = telem.get("stations") or [dict(s) for s in stations_master]
    obs_stats = nh19_poller.get_24h_observed_stats()
    site_scorer.enrich_station_economics(stns, tolls, obs_stats)
    calib = site_scorer.evaluate_24h_calibration(stns, obs_stats)
    bins = site_scorer.score_corridor_bins(stns, tolls, waypoints, step_km=5, host_venues=host_venues_master)
    recs = site_scorer.build_dynamic_recommended_sites(
        stns, tolls, waypoints, bins, host_venues=host_venues_master
    )
    telem["stations"] = stns
    return telem, bins, recs, calib

def load_initial_files():
    global corridor_base, stations_master, host_venues_master, latest_telemetry, latest_scored_bins, latest_recommended_sites, latest_calibration
    with open(CORRIDOR_FILE, "r", encoding="utf-8") as f:
        corridor_base = json.load(f)
    with open(STATIONS_FILE, "r", encoding="utf-8") as f:
        stations_master = json.load(f).get("stations", [])
    if os.path.exists(HOST_VENUES_FILE):
        try:
            with open(HOST_VENUES_FILE, "r", encoding="utf-8") as f:
                host_venues_master = json.load(f).get("venues", [])
        except Exception:
            host_venues_master = []
    nh19_poller.seed_last_known_caches()
    if os.path.exists(TELEMETRY_FILE):
        try:
            with open(TELEMETRY_FILE, "r", encoding="utf-8") as f:
                telem = json.load(f)
        except Exception:
            telem = {"stations": [dict(s) for s in stations_master], "active_sessions": [], "recent_completed_sessions": [], "metrics": {}}
    else:
        telem = {"stations": [dict(s) for s in stations_master], "active_sessions": [], "recent_completed_sessions": [], "metrics": {}}

    # Ensure newly added / baseline stations get pre-warmed hardware connectors (never stale CHARGING) at boot
    by_sid = {}
    for s in telem.get("stations", []):
        if s.get("connectors"):
            sc = dict(s)
            clean_c = []
            for c in s["connectors"]:
                cc = dict(c)
                if cc.get("status") == "CHARGING":
                    cc["status"] = "AVAILABLE"
                cc["active_dwell_min"] = 0.0
                cc["active_dwell_display"] = ""
                clean_c.append(cc)
            sc["connectors"] = clean_c
            sc["charging_sockets"] = 0
            sc["available_sockets"] = sum(1 for c in clean_c if c.get("status") == "AVAILABLE")
            by_sid[s.get("station_id")] = sc
    telem["active_sessions"] = []
    merged_stns = []
    for st in stations_master:
        sid = st["station_id"]
        if sid in by_sid:
            merged_stns.append(by_sid[sid])
        else:
            st_copy = dict(st)
            conns, tar = nh19_poller.LAST_KNOWN_CONNS.get(sid, ([], 22.0))
            if conns:
                st_copy["connectors"] = conns
                st_copy["tariff_inr"] = tar
                st_copy["tariff_display"] = f"₹{tar:.2f}/kWh"
                st_copy["total_sockets"] = len(conns)
                st_copy["available_sockets"] = sum(1 for c in conns if c.get("status") == "AVAILABLE")
                st_copy["charging_sockets"] = sum(1 for c in conns if c.get("status") == "CHARGING")
                st_copy["faulted_sockets"] = sum(1 for c in conns if c.get("status") == "FAULTED")
                st_copy["power_kw"] = max((c.get("power_kw", 0) for c in conns), default=0.0)
                st_copy["has_dc_fast"] = any((not c.get("is_ac")) and c.get("power_kw", 0) >= 24.0 for c in conns)
            merged_stns.append(st_copy)
    telem["stations"] = merged_stns

    latest_telemetry, latest_scored_bins, latest_recommended_sites, latest_calibration = enrich_payload(telem)

tata_cache_shared = {}
tata_lock = threading.Lock()

def tatapower_bg_loop():
    global tata_cache_shared
    while True:
        try:
            fresh_tp = nh19_poller.fetch_tatapower_batch()
            if fresh_tp:
                with tata_lock:
                    tata_cache_shared = fresh_tp
        except Exception:
            pass
        time.sleep(90)

def alert_watchdog_loop():
    while True:
        try:
            alert_manager.check_poller_watchdog()
        except Exception as e:
            logging.error(f"Alert watchdog error: {e}")
        time.sleep(60)

def charger_polling_loop():
    global latest_telemetry, latest_scored_bins, latest_recommended_sites, latest_calibration, last_toll_sync_epoch
    nh19_poller.init_db()
    nh19_poller.prune_to_active_stations([s["station_id"] for s in stations_master])
    nh19_poller.seed_last_known_caches()
    threading.Thread(target=tatapower_bg_loop, daemon=True).start()
    threading.Thread(target=alert_watchdog_loop, daemon=True).start()
    last_toll_sync_epoch = time.time() - TOLL_SYNC_INTERVAL_SECONDS

    while True:
        try:
            now = time.time()
            if now - last_toll_sync_epoch >= TOLL_SYNC_INTERVAL_SECONDS:
                threading.Thread(target=nh19_poller.check_nhai_tis_daily, daemon=True).start()
                last_toll_sync_epoch = now

            with tata_lock:
                tp_snap = dict(tata_cache_shared)

            res = nh19_poller.poll_once(stations_master, tata_cache=tp_snap, poll_chargezone=True)
            enriched_res, bins, recs, calib = enrich_payload(res)
            with state_lock:
                latest_telemetry = enriched_res
                latest_scored_bins = bins
                latest_recommended_sites = recs
                latest_calibration = calib
            alert_manager.record_poller_heartbeat(True)

            m = enriched_res["metrics"]
            logging.info(
                f"[{enriched_res['display_time']}] Cycle {enriched_res['cycle_seconds']}s | "
                f"Stations: {m['total_stations']} | Guns: {m['total_guns']} | "
                f"Charging: {m['active_charging']} | Available: {m['available_guns']} | Faulted: {m['faulted_guns']}"
            )
        except Exception as e:
            alert_manager.record_poller_heartbeat(False, str(e))
            logging.error(f"Telemetry loop error: {e}")

        time.sleep(POLL_INTERVAL_SECONDS)

class CorridorHTTPHandler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=BASE_DIR, **kwargs)

    def log_message(self, format, *args):
        pass

    def do_HEAD(self):
        path_only = self.path.split("?")[0]
        if path_only in ("/healthz", "/health/alerts", "/health/tatapower", "/health/jiobp"):
            summary = alert_manager.get_health_summary()
            ok = True
            if path_only == "/health/alerts":
                ok = summary["ok"]
            elif path_only == "/health/tatapower":
                ok = summary["tatapower"]["ok"]
            elif path_only == "/health/jiobp":
                ok = summary["jiobp"]["ok"]
            self.send_response(200 if ok else 503)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            return
        return super().do_HEAD()

    def do_GET(self):
        path_only = self.path.split("?")[0]

        if path_only == "/healthz":
            self._serve_json({"status": "ok", "stations": len(stations_master), "port": PORT})
            return

        if path_only == "/health/tatapower":
            tp = alert_manager.get_health_summary()["tatapower"]
            self._serve_json({"ok": tp["ok"], "stations": tp["stations_count"], "error": tp["last_error"]}, status=200 if tp["ok"] else 503)
            return

        if path_only == "/health/jiobp":
            jb = alert_manager.get_health_summary()["jiobp"]
            self._serve_json({"ok": jb["ok"], "hours_remaining": jb["hours_remaining"], "expires_ist": jb["expires_ist"], "error": jb["last_error"]}, status=200 if jb["ok"] else 503)
            return

        if path_only == "/health/alerts":
            s = alert_manager.get_health_summary()
            self._serve_json({
                "ok": s["ok"],
                "tatapower_ok": s["tatapower"]["ok"],
                "jiobp_ok": s["jiobp"]["ok"],
                "jiobp_hours_left": s["jiobp"]["hours_remaining"],
                "poller_ok": s["poller"]["ok"],
            }, status=200 if s["ok"] else 503)
            return

        if path_only == "/api/alerts/status":
            self._serve_json(alert_manager.get_health_summary())
            return

        if path_only == "/api/alerts/test":
            res = alert_manager.send_test_alert()
            self._serve_json(res, status=200 if res["sent"] else 500)
            return

        if path_only in ("/api/corridor", "/api/corridor/"):
            with state_lock:
                payload = dict(corridor_base)
                telem = dict(latest_telemetry) if latest_telemetry else {}
                bins = list(latest_scored_bins)
                recs = list(latest_recommended_sites)
                calib = dict(latest_calibration)
            payload["charging_stations"] = telem.get("stations", stations_master)
            payload["telemetry_metrics"] = telem.get("metrics", {})
            payload["active_sessions"] = telem.get("active_sessions", [])
            payload["recent_completed_sessions"] = telem.get("recent_completed_sessions", [])
            payload["scored_corridor_bins"] = bins
            payload["recommended_sites"] = recs
            payload["revenue_calibration"] = calib
            payload["sync_metadata"] = _build_sync_meta(telem)
            self._serve_json(payload)
            return

        if path_only in ("/api/corridor_delta", "/api/corridor_delta/"):
            with state_lock:
                telem = dict(latest_telemetry) if latest_telemetry else {}
                bins = list(latest_scored_bins)
                recs = list(latest_recommended_sites)
                calib = dict(latest_calibration)
            self._serve_json({
                "station_updates": _build_station_deltas(telem.get("stations", stations_master)),
                "telemetry_metrics": telem.get("metrics", {}),
                "active_sessions": telem.get("active_sessions", []),
                "recent_completed_sessions": telem.get("recent_completed_sessions", []),
                "scored_corridor_bins": bins,
                "recommended_sites": recs,
                "revenue_calibration": calib,
                "sync_metadata": _build_sync_meta(telem),
            })
            return

        if path_only == "/api/live_sessions":
            with state_lock:
                telem = dict(latest_telemetry) if latest_telemetry else {}
            self._serve_json({
                "timestamp": telem.get("timestamp"),
                "display_time": telem.get("display_time"),
                "poll_cadence_seconds": POLL_INTERVAL_SECONDS,
                "metrics": telem.get("metrics", {}),
                "count": len(telem.get("active_sessions", [])),
                "sessions": telem.get("active_sessions", []),
                "recent_completed_sessions": telem.get("recent_completed_sessions", [])
            })
            return

        if path_only.startswith("/api/station_history/"):
            sid = urllib.parse.unquote(path_only.split("/api/station_history/", 1)[1]).strip("/")
            hist = nh19_poller.get_station_24h_history(sid)
            self._serve_json(hist)
            return

        if path_only == "/api/corridor_scores":
            with state_lock:
                bins = list(latest_scored_bins)
            self._serve_json({"bins": bins})
            return

        if path_only == "/api/chargers":
            with state_lock:
                stns = latest_telemetry.get("stations", stations_master) if latest_telemetry else stations_master
            self._serve_json(stns)
            return

        if path_only == "/api/tolls":
            self._serve_json(corridor_base.get("toll_plazas", []))
            return

        if path_only == "/api/recommendations":
            with state_lock:
                recs = list(latest_recommended_sites)
            self._serve_json(recs)
            return

        if path_only == "/api/host_venues":
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            try:
                km = float(qs.get("km", [0])[0])
            except Exception:
                km = 0.0
            try:
                radius = float(qs.get("radius", [15])[0])
            except Exception:
                radius = 15.0
            with state_lock:
                stns = latest_telemetry.get("stations", stations_master) if latest_telemetry else stations_master
            wps = corridor_base.get("route_waypoints", [])
            wp = min(wps, key=lambda w: abs(w["km"] - km)) if wps else {"lat": 0.0, "lng": 0.0}
            venues = site_scorer.find_host_premises(
                km, wp["lat"], wp["lng"], stns, host_venues=host_venues_master, radius_km=radius, limit=8
            )
            self._serve_json({"km": km, "radius_km": radius, "venues": venues})
            return

        if path_only == "/api/sync":
            global last_toll_sync_epoch
            toll_res = nh19_poller.check_nhai_tis_daily()
            last_toll_sync_epoch = time.time()
            self._serve_json({
                "toll_sync": toll_res,
                "charger_poll_cadence_seconds": POLL_INTERVAL_SECONDS
            })
            return

        if path_only in ("/", "/index.html"):
            idx_path = os.path.join(BASE_DIR, "index.html")
            if os.path.exists(idx_path):
                with open(idx_path, "rb") as f:
                    self._serve_bytes(f.read(), "text/html; charset=utf-8")
                return
            self.path = "/index.html"
            return super().do_GET()

        return super().do_GET()

    def _serve_bytes(self, body, content_type, status=200):
        accept = self.headers.get("Accept-Encoding", "").lower()
        use_gz = "gzip" in accept and len(body) >= 512
        out = gzip.compress(body, compresslevel=6) if use_gz else body
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        if use_gz:
            self.send_header("Content-Encoding", "gzip")
            self.send_header("Vary", "Accept-Encoding")
        self.send_header("Content-Length", str(len(out)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(out)

    def _serve_json(self, payload, status=200):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self._serve_bytes(body, "application/json; charset=utf-8", status=status)

def run():
    load_initial_files()
    t = threading.Thread(target=charger_polling_loop, daemon=True)
    t.start()
    httpd = ThreadingHTTPServer(("0.0.0.0", PORT), CorridorHTTPHandler)
    logging.info(f"🚀 Kolkata-Delhi NH 19 Real-Time Server running on http://0.0.0.0:{PORT}")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        httpd.server_close()

if __name__ == "__main__":
    run()
