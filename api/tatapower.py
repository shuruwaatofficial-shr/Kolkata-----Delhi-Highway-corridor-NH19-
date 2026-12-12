#!/usr/bin/env python3
"""
Vercel Serverless Function (pinned to Mumbai bom1) acting as an India-region
telemetry relay for Tata Power EZ Charge highway hubs on NH 19.
"""

import gzip
import json
import os
import ssl
import urllib.error
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STATIONS_FILE = os.path.join(ROOT_DIR, "data", "nh19_real_stations.json")

SSL_CTX = ssl.create_default_context()
SSL_CTX.check_hostname = False
SSL_CTX.verify_mode = ssl.CERT_NONE


def _load_highway_tp_ids():
    if not os.path.exists(STATIONS_FILE):
        return None
    try:
        with open(STATIONS_FILE, "r", encoding="utf-8") as f:
            stns = json.load(f).get("stations", [])
        ids = {str(s["cpo_id"]) for s in stns if s.get("api_source") == "tatapower"}
        return ids or None
    except Exception:
        return None


HIGHWAY_TP_IDS = _load_highway_tp_ids()


def fetch_tatapower_payload():
    url = (
        "https://ezcharge.tatapower.com/HobsIntegration/syncRequestHandler"
        f"?transid={uuid.uuid4()}&service=GET_CHARGING_STATIONS_ALL"
    )
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json, text/plain, */*",
        "Accept-Encoding": "gzip",
        "Authorization": "Basic NDUzNDY5VFBMOnNhZG1wd2Q=",
        "User-Agent": "okhttp/4.9.3",
    }
    payload = {
        "userid": "",
        "latitude": "",
        "longitude": "",
        "profileid": "PUBLIC",
        "profileType": "PUBLIC",
        "filter": {
            "radius": "",
            "connector_type": "ALL",
            "connector_standard": [],
            "availability": "",
            "free_chargers": "",
            "amenities": [],
            "tariff_name": [],
        },
    }
    req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"), headers=headers)
    with urllib.request.urlopen(req, timeout=25, context=SSL_CTX) as res:
        raw = res.read()
        if res.headers.get("Content-Encoding") == "gzip":
            raw = gzip.decompress(raw)
        all_stns = json.loads(raw.decode("utf-8")).get("chargingStations", [])

    stations_map = {}
    for s in all_stns:
        code = str(s.get("station_code") or s.get("id") or "")
        if not code:
            continue
        if HIGHWAY_TP_IDS is None or code in HIGHWAY_TP_IDS:
            stations_map[code] = s

    return {
        "ok": True,
        "region": os.environ.get("VERCEL_REGION", "local"),
        "count": len(stations_map),
        "total_india": len(all_stns),
        "stations": stations_map,
    }


class handler(BaseHTTPRequestHandler):
    def do_GET(self):
        expected_key = os.environ.get("TATAPOWER_PROXY_KEY", "").strip()
        if expected_key and self.headers.get("X-Proxy-Key", "") != expected_key:
            self._send_json(401, {"ok": False, "error": "Unauthorized"})
            return

        try:
            body = fetch_tatapower_payload()
            self._send_json(200, body)
        except urllib.error.HTTPError as e:
            self._send_json(
                502,
                {
                    "ok": False,
                    "region": os.environ.get("VERCEL_REGION", "local"),
                    "upstream_status": e.code,
                    "error": f"Tata Power upstream HTTP {e.code}",
                },
            )
        except Exception as e:
            self._send_json(
                502,
                {
                    "ok": False,
                    "region": os.environ.get("VERCEL_REGION", "local"),
                    "error": str(e),
                },
            )

    def _send_json(self, code, data):
        raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)
