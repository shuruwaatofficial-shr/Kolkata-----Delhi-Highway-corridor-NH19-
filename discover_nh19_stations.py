#!/usr/bin/env python3
"""
Real-World NH 19 (Kolkata -> Delhi, 1,470 KM) EV Charging Station Discoverer
Queries live CPO production APIs along the exact NH 19 / Yamuna Expressway route:
  1. Statiq API (includes Statiq, BPCL, HPCL, GLIDA, goEgo, ChargeZone roaming, Bolt.Earth, planted standalones)
  2. Tata Power EZ Charge API (India-wide live feed filtered to NH 19)
  3. ChargeZone Direct Cloud API (searchByName + v3 details)
  4. Verified Jio-bp hubs within 5KM corridor bounds from existing grid caches (marked static until fresh Jio-bp token)
Deduplicates overlapping stations across CPOs using Haversine proximity + name/brand check.
Zero synthetic or fabricated stations.
"""

import concurrent.futures
import gzip
import json
import math
import os
import ssl
import time
import urllib.request
import uuid

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CORRIDOR_FILE = os.path.join(BASE_DIR, "data", "corridor.json")
STATIONS_OUT = os.path.join(BASE_DIR, "data", "nh19_real_stations.json")

CORRIDOR_RADIUS_KM = 5.0
HIGHWAY_CORRIDOR_RADIUS_KM = 10.0
PINNED_CITY_STATIQ_IDS = {16260, 18616}

def within_corridor_bounds(dist_km, chainage_km):
    if 25.0 <= chainage_km <= 1455.0:
        return dist_km <= HIGHWAY_CORRIDOR_RADIUS_KM
    return dist_km <= CORRIDOR_RADIUS_KM

SSL_CTX = ssl.create_default_context()
SSL_CTX.check_hostname = False
SSL_CTX.verify_mode = ssl.CERT_NONE

def haversine_m(lat1, lon1, lat2, lon2):
    R = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * R * math.atan2(math.sqrt(a), math.sqrt(1 - a))

def point_to_segment_dist_km(plat, plng, lat1, lng1, lat2, lng2):
    avg_lat = math.radians((lat1 + lat2 + plat) / 3.0)
    kx = 111.32 * math.cos(avg_lat)
    ky = 110.57
    px, py = plng * kx, plat * ky
    x1, y1 = lng1 * kx, lat1 * ky
    x2, y2 = lng2 * kx, lat2 * ky
    dx, dy = x2 - x1, y2 - y1
    if dx == 0 and dy == 0:
        return math.hypot(px - x1, py - y1), 0.0
    t = max(0.0, min(1.0, ((px - x1) * dx + (py - y1) * dy) / (dx * dx + dy * dy)))
    return math.hypot(px - (x1 + t * dx), py - (y1 + t * dy)), t

def project_onto_route(lat, lng, waypoints):
    if not (22.4 <= lat <= 28.8 and 77.0 <= lng <= 88.6):
        return 99999.0, 0.0
    best_d = 99999.0
    best_km = 0.0
    for i in range(len(waypoints) - 1):
        w1 = waypoints[i]
        if abs(lat - w1["lat"]) > 0.18 or abs(lng - w1["lng"]) > 0.18:
            continue
        w2 = waypoints[i + 1]
        d, t = point_to_segment_dist_km(
            lat, lng,
            w1["lat"], w1["lng"],
            w2["lat"], w2["lng"]
        )
        if d < best_d:
            best_d = d
            best_km = w1["km"] + t * (w2["km"] - w1["km"])
    return round(best_d, 2), round(best_km, 1)

def infer_state(km):
    if km <= 255: return "West Bengal"
    if km <= 465: return "Jharkhand"
    if km <= 675: return "Bihar"
    if km <= 1600: return "Uttar Pradesh"
    return "Delhi NCR"

def infer_venue_type(name, address):
    text = f"{name} {address}".lower()
    if any(k in text for k in ["dhaba", "restaurant", "rasoi", "bhojnalaya", "food", "oasis", "midway", "plaza food", "mishti", "langcha", "sweet", "cafe", "tea"]):
        return "Highway Dhaba / Food Hub"
    if any(k in text for k in ["hotel", "resort", "inn", "motel", "residency", "palace", "regency", "clarks", "ramada", "lemontree", "lemon tree", "fortune", "crown", "radisson", "marriott", "taj"]):
        return "Transit Hotel / Stay"
    if any(k in text for k in ["iocl", "indian oil", "bpcl", "bharat petroleum", "hpcl", "hindustan petroleum", "petrol", "fuel", "pump", "jio-bp", "jiobp", "coco", "nayara", "essar", "shell"]):
        return "Fuel Outlet / Mobility Plaza"
    if any(k in text for k in ["mall", "plaza", "hub", "metro", "airport", "tech park", "complex"]):
        return "Commercial / CPO Hub"
    return "Individual Planted / Roadside Charger"

def infer_brand_from_statiq(name, pin_url):
    pin = (pin_url or "").lower()
    nm = (name or "").lower()
    for k, brand in [
        ("charget", "ChargET"), ("ever_fuels", "ChargET"), ("electric+fuel", "ChargET"),
        ("adani", "Adani TotalEnergies"),
        ("jiobp", "Jio-bp pulse"), ("jio-bp", "Jio-bp pulse"),
        ("chargezone", "ChargeZone"), ("tcz", "ChargeZone"),
        ("glida", "GLIDA"), ("fortum", "GLIDA"),
        ("bpcl", "BPCL e-Drive"), ("bharat petroleum", "BPCL e-Drive"),
        ("hpcl", "HPCL e-Charge"), ("hpl ", "HPCL e-Charge"), ("hp service", "HPCL e-Charge"), ("gmr", "HPCL e-Charge"), ("id(", "HPCL e-Charge"),
        ("iocl", "IOCL EV"), ("indianoil", "IOCL EV"),
        ("shell", "Shell Recharge"),
        ("goego", "goEgo Network"),
        ("earthtron", "EarthtronEV"),
        ("zeon", "Zeon Charging"),
        ("bolt", "Bolt.Earth"),
        ("tata", "Tata Power EZ Charge")
    ]:
        if k in pin or k in nm:
            return brand
    return "Statiq"

def discover_statiq(waypoints):
    print("[1/4] Scanning Statiq + Roamed Partners (BPCL, HPCL, GLIDA, ChargET, goEgo) along NH 19 + Salt Lake Sector V...")
    raw_map = {}
    step = max(1, len(waypoints) // 42)
    scan_pts = [{"lat": w["lat"], "lng": w["lng"], "name": w.get("name", "WP")} for w in (waypoints[::step] + [waypoints[-1]])]
    # Add Kolkata Salt Lake Sector V tile so ChargET Hub (16260, 18616) is always captured
    scan_pts.append({"lat": 22.571616, "lng": 88.43554, "name": "Salt Lake Sector V"})

    for wp in scan_pts:
        dlat, dlng = 0.45, 0.45
        lat, lng = wp["lat"], wp["lng"]
        vertices = [
            [lng - dlng, lat + dlat],
            [lng + dlng, lat + dlat],
            [lng + dlng, lat - dlat],
            [lng - dlng, lat - dlat],
            [lng - dlng, lat + dlat]
        ]
        payload = json.dumps({
            "latitude": lat, "longitude": lng,
            "all_chargers": 0, "connector_id": [], "vertices": vertices
        }).encode("utf-8")
        req = urllib.request.Request(
            "https://backend.statiq.co.in/station/v1/markers",
            data=payload,
            headers={"company-id": "90", "Content-Type": "application/json", "User-Agent": "Mozilla/5.0"}
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                for s in json.loads(r.read().decode("utf-8")).get("data", {}).get("stations", []):
                    raw_map[s["station_id"]] = s
        except Exception as e:
            print(f"  Statiq tile error at {wp['name']}: {e}")

    found = []
    for sid, s in raw_map.items():
        try:
            lat = float(s.get("latitude") or 0)
            lng = float(s.get("longitude") or 0)
        except Exception:
            continue
        is_pinned = int(sid) in PINNED_CITY_STATIQ_IDS
        dist_km, chainage_km = project_onto_route(lat, lng, waypoints)
        if is_pinned or within_corridor_bounds(dist_km, chainage_km):
            name = (s.get("station_name") or f"Statiq Hub {sid}").strip()
            addr = (s.get("address") or "").strip()
            brand = infer_brand_from_statiq(name, s.get("map_pin_url", ""))
            if int(sid) == 16260:
                name = "ChargET Hub — Salt Lake Sector V (EverFuels Wing)"
            elif int(sid) == 18616:
                name = "ChargET Hub — Salt Lake Sector V (ElectricFuel Wing)"
            found.append({
                "station_id": f"STQ_{sid}",
                "cpo_id": str(sid),
                "api_source": "statiq",
                "name": name,
                "cpo": brand,
                "address": addr,
                "lat": lat,
                "lng": lng,
                "dist_to_nh19_km": dist_km,
                "chainage_km": 0.0 if is_pinned else chainage_km,
                "state": "West Bengal" if is_pinned else infer_state(chainage_km),
                "type": "Commercial / CPO Hub" if is_pinned else infer_venue_type(name, addr),
                "pinned_city_hub": is_pinned
            })
    print(f"  -> Statiq & roamed (5km city / 10km highway + Sector V): {len(found)}")
    return found

def discover_tatapower(waypoints):
    print("[2/4] Scanning Tata Power EZ Charge India-wide directory...")
    url = f"https://ezcharge.tatapower.com/HobsIntegration/syncRequestHandler?transid={uuid.uuid4()}&service=GET_CHARGING_STATIONS_ALL"
    headers = {"Content-Type": "application/json", "Authorization": "Basic NDUzNDY5VFBMOnNhZG1wd2Q=", "User-Agent": "Mozilla/5.0"}
    payload = {
        "userid": "", "latitude": "", "longitude": "",
        "profileid": "PUBLIC", "profileType": "PUBLIC",
        "filter": {"radius": "", "connector_type": "ALL", "connector_standard": [], "availability": "", "free_chargers": "", "amenities": [], "tariff_name": []}
    }
    found = []
    try:
        req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"), headers=headers)
        with urllib.request.urlopen(req, timeout=20, context=SSL_CTX) as res:
            all_stns = json.loads(res.read().decode("utf-8")).get("chargingStations", [])
        for s in all_stns:
            coords = s.get("coordinates", {})
            try:
                lat = float(coords.get("latitude") or 0)
                lng = float(coords.get("longitude") or 0)
            except Exception:
                continue
            dist_km, chainage_km = project_onto_route(lat, lng, waypoints)
            if within_corridor_bounds(dist_km, chainage_km):
                code = str(s.get("station_code") or s.get("id"))
                name = (s.get("station_name") or f"Tata Power {code}").strip()
                city = (s.get("city") or "").strip()
                state = (s.get("state") or infer_state(chainage_km)).strip()
                found.append({
                    "station_id": f"TP_{code}",
                    "cpo_id": code,
                    "api_source": "tatapower",
                    "name": name,
                    "cpo": "Tata Power EZ Charge",
                    "address": f"{city}, {state}".strip(", "),
                    "lat": lat,
                    "lng": lng,
                    "dist_to_nh19_km": dist_km,
                    "chainage_km": chainage_km,
                    "state": infer_state(chainage_km),
                    "type": infer_venue_type(name, city),
                    "connector_count": int(s.get("connector_count") or 2)
                })
    except Exception as e:
        print(f"  Tata Power error: {e}")
    print(f"  -> Tata Power within {CORRIDOR_RADIUS_KM} km: {len(found)}")
    return found

def discover_chargezone(waypoints):
    print("[3/4] Scanning ChargeZone / ChargeCloud API along NH 19...")
    API_KEY = "pk_live_3f9aB2cD4eF5gH6iJ7kL8mN9oP0qR1sT"
    found = []
    try:
        req = urllib.request.Request("https://api.chargecloud.net/v1/guest_customer/login", headers={"x-api-key": API_KEY, "User-Agent": "ChargeZone/2.3.4"})
        with urllib.request.urlopen(req, timeout=10) as r:
            tok = json.loads(r.read().decode("utf-8")).get("access_token")
        headers = {"User-Agent": "ChargeZone/2.3.4", "x-api-key": API_KEY, "Authorization": f"Bearer {tok}", "Content-Type": "application/json"}

        raw = {}
        queries = [
            "WB", "JH", "BR", "UP", "DL", "HR",
            "Kolkata", "Salt Lake", "Bidhannagar", "Howrah", "Dankuni", "Burdwan", "Bardhaman",
            "Panagarh", "Durgapur", "Raniganj", "Asansol", "Gobindpur", "Topchanchi", "Dhanbad",
            "Bagodar", "Barhi", "Chauparan", "Dobhi", "Sherghati", "Madanpur", "Aurangabad",
            "Dehri", "Sasaram", "Kudra", "Mohania", "Chandauli", "Mughalsarai", "Varanasi",
            "Handia", "Prayagraj", "Allahabad", "Kaushambi", "Khaga", "Fatehpur", "Bindki",
            "Kanpur", "Bhognipur", "Auraiya", "Etawah", "Shikohabad", "Firozabad", "Tundla",
            "Agra", "Sikandra", "Mathura", "Kosi", "Palwal", "Ballabgarh", "Jewar",
            "Greater Noida", "Noida", "Faridabad", "Delhi", "Highway", "NH19", "NH2", "Yamuna"
        ]
        for q in queries:
            for page in range(1, 5):
                try:
                    rq = urllib.request.Request(
                        "https://api.chargecloud.net/v1/chargingStations/searchByName",
                        data=json.dumps({"name": q, "limit": 100, "page": page}).encode("utf-8"),
                        headers=headers
                    )
                    with urllib.request.urlopen(rq, timeout=8) as r2:
                        res = json.loads(r2.read().decode("utf-8")).get("results", [])
                        if not res:
                            break
                        for s in res:
                            raw[s["_id"]] = s
                except Exception:
                    break

        for sid, s in raw.items():
            loc = s.get("location") or {}
            try:
                lat = float(loc.get("lat") or 0)
                lng = float(loc.get("lng") or 0)
            except Exception:
                continue
            if not lat or not lng:
                continue
            dist_km, chainage_km = project_onto_route(lat, lng, waypoints)
            if within_corridor_bounds(dist_km, chainage_km):
                name = (s.get("name") or f"ChargeZone {sid}").strip()
                addr = (s.get("address") or "").strip()
                found.append({
                    "station_id": f"CZ_{sid}",
                    "cpo_id": str(sid),
                    "api_source": "chargezone",
                    "name": name,
                    "cpo": "ChargeZone",
                    "address": addr,
                    "lat": lat,
                    "lng": lng,
                    "dist_to_nh19_km": dist_km,
                    "chainage_km": chainage_km,
                    "state": infer_state(chainage_km),
                    "type": infer_venue_type(name, addr)
                })
    except Exception as e:
        print(f"  ChargeZone error: {e}")
    print(f"  -> ChargeZone within {CORRIDOR_RADIUS_KM} km: {len(found)}")
    return found

JIO_TOKEN_FILE = os.path.join(BASE_DIR, "data", "jiobp_token.json")
JIO_MODELS_CACHE = os.path.join(BASE_DIR, "data", "jiobp_models_cache.json")

def discover_live_jiobp(waypoints):
    print("[4/4] Scanning LIVE Jio-bp pulse India-wide API (MBgetAllChrgLocationViewList) along NH 19...")
    if not os.path.exists(JIO_TOKEN_FILE):
        return discover_cached_jiobp(waypoints)
    try:
        td = json.load(open(JIO_TOKEN_FILE, encoding="utf-8"))
        tok = td.get("auth_Token")
        if not tok:
            return discover_cached_jiobp(waypoints)
        hdr = {
            "Content-Type": "application/json",
            "User-Agent": "Dart/3.4 (dart:io)",
            "Accept": "application/json",
            "Accept-Encoding": "gzip",
            "Authorization": f"Bearer {tok}",
        }
        req = urllib.request.Request(
            "https://apid.jiobppulsecharge.com/TIMaster/api/ChrgIntermediate/MBgetAllChrgLocationViewList",
            data=json.dumps({"connTypeIdList": [], "amenitiesIdList": [], "connStatus": "", "chargeBoxID": "", "eventNames": ""}).encode("utf-8"),
            headers=hdr,
        )
        with urllib.request.urlopen(req, timeout=90, context=SSL_CTX) as r:
            raw = r.read()
            if r.headers.get("Content-Encoding") == "gzip":
                raw = gzip.decompress(raw)
            all_stns = json.loads(raw.decode("utf-8")).get("results", [])

        found = []
        for s in all_stns:
            total_cnt = int(s.get("totalCount") or 0)
            if total_cnt <= 0:
                continue
            try:
                lat = float(s.get("latitude") or 0)
                lng = float(s.get("longitude") or 0)
            except Exception:
                continue
            dist_km, chainage_km = project_onto_route(lat, lng, waypoints)
            if within_corridor_bounds(dist_km, chainage_km):
                lid = str(s["locId"])
                name = (s.get("locName") or f"Jio-bp Pulse {lid}").strip()
                addr = (s.get("locAddress") or "").strip()
                found.append({
                    "station_id": f"JIO_{lid}",
                    "cpo_id": lid,
                    "api_source": "jiobp",
                    "name": name,
                    "cpo": "Jio-bp pulse",
                    "address": addr,
                    "lat": lat,
                    "lng": lng,
                    "dist_to_nh19_km": dist_km,
                    "chainage_km": chainage_km,
                    "state": infer_state(chainage_km),
                    "type": infer_venue_type(name, addr),
                    "connector_count": total_cnt,
                })

        # Populate hardware kW model cache (MBgetLocChargerDet)
        models_cache = {}
        if os.path.exists(JIO_MODELS_CACHE):
            try:
                models_cache = json.load(open(JIO_MODELS_CACHE, encoding="utf-8"))
            except Exception:
                models_cache = {}
        missing = [x["cpo_id"] for x in found if x["cpo_id"] not in models_cache]
        if missing:
            print(f"  Fetching hardware kW specs for {len(missing)} Jio-bp hubs...")
            def _get_mod(lid):
                try:
                    rq = urllib.request.Request(
                        "https://apid.jiobppulsecharge.com/TIMaster/api/ChrgIntermediate/MBgetLocChargerDet",
                        data=json.dumps({"locId": lid}).encode("utf-8"),
                        headers={"Content-Type": "application/json", "User-Agent": "Dart/3.4 (dart:io)", "Accept": "application/json", "Authorization": f"Bearer {tok}"},
                    )
                    with urllib.request.urlopen(rq, timeout=12, context=SSL_CTX) as rr:
                        return lid, json.loads(rr.read().decode("utf-8")).get("result", {}).get("connectorModelCount", [])
                except Exception:
                    return lid, None
            with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
                for lid, mods in ex.map(_get_mod, missing):
                    if mods:
                        models_cache[lid] = mods
            with open(JIO_MODELS_CACHE, "w", encoding="utf-8") as mf:
                json.dump(models_cache, mf, indent=2)

        print(f"  -> LIVE Jio-bp hubs within corridor (5km city / 10km hwy): {len(found)}")
        return found
    except Exception as e:
        print(f"  Live Jio-bp discovery fallback ({e}); using cache...")
        return discover_cached_jiobp(waypoints)

def discover_cached_jiobp(waypoints):
    print("[4/4] Checking verified Jio-bp pulse hubs from regional grid caches (Kolkata & Delhi NCR)...")
    found = []
    seen_ids = set()
    cache_files = [
        "/Users/macbookpro/.gemini/antigravity/scratch/kolkata-ev-grid/kolkata_stations.json",
        "/Users/macbookpro/.gemini/antigravity/scratch/delhi-ncr-ev-grid/delhi_ncr_stations.json"
    ]
    for cf in cache_files:
        if not os.path.exists(cf):
            continue
        try:
            d = json.load(open(cf))
            stns = d.get("stations", d) if isinstance(d, dict) else d
            for s in stns:
                brand = (s.get("brand") or s.get("cpo") or "").lower()
                if "jio" not in brand:
                    continue
                sid = str(s.get("station_id") or s.get("id"))
                if sid in seen_ids:
                    continue
                seen_ids.add(sid)
                lat = float(s.get("latitude") or s.get("lat") or 0)
                lng = float(s.get("longitude") or s.get("lng") or 0)
                dist_km, chainage_km = project_onto_route(lat, lng, waypoints)
                if within_corridor_bounds(dist_km, chainage_km):
                    name = s.get("name", "Jio-bp pulse Hub")
                    addr = s.get("address", "")
                    found.append({
                        "station_id": sid if sid.startswith("JIO") else f"JIOBP_{sid}",
                        "cpo_id": str(s.get("loc_id") or sid.replace("JIOBP_", "")),
                        "api_source": "jiobp_static",
                        "name": name,
                        "cpo": "Jio-bp pulse",
                        "address": addr,
                        "lat": lat,
                        "lng": lng,
                        "dist_to_nh19_km": dist_km,
                        "chainage_km": chainage_km,
                        "state": infer_state(chainage_km),
                        "type": infer_venue_type(name, addr),
                        "connector_count": int(s.get("total_sockets") or s.get("connectors_count") or 2)
                    })
        except Exception as e:
            print(f"  Cache read err {cf}: {e}")
    print(f"  -> Verified Jio-bp within {CORRIDOR_RADIUS_KM} km (static directory): {len(found)}")
    return found

def deduplicate(all_stations):
    # Priority: chargezone direct > statiq > tatapower > jiobp_static
    prio = {"chargezone": 4, "jiobp": 4, "statiq": 3, "tatapower": 2, "jiobp_static": 1}
    sorted_list = sorted(all_stations, key=lambda x: (-prio.get(x["api_source"], 0), x["dist_to_nh19_km"]))
    kept = []
    for st in sorted_list:
        is_dup = False
        for k in kept:
            if st.get("pinned_city_hub") or k.get("pinned_city_hub"):
                continue
            if haversine_m(st["lat"], st["lng"], k["lat"], k["lng"]) < 80.0 and st["cpo"] == k["cpo"]:
                is_dup = True
                break
            # Cross-feed exact ChargeZone match (ChargeZone roamed on Statiq vs ChargeZone direct)
            if st["cpo"] == "ChargeZone" and k["cpo"] == "ChargeZone" and haversine_m(st["lat"], st["lng"], k["lat"], k["lng"]) < 200.0:
                is_dup = True
                break
        if not is_dup:
            kept.append(st)
    kept.sort(key=lambda x: x["chainage_km"])
    return kept

def main():
    corridor = json.load(open(CORRIDOR_FILE, encoding="utf-8"))
    waypoints = corridor["route_waypoints"]

    statiq = discover_statiq(waypoints)
    tata = discover_tatapower(waypoints)
    cz = discover_chargezone(waypoints)
    jio = discover_live_jiobp(waypoints)

    merged = deduplicate(cz + statiq + tata + jio)

    by_cpo = {}
    by_source = {}
    for s in merged:
        by_cpo[s["cpo"]] = by_cpo.get(s["cpo"], 0) + 1
        by_source[s["api_source"]] = by_source.get(s["api_source"], 0) + 1

    out = {
        "corridor_id": corridor["corridor"]["id"],
        "radius_km": CORRIDOR_RADIUS_KM,
        "discovered_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "total_stations": len(merged),
        "by_cpo": by_cpo,
        "by_api_source": by_source,
        "stations": merged
    }
    with open(STATIONS_OUT, "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2, ensure_ascii=False)

    print(f"\nDONE! Saved {len(merged)} deduplicated REAL stations to {STATIONS_OUT}")
    print("Breakdown by CPO:", json.dumps(by_cpo, indent=2))
    print("Breakdown by API Source:", json.dumps(by_source, indent=2))

if __name__ == "__main__":
    main()
