#!/usr/bin/env python3
"""
Builds a verified highway-side directory of partner premises (Hotels, Resorts,
Highway Dhabas / Plazas, and Fuel Stations) strictly <= 1.0 km off NH 19 (KM 18-1458)
so every top recommended charging spot shows real host properties nearby.
"""

import json
import math
import os
import re
import ssl
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CORRIDOR_FILE = os.path.join(BASE_DIR, "data", "corridor.json")
OUT_FILE = os.path.join(BASE_DIR, "data", "nh19_host_venues.json")

SSL_CTX = ssl.create_default_context()
SSL_CTX.check_hostname = False
SSL_CTX.verify_mode = ssl.CERT_NONE

BAD_KW = re.compile(
    r"(online|seva|csc|digital|studio|internet|recharge|grahak|xerox|emitra|"
    r"kirana|pan shop|panipuri|mobile|hardware|medical|tailor|coaching|"
    r"school|college|hospital|clinic|temple|mandir|masjid|bank|atm\b)",
    re.I,
)
GOOD_FOOD_KW = re.compile(
    r"(dhaba|hotel|motel|resort|inn|palace|bhojanalay|family|plaza|food|"
    r"restaurant|cafe|kitchen|highway|vatika|lawn|suites|retreat|midway|"
    r"rasoi|tadka|bistro|eatery|sweet|dairy|canteen)",
    re.I,
)


def haversine_km(lat1, lng1, lat2, lng2):
    R = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lng2 - lng1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * R * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def project_onto_route(lat, lng, waypoints):
    best_d = 9999.0
    best_km = 0.0
    for wp in waypoints:
        d = haversine_km(lat, lng, wp["lat"], wp["lng"])
        if d < best_d:
            best_d = d
            best_km = wp["km"]
    return round(best_d, 2), round(best_km, 1)


def query_arcgis_tile(wp):
    results = []
    queries = [
        ("Hotel,Motel,Resort", "", "Hotel / Resort"),
        ("Gas Station", "", "Fuel Pump / Plaza"),
        ("Restaurant", "Dhaba", "Highway Dhaba / Restaurant"),
        ("Restaurant", "Hotel", "Hotel / Highway Dining"),
    ]
    for cat, q, label in queries:
        params = {
            "f": "json",
            "category": cat,
            "location": f"{wp['lng']},{wp['lat']}",
            "distance": 15000,
            "maxLocations": 25,
            "outFields": "PlaceName,Place_addr,Type,Phone",
        }
        if q:
            params["singleLine"] = q
        url = (
            "https://geocode.arcgis.com/arcgis/rest/services/World/GeocodeServer/"
            f"findAddressCandidates?{urllib.parse.urlencode(params)}"
        )
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=12, context=SSL_CTX) as r:
                cands = json.loads(r.read().decode("utf-8")).get("candidates", [])
            for c in cands:
                attrs = c.get("attributes") or {}
                name = (attrs.get("PlaceName") or "").strip()
                if not name or len(name) < 3 or BAD_KW.search(name):
                    continue
                if cat == "Restaurant" and not GOOD_FOOD_KW.search(name):
                    continue
                loc = c.get("location") or {}
                lat, lng = float(loc.get("y") or 0), float(loc.get("x") or 0)
                if not (20.0 <= lat <= 30.0 and 76.0 <= lng <= 89.5):
                    continue
                results.append({
                    "name": name,
                    "category": label,
                    "raw_type": attrs.get("Type") or cat,
                    "address": (attrs.get("Place_addr") or "").strip(),
                    "phone": (attrs.get("Phone") or "").strip(),
                    "lat": round(lat, 6),
                    "lng": round(lng, 6),
                })
        except Exception:
            pass
    return results


def main():
    corridor = json.load(open(CORRIDOR_FILE, "r", encoding="utf-8"))
    waypoints = corridor.get("route_waypoints", [])
    sampled = []
    next_km = 18.0
    for wp in waypoints:
        if wp["km"] >= next_km and wp["km"] <= 1458.0:
            sampled.append(wp)
            next_km = wp["km"] + 22.0

    print(f"Scanning {len(sampled)} NH 19 tiles (KM 18-1458) for highway hotels/dhabas/fuel pumps...")
    raw = []
    with ThreadPoolExecutor(max_workers=8) as pool:
        futs = [pool.submit(query_arcgis_tile, wp) for wp in sampled]
        for f in as_completed(futs):
            raw.extend(f.result())

    sub_wps = waypoints[::2]
    dedup = {}
    for v in raw:
        d_km, km = project_onto_route(v["lat"], v["lng"], sub_wps)
        if not (18.0 <= km <= 1458.0 and d_km <= 1.0):
            continue
        key = (re.sub(r"[^a-z0-9]", "", v["name"].lower())[:20], round(km, 0))
        if key not in dedup or d_km < dedup[key]["dist_to_nh19_km"]:
            v["chainage_km"] = km
            v["dist_to_nh19_km"] = d_km
            dedup[key] = v

    venues = sorted(dedup.values(), key=lambda x: (x["chainage_km"], x["dist_to_nh19_km"]))
    with open(OUT_FILE, "w", encoding="utf-8") as f:
        json.dump({"count": len(venues), "venues": venues}, f, indent=2, ensure_ascii=False)
    print(f"Saved {len(venues)} verified highway host venues (<=1.0 km off NH 19) -> {OUT_FILE}")
    by_cat = {}
    for v in venues:
        by_cat[v["category"]] = by_cat.get(v["category"], 0) + 1
    print("Breakdown:", by_cat)


if __name__ == "__main__":
    main()
