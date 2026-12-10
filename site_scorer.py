#!/usr/bin/env python3
"""
NH 19 Highway Corridor EV Site Opportunity Scoring & Station Economics Engine.
Computes:
  1. Per-station estimated kWh/day, Revenue/day (INR), Sessions/day, and Speed Tier
     (grounded in nearest NHAI Toll daily traffic, hardware kW, live uptime, & CPO tariff).
  2. Continuous Weighted 0-100 Site Opportunity Score along NH 19 (KM 18-1458) every 5 KM
     with 0.01 precision so any single live connector recovery (>=0.1% delta) re-ranks sites.
  3. Dynamic 30 km-Gated Target Ranker & Nearest Host Premises Finder (Hotels / Dhabas / Fuel Pumps).
"""

import math
import re

MIN_WORKING_DC_DISTANCE_KM = 30.0

MAJOR_ORIGINS_KM = [
    (0.0, "Kolkata"),
    (188.0, "Durgapur-Asansol"),
    (697.0, "Varanasi"),
    (840.0, "Prayagraj"),
    (1018.0, "Kanpur"),
    (1273.0, "Agra"),
    (1497.0, "Delhi NCR"),
]

MAJOR_JUNCTIONS_KM = [
    (20.0, "Dankuni NH19xNH16"),
    (188.0, "Durgapur Bypass"),
    (293.0, "Dhanbad NH19xNH18"),
    (415.0, "Barhi NH19xNH20"),
    (473.0, "Dobhi BodhGaya Rd"),
    (697.0, "Varanasi Ring Rd"),
    (840.0, "Prayagraj Bypass"),
    (1018.0, "Kanpur NH19xNH27"),
    (1129.0, "Auraiya Bundelkhand Link"),
    (1273.0, "Agra Yamuna/Lko Expwy"),
    (1437.0, "Palwal KMP/KGP Expwy"),
]


def infer_state(km):
    if km <= 253.0:
        return "West Bengal"
    if km <= 465.0:
        return "Jharkhand"
    if km <= 652.0:
        return "Bihar"
    if km <= 1415.0:
        return "Uttar Pradesh"
    if km <= 1468.0:
        return "Haryana"
    return "Delhi NCR"


def haversine_km(lat1, lng1, lat2, lng2):
    R = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lng2 - lng1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * R * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def interpolate_daily_cars(km, toll_plazas):
    """Interpolates daily passenger car volume from the 19 NHAI TIS toll plazas."""
    if not toll_plazas:
        return 40000
    tolls = sorted(toll_plazas, key=lambda t: t["chainage_km"])
    if km <= tolls[0]["chainage_km"]:
        return tolls[0]["daily_cars"]
    if km >= tolls[-1]["chainage_km"]:
        return tolls[-1]["daily_cars"]
    for i in range(len(tolls) - 1):
        k1, k2 = tolls[i]["chainage_km"], tolls[i + 1]["chainage_km"]
        if k1 <= km <= k2:
            if k2 == k1:
                return tolls[i]["daily_cars"]
            ratio = (km - k1) / (k2 - k1)
            return int(tolls[i]["daily_cars"] + ratio * (tolls[i + 1]["daily_cars"] - tolls[i]["daily_cars"]))
    return 40000


def classify_speed_tier(station):
    """Categorizes a station into 4 clean speed tiers matching EV market charts."""
    kw = float(station.get("power_kw") or 0.0)
    if not station.get("has_dc_fast") or kw < 24.0:
        return "1: AC only (<=22kW)"
    if kw < 50.0:
        return "2: DC 24-49kW"
    if kw < 100.0:
        return "3: DC 50-99kW"
    return "4: DC 100kW+"


def enrich_station_economics(stations, toll_plazas, obs_24h_summary=None):
    """Attaches modeled economics AND genuine last-24h observed SQLite station telemetry."""
    by_stn = (obs_24h_summary or {}).get("by_station", {})
    for st in stations:
        km = float(st.get("chainage_km") or 0.0)
        daily_cars = interpolate_daily_cars(km, toll_plazas)
        kw = float(st.get("power_kw") or 7.4)
        total_guns = max(1, int(st.get("total_sockets") or 1))
        avail_guns = int(st.get("available_sockets") or 0)
        chg_guns = int(st.get("charging_sockets") or 0)
        static_guns = sum(1 for c in st.get("connectors", []) if c.get("status") == "STATIC")
        working_guns = avail_guns + chg_guns + static_guns

        speed_tier = classify_speed_tier(st)
        tariff = float(st.get("tariff_inr") or 21.0)

        if working_guns == 0:
            est_sessions = 0.0
            est_kwh = 0.0
        else:
            traffic_mult = min(1.8, max(0.55, daily_cars / 45000.0))
            if not st.get("has_dc_fast") or kw < 24.0:
                base_sess_per_gun = 1.4
                kwh_per_sess = 14.0
            elif kw < 50.0:
                base_sess_per_gun = 2.6
                kwh_per_sess = 22.0
            elif kw < 100.0:
                base_sess_per_gun = 4.2
                kwh_per_sess = 29.0
            else:
                base_sess_per_gun = 5.5
                kwh_per_sess = 36.0

            live_boost = 1.25 if chg_guns > 0 else 1.0
            est_sessions = round(min(working_guns, 8) * base_sess_per_gun * traffic_mult * live_boost, 1)
            est_kwh = round(est_sessions * kwh_per_sess, 1)

        est_rev = round(est_kwh * tariff, 2)
        est_rev_per_charger = round(est_rev / total_guns, 2)

        sid = str(st.get("station_id") or st.get("id") or "")
        obs_d = by_stn.get(sid, {})

        st["speed_tier"] = speed_tier
        st["nearest_daily_cars"] = daily_cars
        st["est_sessions_per_day"] = est_sessions
        st["est_kwh_per_day"] = est_kwh
        st["est_rev_per_day_inr"] = est_rev
        st["est_rev_per_charger_inr"] = est_rev_per_charger
        st["obs_sessions_24h"] = int(obs_d.get("sessions_24h", 0))
        st["obs_kwh_24h"] = round(float(obs_d.get("kwh_24h", 0.0)), 2)
        st["obs_rev_24h_inr"] = round(float(obs_d.get("rev_24h_inr", 0.0)), 2)
    return stations


def evaluate_24h_calibration(stations, obs_24h_summary):
    """
    Compares corridor-wide modeled Est. Revenue/Day against real observed 24h revenue.
    After 24.0h of continuous observation, keeps Est. Revenue ONLY if similarity >= 90%.
    """
    obs = obs_24h_summary or {}
    observed_hours = round(float(obs.get("observed_hours", 0.0)), 2)
    total_modeled_rev = round(sum(float(s.get("est_rev_per_day_inr") or 0.0) for s in stations), 2)
    total_modeled_kwh = round(sum(float(s.get("est_kwh_per_day") or 0.0) for s in stations), 1)
    total_obs_rev = round(float(obs.get("total_observed_rev_24h_inr", 0.0)), 2)
    total_obs_kwh = round(float(obs.get("total_observed_kwh_24h", 0.0)), 1)
    total_obs_sessions = int(obs.get("total_sessions_24h", 0))

    if total_obs_rev > 0:
        similarity_pct = round(max(0.0, (1.0 - abs(total_modeled_rev - total_obs_rev) / total_obs_rev) * 100.0), 1)
    else:
        similarity_pct = 0.0 if total_modeled_rev > 0 else 100.0

    if observed_hours < 24.0:
        status = "CALIBRATING_24H"
        show_est_revenue = True
        verdict = f"Pre-24h Calibration ({observed_hours:.1f}h / 24.0h observed). Model will be kept after 24h only if >=90% match to real 24h earnings."
    elif similarity_pct >= 90.0:
        status = "CALIBRATED_VERIFIED"
        show_est_revenue = True
        verdict = f"Verified after {observed_hours:.1f}h: Model matches real 24h earnings at {similarity_pct}% (>=90% threshold)."
    else:
        status = "EST_REMOVED_BELOW_90"
        show_est_revenue = False
        verdict = f"Model suppressed after {observed_hours:.1f}h ({similarity_pct}% vs >=90% required). Showing 100% real 24h observed telemetry only."

    return {
        "status": status,
        "show_est_revenue": show_est_revenue,
        "threshold_pct": 90.0,
        "observed_hours": observed_hours,
        "tracker_started_iso": obs.get("tracker_started_iso", ""),
        "similarity_pct": similarity_pct,
        "total_modeled_rev_inr": total_modeled_rev if show_est_revenue else None,
        "total_modeled_kwh": total_modeled_kwh if show_est_revenue else None,
        "total_observed_rev_24h_inr": total_obs_rev,
        "total_observed_kwh_24h": total_obs_kwh,
        "total_observed_sessions_24h": total_obs_sessions,
        "active_now": int(obs.get("active_now", 0)),
        "completed_24h": int(obs.get("completed_24h", 0)),
        "verdict": verdict,
    }


def is_working_dc50_station(st):
    return any(
        (not c.get("is_ac"))
        and float(c.get("power_kw") or 0.0) >= 50.0
        and c.get("status") in ("AVAILABLE", "CHARGING")
        for c in st.get("connectors", [])
    )


def evaluate_point_score(km, wp, stations, toll_plazas, working_50_kms, total_km, host_venues=None):
    """Scores a single NH 19 highway location with 0.01 precision so even 0.1% live changes reflect immediately."""
    daily_cars = interpolate_daily_cars(km, toll_plazas)
    is_urban_border = (km < 35 or km > total_km - 45)
    eff_cars = daily_cars * (0.65 if is_urban_border else 1.0)
    traffic_score = min(100.0, round((eff_cars / 70000.0) * 100.0, 2))

    if working_50_kms:
        nearest_dc_dist = min(abs(km - x) for x in working_50_kms)
    else:
        nearest_dc_dist = 100.0
    dc_void_score = min(100.0, round((nearest_dc_dist / 50.0) * 100.0, 2))

    nearby = [s for s in stations if abs(s["chainage_km"] - km) <= 25.0]
    tot_g = sum(int(s.get("total_sockets") or 0) for s in nearby)
    flt_g = sum(int(s.get("faulted_sockets") or 0) for s in nearby)
    if tot_g == 0:
        fault_score = 100.0
    else:
        fault_score = round((flt_g / tot_g) * 100.0, 2)

    best_ring = 15.0
    for okm, _ in MAJOR_ORIGINS_KM:
        d = abs(km - okm)
        for target_ring in (200.0, 395.0):
            diff = abs(d - target_ring)
            if diff <= 45.0:
                val = 100.0 * (1.0 - (diff / 55.0))
                if val > best_ring:
                    best_ring = val
    depletion_score = round(best_ring, 2)

    nearest_jdn_dist = min(abs(km - jkm) for jkm, _ in MAJOR_JUNCTIONS_KM)
    junction_score = round(max(10.0, 100.0 * math.exp(-nearest_jdn_dist / 35.0)), 2)

    station_anchors = [
        s for s in stations
        if abs(s["chainage_km"] - km) <= 15.0 and ("Dhaba" in s.get("type", "") or "Hotel" in s.get("type", ""))
    ]
    host_count = sum(1 for v in (host_venues or []) if abs(v["chainage_km"] - km) <= 12.0)
    anchor_score = min(100.0, round(len(station_anchors) * 28.0 + host_count * 12.0, 2))

    total_score = round(
        0.25 * traffic_score
        + 0.25 * dc_void_score
        + 0.20 * fault_score
        + 0.15 * depletion_score
        + 0.10 * junction_score
        + 0.05 * anchor_score,
        2,
    )

    qualified = round(nearest_dc_dist, 1) >= MIN_WORKING_DC_DISTANCE_KM
    return {
        "km": round(km, 1),
        "lat": wp["lat"],
        "lng": wp["lng"],
        "total_score": total_score,
        "daily_cars": daily_cars,
        "nearest_working_50kw_km": round(nearest_dc_dist, 1),
        "nearby_total_guns": tot_g,
        "nearby_faulted_guns": flt_g,
        "nearby_fault_pct": round(fault_score, 1),
        "qualified": qualified,
        "subscores": {
            "traffic": round(traffic_score, 1),
            "dc_void": round(dc_void_score, 1),
            "fault_deficit": round(fault_score, 1),
            "depletion_ring": round(depletion_score, 1),
            "junction": round(junction_score, 1),
            "dwell_anchor": round(anchor_score, 1),
        },
    }


def score_corridor_bins(stations, toll_plazas, waypoints, step_km=5, host_venues=None):
    """
    Scores every `step_km` interval along NH 19 (KM 25..1458) continuously.
    Marks each bin with `qualified` (>= 30 km from nearest working >=50 kW DC charger).
    """
    if not waypoints:
        return []

    total_km = min(1458.0, waypoints[-1]["km"])
    working_50_kms = sorted(s["chainage_km"] for s in stations if is_working_dc50_station(s))

    bins = []
    wp_idx = 0
    km = 25.0
    while km <= total_km:
        while wp_idx < len(waypoints) - 1 and waypoints[wp_idx]["km"] < km:
            wp_idx += 1
        wp = waypoints[wp_idx]
        bins.append(evaluate_point_score(km, wp, stations, toll_plazas, working_50_kms, total_km, host_venues))
        km += step_km

    return bins


def find_host_premises(km, lat, lng, stations, host_venues=None, radius_km=15.0, limit=5):
    """
    Finds the nearest Hotels, Resorts, Highway Dhabas, or Fuel Pumps along NH 19
    where an operator can install chargers on host premises instead of building greenfield.
    """
    candidates = []
    seen = set()

    # 1. Existing NH 19 host locations WITHOUT a working >=50kW DC bay (brownfield partner upgrade)
    for s in stations:
        if abs(s["chainage_km"] - km) > radius_km or is_working_dc50_station(s):
            continue
        vtype = s.get("type", "")
        if not any(k in vtype for k in ("Dhaba", "Hotel", "Fuel", "Plaza")):
            continue
        norm = re.sub(r"[^a-z0-9]", "", (s.get("name") or "").lower())[:22]
        if not norm or norm in seen:
            continue
        seen.add(norm)
        d_spot = round(abs(s["chainage_km"] - km), 1)
        candidates.append({
            "name": s["name"],
            "category": "Existing Host Upgrade (No Working 50kW+ DC)",
            "chainage_km": s["chainage_km"],
            "dist_from_target_km": d_spot,
            "dist_to_nh19_km": s.get("dist_to_nh19_km", 0.0),
            "address": s.get("address") or f"NH 19 KM {s['chainage_km']} ({s.get('state','')})",
            "lat": s["lat"],
            "lng": s["lng"],
            "is_upgrade": True,
            "_sort_key": (d_spot + float(s.get("dist_to_nh19_km") or 0.0) * 2.0, 0),
        })

    # 2. Highway-side Hotels, Resorts, Dhabas & Fuel Pumps from curated NH 19 host directory
    for v in (host_venues or []):
        if abs(v["chainage_km"] - km) > radius_km:
            continue
        norm = re.sub(r"[^a-z0-9]", "", (v.get("name") or "").lower())[:22]
        if not norm or norm in seen:
            continue
        seen.add(norm)
        d_spot = round(abs(v["chainage_km"] - km), 1)
        d_hwy = float(v.get("dist_to_nh19_km") or 0.0)
        cat = v.get("category") or "Highway Premises"
        # Prefer hotels/dhabas slightly over generic petrol pumps at equal distance
        cat_bias = 0.0 if ("Hotel" in cat or "Dhaba" in cat) else 1.2
        candidates.append({
            "name": v["name"],
            "category": cat,
            "chainage_km": v["chainage_km"],
            "dist_from_target_km": d_spot,
            "dist_to_nh19_km": d_hwy,
            "address": v.get("address") or "",
            "lat": v["lat"],
            "lng": v["lng"],
            "is_upgrade": False,
            "_sort_key": (d_spot + d_hwy * 2.0 + cat_bias, 1),
        })

    candidates.sort(key=lambda x: x["_sort_key"])
    out = []
    for item in candidates[:limit]:
        clean = dict(item)
        clean.pop("_sort_key", None)
        out.append(clean)
    return out


def _nearest_area_label(km, toll_plazas, host_venues, stations):
    if toll_plazas:
        nt = min(toll_plazas, key=lambda t: abs(t["chainage_km"] - km))
        if abs(nt["chainage_km"] - km) <= 35.0:
            name = re.sub(r"\s*Toll.*$", "", nt.get("name", ""), flags=re.I).strip()
            if name:
                return f"{name} Highway Belt"
    for v in (host_venues or []):
        if abs(v["chainage_km"] - km) <= 8.0 and v.get("address"):
            parts = [p.strip() for p in v["address"].split(",") if p.strip() and not p.strip().isdigit()]
            if parts:
                return f"{parts[0]} NH 19 Stretch"
    if stations:
        ns = min(stations, key=lambda s: abs(s["chainage_km"] - km))
        return f"Near {ns['name'][:26]} Corridor"
    return f"NH 19 KM {round(km)}"


def build_dynamic_recommended_sites(
    stations,
    toll_plazas,
    waypoints,
    bins,
    host_venues=None,
    min_working_dc_dist_km=MIN_WORKING_DC_DISTANCE_KM,
    max_sites=4,
    min_spacing_km=45.0,
):
    """
    Dynamically generates top ranked charging deployment targets strictly from
    candidates >= min_working_dc_dist_km (30 km) away from ANY live working >=50kW DC hub.
    Returns [] if no highway stretch passes the gate.
    """
    if not waypoints:
        return []

    total_km = min(1458.0, waypoints[-1]["km"])
    working_50_stns = sorted((s for s in stations if is_working_dc50_station(s)), key=lambda s: s["chainage_km"])
    working_50_kms = [s["chainage_km"] for s in working_50_stns]

    # Combine regular corridor bins with exact midpoints of every working >=50kW DC void >= 60 km
    pool = list(bins or [])
    for i in range(len(working_50_stns) - 1):
        a, b = working_50_stns[i], working_50_stns[i + 1]
        span = b["chainage_km"] - a["chainage_km"]
        if span >= (min_working_dc_dist_km * 2.0):
            mid_km = round((a["chainage_km"] + b["chainage_km"]) / 2.0, 1)
            if 18.0 <= mid_km <= total_km:
                wp = min(waypoints, key=lambda w: abs(w["km"] - mid_km))
                pool.append(evaluate_point_score(mid_km, wp, stations, toll_plazas, working_50_kms, total_km, host_venues))

    qualified = [b for b in pool if float(b.get("nearest_working_50kw_km") or 0.0) >= min_working_dc_dist_km]
    qualified.sort(key=lambda b: (-float(b.get("total_score") or 0.0), -float(b.get("nearest_working_50kw_km") or 0.0)))

    picked = []
    for cand in qualified:
        if any(abs(cand["km"] - p["km"]) < min_spacing_km for p in picked):
            continue
        picked.append(cand)
        if len(picked) >= max_sites:
            break

    if not picked:
        return []

    recs = []
    for idx, p in enumerate(picked, start=1):
        km = p["km"]
        left_stn = max((s for s in working_50_stns if s["chainage_km"] <= km), key=lambda s: s["chainage_km"], default=None)
        right_stn = min((s for s in working_50_stns if s["chainage_km"] >= km), key=lambda s: s["chainage_km"], default=None)
        if left_stn and right_stn:
            gap_span = round(right_stn["chainage_km"] - left_stn["chainage_km"], 1)
            gap_start_km = left_stn["chainage_km"]
            gap_end_km = right_stn["chainage_km"]
            adj_desc = (
                f"Zero working >=50kW DC hubs for {gap_span} km "
                f"(KM {left_stn['chainage_km']} {left_stn['name'][:26]} -> "
                f"KM {right_stn['chainage_km']} {right_stn['name'][:26]})."
            )
        else:
            gap_span = round(p["nearest_working_50kw_km"] * 2.0, 1)
            gap_start_km = max(18.0, round(km - p["nearest_working_50kw_km"], 1))
            gap_end_km = min(total_km, round(km + p["nearest_working_50kw_km"], 1))
            adj_desc = f"Nearest live >=50kW DC hub is {p['nearest_working_50kw_km']} km away along NH 19."

        state = infer_state(km)
        area = _nearest_area_label(km, toll_plazas, host_venues, stations)
        daily_cars = int(p["daily_cars"])
        low_ev = max(25, int(round(daily_cars * 0.00085)))
        high_ev = max(low_ev + 15, int(round(daily_cars * 0.00125)))
        low_rev = int(round((low_ev * 26.0 * 21.0 * 30.0) / 10000.0)) * 10000
        high_rev = int(round((high_ev * 28.0 * 22.0 * 30.0) / 10000.0)) * 10000

        hosts = find_host_premises(km, p["lat"], p["lng"], stations, host_venues=host_venues, radius_km=15.0, limit=5)
        severity = (
            f"CRITICAL ({gap_span} KM Working DC Void)"
            if gap_span >= 75.0
            else f"HIGH ({gap_span} KM Working DC Void • {p['nearest_working_50kw_km']} km isolation)"
        )

        recs.append({
            "rank": idx,
            "code": f"LIVE-GAP-{idx:02d}-KM{int(round(km))}",
            "title": f"SITE {idx}: {area} (KM {km}, {state})",
            "location_desc": f"{area} (KM {km} • {p['nearest_working_50kw_km']} km from nearest working >=50kW hub)",
            "chainage_km": km,
            "lat": p["lat"],
            "lng": p["lng"],
            "state": state,
            "score": p["total_score"],
            "subscores": p["subscores"],
            "nearest_working_50kw_km": p["nearest_working_50kw_km"],
            "nearby_total_guns": p["nearby_total_guns"],
            "nearby_faulted_guns": p["nearby_faulted_guns"],
            "nearby_fault_pct": p["nearby_fault_pct"],
            "gap_severity": severity,
            "gap_distance_km": gap_span,
            "gap_start_km": gap_start_km,
            "gap_end_km": gap_end_km,
            "adjacent_chargers": adj_desc,
            "daily_highway_cars": daily_cars,
            "projected_ev_footfall_daily": f"{low_ev} to {high_ev} EVs / day",
            "recommended_hardware": "1x 120kW Dual Gun DC + 1x 60kW Dual Gun DC",
            "estimated_monthly_revenue_inr": f"₹{low_rev:,} - ₹{high_rev:,}",
            "why_install_here": (
                f"Live score {p['total_score']}/100: {p['nearest_working_50kw_km']} km isolation from nearest working >=50kW bay "
                f"({p['nearby_faulted_guns']}/{p['nearby_total_guns']} nearby guns faulted/offline, {p['nearby_fault_pct']}% fault rate) "
                f"with {daily_cars:,} daily highway vehicles."
            ),
            "host_premises": hosts,
        })

    return recs
