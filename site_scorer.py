#!/usr/bin/env python3
"""
NH 19 Highway Corridor EV Site Opportunity Scoring & Station Economics Engine.
Computes:
  1. Per-station estimated kWh/day, Revenue/day (INR), Sessions/day, and Speed Tier
     (grounded in nearest NHAI Toll daily traffic, hardware kW, live uptime, & CPO tariff).
  2. Weighted 0-100 Site Opportunity Score every 10 KM along the 1,497 KM OSRM NH 19 alignment:
     Score = 25% Traffic + 25% Working DC Void + 20% Fault Deficit
           + 15% EV Range Depletion Ring + 10% Junction/City Confluence + 5% Dwell Anchor.
"""

import math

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
        flt_guns = int(st.get("faulted_sockets") or 0)
        static_guns = sum(1 for c in st.get("connectors", []) if c.get("status") == "STATIC")
        working_guns = avail_guns + chg_guns + static_guns

        speed_tier = classify_speed_tier(st)
        tariff = float(st.get("tariff_inr") or 21.0)

        if working_guns == 0:
            est_sessions = 0.0
            est_kwh = 0.0
        else:
            # Highway traffic factor normalized around 45,000 daily cars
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

            # Live active boost if guns are currently observed charging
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

def score_corridor_bins(stations, toll_plazas, waypoints, step_km=10):
    """
    Scores every `step_km` interval along the NH 19 OSRM route (0..total_km)
    on a weighted 0-100 Site Opportunity scale.
    """
    if not waypoints:
        return []

    total_km = min(1458.0, waypoints[-1]["km"])
    working_50_kms = sorted([
        s["chainage_km"] for s in stations
        if any((not c.get("is_ac")) and c.get("power_kw", 0) >= 50.0 and c.get("status") in ("AVAILABLE", "CHARGING")
               for c in s.get("connectors", []))
    ])

    bins = []
    wp_idx = 0
    km = 25.0
    while km <= total_km:
        while wp_idx < len(waypoints) - 1 and waypoints[wp_idx]["km"] < km:
            wp_idx += 1
        wp = waypoints[wp_idx]

        # 1. Traffic Volume Score (0-100, weight 25%)
        daily_cars = interpolate_daily_cars(km, toll_plazas)
        # Long-haul multiplier dampens urban border commute inflation slightly
        is_urban_border = (km < 35 or km > total_km - 45)
        eff_cars = daily_cars * (0.65 if is_urban_border else 1.0)
        traffic_score = min(100.0, round((eff_cars / 70000.0) * 100.0, 1))

        # 2. Working >=50kW DC Void Score (0-100, weight 25%)
        if working_50_kms:
            nearest_dc_dist = min(abs(km - x) for x in working_50_kms)
        else:
            nearest_dc_dist = 100.0
        dc_void_score = min(100.0, round((nearest_dc_dist / 50.0) * 100.0, 1))

        # 3. Fault / Failure Deficit within +/-25 km (0-100, weight 20%)
        nearby = [s for s in stations if abs(s["chainage_km"] - km) <= 25.0]
        tot_g = sum(s.get("total_sockets", 0) for s in nearby)
        flt_g = sum(s.get("faulted_sockets", 0) for s in nearby)
        if tot_g == 0:
            fault_score = 100.0
        else:
            fault_score = round((flt_g / tot_g) * 100.0, 1)

        # 4. EV Range Depletion Ring Match (0-100, weight 15%)
        # Peak score when 170-230 km or 360-430 km past any major origin city
        best_ring = 15.0
        for okm, _ in MAJOR_ORIGINS_KM:
            d = abs(km - okm)
            for target_ring in (200.0, 395.0):
                diff = abs(d - target_ring)
                if diff <= 45.0:
                    val = 100.0 * (1.0 - (diff / 55.0))
                    if val > best_ring:
                        best_ring = val
        depletion_score = round(best_ring, 1)

        # 5. City Connection / Highway Confluence (0-100, weight 10%)
        nearest_jdn_dist = min(abs(km - jkm) for jkm, _ in MAJOR_JUNCTIONS_KM)
        junction_score = round(max(10.0, 100.0 * math.exp(-nearest_jdn_dist / 35.0)), 1)

        # 6. Dhaba / Food / Hotel Dwell Anchor within +/-15 km (0-100, weight 5%)
        anchors = [
            s for s in stations
            if abs(s["chainage_km"] - km) <= 15.0 and ("Dhaba" in s.get("type", "") or "Hotel" in s.get("type", ""))
        ]
        anchor_score = min(100.0, round(len(anchors) * 33.3, 1))

        total_score = round(
            0.25 * traffic_score
            + 0.25 * dc_void_score
            + 0.20 * fault_score
            + 0.15 * depletion_score
            + 0.10 * junction_score
            + 0.05 * anchor_score,
            1
        )

        bins.append({
            "km": round(km, 1),
            "lat": wp["lat"],
            "lng": wp["lng"],
            "total_score": total_score,
            "daily_cars": daily_cars,
            "nearest_working_50kw_km": round(nearest_dc_dist, 1),
            "nearby_fault_pct": round(fault_score, 1),
            "subscores": {
                "traffic": traffic_score,
                "dc_void": dc_void_score,
                "fault_deficit": fault_score,
                "depletion_ring": depletion_score,
                "junction": junction_score,
                "dwell_anchor": anchor_score
            }
        })
        km += step_km

    return bins
