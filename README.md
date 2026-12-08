# Kolkata ⇄ Delhi (NH 19) Highway EV Corridor & Site Intelligence Terminal

Real-time highway EV charging station tracker, toll volume analyzer, weighted **0–100 Site Opportunity Scorer**, and interactive corridor stretch explorer for the **1,497 KM NH 19** route (`Kolkata → Dankuni → Varanasi → Prayagraj → Kanpur → Agra → New Delhi`).

## Features
- **Live CPO Polling (Every 25s):** Real-time gun statuses, tariffs, dwell times, and ChargeZone BMS SOC% across **539 verified stations** (Statiq + roaming partners, Tata Power EZ Charge, ChargeZone, Jio-bp static).
- **Weighted 0–100 Site Opportunity Scoring:** Evaluates every 10 KM highway segment across 6 weighted factors (`25%` Traffic Volume, `25%` Working >=50kW DC Void, `20%` Fault Deficit, `15%` EV Range Depletion Ring, `10%` Junction/City Confluence, `5%` Dhaba/Hotel Dwell Anchor).
- **Spatial Map-Draw & 2-Point Stretch Margin Tool:**
  - Drag a **Rectangle**, draw a custom **Polygon**, or pick **2 Highway Points with an adjustable Margin Buffer** to compute exact road distance, working vs. faulted supply, max DC void, estimated kWh/day & revenue (₹/day), and live interactive charts inside the selected area.
- **Google Maps Satellite / Road GIS & 24/7 Render Ready:** Built purely on Python standard library + Leaflet.

## Run Locally
```bash
python3 -u server.py
# Open http://localhost:8090
```

## Deploy 24/7 on Render
Push this directory to GitHub and connect it as a Web Service on Render (`render.yaml` & `Procfile` included). Render automatically binds `$PORT` and checks `/healthz`.
