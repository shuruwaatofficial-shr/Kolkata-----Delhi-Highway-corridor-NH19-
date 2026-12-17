#!/usr/bin/env python3
"""24/7 Cloud Alerting & Health State Engine for NH 19 EV Corridor Tracker.

Monitors:
  1. Vercel Tata Power proxy relay health (TATAPOWER_PROXY_URL)
  2. Jio-bp (GoBP) 5-day refresh expiry (<24h early warning) & live auth failure
  3. Render corridor poller loop liveness

Email delivery supports HTTPS REST providers first (Resend / Brevo) because Render
Free blocks outbound SMTP ports 25/465/587, with SMTP fallback for paid/local runs.
"""

import datetime
import html
import json
import logging
import os
import smtplib
import sqlite3
import ssl
import threading
import time
import urllib.error
import urllib.request
from email.message import EmailMessage

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.environ.get("NH19_DB_PATH", os.path.join(BASE_DIR, "data", "nh19_tracker.db"))
CORRIDOR_URL = os.environ.get("PUBLIC_CORRIDOR_URL", "https://kolkata-delhi-nh19-ev-corridor.onrender.com")
DEFAULT_RECIPIENT = "vishalchourasia2003@gmail.com"
IST = datetime.timezone(datetime.timedelta(hours=5, minutes=30))

_LOCK = threading.Lock()
_SSL_CTX = ssl.create_default_context()
_BOOT_TS = time.time()

_STATE = {
    "tatapower": {
        "proxy_configured": bool(os.environ.get("TATAPOWER_PROXY_URL", "").strip()),
        "ok": True,
        "consecutive_failures": 0,
        "stations_count": 0,
        "last_ok_ts": None,
        "last_check_ts": None,
        "last_error": None,
    },
    "jiobp": {
        "token_present": False,
        "ok": True,
        "consecutive_failures": 0,
        "issued_at_ts": None,
        "refresh_expires_at_ts": None,
        "hours_remaining": None,
        "last_ok_ts": None,
        "last_check_ts": None,
        "last_error": None,
    },
    "poller": {
        "last_cycle_ts": None,
        "ok": True,
        "last_error": None,
    },
    "alerts": {
        "active": {},
        "last_sent_at": None,
        "last_sent_key": None,
        "last_delivery_ok": None,
        "last_delivery_provider": None,
        "last_delivery_error": None,
    },
}


def _ist_str(ts=None):
    if not ts:
        return "N/A"
    return datetime.datetime.fromtimestamp(float(ts), IST).strftime("%d %b %Y, %I:%M %p IST")


def _recipients():
    raw = os.environ.get("ALERT_EMAIL_TO", DEFAULT_RECIPIENT).strip() or DEFAULT_RECIPIENT
    return [x.strip() for x in raw.split(",") if x.strip()]


def _configured_provider():
    if os.environ.get("RESEND_API_KEY", "").strip():
        return "resend"
    if os.environ.get("BREVO_API_KEY", "").strip():
        return "brevo"
    if os.environ.get("SMTP_USER", "").strip() and os.environ.get("SMTP_PASS", "").strip():
        return "smtp"
    if os.environ.get("ALERT_WEBHOOK_URL", "").strip():
        return "webhook"
    return None


def _build_heavy_html(severity, badge, title, subtitle, metrics_rows, impact_text, actions):
    palette = {
        "CRITICAL": ("#dc2626", "#7f1d1d", "#fef2f2", "#991b1b"),
        "WARNING": ("#d97706", "#78350f", "#fffbeb", "#92400e"),
        "RECOVERED": ("#059669", "#064e3b", "#ecfdf5", "#065f46"),
        "TEST": ("#2563eb", "#1e3a8a", "#eff6ff", "#1e40af"),
    }.get(severity, ("#dc2626", "#7f1d1d", "#fef2f2", "#991b1b"))
    accent, dark_bg, soft_bg, soft_fg = palette

    rows_html = "".join(
        f"""<tr>
            <td style="padding:10px 14px;border-bottom:1px solid #e5e7eb;color:#4b5563;font-weight:600;width:38%;">{html.escape(str(k))}</td>
            <td style="padding:10px 14px;border-bottom:1px solid #e5e7eb;color:#111827;font-weight:700;">{html.escape(str(v))}</td>
        </tr>"""
        for k, v in metrics_rows
    )
    actions_html = "".join(
        f'<li style="margin:6px 0;color:#1f2937;">{html.escape(str(a))}</li>'
        for a in actions
    )

    return f"""<!DOCTYPE html>
<html>
<body style="margin:0;padding:24px;background:#0f172a;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;">
  <div style="max-width:640px;margin:0 auto;background:#ffffff;border-radius:12px;overflow:hidden;border:3px solid {accent};">
    <div style="background:{dark_bg};padding:22px 24px;color:#ffffff;">
      <div style="display:inline-block;background:{accent};color:#ffffff;font-size:12px;font-weight:800;letter-spacing:0.8px;padding:5px 10px;border-radius:999px;text-transform:uppercase;">{html.escape(badge)}</div>
      <h1 style="margin:12px 0 4px 0;font-size:22px;line-height:1.25;color:#ffffff;">{html.escape(title)}</h1>
      <p style="margin:0;font-size:14px;color:#e5e7eb;">{html.escape(subtitle)}</p>
    </div>
    <div style="padding:22px 24px;">
      <div style="background:{soft_bg};border-left:5px solid {accent};padding:14px 16px;border-radius:6px;margin-bottom:18px;">
        <div style="font-size:12px;font-weight:800;color:{soft_fg};text-transform:uppercase;letter-spacing:0.6px;margin-bottom:4px;">Business &amp; Data Impact</div>
        <div style="font-size:14px;line-height:1.5;color:#111827;font-weight:600;">{html.escape(impact_text)}</div>
      </div>
      <table style="width:100%;border-collapse:collapse;border:1px solid #e5e7eb;border-radius:8px;margin-bottom:18px;font-size:13px;">
        {rows_html}
      </table>
      <div style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:14px 16px;margin-bottom:18px;">
        <div style="font-size:13px;font-weight:800;color:#0f172a;margin-bottom:6px;">Immediate Action Required</div>
        <ol style="margin:0;padding-left:20px;font-size:13px;line-height:1.55;">{actions_html}</ol>
      </div>
      <div style="text-align:center;padding-top:4px;">
        <a href="{html.escape(CORRIDOR_URL)}" style="display:inline-block;background:{accent};color:#ffffff;text-decoration:none;font-weight:700;font-size:14px;padding:12px 22px;border-radius:8px;">Open Live NH 19 Corridor Dashboard</a>
        <p style="margin:12px 0 0 0;font-size:11px;color:#6b7280;">Kolkata-Delhi NH 19 EV Intelligence Monitor • Sent {_ist_str(time.time())}</p>
      </div>
    </div>
  </div>
</body>
</html>"""


def _send_via_resend(to_list, subject, html_body, text_body):
    key = os.environ.get("RESEND_API_KEY", "").strip()
    sender = os.environ.get("ALERT_EMAIL_FROM", "").strip() or "NH19 EV Alerts <onboarding@resend.dev>"
    payload = {"from": sender, "to": to_list, "subject": subject, "html": html_body, "text": text_body}
    req = urllib.request.Request(
        "https://api.resend.com/emails",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {key}",
            "Content-Type": "application/json",
            "User-Agent": "NH19AlertEngine/1.0",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=15, context=_SSL_CTX) as r:
        return r.status in (200, 201, 202), r.read().decode("utf-8", errors="ignore")


def _send_via_brevo(to_list, subject, html_body, text_body):
    key = os.environ.get("BREVO_API_KEY", "").strip()
    sender_email = os.environ.get("BREVO_SENDER_EMAIL", "").strip() or to_list[0]
    payload = {
        "sender": {"name": "NH19 EV Alerts", "email": sender_email},
        "to": [{"email": addr} for addr in to_list],
        "subject": subject,
        "htmlContent": html_body,
        "textContent": text_body,
    }
    req = urllib.request.Request(
        "https://api.brevo.com/v3/smtp/email",
        data=json.dumps(payload).encode("utf-8"),
        headers={"api-key": key, "Content-Type": "application/json", "Accept": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=15, context=_SSL_CTX) as r:
        return r.status in (200, 201, 202), r.read().decode("utf-8", errors="ignore")


def _send_via_smtp(to_list, subject, html_body, text_body):
    host = os.environ.get("SMTP_HOST", "smtp.gmail.com").strip()
    port = int(os.environ.get("SMTP_PORT", "465"))
    user = os.environ.get("SMTP_USER", "").strip()
    pw = os.environ.get("SMTP_PASS", "").strip()
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = os.environ.get("ALERT_EMAIL_FROM", "").strip() or user
    msg["To"] = ", ".join(to_list)
    msg.set_content(text_body)
    msg.add_alternative(html_body, subtype="html")
    if port == 465:
        with smtplib.SMTP_SSL(host, port, timeout=15, context=_SSL_CTX) as srv:
            srv.login(user, pw)
            srv.send_message(msg)
    else:
        with smtplib.SMTP(host, port, timeout=15) as srv:
            srv.starttls(context=_SSL_CTX)
            srv.login(user, pw)
            srv.send_message(msg)
    return True, "smtp_sent"


def _send_via_webhook(subject, text_body, meta):
    url = os.environ.get("ALERT_WEBHOOK_URL", "").strip()
    payload = {"subject": subject, "text": text_body, "meta": meta, "corridor_url": CORRIDOR_URL}
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=15, context=_SSL_CTX) as r:
        return 200 <= r.status < 300, f"HTTP {r.status}"


def send_alert_email(subject, severity, badge, title, subtitle, metrics_rows, impact_text, actions):
    to_list = _recipients()
    provider = _configured_provider()
    text_lines = [f"[{severity}] {title}", subtitle, "", f"Impact: {impact_text}", ""]
    text_lines.extend(f"- {k}: {v}" for k, v in metrics_rows)
    text_lines.extend(["", "Actions:"])
    text_lines.extend(f"{i}. {a}" for i, a in enumerate(actions, 1))
    text_lines.extend(["", f"Dashboard: {CORRIDOR_URL}"])
    text_body = "\n".join(text_lines)
    html_body = _build_heavy_html(severity, badge, title, subtitle, metrics_rows, impact_text, actions)

    if not provider:
        err = "No email provider configured (set RESEND_API_KEY or BREVO_API_KEY in Render Environment)"
        logging.warning(f"[Alert] Suppressed '{subject}': {err}")
        return False, None, err

    try:
        if provider == "resend":
            ok, detail = _send_via_resend(to_list, subject, html_body, text_body)
        elif provider == "brevo":
            ok, detail = _send_via_brevo(to_list, subject, html_body, text_body)
        elif provider == "smtp":
            ok, detail = _send_via_smtp(to_list, subject, html_body, text_body)
        else:
            ok, detail = _send_via_webhook(subject, text_body, {"severity": severity, "rows": metrics_rows})
        logging.info(f"[Alert] Delivered via {provider} to {to_list}: {subject}")
        return ok, provider, None if ok else str(detail)
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", errors="ignore")[:300]
        err = f"HTTP {e.code}: {body}"
        logging.error(f"[Alert] {provider} delivery failed: {err}")
        return False, provider, err
    except Exception as e:
        logging.error(f"[Alert] {provider} delivery failed: {e}")
        return False, provider, str(e)


def _persist_cooldown_map(cooldowns):
    try:
        conn = sqlite3.connect(DB_PATH, timeout=5.0)
        conn.execute("INSERT OR REPLACE INTO tracker_meta (key, val) VALUES ('alert_cooldowns_json', ?)", (json.dumps(cooldowns),))
        conn.commit()
        conn.close()
    except Exception:
        pass


def _load_cooldown_map():
    try:
        conn = sqlite3.connect(DB_PATH, timeout=5.0)
        row = conn.execute("SELECT val FROM tracker_meta WHERE key = 'alert_cooldowns_json'").fetchone()
        conn.close()
        if row and row[0]:
            return json.loads(row[0])
    except Exception:
        pass
    return {}


def _maybe_fire(alert_key, cooldown_sec, subject, severity, badge, title, subtitle, metrics_rows, impact_text, actions):
    now = time.time()
    cooldowns = _load_cooldown_map()
    last_sent = float(cooldowns.get(alert_key) or 0)
    with _LOCK:
        _STATE["alerts"]["active"][alert_key] = {"severity": severity, "title": title, "since": _ist_str(last_sent or now)}
    if now - last_sent < cooldown_sec:
        return False

    ok, provider, err = send_alert_email(subject, severity, badge, title, subtitle, metrics_rows, impact_text, actions)
    cooldowns[alert_key] = now if ok else last_sent
    if ok:
        _persist_cooldown_map(cooldowns)
    with _LOCK:
        _STATE["alerts"]["last_sent_at"] = _ist_str(now)
        _STATE["alerts"]["last_sent_key"] = alert_key
        _STATE["alerts"]["last_delivery_ok"] = ok
        _STATE["alerts"]["last_delivery_provider"] = provider
        _STATE["alerts"]["last_delivery_error"] = err
    return ok


def _maybe_clear(alert_key, recovery_subject, subtitle, metrics_rows):
    with _LOCK:
        was_active = alert_key in _STATE["alerts"]["active"]
        if was_active:
            _STATE["alerts"]["active"].pop(alert_key, None)
    if not was_active:
        return
    cooldowns = _load_cooldown_map()
    if alert_key in cooldowns:
        cooldowns.pop(alert_key, None)
        _persist_cooldown_map(cooldowns)
    send_alert_email(
        recovery_subject,
        "RECOVERED",
        "RECOVERED",
        recovery_subject,
        subtitle,
        metrics_rows,
        "Live tracking has resumed cleanly and corridor counts are updating again.",
        ["No immediate action needed. Confirm live sessions on the dashboard if desired."],
    )


def record_tatapower_result(proxy_configured, ok, stations_count=0, error_msg=None):
    now = time.time()
    fire_args = None
    clear_args = None
    with _LOCK:
        tp = _STATE["tatapower"]
        tp["proxy_configured"] = bool(proxy_configured)
        tp["last_check_ts"] = now
        if not proxy_configured:
            tp["ok"] = False
            tp["last_error"] = "TATAPOWER_PROXY_URL not set"
            return
        if ok and stations_count > 0:
            prev_fail = tp["consecutive_failures"]
            tp["ok"] = True
            tp["consecutive_failures"] = 0
            tp["stations_count"] = stations_count
            tp["last_ok_ts"] = now
            tp["last_error"] = None
            if prev_fail >= 3:
                clear_args = (
                    "tatapower_vercel",
                    "[RECOVERED] Vercel Tata Power Relay Restored — NH 19",
                    f"Vercel Mumbai (bom1) proxy resumed serving {stations_count} Tata Power stations.",
                    [("Live Tata Power Stations", f"{stations_count}"), ("Restored At", _ist_str(now))],
                )
        else:
            tp["consecutive_failures"] += 1
            tp["last_error"] = error_msg or "Proxy returned empty/invalid response"
            tp["ok"] = tp["consecutive_failures"] < 3
            if tp["consecutive_failures"] >= 3:
                fire_args = (
                    "tatapower_vercel",
                    7200,
                    "CRITICAL: Vercel Tata Power Proxy Server Failed (30 NH19 Stations Offline)",
                    "CRITICAL",
                    "CRITICAL • VERCEL RELAY DOWN",
                    "Tata Power EZ Charge Proxy Failed on Vercel",
                    f"Failed {tp['consecutive_failures']} consecutive cycles on Vercel Mumbai (bom1).",
                    [
                        ("Impacted CPO", "Tata Power EZ Charge (30 NH 19 stations)"),
                        ("Consecutive Failures", str(tp["consecutive_failures"])),
                        ("Last Error", str(tp["last_error"])),
                        ("Last Healthy Poll", _ist_str(tp["last_ok_ts"])),
                        ("Proxy Env Var", "TATAPOWER_PROXY_URL on Render"),
                    ],
                    "Tata Power live sessions & availability are frozen on baseline/last-known state until the Vercel proxy responds again.",
                    [
                        "Open Vercel Dashboard -> check the latest Deployment & Runtime Logs for errors.",
                        "Verify TATAPOWER_PROXY_URL responds with HTTP 200 JSON from your browser.",
                        "Once Vercel recovers, Render resumes Tata Power live tracking within 90 seconds automatically.",
                    ],
                )
    if clear_args:
        _maybe_clear(*clear_args)
    if fire_args:
        _maybe_fire(*fire_args)


def record_jiobp_status(token_present, auth_ok, issued_at_ts=None, refresh_expires_at_ts=None, error_msg=None):
    now = time.time()
    hrs_left = round((refresh_expires_at_ts - now) / 3600.0, 2) if refresh_expires_at_ts else None
    to_clear = []
    to_fire = []

    with _LOCK:
        jb = _STATE["jiobp"]
        jb["token_present"] = bool(token_present)
        jb["last_check_ts"] = now
        if issued_at_ts:
            jb["issued_at_ts"] = issued_at_ts
        if refresh_expires_at_ts:
            jb["refresh_expires_at_ts"] = refresh_expires_at_ts
        jb["hours_remaining"] = hrs_left

        if token_present and auth_ok:
            prev_fail = jb["consecutive_failures"]
            jb["ok"] = True
            jb["consecutive_failures"] = 0
            jb["last_ok_ts"] = now
            jb["last_error"] = None
            if prev_fail >= 2:
                to_clear.append((
                    "jiobp_expired",
                    "[RECOVERED] Jio-bp (GoBP) Token Renewed & Polling Live",
                    "Jio-bp pulse API returned HTTP 200 cleanly for NH 19 hubs.",
                    [("New Token Expires", _ist_str(refresh_expires_at_ts)), ("Restored At", _ist_str(now))],
                ))
        else:
            jb["consecutive_failures"] += 1
            jb["last_error"] = error_msg or ("Missing JIOBP_TOKEN_JSON" if not token_present else "Auth failed (401)")
            jb["ok"] = bool(token_present) and jb["consecutive_failures"] < 3

        expired_now = (not token_present) or (hrs_left is not None and hrs_left <= 0) or (jb["consecutive_failures"] >= 3)
        expiring_soon = (not expired_now) and (hrs_left is not None and 0 < hrs_left <= 24.0)

        if not expired_now and not expiring_soon:
            to_clear.append((
                "jiobp_expiring_24h",
                "[CLEARED] Jio-bp (GoBP) Token Expiry Window Reset",
                "Token now has more than 24 hours remaining.",
                [("New Expiry", _ist_str(refresh_expires_at_ts)), ("Hours Remaining", f"{hrs_left}h")],
            ))

        if expiring_soon:
            to_fire.append((
                "jiobp_expiring_24h",
                21600,
                f"URGENT: Renew Jio-bp (GoBP) Token — Expires in {hrs_left:.1f} Hours",
                "WARNING",
                "ACTION REQUIRED • <24H TO EXPIRY",
                f"Jio-bp (GoBP) Token Expires in {hrs_left:.1f} Hours",
                "Pre-expiry 24-hour heads-up so zero live sessions are missed on NH 19.",
                [
                    ("Impacted Network", "Jio-bp pulse / GoBP (47 NH 19 stations)"),
                    ("Hours Remaining", f"{hrs_left:.1f} hours"),
                    ("Estimated 5-Day Logout", _ist_str(refresh_expires_at_ts)),
                    ("Original OTP Login", _ist_str(issued_at_ts)),
                ],
                "After the 5-day refresh token expires, all 47 Jio-bp stations stop logging new sessions immediately and create a corridor revenue mismatch.",
                [
                    "Send Jio-bp OTP for mobile 8777726142 (or open your assistant / login script) and enter the OTP.",
                    "Paste the refreshed JIOBP_TOKEN_JSON into Render -> Environment Variables.",
                    "Wait for the quick redeploy (or run after backing up latest sessions) so tracking continues seamlessly.",
                ],
            ))

        if expired_now:
            to_fire.append((
                "jiobp_expired",
                3600,
                "CRITICAL: Jio-bp (GoBP) Token EXPIRED — 47 Stations Stopped Tracking",
                "CRITICAL",
                "CRITICAL • TOKEN EXPIRED",
                "Jio-bp (GoBP) Authentication Failed / Expired",
                "Live Jio-bp session recording has halted — renew OTP within 1 hour to minimize data loss.",
                [
                    ("Impacted Network", "Jio-bp pulse / GoBP (47 NH 19 stations)"),
                    ("Consecutive Failures", str(jb["consecutive_failures"])),
                    ("Failure Reason", str(jb["last_error"])),
                    ("Last Healthy Poll", _ist_str(jb["last_ok_ts"])),
                    ("Token Refresh Deadline", _ist_str(refresh_expires_at_ts)),
                ],
                "All 47 Jio-bp stations on Kolkata-Delhi NH 19 cannot read connector status or close live charging sessions while unauthenticated.",
                [
                    "Trigger Jio-bp OTP for 8777726142 right away and submit the 6-digit OTP.",
                    "Save the new JIOBP_TOKEN_JSON value in Render -> Environment Variables and click 'Save and deploy'.",
                    "Hard-refresh the NH 19 dashboard once Render finishes restarting (~15s).",
                ],
            ))

    for args in to_clear:
        _maybe_clear(*args)
    for args in to_fire:
        _maybe_fire(*args)


def record_poller_heartbeat(ok=True, error_msg=None):
    now = time.time()
    with _LOCK:
        pl = _STATE["poller"]
        if ok:
            was_down = not pl["ok"]
            pl["last_cycle_ts"] = now
            pl["ok"] = True
            pl["last_error"] = None
        else:
            pl["ok"] = False
            pl["last_error"] = error_msg
            was_down = False
    if ok and was_down:
        _maybe_clear(
            "poller_stalled",
            "[RECOVERED] NH 19 Corridor Poller Loop Resumed",
            "25-second telemetry loop is healthy again.",
            [("Resumed At", _ist_str(now))],
        )


def check_poller_watchdog():
    now = time.time()
    with _LOCK:
        last_ts = _STATE["poller"]["last_cycle_ts"]
    if now - _BOOT_TS < 150:
        return
    if not last_ts or (now - last_ts > 240):
        age_sec = int(now - (last_ts or _BOOT_TS))
        with _LOCK:
            _STATE["poller"]["ok"] = False
            _STATE["poller"]["last_error"] = f"No completed poll cycle for {age_sec}s"
        _maybe_fire(
            "poller_stalled",
            3600,
            "CRITICAL: NH 19 Render Poller Stalled — No Live Telemetry Updates",
            "CRITICAL",
            "CRITICAL • POLLER STALLED",
            f"Corridor Telemetry Loop Stalled for {age_sec}s",
            "Render process is up, but charger polling has not completed a cycle in over 4 minutes.",
            [
                ("Last Completed Cycle", _ist_str(last_ts)),
                ("Stall Duration", f"{age_sec} seconds"),
                ("Service URL", CORRIDOR_URL),
            ],
            "All 273 stations stop detecting new charging sessions or completions while the background poller is stuck.",
            [
                "Open Render Dashboard -> Logs to inspect the latest exception.",
                "Click 'Manual Deploy -> Restart service' if the worker remains frozen.",
            ],
        )


def get_health_summary():
    now = time.time()
    with _LOCK:
        tp = dict(_STATE["tatapower"])
        jb = dict(_STATE["jiobp"])
        pl = dict(_STATE["poller"])
        al = dict(_STATE["alerts"])
    last_cycle = pl.get("last_cycle_ts")
    poller_age = round(now - last_cycle, 1) if last_cycle else None
    poller_ok = pl["ok"] and (last_cycle is not None or (now - _BOOT_TS) < 150) and (poller_age is None or poller_age <= 240)
    tp_ok = tp["ok"] or not tp["proxy_configured"]
    jb_not_expiring = (jb["hours_remaining"] is None) or (jb["hours_remaining"] > 24.0)
    jb_ok = jb["token_present"] and jb["ok"] and jb_not_expiring
    overall_ok = tp_ok and jb_ok and poller_ok

    return {
        "ok": overall_ok,
        "provider": _configured_provider(),
        "recipient": _recipients(),
        "tatapower": {
            "ok": tp_ok,
            "proxy_configured": tp["proxy_configured"],
            "stations_count": tp["stations_count"],
            "consecutive_failures": tp["consecutive_failures"],
            "last_ok_ist": _ist_str(tp["last_ok_ts"]),
            "last_error": tp["last_error"],
        },
        "jiobp": {
            "ok": jb_ok,
            "token_present": jb["token_present"],
            "auth_ok": jb["ok"],
            "hours_remaining": jb["hours_remaining"],
            "expires_ist": _ist_str(jb["refresh_expires_at_ts"]),
            "consecutive_failures": jb["consecutive_failures"],
            "last_error": jb["last_error"],
        },
        "poller": {
            "ok": poller_ok,
            "last_cycle_ist": _ist_str(last_cycle),
            "seconds_since_cycle": poller_age,
            "last_error": pl["last_error"],
        },
        "alerts": al,
    }


def send_test_alert():
    summary = get_health_summary()
    jb = summary["jiobp"]
    tp = summary["tatapower"]
    hrs = f"{jb['hours_remaining']}h ({jb['expires_ist']})" if jb["hours_remaining"] is not None else "Unknown"
    ok, provider, err = send_alert_email(
        "TEST ALERT: NH 19 Corridor Monitoring Active",
        "TEST",
        "TEST • MONITORING LIVE",
        "NH 19 Alert Engine Verified & Active",
        "This confirms Render can deliver urgent email alerts to your inbox over HTTPS.",
        [
            ("Tata Power Vercel Proxy", f"OK ({tp['stations_count']} stations)" if tp["ok"] else f"FAIL ({tp['last_error']})"),
            ("Jio-bp (GoBP) Token Life", hrs),
            ("Poller Heartbeat", summary["poller"]["last_cycle_ist"]),
            ("Alert Delivery Channel", summary["provider"] or "NOT CONFIGURED"),
        ],
        "You will now receive automated heavy alerts if Vercel Tata Power fails, 24h before Jio-bp expires, on Jio-bp auth failure, or if polling stalls.",
        [
            "No action required — this is a live verification test.",
            "Keep cron-job.org / UptimeRobot pointed to /healthz to also catch full Render downtime.",
        ],
    )
    return {"sent": ok, "provider": provider, "to": summary["recipient"], "error": err}
