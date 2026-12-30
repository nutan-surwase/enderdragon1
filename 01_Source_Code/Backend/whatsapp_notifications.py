"""CivicResolve WhatsApp delivery through the official Twilio Messages REST API.

Credentials are read only from environment variables. This module never logs phone
numbers, message bodies, credentials, or provider response bodies.
"""
import base64
import logging
import os
import re
import sqlite3
import time
from datetime import datetime, timezone

import httpx

log = logging.getLogger("civicresolve.whatsapp")


def normalize_phone(value: str) -> str:
    raw = re.sub(r"[\s().-]", "", str(value or ""))
    if raw.startswith("00"):
        raw = "+" + raw[2:]
    if raw.startswith("+") and re.fullmatch(r"\+[1-9][0-9]{7,14}", raw):
        return raw
    # CivicResolve's existing registration form commonly collects Indian 10-digit numbers.
    digits = re.sub(r"\D", "", raw)
    if len(digits) == 10:
        return "+91" + digits
    if len(digits) == 12 and digits.startswith("91"):
        return "+" + digits
    raise ValueError("Enter a valid international phone number (E.164).")


def twilio_settings():
    return {
        "account_sid": os.getenv("TWILIO_ACCOUNT_SID", "").strip(),
        "key_sid": os.getenv("TWILIO_API_KEY_SID", "").strip(),
        "key_secret": os.getenv("TWILIO_API_KEY_SECRET", "").strip(),
        "from": os.getenv("TWILIO_WHATSAPP_FROM", "whatsapp:+17372508034").strip(),
        "enabled": os.getenv("TWILIO_WHATSAPP_ENABLED", "false").strip().lower() in ("1", "true", "yes", "on"),
    }


def configuration_state():
    cfg = twilio_settings()
    return bool(cfg["enabled"] and cfg["account_sid"] and cfg["key_sid"] and cfg["key_secret"] and cfg["from"].startswith("whatsapp:+"))


def send_whatsapp(to_phone: str, body: str, timeout: float = 12.0):
    cfg = twilio_settings()
    if not cfg["enabled"]:
        return False, "whatsapp_disabled"
    if not configuration_state():
        return False, "whatsapp_not_configured"
    try:
        to = "whatsapp:" + normalize_phone(to_phone)
        auth = base64.b64encode(f"{cfg['key_sid']}:{cfg['key_secret']}".encode()).decode()
        url = f"https://api.twilio.com/2010-04-01/Accounts/{cfg['account_sid']}/Messages.json"
        response = httpx.post(url, headers={"Authorization": f"Basic {auth}"}, data={"From": cfg["from"], "To": to, "Body": body[:1500]}, timeout=timeout)
        if response.status_code in (200, 201, 202):
            return True, "sent"
        # Store only a coarse error category, never provider payloads.
        return False, f"twilio_http_{response.status_code}"
    except (httpx.TimeoutException, httpx.TransportError):
        return False, "twilio_temporary_unavailable"
    except ValueError:
        return False, "invalid_phone"
    except Exception as exc:
        log.warning("WhatsApp delivery failed (%s)", type(exc).__name__)
        return False, "delivery_error"


def process_outbox(db_path: str, limit: int = 20):
    now = time.time()
    con = sqlite3.connect(db_path, timeout=15)
    con.row_factory = sqlite3.Row
    try:
        con.execute("BEGIN IMMEDIATE")
        rows = con.execute("SELECT * FROM whatsapp_notification_outbox WHERE status IN ('pending','retry') AND next_attempt_at<=? ORDER BY id LIMIT ?", (now, max(1, min(int(limit), 100)))).fetchall()
        for row in rows:
            con.execute("UPDATE whatsapp_notification_outbox SET status='processing' WHERE id=? AND status IN ('pending','retry')", (row['id'],))
        con.commit()
        result = {"sent": 0, "retrying": 0, "failed": 0}
        for row in rows:
            ok, detail = send_whatsapp(row['recipient'], row['body'])
            attempts = int(row['attempts']) + 1
            if ok:
                con.execute("UPDATE whatsapp_notification_outbox SET status='sent',attempts=?,last_error=NULL,sent_at=? WHERE id=? AND status='processing'", (attempts, datetime.now(timezone.utc).isoformat(), row['id']))
                result['sent'] += 1
            elif attempts >= int(row['max_attempts']):
                con.execute("UPDATE whatsapp_notification_outbox SET status='failed',attempts=?,last_error=? WHERE id=? AND status='processing'", (attempts, detail, row['id']))
                result['failed'] += 1
            else:
                delay = min(60 * (2 ** (attempts - 1)), 3600)
                con.execute("UPDATE whatsapp_notification_outbox SET status='retry',attempts=?,last_error=?,next_attempt_at=? WHERE id=? AND status='processing'", (attempts, detail, now + delay, row['id']))
                result['retrying'] += 1
            con.commit()
        return result
    finally:
        con.close()
