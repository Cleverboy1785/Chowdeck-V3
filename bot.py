
_CHOW_MOBILE_HEADERS = {
    "Accept": "application/json",
    "Content-Type": "application/json",
    "User-Agent": "okhttp/4.12.0",
    "x-chowdeck-api-version": "1",
}

_REFRESH_SIGNED_OUT_COOLDOWN = 3600.0  # 1 hour
_refresh_signed_out_until = {}
_last_health_results = {}



import hashlib

def _failure_reason(body):
    if not isinstance(body, dict):
        return ""
    return str(body.get("reason") or body.get("error") or "")

def country_label(cc):
    return str(cc or "NG").upper()

def phone_label(cc, phone):
    p_str = str(phone or "").strip()
    cc_up = str(cc or "").upper()
    if cc_up == "NG":
        if p_str.startswith("0"):
            return f"+234 {p_str[1:]}"
        return f"+234 {p_str}"
    elif cc_up == "US":
        return f"+1 {p_str}"
    return f"+{cc_up} {p_str}"

def mask_phone(phone):
    p = str(phone or "")
    if len(p) > 4:
        return p[:3] + "****" + p[-3:]
    return "****"

def human_seconds(secs):
    try:
        s = max(0, int(secs))
        d, rem = divmod(s, 86400)
        h, rem = divmod(rem, 3600)
        m = rem // 60
        if d > 0:
            return f"{d}d {h}h"
        return f"{h}h {m}m" if h > 0 else f"{m}m"
    except Exception:
        return "soon"

def _wat_tz():
    from datetime import timezone, timedelta
    return timezone(timedelta(hours=1))

def format_wat_datetime(ts):
    try:
        from datetime import datetime
        return datetime.fromtimestamp(float(ts), _wat_tz()).strftime("%b %d, %Y %-I:%M %p WAT")
    except Exception:
        try:
            from datetime import datetime
            return datetime.fromtimestamp(float(ts), _wat_tz()).strftime("%b %d, %Y %I:%M %p WAT")
        except Exception:
            return "unknown"

def extract_name_from_data(data):
    if not isinstance(data, dict):
        return None
    user = data.get("user") if isinstance(data.get("user"), dict) else {}
    for src in (data, user):
        for key in ("full_name", "name", "display_name", "username", "first_name"):
            val = src.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
        first = src.get("first_name") or src.get("firstName")
        last = src.get("last_name") or src.get("lastName")
        if first or last:
            return " ".join(x for x in (str(first or "").strip(), str(last or "").strip()) if x)
    return None

def token_seconds_left(token):
    if not token or str(token).count(".") != 2:
        return None
    try:
        parts = str(token).split(".")
        payload_b64 = parts[1] + "==="
        import base64
        decoded = base64.urlsafe_b64decode(payload_b64.encode("utf-8"))
        data = json.loads(decoded.decode("utf-8", errors="ignore"))
        exp = data.get("exp")
        if exp:
            return float(exp) - time.time()
    except Exception:
        pass
    return None

def set_slot_active_state(chat_str, slot, active):
    chat_str, slot = str(chat_str), str(slot)
    states = load_json(_data_file("slot_states.json"))
    user_st = states.setdefault(chat_str, {})
    user_st[slot] = bool(active)
    save_json(_data_file("slot_states.json"), states)

def is_slot_active_state(chat_str, slot):
    chat_str, slot = str(chat_str), str(slot)
    states = load_json(_data_file("slot_states.json"))
    return bool(states.get(chat_str, {}).get(slot, False))

def set_slot_phone(chat_str, slot, phone):
    chat_str, slot = str(chat_str), str(slot)
    tokens_db = load_json(TOKENS_FILE)
    user_slots = tokens_db.setdefault(chat_str, {})
    slot_entry = user_slots.setdefault(slot, {})
    if isinstance(slot_entry, dict):
        slot_entry["phone"] = str(phone or "").strip()
    elif isinstance(slot_entry, str):
        user_slots[slot] = {"token": slot_entry, "phone": str(phone or "").strip(), "origin": "otp"}
    save_json(TOKENS_FILE, tokens_db)

def store_slot_token(chat_str, slot, token, origin="otp", phone=None, country_code=None, cookies=None):
    chat_str, slot = str(chat_str), str(slot)
    tokens_db = load_json(TOKENS_FILE)
    user_slots = tokens_db.setdefault(chat_str, {})
    existing = user_slots.get(slot, {})
    if isinstance(existing, str):
        existing = {"token": existing}
    elif not isinstance(existing, dict):
        existing = {}
    
    existing["token"] = str(token).strip()
    existing["origin"] = str(origin)
    if phone:
        existing["phone"] = str(phone).strip()
    if country_code:
        existing["country_code"] = str(country_code).upper()
    if cookies:
        existing["cookies"] = cookies
    
    user_slots[slot] = existing
    _refresh_signed_out_until.pop((chat_str, slot), None)
    save_json(TOKENS_FILE, tokens_db)

def render_subscription_gate(chat_id, msg_id=None, chat_str=None):
    pass


#!/usr/bin/env python3
"""
Chowdeck Multi-Account Promo Sniper - Telegram bot + HTTP bridge receiver.

Rewrite notes
-------------
* PROMPT MODE ONLY. The legacy "auto" mode and every stored / pre-configured
  security answer are gone. When a security-question-enabled code is detected
  the bot relays the question and captures the user's pasted answer instantly.
* Code-priority parsing: a pasted promo code is never swallowed as a security
  answer. Explicit /ans and /code overrides exist for edge cases.
* Fixed admin check: admins are only admins when ADMIN_CHAT_ID is set AND matches
  (the old logic granted admin to everyone when the var was missing).
* Authenticated inbound webhook: POST /tweet and GET /status require
  WEBHOOK_SECRET (fail closed unless ALLOW_INSECURE_WEBHOOK=true).
* Low latency: shared keep-alive HTTP clients, in-memory JSON cache with
  debounced write-behind to disk/PostgreSQL, per-slot result streaming.
"""

import asyncio
import base64
import contextvars
import datetime
import email.utils
import hmac
import json
import os
import random
import re
import threading
import time
import unicodedata
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg2
from psycopg2.extras import Json
import httpx
from playwright.async_api import async_playwright
from curl_cffi import requests as cffi_requests

import x_watcher

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHANNEL_ID = os.getenv("TELEGRAM_CHANNEL_ID", "").strip()
PROXY_URL = os.getenv("PROXY_URL", "").strip() or None
ADMIN_CHAT_ID = os.getenv("ADMIN_CHAT_ID", "").strip()
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "").strip()
ALLOW_INSECURE_WEBHOOK = os.getenv("ALLOW_INSECURE_WEBHOOK", "").strip().lower() in (
    "1", "true", "yes", "on",
)
PORT = int(os.getenv("PORT", "8080"))
OCR_API_KEY = os.getenv("OCR_API_KEY", "helloworld").strip() or "helloworld"

# Batch 6: X watcher + flagged DM/auto-claim features (all off by default)
def _env_flag(name):
    return os.getenv(name, "").strip().lower() in ("1", "true", "yes", "on")

X_WATCHER_ENABLED = _env_flag("ENABLE_X_WATCHER")
ENABLE_DM_DROP_ALERTS = _env_flag("ENABLE_DM_DROP_ALERTS")
ENABLE_AUTO_CLAIM = _env_flag("ENABLE_AUTO_CLAIM")
ENABLE_CHANNEL_PROOF_REPLY = _env_flag("ENABLE_CHANNEL_PROOF_REPLY")

ADMIN_MAX_SLOTS = max(1, int(os.getenv("ADMIN_MAX_SLOTS", "20")))
USER_MAX_SLOTS = max(1, int(os.getenv("USER_MAX_SLOTS", "10")))

CLAIM_MAX_ATTEMPTS = max(1, int(os.getenv("CLAIM_MAX_ATTEMPTS", "3")))
CLAIM_WINDOW_SECONDS = float(os.getenv("CLAIM_WINDOW_SECONDS", "4.0"))
HEDGE_REQUESTS = max(1, int(os.getenv("HEDGE_REQUESTS", "1")))
REQUEST_CONCURRENCY = max(10, int(os.getenv("REQUEST_CONCURRENCY", "150")))

# --- Outbound pacing -------------------------------------------------------
CLAIM_RATE = max(1.0, float(os.getenv("CLAIM_RATE", "14")))
CLAIM_RATE_BURST = max(1, int(os.getenv("CLAIM_RATE_BURST", "24")))
SLOT_STAGGER_SECONDS = float(os.getenv("SLOT_STAGGER_SECONDS", "0.02"))
TG_RATE = max(1.0, float(os.getenv("TG_RATE", "18")))
TG_RATE_BURST = max(1, int(os.getenv("TG_RATE_BURST", "6")))
CLAIM_GLOBAL_RATE = max(0.0, float(os.getenv("CLAIM_GLOBAL_RATE", "0")))
CLAIM_GLOBAL_RATE_BURST = max(1, int(os.getenv("CLAIM_GLOBAL_RATE_BURST", "24")))
LOG_RAW_CLAIM = os.getenv("LOG_RAW_CLAIM", "").strip().lower() in (
    "1", "true", "yes", "on",
)
USER_CONCURRENCY = max(1, int(os.getenv("USER_CONCURRENCY", "12")))
CLAIM_TIMEOUT = float(os.getenv("CLAIM_TIMEOUT", "4.0"))

_BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.getenv("RAILWAY_VOLUME_MOUNT_PATH", "").strip() or _BASE_DIR

def _data_file(name):
    return os.path.join(DATA_DIR, name)

TOKENS_FILE = _data_file("tokens_multi.json")
CARTS_FILE = _data_file("carts_multi.json")
STATE_FILE = _data_file("bot_state.json")
LOCKOUT_FILE = _data_file("lockouts_multi.json")
ACTIVE_SLOT_FILE = _data_file("active_slots.json")
PENDING_PROMPT_FILE = _data_file("pending_prompts.json")
ACCOUNT_TOGGLES_FILE = _data_file("account_toggles.json")
BURNER_FILE = _data_file("admin_burner.json")
BURNER_CART_FILE = _data_file("admin_burner_cart.json")
PORTFOLIO_FILE = _data_file("portfolio.json")
LINKED_ACCOUNTS_FILE = _data_file("linked_accounts.json")
WHITELIST_FILE = _data_file("whitelist.json")
INVITE_CODES_FILE = _data_file("invite_codes.json")
SEEN_TWEETS_FILE = _data_file("seen_tweets.json")
DISPATCHED_CODES_FILE = _data_file("dispatched_codes.json")

PAYSTACK_SECRET_KEY = os.getenv("PAYSTACK_SECRET_KEY", "").strip()
PAYSTACK_MONTHLY_PRICE_NGN = int(os.getenv("PAYSTACK_MONTHLY_PRICE_NGN", "5000").strip() or "5000")
PAYSTACK_LIFETIME_PRICE_NGN = int(os.getenv("PAYSTACK_LIFETIME_PRICE_NGN", "25000").strip() or "25000")
PUBLIC_BASE_URL = os.getenv("PUBLIC_BASE_URL", "").strip().rstrip("/")
PAYSTACK_TXNS_FILE = _data_file("paystack_txns.json")

async def initialize_paystack_transaction(user_id, plan_type):
    if not PAYSTACK_SECRET_KEY:
        return None, "PAYSTACK_SECRET_KEY is not configured on this server."
    price = PAYSTACK_MONTHLY_PRICE_NGN if plan_type == "monthly" else PAYSTACK_LIFETIME_PRICE_NGN
    ref = f"CHOW_{user_id}_{int(time.time())}"
    payload = {
        "email": f"tg_{user_id}@chowdeckbot.app",
        "amount": price * 100,
        "reference": ref,
        "metadata": {"user_id": int(user_id), "plan_type": plan_type}
    }
    if PUBLIC_BASE_URL:
        payload["callback_url"] = f"{PUBLIC_BASE_URL}/paystack/callback"

    try:
        print(f"[paystack] init plan={plan_type} amount={price} ngn ref={ref}", flush=True)
        async with httpx.AsyncClient(timeout=20.0) as client:
            res = await client.post(
                "https://api.paystack.co/transaction/initialize",
                json=payload,
                headers={"Authorization": f"Bearer {PAYSTACK_SECRET_KEY}", "Content-Type": "application/json"}
            )
            data = res.json()
            print(f"[paystack] init plan={plan_type} -> status={res.status_code} data_status={data.get('status')}", flush=True)
            if res.status_code in (200, 201) and data.get("status"):
                auth_url = data.get("data", {}).get("authorization_url")
                txns = load_json(PAYSTACK_TXNS_FILE)
                if not isinstance(txns, dict):
                    txns = {}
                txns[ref] = {
                    "reference": ref,
                    "user_id": str(user_id),
                    "plan_type": plan_type,
                    "amount_ngn": price,
                    "status": "pending",
                    "created_at": time.time()
                }
                save_json(PAYSTACK_TXNS_FILE, txns)
                return auth_url, ref
            return None, data.get("message") or "Failed to initialize Paystack transaction."
    except Exception as e:
        return None, str(e)

async def verify_paystack_transaction(ref, user_id=None):
    if not PAYSTACK_SECRET_KEY:
        return False, "PAYSTACK_SECRET_KEY not configured."
    txns = load_json(PAYSTACK_TXNS_FILE)
    txn = txns.get(ref)
    if not txn:
        return False, "Transaction reference not found."
    if txn.get("status") == "success":
        return True, "Transaction already fulfilled."

    try:
        async with httpx.AsyncClient(timeout=20.0) as client:
            res = await client.get(
                f"https://api.paystack.co/transaction/verify/{ref}",
                headers={"Authorization": f"Bearer {PAYSTACK_SECRET_KEY}"}
            )
            data = res.json()
            if res.status_code == 200 and data.get("status"):
                d = data.get("data", {})
                if d.get("status") == "success":
                    uid = str(txn.get("user_id"))
                    ptype = txn.get("plan_type")
                    fulfill_paystack_txn(ref, uid, ptype)
                    return True, "Payment verified successfully!"
            return False, "Payment not confirmed yet. Complete checkout first, then tap Verify again."
    except Exception as e:
        return False, str(e)

def fulfill_paystack_txn(ref, uid, ptype):
    txns = load_json(PAYSTACK_TXNS_FILE)
    if ref in txns:
        txns[ref]["status"] = "success"
        txns[ref]["fulfilled_at"] = time.time()
        save_json(PAYSTACK_TXNS_FILE, txns)

    users = load_json(USERS_FILE)
    u = users.get(str(uid), {"plan_type": "none", "expires_at": None, "is_blocked": False})
    now = time.time()
    if ptype == "lifetime":
        u["plan_type"] = "lifetime"
        u["expires_at"] = None
    elif ptype == "monthly":
        curr_exp = u.get("expires_at")
        base = curr_exp if (curr_exp and curr_exp > now) else now
        u["expires_at"] = base + (30 * 86400)
        u["plan_type"] = "monthly"
    u["expiry_warned"] = False
    users[str(uid)] = u
    save_json(USERS_FILE, users)
    record_activity("PAYSTACK_SUCCESS", uid, f"Plan upgraded to {ptype} via Paystack ({ref})")

    st = load_json(STATE_FILE)
    if ADMIN_CHAT_ID and st.get("live_alerts", True):
        spawn_bg(send_telegram(ADMIN_CHAT_ID, f"💰 *Paystack Payment Success*\n\n• User: `{uid}`\n• Plan: `{ptype.upper()}`\n• Ref: `{ref}`"))

    spawn_bg(send_telegram(
        uid,
        f"🎉 *Payment Successful!*\n\nYour subscription has been upgraded to `{ptype.upper()}`.\nEnjoy full VIP access and sniper routines!",
        reply_markup={"inline_keyboard": [[{"text": "🚀 Open Main Menu", "callback_data": "btn_status"}]]}
    ))



LOGIN_FLOW_FILE = _data_file("login_flows.json")

def get_login_flow(chat_str):
    flows = load_json(LOGIN_FLOW_FILE)
    if not isinstance(flows, dict):
        return None
    flow = flows.get(str(chat_str))
    if not isinstance(flow, dict):
        return None
    # Expire after 10 minutes
    if time.time() - flow.get("ts", 0) > 600:
        clear_login_flow(chat_str)
        return None
    return flow

def set_login_flow(chat_str, flow):
    flows = load_json(LOGIN_FLOW_FILE)
    if not isinstance(flows, dict):
        flows = {}
    flows[str(chat_str)] = flow
    save_json(LOGIN_FLOW_FILE, flows)

def clear_login_flow(chat_str):
    flows = load_json(LOGIN_FLOW_FILE)
    if isinstance(flows, dict) and str(chat_str) in flows:
        del flows[str(chat_str)]
        save_json(LOGIN_FLOW_FILE, flows)

def _parse_login_arg(arg):
    arg_str = str(arg or "").strip()
    if not arg_str:
        return "NG", "", "empty"
    parts = arg_str.split()
    
    if len(parts) >= 2 and len(parts[0]) == 2 and parts[0].isalpha():
        cc = parts[0].upper()
        raw_num = "".join(parts[1:])
    else:
        raw_num = "".join(parts)
        digits_only = "".join(c for c in raw_num if c.isdigit())
        if raw_num.startswith("+1") or (digits_only.startswith("1") and len(digits_only) == 11):
            cc = "US"
        else:
            cc = "NG"

    digits = "".join(c for c in raw_num if c.isdigit())
    if cc == "NG":
        if digits.startswith("234") and len(digits) > 10:
            digits = digits[3:]
        if not digits.startswith("0"):
            num = "0" + digits
        else:
            num = digits
    elif cc == "US":
        if digits.startswith("1") and len(digits) == 11:
            digits = digits[1:]
        num = digits
    else:
        num = digits

    return cc, num, ""



USERS_FILE = _data_file("users.json")


ACTIVITY_LOGS_FILE = _data_file("activity_logs.json")
_admin_input_state = {}

def record_activity(action_type, chat_str, details=""):
    try:
        logs = load_json(ACTIVITY_LOGS_FILE)
        if not isinstance(logs, list):
            logs = []
        entry = {
            "timestamp": time.time(),
            "chat_str": str(chat_str),
            "action": str(action_type),
            "details": str(details)
        }
        logs.insert(0, entry)
        if len(logs) > 200:
            logs = logs[:200]
        save_json(ACTIVITY_LOGS_FILE, logs)

        st = load_json(STATE_FILE)
        if ADMIN_CHAT_ID and st.get("live_alerts", True):
            spawn_bg(send_telegram(
                ADMIN_CHAT_ID,
                f"🔔 *Live Activity Alert*\n\n• *Action*: `{action_type}`\n• *User*: `{chat_str}`\n• *Details*: {details}"
            ))
    except Exception as e:
        print(f"[activity] error recording log: {e}", flush=True)

def get_admin_metrics():
    users = load_json(USERS_FILE)
    total_users = len(users)
    active_subs = 0
    lifetime_vip = 0
    blocked_users = 0
    now = time.time()
    for u in users.values():
        if u.get("is_blocked"):
            blocked_users += 1
        pt = u.get("plan_type", "none")
        exp = u.get("expires_at")
        if pt == "lifetime":
            lifetime_vip += 1
        elif exp and exp > now:
            active_subs += 1

    tokens_db = load_json(TOKENS_FILE)
    total_slots = sum(len(slots) for slots in tokens_db.values())

    portfolio = load_json(PORTFOLIO_FILE)
    total_claims = sum(len(bucket.get("items", [])) for bucket in portfolio.values())

    db_status = "Connected 🟢" if DATABASE_URL and _pg_conn() else ("Not Configured ⚪" if not DATABASE_URL else "Error 🔴")
    proxy_status = "Configured 🟢" if PROXY_URL else "Not Set ⚪"

    return {
        "total_users": total_users,
        "active_subs": active_subs,
        "lifetime_vip": lifetime_vip,
        "blocked_users": blocked_users,
        "total_slots": total_slots,
        "total_claims": total_claims,
        "db_status": db_status,
        "proxy_status": proxy_status
    }

async def render_admin_dashboard(chat_id, message_id=None):
    m = get_admin_metrics()
    st = load_json(STATE_FILE)
    alerts_on = st.get("live_alerts", True)

    text = (
        "👑 *Admin Command Center*\n\n"
        f"• *Registered Users*: `{m['total_users']}`\n"
        f"• *Active Subs (Trial/Monthly)*: `{m['active_subs']}`\n"
        f"• *Lifetime VIPs*: `{m['lifetime_vip']}`\n"
        f"• *Suspended Users*: `{m['blocked_users']}`\n"
        f"• *Linked Chowdeck Slots*: `{m['total_slots']}`\n"
        f"• *Total Claims Recorded*: `{m['total_claims']}`\n\n"
        f"• *Database*: {m['db_status']}\n"
        f"• *Proxy (PROXY_URL)*: {m['proxy_status']}\n"
        f"• *Live Alerts*: {'🔔 ON' if alerts_on else '🔕 OFF'}"
    )
    kb = {
        "inline_keyboard": [
            [{"text": "📢 Broadcast", "callback_data": "adm:broadcast"}, {"text": "🎁 Manage User Pass", "callback_data": "adm:user_pass"}],
            [{"text": "🎟️ Promo Codes", "callback_data": "adm:codes"}, {"text": "🚫 Ban / Unban", "callback_data": "adm:ban_menu"}],
            [{"text": "🕵️ Inspect User & Logs", "callback_data": "adm:activity"}, {"text": f"🔔 Live Alerts: {'ON' if alerts_on else 'OFF'}", "callback_data": "adm:toggle_alerts"}],
            [{"text": "🔄 Refresh Dashboard", "callback_data": "adm:refresh"}]
        ]
    }
    if message_id:
        await edit_message_text(chat_id, message_id, text, reply_markup=kb)
    else:
        await send_telegram(chat_id, text, reply_markup=kb)


TELEGRAM_CHANNEL_URL = os.getenv("TELEGRAM_CHANNEL_URL", "").strip()
if not TELEGRAM_CHANNEL_URL:
    if TELEGRAM_CHANNEL_ID.startswith("@"):
        TELEGRAM_CHANNEL_URL = f"https://t.me/{TELEGRAM_CHANNEL_ID[1:]}"
    elif TELEGRAM_CHANNEL_ID and not TELEGRAM_CHANNEL_ID.startswith("-"):
        TELEGRAM_CHANNEL_URL = f"https://t.me/{TELEGRAM_CHANNEL_ID}"
    else:
        TELEGRAM_CHANNEL_URL = "https://t.me/"

ADMIN_USERNAME = os.getenv("ADMIN_USERNAME", "").strip() or "admin"
SUB_PLANS_TEXT = os.getenv("SUB_PLANS_TEXT", "").strip()
_awaiting_promo = {}
LOGIN_FLOW_FILE = _data_file("login_flows.json")

CHOW_API_BASE = os.getenv("CHOW_API_BASE", "https://api.chowdeck.com").strip().rstrip("/")
CHOW_AUTH_ROLE = os.getenv("CHOW_AUTH_ROLE", "customer").strip() or "customer"
CHOW_COUNTRY_CODE = os.getenv("CHOW_COUNTRY_CODE", "NG").strip().upper() or "NG"

_DIAL_TO_ISO = {
    "1": "US", "7": "RU", "20": "EG", "27": "ZA", "30": "GR", "31": "NL",
    "32": "BE", "33": "FR", "34": "ES", "39": "IT", "40": "RO", "41": "CH",
    "43": "AT", "44": "GB", "45": "DK", "46": "SE", "47": "NO", "48": "PL",
    "49": "DE", "51": "PE", "52": "MX", "54": "AR", "55": "BR", "56": "CL",
    "57": "CO", "60": "MY", "61": "AU", "62": "ID", "63": "PH", "64": "NZ",
    "65": "SG", "66": "TH", "81": "JP", "82": "KR", "84": "VN", "86": "CN",
    "90": "TR", "91": "IN", "92": "PK", "94": "LK", "98": "IR",
    "212": "MA", "213": "DZ", "216": "TN", "218": "LY", "220": "GM",
    "221": "SN", "225": "CI", "226": "BF", "227": "NE", "228": "TG",
    "229": "BJ", "230": "MU", "233": "GH", "234": "NG", "235": "TD",
    "237": "CM", "240": "GQ", "241": "GA", "242": "CG", "243": "CD",
    "244": "AO", "249": "SD", "250": "RW", "251": "ET", "254": "KE",
    "255": "TZ", "256": "UG", "257": "BI", "258": "MZ", "260": "ZM",
    "263": "ZW", "264": "NA", "265": "MW", "266": "LS", "267": "BW",
    "268": "SZ", "351": "PT", "353": "IE", "358": "FI", "359": "BG",
    "370": "LT", "371": "LV", "372": "EE", "380": "UA", "381": "RS",
    "385": "HR", "420": "CZ", "421": "SK", "880": "BD", "961": "LB",
    "962": "JO", "964": "IQ", "965": "KW", "966": "SA", "971": "AE",
    "972": "IL", "973": "BH", "974": "QA", "977": "NP",
}
_DIAL_PREFIXES = sorted(_DIAL_TO_ISO, key=len, reverse=True)
_TRUNK_ZERO_CC = {
    "NG", "GH", "KE", "GB", "IE", "ZA", "AU", "IN", "DE", "NL", "BE",
    "IT", "ES", "FR", "ID", "MY", "PK", "BD", "EG", "MA", "TR", "RU",
    "UA", "RO", "CH", "AT", "DK", "SE", "NO", "PL", "PT", "FI", "CZ",
    "SK", "HR", "RS", "BG", "LT", "LV", "EE", "VN", "TH", "GR", "IL",
}
_NANP_CC = ("US", "CA")
_DIAL_BY_ISO = {}
for _dial, _iso in _DIAL_TO_ISO.items():
    _DIAL_BY_ISO.setdefault(_iso, _dial)
_DIAL_BY_ISO["CA"] = "1"

HEALTH_PROBE_PATHS = [
    p.strip() for p in os.getenv(
        "HEALTH_PROBE_PATH", "/customer/profile"
    ).split(",") if p.strip() and p.strip() != "/profile"
] or ["/customer/profile"]
VOUCHER_PROBE_PATHS = [
    p.strip() for p in os.getenv(
        "VOUCHER_PROBE_PATH", "/customer/promo-code,/customer/discount"
    ).split(",") if p.strip()
]
VOUCHERS_LIVE_VERIFIED = os.getenv("VOUCHERS_LIVE_VERIFIED", "").strip().lower() in (
    "1", "true", "yes", "on"
)
HEALTH_PROBE_CONCURRENCY = max(1, min(8, int(os.getenv("HEALTH_PROBE_CONCURRENCY", "3"))))
HEALTH_PROBE_STAGGER = max(0.0, float(os.getenv("HEALTH_PROBE_STAGGER", "0.2")))
LOGIN_ENABLED = os.getenv("LOGIN_ENABLED", "true").strip().lower() in (
    "1", "true", "yes", "on",
)
OTP_FLOW_TTL = max(30.0, float(os.getenv("OTP_FLOW_TTL", "600")))
OTP_RESEND_COOLDOWN = max(5.0, float(os.getenv("OTP_RESEND_COOLDOWN", "30")))
CHOW_AUTO_REFRESH = os.getenv("CHOW_AUTO_REFRESH", "safe").strip().lower() or "safe"
TOKEN_REFRESH_SKEW = float(os.getenv("TOKEN_REFRESH_SKEW", "120"))
AUTH_TIMEOUT = float(os.getenv("AUTH_TIMEOUT", "6.0"))
LOG_RAW_AUTH = os.getenv("LOG_RAW_AUTH", "").strip().lower() in (
    "1", "true", "yes", "on",
)

AI_ASSIST_ENABLED = os.getenv("AI_ASSIST_ENABLED", "auto").strip().lower()
AI_PROVIDER = os.getenv("AI_PROVIDER", "").strip().lower()
AI_MODEL = os.getenv("AI_MODEL", "").strip()
AI_TIMEOUT = float(os.getenv("AI_TIMEOUT", "8.0"))
AI_MAX_ANSWERS = max(1, min(8, int(os.getenv("AI_MAX_ANSWERS", "4"))))
AI_RACE = os.getenv("AI_RACE", "true").strip().lower() not in ("0", "false", "no", "off")
AI_DEADLINE = float(os.getenv("AI_DEADLINE", "3.0"))
AI_LATE_DEADLINE = float(os.getenv("AI_LATE_DEADLINE", "12.0"))
AI_NOTIFY_FAILURE = os.getenv("AI_NOTIFY_FAILURE", "true").strip().lower() not in (
    "0", "false", "no", "off",
)
AI_SHOW_LATENCY = os.getenv("AI_SHOW_LATENCY", "true").strip().lower() not in (
    "0", "false", "no", "off",
)
PERPLEXITY_API_KEY = os.getenv("PERPLEXITY_API_KEY", "").strip()
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY", "").strip()
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
TAVILY_API_KEY = os.getenv("TAVILY_API_KEY", "").strip()
PERPLEXITY_MODEL = os.getenv("PERPLEXITY_MODEL", "").strip()
OPENAI_MODEL = os.getenv("OPENAI_MODEL", "").strip()
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "").strip()

_IGNORE_TOKENS = {
    "CHOWDECK", "TODAY", "ORDER", "DELIVERY", "FREE", "LUNCH", "ALL",
    "ABUJA", "LAGOS", "GHANA", "ISMAIL", "MAY", "JUNE", "JULY",
    "TRUE", "FALSE", "PROMO", "CODE", "VOUCHER", "ANSWER", "HELP",
    "START", "STOP", "YES", "NO",
    "PLANS", "SLIGHT", "DROPS", "WILD", "SECONDS", "TOMORROW", "TONIGHT",
    "MAYBE", "LATER", "SOON", "SAME", "TIME", "NEXT", "CHANGE", "FIRST",
    "LATEST", "NEW", "POST", "VOUCHERS", "CODES", "PROMOS",
    "HELLO", "HI", "HEY", "PLEASE", "THANKS", "THANK", "SORRY", "WELCOME",
    "OKAY", "NICE", "GREAT", "COOL", "MORNING", "EVENING", "NIGHT",
    "HAHA", "LOL", "CONGRATS", "CONGRATULATIONS",
}

# ---------------------------------------------------------------------------
# In-memory JSON store with debounced write-behind / Supabase fallback
# ---------------------------------------------------------------------------
_store_lock = threading.RLock()
_cache = {}
_dirty = set()
_dirty_event = threading.Event()
_writer_started = False

def _get_sanitized_dsn(url):
    if not url:
        return ""
    if url.startswith("postgres://"):
        url = "postgresql://" + url[11:]
    try:
        from urllib.parse import urlparse, parse_qsl, urlencode, urlunparse
        parsed = urlparse(url)
        qsl = parse_qsl(parsed.query, keep_blank_values=True)
        filtered = [(k, v) for k, v in qsl if k.lower() != "channel_binding"]
        new_query = urlencode(filtered)
        parsed = parsed._replace(query=new_query)
        return urlunparse(parsed)
    except Exception:
        return url

_db_initialized = False

def _pg_conn():
    global _db_initialized
    if not DATABASE_URL:
        return None
    dsn = _get_sanitized_dsn(DATABASE_URL)
    backoffs = [0.0, 0.3, 0.8, 1.5]
    for idx, delay in enumerate(backoffs):
        if delay > 0:
            time.sleep(delay)
        try:
            conn = psycopg2.connect(dsn)
            with conn.cursor() as cur:
                cur.execute("SELECT 1;")
                if not _db_initialized:
                    cur.execute(
                        "CREATE TABLE IF NOT EXISTS bot_storage (key TEXT PRIMARY KEY, data JSONB);"
                    )
                    conn.commit()
                    _db_initialized = True
                    safe_dsn_display = dsn.split("@")[-1] if "@" in dsn else "configured host"
                    print(f"[db] connected to PostgreSQL ({safe_dsn_display})", flush=True)
            return conn
        except Exception as e:
            if idx == len(backoffs) - 1:
                print(f"[db] connection error after retries: {e}", flush=True)
    return None

def _atomic_write(path, data):
    if DATABASE_URL:
        try:
            conn = _pg_conn()
            if conn:
                with conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            "INSERT INTO bot_storage (key, data) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET data = EXCLUDED.data;",
                            (path, Json(data))
                        )
                conn.close()
                return
        except Exception as e:
            print(f"[store] failed to persist {path} to Supabase: {e}", flush=True)

    tmp = f"{path}.tmp"
    try:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(tmp, "w") as f:
            json.dump(data, f, indent=2)
        os.replace(tmp, path)
    except Exception as e:  # noqa: BLE001
        print(f"[store] failed to persist {path}: {e}", flush=True)
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except Exception:
            pass

def _writer_loop():
    while True:
        _dirty_event.wait()
        time.sleep(0.25)
        with _store_lock:
            paths = list(_dirty)
            _dirty.clear()
            _dirty_event.clear()
            snapshot = {p: _cache.get(p) for p in paths}
        for path, data in snapshot.items():
            if data is not None:
                _atomic_write(path, data)

def start_store_writer():
    global _writer_started
    with _store_lock:
        if _writer_started:
            return
        _writer_started = True
    threading.Thread(target=_writer_loop, name="json-writer", daemon=True).start()

def load_json(file_path):
    with _store_lock:
        if file_path in _cache:
            return _cache[file_path]
    data = {}
    if DATABASE_URL:
        try:
            conn = _pg_conn()
            if conn:
                with conn:
                    with conn.cursor() as cur:
                        cur.execute("SELECT data FROM bot_storage WHERE key = %s;", (file_path,))
                        row = cur.fetchone()
                        if row and row[0]:
                            data = row[0]
                conn.close()
        except Exception as e:
            print(f"[store] error reading {file_path} from Supabase: {e}", flush=True)
            data = {}
    elif os.path.exists(file_path):
        try:
            with open(file_path, "r") as f:
                data = json.load(f)
        except Exception as e:  # noqa: BLE001
            print(f"[store] error reading {file_path}: {e}", flush=True)
            data = {}
    if not isinstance(data, dict):
        data = {}
    with _store_lock:
        _cache[file_path] = data
        return data

def save_json(file_path, data):
    with _store_lock:
        _cache[file_path] = data
        _dirty.add(file_path)
    _dirty_event.set()

def flush_store():
    with _store_lock:
        paths = list(_dirty)
        _dirty.clear()
        _dirty_event.clear()
        snapshot = {p: _cache.get(p) for p in paths}
    for path, data in snapshot.items():
        if data is not None:
            _atomic_write(path, data)

# ---------------------------------------------------------------------------
# Identity / access control & Batch 3 Hybrid Gates
# ---------------------------------------------------------------------------
def migrate_users_and_codes():
    wl = load_json(WHITELIST_FILE)
    users = load_json(USERS_FILE)
    now = time.time()
    for uid_str in wl:
        if uid_str not in users:
            users[uid_str] = {
                "user_id": int(uid_str) if uid_str.isdigit() else uid_str,
                "username": "",
                "first_name": "",
                "plan_type": "lifetime",
                "expires_at": None,
                "is_blocked": False,
                "joined_at": now,
                "last_active": now,
                "total_claims": 0,
                "expiry_warned": True
            }
    save_json(USERS_FILE, users)

    inv = load_json(INVITE_CODES_FILE)
    new_inv = {}
    for k, v in inv.items():
        if isinstance(v, dict):
            new_inv[k] = v
        else:
            new_inv[k] = {
                "code": k,
                "plan_type": "monthly",
                "duration_days": 30,
                "max_uses": 1,
                "used_count": 0,
                "used_by": [],
                "created_at": now
            }
    save_json(INVITE_CODES_FILE, new_inv)

def is_admin_chat(chat_str):
    chat_str = str(chat_str)
    return bool(ADMIN_CHAT_ID) and chat_str == ADMIN_CHAT_ID

def get_or_create_user(chat_id, username="", first_name=""):
    chat_str = str(chat_id)
    users = load_json(USERS_FILE)
    now = time.time()
    if chat_str not in users:
        is_adm = is_admin_chat(chat_str)
        wl = load_json(WHITELIST_FILE)
        is_wl = is_adm or bool(wl.get(chat_str, False))
        users[chat_str] = {
            "user_id": int(chat_id) if str(chat_id).isdigit() else chat_id,
            "username": username or "",
            "first_name": first_name or "",
            "plan_type": "lifetime" if is_wl else "none",
            "expires_at": None,
            "is_blocked": False,
            "joined_at": now,
            "last_active": now,
            "total_claims": 0,
            "expiry_warned": False
        }
    else:
        u = users[chat_str]
        if username:
            u["username"] = username
        if first_name:
            u["first_name"] = first_name
        u["last_active"] = now
    save_json(USERS_FILE, users)
    return users[chat_str]

def is_user_whitelisted(chat_str):
    chat_str = str(chat_str)
    if is_admin_chat(chat_str):
        return True
    users = load_json(USERS_FILE)
    u = users.get(chat_str)
    if not u:
        wl = load_json(WHITELIST_FILE)
        return bool(wl.get(chat_str, False))
    if u.get("is_blocked"):
        return False
    pt = u.get("plan_type", "none")
    if pt == "lifetime":
        return True
    exp = u.get("expires_at")
    if exp and exp > time.time():
        return True
    return False

def add_to_whitelist(chat_str):
    chat_str = str(chat_str)
    users = load_json(USERS_FILE)
    u = users.get(chat_str, get_or_create_user(chat_str))
    u["plan_type"] = "lifetime"
    users[chat_str] = u
    save_json(USERS_FILE, users)
    wl = load_json(WHITELIST_FILE)
    wl[chat_str] = True
    save_json(WHITELIST_FILE, wl)

def remove_from_whitelist(chat_str):
    chat_str = str(chat_str)
    users = load_json(USERS_FILE)
    if chat_str in users:
        users[chat_str]["plan_type"] = "none"
        save_json(USERS_FILE, users)
    wl = load_json(WHITELIST_FILE)
    if chat_str in wl:
        del wl[chat_str]
        save_json(WHITELIST_FILE, wl)

async def check_channel_membership(user_id):
    if not TELEGRAM_CHANNEL_ID or not TELEGRAM_BOT_TOKEN:
        return True
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getChatMember"
    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            res = await client.get(url, params={"chat_id": TELEGRAM_CHANNEL_ID, "user_id": user_id})
            if res.status_code == 200:
                data = res.json()
                if data.get("ok"):
                    status = data.get("result", {}).get("status", "")
                    return status in ("member", "administrator", "creator")
    except Exception as e:
        print(f"[gate] channel check error: {e}", flush=True)
    return True

async def send_paywall(chat_id, user):
    user_id = user.get("user_id")
    status_text = "Not Subscribed / Expired"
    pt = user.get("plan_type", "none")
    exp = user.get("expires_at")
    if pt == "lifetime":
        status_text = "⚡ Lifetime Founders VIP"
    elif exp and exp > time.time():
        rem_days = max(1, int((exp - time.time()) / 86400))
        status_text = f"Active ({pt.upper()}) — {rem_days} days remaining"

    default_plans = (
        "💎 *Subscription & VIP Access*\n\n"
        "Unlock high-speed Chowdeck promo code sniping, multi-account slots, and automated cart claims.\n\n"
        "• *Monthly Pass*: 30 Days Access\n"
        "• *Founders Lifetime*: Unlimited Access\n\n"
        f"Your Telegram ID: `{user_id}`\n"
        f"Current Status: *{status_text}*"
    )
    text = SUB_PLANS_TEXT if SUB_PLANS_TEXT else default_plans
    kb = {
        "inline_keyboard": [
            [{"text": f"💳 Pay Monthly (₦{PAYSTACK_MONTHLY_PRICE_NGN:,})", "callback_data": "sub:pay:monthly"}],
            [{"text": f"👑 Pay Lifetime VIP (₦{PAYSTACK_LIFETIME_PRICE_NGN:,})", "callback_data": "sub:pay:lifetime"}],
            [{"text": "🔄 Check Subscription Status", "callback_data": "gate:check_sub"}]
        ]
    }
    await send_telegram(chat_id, text, reply_markup=kb)

async def send_channel_gate(chat_id):
    text = (
        "📢 *Mandatory Channel Join Required*\n\n"
        "To use this bot, you must join our official Telegram channel first.\n\n"
        "1. Tap the button below to join the channel.\n"
        "2. Come back and tap *✅ I've Joined — Verify*."
    )
    kb = {
        "inline_keyboard": [
            [{"text": "📢 Join Official Channel", "url": TELEGRAM_CHANNEL_URL}],
            [{"text": "✅ I've Joined — Verify", "callback_data": "gate:verify_channel"}]
        ]
    }
    await send_telegram(chat_id, text, reply_markup=kb)

async def evaluate_user_access(update):
    msg = update.get("message") or update.get("callback_query", {}).get("message", {})
    chat = msg.get("chat", {})
    chat_id = chat.get("id")
    if not chat_id:
        return False
    chat_str = str(chat_id)

    if is_admin_chat(chat_str):
        return True

    from_user = update.get("message", {}).get("from", {}) or update.get("callback_query", {}).get("from", {})
    username = from_user.get("username", "")
    first_name = from_user.get("first_name", "")

    user = get_or_create_user(chat_id, username, first_name)

    if user.get("is_blocked"):
        await send_telegram(chat_id, "⛔ Your access to this bot has been suspended. Contact support if you think this is a mistake.")
        return False

    is_joined = await check_channel_membership(chat_id)
    if not is_joined:
        await send_channel_gate(chat_id)
        return False

    pt = user.get("plan_type", "none")
    exp = user.get("expires_at")
    active = False
    if pt == "lifetime":
        active = True
    elif exp and exp > time.time():
        active = True
        if (exp - time.time() < 86400) and not user.get("expiry_warned"):
            users = load_json(USERS_FILE)
            if chat_str in users:
                users[chat_str]["expiry_warned"] = True
                save_json(USERS_FILE, users)
            await send_telegram(chat_id, f"⚠️ *Subscription Expiring Soon!*\n\nYour `{pt}` plan expires in less than 24 hours. Renew now to avoid interruption.")

    if not active:
        await send_paywall(chat_id, user)
        return False

    return True

def get_max_slots(chat_str):
    return ADMIN_MAX_SLOTS if is_admin_chat(chat_str) else USER_MAX_SLOTS

def get_bot_active():
    return bool(load_json(STATE_FILE).get("active", True))

def set_bot_active(val):
    state = load_json(STATE_FILE)
    state["active"] = bool(val)
    save_json(STATE_FILE, state)

def get_channel_announce():
    return bool(load_json(STATE_FILE).get("channel_announce", True))

def set_channel_announce(val):
    state = load_json(STATE_FILE)
    state["channel_announce"] = bool(val)
    save_json(STATE_FILE, state)

def get_active_slot(chat_str):
    slots = load_json(ACTIVE_SLOT_FILE)
    return str(slots.get(str(chat_str), "1"))

def set_active_slot(chat_str, slot):
    slots = load_json(ACTIVE_SLOT_FILE)
    slots[str(chat_str)] = str(slot)
    save_json(ACTIVE_SLOT_FILE, slots)

def is_slot_active_state(chat_str, slot_id):
    toggles = load_json(ACCOUNT_TOGGLES_FILE).get(str(chat_str), {})
    return bool(toggles.get(str(slot_id), True))

def toggle_slot_state(chat_str, slot_id):
    toggles = load_json(ACCOUNT_TOGGLES_FILE)
    user_toggles = toggles.setdefault(str(chat_str), {})
    current = bool(user_toggles.get(str(slot_id), True))
    user_toggles[str(slot_id)] = not current
    save_json(ACCOUNT_TOGGLES_FILE, toggles)
    return not current

def get_burner_credentials(chat_str):
    return load_json(BURNER_FILE).get(str(chat_str), {})

def save_burner_credentials(chat_str, token_data):
    burners = load_json(BURNER_FILE)
    burners[str(chat_str)] = token_data
    save_json(BURNER_FILE, burners)

def get_burner_cart(chat_str):
    return load_json(BURNER_CART_FILE).get(str(chat_str), {})

def save_burner_cart(chat_str, cart_data):
    carts = load_json(BURNER_CART_FILE)
    carts[str(chat_str)] = cart_data
    save_json(BURNER_CART_FILE, carts)

def get_linked_accounts(chat_str):
    return list(load_json(LINKED_ACCOUNTS_FILE).get(str(chat_str), []))

def add_linked_account(chat_str, secondary_chat_id):
    linked = load_json(LINKED_ACCOUNTS_FILE)
    bucket = linked.setdefault(str(chat_str), [])
    sec_str = str(secondary_chat_id).strip()
    if sec_str and sec_str not in bucket:
        bucket.append(sec_str)
        save_json(LINKED_ACCOUNTS_FILE, linked)

def remove_linked_account(chat_str, secondary_chat_id):
    linked = load_json(LINKED_ACCOUNTS_FILE)
    bucket = linked.get(str(chat_str))
    if bucket:
        sec_str = str(secondary_chat_id).strip()
        if sec_str in bucket:
            bucket.remove(sec_str)
            save_json(LINKED_ACCOUNTS_FILE, linked)

def get_admin_stats():
    tokens_db = load_json(TOKENS_FILE)
    carts_db = load_json(CARTS_FILE)
    total_users = len(tokens_db)
    total_slots = sum(len(slots) for slots in tokens_db.values())
    total_carts = sum(len(carts) for carts in carts_db.values())
    return total_users, total_slots, total_carts

def record_portfolio_win(chat_str, code, slot_id, amount=2000):
    chat_str = str(chat_str)
    portfolio = load_json(PORTFOLIO_FILE)
    bucket = portfolio.setdefault(chat_str, {"items": [], "total_value": 0})
    already = any(
        item.get("code") == code and str(item.get("slot")) == str(slot_id)
        for item in bucket.get("items", [])
    )
    if not already:
        bucket.setdefault("items", []).append({
            "code": code,
            "slot": str(slot_id),
            "amount": amount,
            "timestamp": time.time(),
        })
        bucket["total_value"] = sum(
            item.get("amount", 2000) for item in bucket["items"]
        )
        save_json(PORTFOLIO_FILE, portfolio)
        users = load_json(USERS_FILE)
        if chat_str in users:
            users[chat_str]["total_claims"] = users[chat_str].get("total_claims", 0) + 1
            save_json(USERS_FILE, users)

def add_or_update_pending(chat_str, entry):
    store = load_json(PENDING_PROMPT_FILE)
    store[str(chat_str)] = [entry]
    save_json(PENDING_PROMPT_FILE, store)

def list_pending(chat_str):
    return list(load_json(PENDING_PROMPT_FILE).get(str(chat_str), []))

def pop_pending(chat_str, code=None, reply_to=None):
    store = load_json(PENDING_PROMPT_FILE)
    bucket = list(store.get(str(chat_str), []))
    target = None
    if code:
        target = next((e for e in bucket if e.get("code") == code), None)
    elif reply_to is not None:
        target = next((e for e in bucket if e.get("msg_id") == reply_to), None)
    if target is None and bucket:
        target = bucket[-1]
    if target is not None:
        bucket = [e for e in bucket if e is not target]
        store[str(chat_str)] = bucket
        save_json(PENDING_PROMPT_FILE, store)
    return target

def clear_pending(chat_str, code=None):
    store = load_json(PENDING_PROMPT_FILE)
    bucket = list(store.get(str(chat_str), []))
    if code:
        bucket = [e for e in bucket if e.get("code") != code]
    else:
        bucket = []
    store[str(chat_str)] = bucket
    save_json(PENDING_PROMPT_FILE, store)
    return bucket

def robust_clean_code(raw):
    if not raw:
        return ""
    normalized = unicodedata.normalize("NFKD", str(raw))
    return "".join(c for c in normalized if c.isalnum()).upper()

def looks_like_code(raw):
    cleaned = robust_clean_code(raw)
    if not (4 <= len(cleaned) <= 24):
        return None
    if cleaned in _IGNORE_TOKENS:
        return None
    if cleaned.startswith("INVITE"):
        return None
    if cleaned.isdigit():
        return None
    return cleaned

def parse_jwt_payload(token):
    try:
        parts = str(token).split(".")
        if len(parts) >= 2:
            payload_b64 = parts[1] + "=" * (-len(parts[1]) % 4)
            decoded = base64.urlsafe_b64decode(payload_b64)
            return json.loads(decoded.decode("utf-8"))
    except Exception:
        pass
    return {}

def extract_phone_from_data(data):
    if not isinstance(data, dict):
        return None
    user = data.get("user") if isinstance(data.get("user"), dict) else {}
    return (
        data.get("phone_number")
        or data.get("phone")
        or data.get("phoneNumber")
        or data.get("mobile")
        or data.get("telephone")
        or data.get("user_phone")
        or user.get("phone_number")
        or user.get("phone")
    )

def parse_and_store_credentials(raw_input, chat_str, slot):
    cleaned = str(raw_input).strip()
    extracted_token = cleaned
    extracted_cookies = {}
    extracted_phone = None

    if "user=" in cleaned or ";" in cleaned:
        try:
            for part in cleaned.split(";"):
                part = part.strip()
                if "=" in part:
                    k, v = part.split("=", 1)
                    extracted_cookies[k.strip()] = v.strip()
                    if k.strip() == "user":
                        decoded = urllib.parse.unquote(v.strip())
                        data = json.loads(decoded)
                        if "token" in data:
                            extracted_token = data["token"]
                        extracted_phone = extract_phone_from_data(data)
        except Exception as e:  # noqa: BLE001
            print(f"[creds] cookie parse error: {e}", flush=True)

    if cleaned.startswith("{") and "token" in cleaned:
        try:
            data = json.loads(cleaned)
            if "token" in data:
                extracted_token = data["token"]
            extracted_phone = extract_phone_from_data(data)
        except Exception:
            pass

    if extracted_token.lower().startswith("bearer "):
        extracted_token = extracted_token[7:].strip()

    if not extracted_phone and extracted_token.count(".") == 2:
        extracted_phone = extract_phone_from_data(parse_jwt_payload(extracted_token))

    tokens_db = load_json(TOKENS_FILE)
    user_slots = tokens_db.setdefault(str(chat_str), {})
    existing_phone = user_slots.get(str(slot), {}).get("phone")
    final_phone = extracted_phone or existing_phone

    user_slots[str(slot)] = {
        "token": extracted_token,
        "cookies": extracted_cookies,
        "phone": str(final_phone)[:15] if final_phone else None,
    }
    _refresh_signed_out_until.pop((str(chat_str), str(slot)), None)
    save_json(TOKENS_FILE, tokens_db)
    return extracted_token

async def fetch_account_phone(token, cookies):
    if token and token.count(".") == 2:
        phone = extract_phone_from_data(parse_jwt_payload(token))
        if phone:
            return phone

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Origin": "https://chowdeck.com",
        "Referer": "https://chowdeck.com/",
        "User-Agent": _UA,
        "Accept": "application/json, text/plain, */*",
    }
    try:
        res = await _CD_CLIENT.get(
            "https://api.chowdeck.com/customer/profile",
            headers=headers,
            cookies=cookies or None,
        )
        if res.status_code == 200:
            res_json = res.json()
            data = res_json.get("data", res_json)
            if not isinstance(data, dict):
                data = res_json
            return extract_phone_from_data(data)
    except Exception as e:  # noqa: BLE001
        print(f"[creds] profile fetch error: {e}", flush=True)
    return None

# ---------------------------------------------------------------------------
# Shared HTTP clients
# ---------------------------------------------------------------------------
_UA = (
    "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36"
)

_last_proxy_alert_time = 0.0

async def _notify_proxy_error(err_msg):
    global _last_proxy_alert_time
    if not ADMIN_CHAT_ID:
        return
    now = time.time()
    if now - _last_proxy_alert_time < 1800:
        return
    _last_proxy_alert_time = now
    try:
        await send_telegram(
            ADMIN_CHAT_ID,
            f"⚠️ *Proxy Error Alert*\n\nChowdeck HTTP client hit proxy error:\n`{str(err_msg)[:300]}`\n\nPlease check or renew `PROXY_URL`."
        )
    except Exception:
        pass

_cd_proxy = PROXY_URL if PROXY_URL else None

_CD_CLIENT = httpx.AsyncClient(
    timeout=CLAIM_TIMEOUT,
    proxy=_cd_proxy,
    follow_redirects=True,
    limits=httpx.Limits(
        max_keepalive_connections=REQUEST_CONCURRENCY,
        max_connections=REQUEST_CONCURRENCY * 2,
        keepalive_expiry=30.0,
    ),
)

_AUTH_CLIENT = cffi_requests.AsyncSession(
    impersonate="chrome124",
    timeout=AUTH_TIMEOUT,
    proxy=_cd_proxy
)

_TG_CLIENT = httpx.AsyncClient(
    timeout=httpx.Timeout(6.0, connect=4.0),
    limits=httpx.Limits(max_keepalive_connections=64, max_connections=128),
)

_REQUEST_SEM = asyncio.Semaphore(REQUEST_CONCURRENCY)

class _TokenBucket:
    def __init__(self, rate, burst):
        self.rate = max(0.1, float(rate))
        self.capacity = max(1.0, float(burst))
        self._tokens = self.capacity
        self._updated = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self):
        while True:
            async with self._lock:
                now = time.monotonic()
                self._tokens = min(
                    self.capacity, self._tokens + (now - self._updated) * self.rate
                )
                self._updated = now
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return
                wait = (1.0 - self._tokens) / self.rate
            await asyncio.sleep(wait)

    async def backoff(self, seconds):
        seconds = max(0.0, min(float(seconds or 0.0), 30.0))
        if seconds <= 0:
            return
        async with self._lock:
            self._tokens = -seconds * self.rate
            self._updated = time.monotonic()

_PACERS = {}
_PACERS_LOCK = threading.Lock()

def _pacer_for(scope, rate, burst):
    key = (str(scope), float(rate), int(burst))
    with _PACERS_LOCK:
        bucket = _PACERS.get(key)
        if bucket is None:
            bucket = _TokenBucket(rate, burst)
            _PACERS[key] = bucket
        return bucket

_CLAIM_SCOPE = contextvars.ContextVar("claim_scope", default="")

_GLOBAL_CLAIM_PACER = (
    _TokenBucket(CLAIM_GLOBAL_RATE, CLAIM_GLOBAL_RATE_BURST)
    if CLAIM_GLOBAL_RATE > 0
    else None
)

def _claim_pacer(scope):
    return _pacer_for("claim:" + str(scope or "_default"), CLAIM_RATE, CLAIM_RATE_BURST)

async def _acquire_claim(scope):
    if _GLOBAL_CLAIM_PACER is not None:
        await _GLOBAL_CLAIM_PACER.acquire()
    await _claim_pacer(scope).acquire()

async def _claim_backoff(scope, wait):
    await _claim_pacer(scope).backoff(wait)
    if _GLOBAL_CLAIM_PACER is not None:
        await _GLOBAL_CLAIM_PACER.backoff(wait)

_CHOW_HEADERS_BASE = {
    "Content-Type": "application/json",
    "Origin": "https://chowdeck.com",
    "Referer": "https://chowdeck.com/",
    "User-Agent": _UA,
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-GB,en-US;q=0.9,en;q=0.8",
    "Sec-Fetch-Site": "same-site",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Dest": "empty",
}

def chow_headers(token):
    headers = dict(_CHOW_HEADERS_BASE)
    headers["Authorization"] = f"Bearer {token}"
    return headers

_bg_tasks = set()

def spawn_bg(coro):
    task = asyncio.create_task(coro)
    _bg_tasks.add(task)
    def _done(t):
        _bg_tasks.discard(t)
        if t.cancelled():
            return
        exc = t.exception()
        if exc is not None:
            print(f"[bg] background task failed: {exc}", flush=True)
    task.add_done_callback(_done)
    return task

def _auth_url(path):
    return f"{CHOW_API_BASE}{path}"

def _safe_json(res):
    try:
        return res.json()
    except Exception:
        return {}

class _MockResponse:
    def __init__(self, status_code, body):
        self.status_code = status_code
        self._body = body
    def json(self): return self._body

async def _auth_post(path, payload, token=None):
    headers = dict(_CHOW_MOBILE_HEADERS)
    if token:
        headers["Authorization"] = f"Bearer {token}"
        
    target_url = _auth_url(path)
    
    # Try cffi_requests with chrome124 impersonation first for robust Cloudflare bypass
    for attempt in range(2):
        try:
            # On attempt 0 use standard client/proxy, on attempt 1 try direct fallback if PROXY_URL was used
            if attempt == 1 and PROXY_URL:
                cffi_res = await cffi_requests.post(target_url, json=payload, headers=headers, impersonate="chrome124", timeout=30.0)
            else:
                res = await _AUTH_CLIENT.post(target_url, json=payload, headers=headers, timeout=30.0)
                body = _safe_json(res)
                print(f"[auth] POST {target_url} -> status={res.status_code} body={str(body)[:200]}", flush=True)
                return res, body

            body = _safe_json(cffi_res)
            print(f"[auth-cffi] POST {target_url} -> status={cffi_res.status_code} body={str(body)[:200]}", flush=True)
            return cffi_res, body
        except Exception as e:
            print(f"[auth] POST {target_url} attempt {attempt+1} error: {e}", flush=True)
            if attempt == 1:
                return None, {"message": f"Network/Proxy Error: {str(e)}"}
    
    return None, {"message": "Could not reach Chowdeck after retries."}


async def chow_validate_phone(phone, country_code):
    res, body = await _auth_post(
        "/auth/phone/validate", {"phone": phone, "country_code": country_code}
    )
    if res is None or res.status_code != 200:
        return None
    data = body.get("data") if isinstance(body, dict) else {}
    return data


async def chow_request_otp(phone, country_code):
    p_str = str(phone or "").strip()
    digits = "".join(c for c in p_str if c.isdigit())
    cc = str(country_code or "").upper()
    if cc == "NG":
        if digits.startswith("234") and len(digits) > 10:
            digits = digits[3:]
        if digits.startswith("0"):
            digits = digits[1:]
    elif cc == "US":
        if digits.startswith("1") and len(digits) == 11:
            digits = digits[1:]
    
    national = digits[-10:] if len(digits) >= 10 else digits
    national_0 = ("0" + national) if cc == "NG" else national
    e164 = f"+{cc}{national}" if cc else f"+234{national}"
    
    candidates = [
        {"country_code": cc, "phone": national_0 if cc == "NG" else national, "role": CHOW_AUTH_ROLE},
        {"country_code": cc, "phone": national, "role": CHOW_AUTH_ROLE},
        {"country_code": cc, "phone": e164, "role": CHOW_AUTH_ROLE},
        {"phone": e164, "role": CHOW_AUTH_ROLE},
        {"country_code": cc, "phone": national_0 if cc == "NG" else national},
        {"country_code": cc, "phone": national},
    ]

    last_res = None
    last_body = {}
    for idx, payload in enumerate(candidates):
        safe_p = str(payload.get("phone", ""))
        if len(safe_p) > 4:
            safe_p_masked = safe_p[:3] + "****" + safe_p[-3:]
        else:
            safe_p_masked = "****"
        safe_payload = dict(payload)
        safe_payload["phone"] = safe_p_masked
        
        print(f"[auth] POST /auth/login fmt={idx} payload={json.dumps(safe_payload)}", flush=True)
        res, body = await _auth_post("/auth/login", payload)
        last_res = res
        last_body = body
        
        status = res.status_code if res is not None else "None"
        body_snippet = str(body)[:300] if body else "{}"
        print(f"[auth] POST /auth/login fmt={idx} -> status={status} body={body_snippet}", flush=True)
        
        if res is not None and res.status_code in (200, 201):
            msg = str((body or {}).get("message") or "")
            return True, msg or "Verification code sent.", payload
            
        reason = _failure_reason(body)
        msg_low = str((body or {}).get("message") or "").lower()
        if "not linked" in msg_low or "user_not_found" in reason or (res is not None and res.status_code == 400):
            continue
        break

    if last_res is None:
        return False, "Could not reach Chowdeck. Please try again.", {}
    msg = str((last_body or {}).get("message") or "")
    reason = _failure_reason(last_body)
    return False, msg or f"Request rejected (HTTP {last_res.status_code}).", {}

async def chow_validate_otp(phone, otp, country_code=None, auth_payload=None):
    if auth_payload and isinstance(auth_payload, dict):
        payload = dict(auth_payload)
        payload["otp"] = str(otp).strip()
        if "role" not in payload:
            payload["role"] = CHOW_AUTH_ROLE
    else:
        payload = {"otp": str(otp).strip(), "phone": phone, "role": CHOW_AUTH_ROLE}
        if country_code:
            payload["country_code"] = str(country_code).upper()

    print(f"[auth] POST /auth/login/validate-otp payload phone={phone}", flush=True)
    res, body = await _auth_post("/auth/login/validate-otp", payload)
    
    status = res.status_code if res is not None else "None"
    headers_dict = dict(res.headers) if res is not None and hasattr(res, "headers") else {}
    body_keys = list(body.keys()) if isinstance(body, dict) else []
    data_dict = body.get("data") if isinstance(body, dict) and isinstance(body.get("data"), dict) else {}
    data_keys = list(data_dict.keys()) if isinstance(data_dict, dict) else []
    
    print(f"[auth] POST /auth/login/validate-otp -> status={status} body_keys={body_keys} data_keys={data_keys} headers_count={len(headers_dict)}", flush=True)

    if res is None:
        return False, "Could not reach Chowdeck. Please try again.", {}

    token = None
    for k in ("token", "access_token", "auth_token", "jwt", "session_token"):
        if data_dict.get(k):
            token = str(data_dict.get(k))
            break
    if not token and isinstance(body, dict):
        for k in ("token", "access_token", "auth_token", "jwt", "session_token"):
            if body.get(k):
                token = str(body.get(k))
                break
    if not token:
        for sub_key in ("user", "auth", "account"):
            sub = data_dict.get(sub_key)
            if isinstance(sub, dict):
                for k in ("token", "access_token", "auth_token", "jwt"):
                    if sub.get(k):
                        token = str(sub.get(k))
                        break
    if not token:
        for hk, hv in headers_dict.items():
            if hk.lower() in ("authorization", "x-auth-token", "x-access-token", "token"):
                token = hv
                if token.lower().startswith("bearer "):
                    token = token[7:].strip()
                break

    if res.status_code in (200, 201) and token:
        if not data_dict.get("token"):
            data_dict["token"] = token
        return True, str((body or {}).get("message") or "Signed in."), data_dict

    msg = str((body or {}).get("message") or "")
    return False, msg or f"Code rejected (HTTP {res.status_code}).", data_dict

async def chow_resend_otp(phone, country_code, otp_type="sign_in"):
    res, body = await _auth_post(
        "/auth/resend-otp",
        {
            "phone": phone,
            "role": CHOW_AUTH_ROLE,
            "country_code": country_code,
            "type": otp_type,
        },
    )
    if res is None:
        return False, "Could not reach Chowdeck. Please try again."
    if res.status_code in (200, 201):
        return True, str((body or {}).get("message") or "Code resent.")
    msg = str((body or {}).get("message") or "")
    return False, msg or f"Resend rejected (HTTP {res.status_code})."

async def _chow_refresh_token_info(token):
    """Return (new_token_or_None, signed_out_bool) from /auth/refresh-token."""
    if not token:
        return None, False
    res, body = await _auth_post("/auth/refresh-token", {"token": token})
    if res is None:
        return None, False
    msg = str(body or "").lower()
    if res.status_code == 401 and "signed out" in msg:
        return None, True
    if res.status_code not in (200, 201):
        return None, False
    data = body.get("data") if isinstance(body, dict) and isinstance(body.get("data"), dict) else {}
    new = data.get("token") or (body or {}).get("token") if isinstance(body, dict) else None
    return (str(new) if new else None), False


async def chow_refresh_token(token):
    new_token, _signed_out = await _chow_refresh_token_info(token)
    return new_token

_refresh_tasks = {}
_refresh_lock = threading.Lock()

def _auto_refresh_mode():
    mode = (CHOW_AUTO_REFRESH or "safe").lower()
    if mode in ("0", "false", "no", "off", "never"):
        return "off"
    if mode in ("on", "true", "yes", "all", "always"):
        return "on"
    return "safe"

def _refresh_allowed(entry):
    mode = _auto_refresh_mode()
    if mode == "off":
        return False
    if mode == "on":
        return bool((entry or {}).get("token"))
    return str((entry or {}).get("origin") or "") == "login"

def _token_needs_refresh(entry):
    if not _refresh_allowed(entry):
        return False
    left = token_seconds_left((entry or {}).get("token"))
    if left is None:
        return False
    return left <= TOKEN_REFRESH_SKEW

async def refresh_slot_token(chat_str, slot, entry=None, force=False):
    chat_str, slot = str(chat_str), str(slot)
    key = (chat_str, slot)
    if entry is None:
        entry = ((load_json(TOKENS_FILE).get(chat_str) or {}).get(slot)) or {}
    token = (entry or {}).get("token")
    if not token or (not force and not _token_needs_refresh(entry)):
        return token
    if time.time() < _refresh_signed_out_until.get(key, 0):
        return None
    new_token, signed_out = await _chow_refresh_token_info(token)
    if signed_out:
        _refresh_signed_out_until[key] = time.time() + _REFRESH_SIGNED_OUT_COOLDOWN
        print(
            f"[auth] refresh {chat_str}/{slot} 401 signed out; cooling down 1h "
            "until /login or /settoken",
            flush=True,
        )
        return None
    if not new_token:
        return None
    _refresh_signed_out_until.pop(key, None)
    store_slot_token(
        chat_str, slot, new_token,
        phone=(entry or {}).get("phone"),
        origin=(entry or {}).get("origin") or "login",
    )
    return new_token

async def _refresh_worker(chat_str, slot, entry):
    key = (str(chat_str), str(slot))
    try:
        return await refresh_slot_token(chat_str, slot, entry, force=True)
    except Exception as e:  # noqa: BLE001
        print(f"[auth] refresh {chat_str}/{slot} failed: {e}", flush=True)
        return None
    finally:
        with _refresh_lock:
            if _refresh_tasks.get(key) is asyncio.current_task():
                _refresh_tasks.pop(key, None)

def start_token_refresh(chat_str, slot, entry):
    key = (str(chat_str), str(slot))
    if time.time() < _refresh_signed_out_until.get(key, 0):
        return None
    with _refresh_lock:
        task = _refresh_tasks.get(key)
        if task is None or task.done():
            task = asyncio.create_task(_refresh_worker(chat_str, slot, entry))
            _refresh_tasks[key] = task
    return task

def _probe_definitive(status):
    return status is not None and (200 <= status < 300 or status in (401, 403))

def _probe_note(status, body, path, err=""):
    msg = ""
    if isinstance(body, dict):
        for key in ("message", "error", "detail"):
            if body.get(key):
                msg = str(body[key]).strip()
                break
        if not msg:
            msg = _failure_reason(body)
    if status is None:
        return f"`{path}` → no response ({err or 'timeout'})"
    tail = f" — {msg}" if msg else ""
    return f"`{path}` → HTTP {status}{tail}"

async def _probe_path(path, token, cookies=None):
    try:
        res = await _CD_CLIENT.get(
            f"{CHOW_API_BASE}{path}",
            headers=chow_headers(token),
            cookies=cookies or None,
            timeout=AUTH_TIMEOUT,
        )
    except Exception as e:  # noqa: BLE001
        return {"path": path, "status": None, "body": {}, "err": str(e)}
    return {"path": path, "status": res.status_code, "body": _safe_json(res), "err": ""}

async def chow_profile(token, cookies=None):
    """Probe /customer/profile only; never overwrite a real response with /profile 404."""
    if not token:
        return None, None, {}, "no token stored"
    paths = list(HEALTH_PROBE_PATHS) or ["/customer/profile"]
    winner = None
    for path in paths:
        result = await _probe_path(path, token, cookies)
        if winner is None or (winner.get("status") in (404, 405, None) and
                             result.get("status") not in (404, 405, None)):
            winner = result
        # Stop on any real response (200/401/403/429/5xx); only fall through on 404/405.
        if result.get("status") not in (404, 405):
            break
    winner = winner or {"path": paths[0], "status": None, "body": {}, "err": ""}
    body = winner["body"] if isinstance(winner.get("body"), dict) else {}
    data = body.get("data") if isinstance(body.get("data"), dict) else body
    if not isinstance(data, dict):
        data = {}
    user = data.get("user") if isinstance(data.get("user"), dict) else (
        body.get("user") if isinstance(body.get("user"), dict) else {})
    merged = {**body, **data, **user}
    phone = extract_phone_from_data(data) or extract_phone_from_data(body) or extract_phone_from_data(user)
    name = extract_name_from_data(data) or extract_name_from_data(body) or extract_name_from_data(user)
    email = merged.get("email")
    note = _probe_note(winner.get("status"), body, winner.get("path") or paths[0],
                       winner.get("err") or "")
    info = {"name": name, "email": email, "phone": phone, "path": winner.get("path") or paths[0],
            "keys": sorted(str(k) for k in list(body.keys())[:20])}
    return winner.get("status"), phone, {**data, "_health": info}, note

async def probe_slot_token(chat_str, slot, allow_refresh=True):
    chat_str, slot = str(chat_str), str(slot)
    entry = ((load_json(TOKENS_FILE).get(chat_str) or {}).get(slot)) or {}
    token = (entry or {}).get("token")
    if not token:
        return {"slot": slot, "state": "empty", "status": None, "note": "not linked",
                "entry": entry}
    if allow_refresh and _token_needs_refresh(entry):
        new_token = await refresh_slot_token(chat_str, slot, entry, force=True)
        if new_token:
            entry = {**entry, "token": new_token}
            token = new_token
    status, phone, data, note = await chow_profile(token, (entry or {}).get("cookies"))
    if status in (401, 403) and allow_refresh and _refresh_allowed(entry):
        new_token = await refresh_slot_token(chat_str, slot, entry, force=True)
        if new_token:
            entry = {**entry, "token": new_token}
            token = new_token
            status, phone, data, note = await chow_profile(token, (entry or {}).get("cookies"))
    if phone and str(phone) != str((entry or {}).get("phone") or ""):
        set_slot_phone(chat_str, slot, phone)
        entry = {**entry, "phone": str(phone)[:15]}
    info = (data or {}).get("_health", {}) if isinstance(data, dict) else {}
    path = info.get("path") or "/customer/profile"
    top_keys = info.get("keys") or (sorted(str(k) for k in list(data.keys())[:20]) if isinstance(data, dict) else [])
    body_msg = str(note or "").lower()
    if status == 200:
        state = "active"
    elif status in (401, 403) or "signed out" in body_msg or "unauthorized" in body_msg:
        state = "expired"
    elif status is None:
        state = "unreachable"
    else:
        state = "error"
    print(f"[health] S{slot} url={path} http={status} keys={top_keys}", flush=True)
    return {
        "slot": slot, "state": state, "status": status, "note": note, "path": path,
        "phone": phone or (entry or {}).get("phone"),
        "name": info.get("name"), "email": info.get("email"), "entry": entry,
    }

def _parse_dt(ts):
    if ts is None or ts == "":
        return None
    if isinstance(ts, (int, float)):
        val = float(ts)
        return val / 1000.0 if val > 1e12 else val
    s = str(ts).strip()
    try:
        val = float(s)
        return val / 1000.0 if val > 1e12 else val
    except (TypeError, ValueError):
        pass
    try:
        from datetime import datetime, timezone
        return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
    except Exception:
        return None

def parse_vouchers(payload, now=None):
    """Parse a verified-shaped /customer/promo-code or /customer/discount response."""
    if now is None:
        now = time.time()
    entries = payload
    if isinstance(payload, dict):
        entries = payload.get("data")
        if isinstance(entries, dict):
            for k in ("promo_codes", "vouchers", "discounts", "results"):
                if isinstance(entries.get(k), list):
                    entries = entries[k]
                    break
    if not isinstance(entries, list):
        return None
    out = []
    for item in entries:
        if not isinstance(item, dict):
            continue
        code = item.get("code") or item.get("promo_code") or item.get("voucher_code")
        if not isinstance(code, str) or not code.strip():
            continue
        if item.get("is_valid") in (0, False, "0", "false"):
            continue
        vstatus = str(item.get("voucher_status") or item.get("status") or "").lower()
        if vstatus in ("expired", "redeemed", "used", "inactive", "invalid"):
            continue
        exp = _parse_dt(item.get("expiry_time") or item.get("expires_at") or item.get("expiry_date"))
        if exp is not None and exp <= now:
            continue
        used = item.get("usage_count")
        max_used = item.get("maximum_usage_count")
        if isinstance(max_used, (int, float)) and max_used > 0 and isinstance(used, (int, float)) and used >= max_used:
            continue
        title = item.get("title") or item.get("display_name") or item.get("note") or "Voucher"
        balance = None
        for key in ("remaining_balance", "balance", "voucher_worth", "amount", "value"):
            if isinstance(item.get(key), (int, float)):
                balance = item.get(key)
                break
        min_order = item.get("minimum_order_amount")
        vendors = item.get("vendor_ids") or ([] if item.get("vendor_id") is None else [item.get("vendor_id")])
        out.append({
            "code": code.strip(), "title": str(title), "expiry_ts": exp,
            "expiry_text": format_wat_datetime(exp) if exp else "No expiry",
            "balance": balance, "min_order": min_order,
            "vendors": vendors, "note": item.get("note"),
        })
    return out

async def fetch_slot_vouchers(entry, token=None, cookies=None):
    token = token or (entry or {}).get("token")
    if not token:
        return {"available": False, "verified": False, "vouchers": [], "error": "no token"}
    last_status = None
    for path in VOUCHER_PROBE_PATHS:
        try:
            res = await _CD_CLIENT.get(
                f"{CHOW_API_BASE}{path}", headers=chow_headers(token),
                cookies=cookies or (entry or {}).get("cookies") or None, timeout=AUTH_TIMEOUT,
            )
        except Exception as e:  # noqa: BLE001
            last_status = f"{path}: {e}"
            continue
        last_status = f"{path}: HTTP {res.status_code}"
        if res.status_code == 200:
            parsed = parse_vouchers(_safe_json(res))
            if parsed is not None:
                return {"available": True, "verified": True, "vouchers": parsed,
                        "endpoint": path, "error": None}
    return {"available": False, "verified": False, "vouchers": [],
            "error": last_status or "endpoint not verified"}

def format_voucher_line(v):
    parts = [f"🎟️ `{v['code']}` — {v.get('title') or 'Voucher'}"]
    if v.get("balance") is not None:
        val = v["balance"]
        parts.append(f"Balance: ₦{val/100:,.0f}" if val >= 100 else f"Balance: ₦{val:,.0f}")
    if v.get("min_order"):
        parts.append(f"Min order: ₦{v['min_order']/100:,.0f}")
    if v.get("vendors"):
        parts.append(f"Vendor restriction: {', '.join(str(x) for x in v['vendors'][:3])}")
    parts.append(f"Exp: {v.get('expiry_text') or 'No expiry'}")
    return " · ".join(parts)

async def check_all_slots(chat_str, concurrency=4):
    chat_str = str(chat_str)
    max_slots = get_max_slots(chat_str)
    configured = load_json(TOKENS_FILE).get(chat_str, {}) or {}
    slot_ids = [str(i) for i in range(1, max_slots + 1)]
    for sid in configured:
        if str(sid) not in slot_ids:
            slot_ids.append(str(sid))
    sem = asyncio.Semaphore(max(1, concurrency))

    async def one(sid):
        async with sem:
            try:
                return await probe_slot_token(chat_str, sid)
            except Exception as e:  # noqa: BLE001
                return {"slot": sid, "state": "error", "status": None,
                        "entry": {}, "error": str(e)}

    return list(await asyncio.gather(*(one(sid) for sid in slot_ids)))

_STATE_ICON = {
    "active": "🟢", "expired": "🔴", "expiring": "🟡",
    "empty": "⚫", "unreachable": "🟠", "error": "🟠",
}

def _health_slot_label(r):
    slot = r.get("slot")
    phone = r.get("phone") or ((r.get("entry") or {}).get("phone"))
    name = r.get("name")
    if name and phone:
        who = f"{name} ({phone})"
    elif name:
        who = str(name)
    elif phone:
        who = str(phone)
    else:
        who = "Empty" if r.get("state") == "empty" else ""
    return f"S{slot} · {who}" if who else f"S{slot}"

def format_accounts_health(results, chat_str=None):
    lines = ["🩺 Accounts Health", ""]
    counts = {"active": 0, "expired": 0, "error": 0, "empty": 0}
    for r in results:
        state = r.get("state")
        if state == "active":
            counts["active"] += 1
        elif state == "expired":
            counts["expired"] += 1
        elif state == "empty":
            counts["empty"] += 1
        else:
            counts["error"] += 1
        icon = _STATE_ICON.get(state, "⚪")
        if state in ("error", "unreachable"):
            icon = "🟠"
        lines.append(f"{icon} {_health_slot_label(r)}")
        if state == "active":
            token = (r.get("entry") or {}).get("token")
            left = token_seconds_left(token)
            if left is not None and left > 0:
                exp_ts = time.time() + left
                lines.append(
                    f"   Token: Active (expires {human_seconds(left)} · {format_wat_datetime(exp_ts)})"
                )
            else:
                lines.append("   Token: Active")
            vi = r.get("vouchers_info")
            if isinstance(vi, dict) and vi.get("available"):
                vs = vi.get("vouchers") or []
                if vs:
                    lines.append(f"   Vouchers: {len(vs)} active — see details below")
                else:
                    lines.append("   Vouchers: None")
            else:
                lines.append("   Vouchers: Unavailable (endpoint not verified)")
        elif state == "expired":
            lines.append("   Token: Expired — sign in again with /login")
        elif state == "empty":
            lines.append("   Link with /login or /settoken")
        else:
            status = r.get("status")
            if status is not None:
                lines.append(f"   Token: 🟠 Temporary error (HTTP {status})")
            else:
                lines.append("   Token: 🟠 Temporary error (timeout/network)")
        if chat_str is not None and state != "empty" and not is_slot_active_state(chat_str, r.get("slot")):
            lines.append("   Status: ⏸️ disabled")
        lines.append("")
    lines.append(
        f"Summary: {counts['active']} active · {counts['expired']} expired · "
        f"{counts['error']} errors · {counts['empty']} empty"
    )
    text = "\n".join(lines)
    if len(text) > 3900:
        text = text[:3850] + "\n…"
    return text

def format_slot_vouchers(results):
    lines = ["🎟️ Slot Vouchers", ""]
    any_active = False
    for r in results:
        if r.get("state") != "active":
            continue
        any_active = True
        lines.append(f"🟢 {_health_slot_label(r)}")
        vi = r.get("vouchers_info") or {}
        if not vi.get("available"):
            lines.append("   Vouchers: Unavailable (endpoint not verified)")
            if vi.get("error"):
                lines.append(f"   Tested: {str(vi['error'])[:180]}")
        else:
            vs = vi.get("vouchers") or []
            if not vs:
                lines.append("   Vouchers: None")
            for v in vs:
                lines.append("   " + format_voucher_line(v))
        lines.append("")
    if not any_active:
        lines.append("No active slots with vouchers. Run 🩺 Accounts Health first.")
    text = "\n".join(lines)
    if len(text) > 3900:
        text = text[:3850] + "\n…"
    return text

def build_health_keyboard():
    return {"inline_keyboard": [[
        {"text": "🎟️ View Slot Vouchers", "callback_data": "btn_slot_vouchers"},
        {"text": "🔄 Re-check Health", "callback_data": "btn_health"},
    ]]}

def _phone_taken_by_other_slot(chat_str, phone, slot, country_code=None):
    tokens_db = load_json(TOKENS_FILE).get(str(chat_str), {}) or {}
    target = re.sub(r"\D", "", str(phone or ""))
    target_cc = str(country_code or "").upper() or None
    for sid, td in tokens_db.items():
        if str(sid) == str(slot):
            continue
        other = re.sub(r"\D", "", str((td or {}).get("phone") or ""))
        if not target or other != target:
            continue
        other_cc = str((td or {}).get("country_code") or "").upper() or None
        if target_cc and other_cc and other_cc != target_cc:
            continue
        return str(sid)
    return None

async def start_otp_login(chat_id, chat_str, arg):
    chat_str = str(chat_str)
    if not LOGIN_ENABLED:
        await send_telegram(chat_id, "🔐 Phone login is disabled on this deployment. Use `/settoken`.")
        return
    if not arg:
        await send_telegram(
            chat_id,
            "🔐 *Login with phone (OTP)*\n\n"
            "Usage: `/login <phone>`\n"
            "Example: `/login 08031234567`\n\n"
            "The bot signs in on its own (a second session, separate from your "
            "browser). You then send the code here and the account is linked to "
            "the active slot.",
        )
        return
    country_code, phone, parse_err = _parse_login_arg(arg)
    if parse_err or len(phone) < 7:
        await send_telegram(
            chat_id,
            "⚠️ That does not look like a phone number.\n\n"
            "Usage: `/login <phone>` — e.g. `/login 08031234567` (NG), "
            "`/login 2125551234 US` or `/login +12125551234`.\n"
            "A country code (ISO-2 like `US`, or `+1`) is optional; without one "
            f"the default is `{CHOW_COUNTRY_CODE}`.",
        )
        return
    slot = get_active_slot(chat_str)
    dup = _phone_taken_by_other_slot(chat_str, phone, slot, country_code)
    if dup:
        await send_telegram(
            chat_id,
            f"⚠️ That phone is already linked to *Slot {dup}*. An account can only "
            f"claim a code once, so remove it (`/settoken` on that slot) before "
            f"re-linking it here.",
        )
        return
    cc_try = [country_code]
    if country_code in _NANP_CC:
        cc_try += [c for c in _NANP_CC if c != country_code]
    plausible = await chow_validate_phone(phone, cc_try[0])
    if plausible is False and len(cc_try) > 1:
        if await chow_validate_phone(phone, cc_try[1]):
            plausible, cc_try = True, [cc_try[1]]
    if plausible is False:
        await send_telegram(
            chat_id,
            f"⚠️ Chowdeck does not recognise `{phone_label(country_code, phone)}` "
            f"({country_label(country_code)}).\n\n"
            "Check the number, or state the country explicitly — e.g. "
            "`/login 2125551234 US`, `/login +442079460000`.",
        )
        return
    await send_telegram(
        chat_id,
        f"📲 Requesting a Chowdeck verification code for "
        f"`{phone_label(cc_try[0], phone)}` ({country_label(cc_try[0])})…",
    )
    ok, message, auth_payload = await chow_request_otp(phone, cc_try[0])
    if not ok and len(cc_try) > 1:
        low = f"{message}".lower()
        if any(w in low for w in ("invalid", "exist", "not found", "recognis", "recogniz", "400")):
            ok, message, auth_payload = await chow_request_otp(phone, cc_try[1])
            if ok:
                cc_try = [cc_try[1]]
    if not ok:
        hint = ""
        reason = message or ""
        low = f"{message} {reason}".lower()
        if "exist" in low or "not found" in low or "invalid" in low:
            hint = "\n\nCheck the number and try again with `/login <phone>`."
        await send_telegram(chat_id, f"❌ {message}{hint}")
        return
    country_code = cc_try[0]
    set_login_flow(chat_str, {
        "phone": phone,
        "country_code": country_code,
        "auth_payload": auth_payload,
        "slot": str(slot),
        "ts": time.time(),
        "otp_type": "sign_in",
        "attempts": 0,
        "resends": 0,
        "last_resend": time.time(),
    })
    await send_telegram(
        chat_id,
        f"✅ *Code sent to* `{mask_phone(phone)}`\n\n"
        f"👉 Send the *code* in this chat to finish signing in (Slot {slot}).\n"
        f"• `/otp <code>` if you prefer to be explicit\n"
        f"• `/resendotp` to send a new code\n"
        f"• `/cancelotp` to abort\n\n"
        f"_While this login is open, a bare 4- or 6-digit message is treated as the code._",
    )

async def complete_otp_login(chat_id, chat_str, code, flow):
    chat_str = str(chat_str)
    flow = dict(flow or {})
    phone = flow.get("phone")
    slot = str(flow.get("slot") or get_active_slot(chat_str))
    ok, message, data = await chow_validate_otp(
        phone, code, flow.get("country_code"), flow.get("auth_payload")
    )
    if not ok:
        flow["attempts"] = int(flow.get("attempts") or 0) + 1
        if flow["attempts"] >= 5:
            clear_login_flow(chat_str)
            await send_telegram(
                chat_id,
                f"❌ {message}\n\nToo many attempts — login cancelled. "
                f"Start again with `/login <phone>`.",
            )
            return False
        flow["ts"] = time.time()
        set_login_flow(chat_str, flow)
        await send_telegram(
            chat_id,
            f"❌ {message}\n\nTry again (attempt {flow['attempts']}/5), "
            f"`/resendotp`, or `/cancelotp`.",
        )
        return False
    token = data.get("token")
    if not token:
        keys_str = str(list(data.keys()) if isinstance(data, dict) else type(data).__name__)
        await send_telegram(
            chat_id,
            "❌ Chowdeck returned a 200 but no session token was found.\n\n"
            f"Raw response keys: {keys_str}. "
            "Please try again or paste a token manually with `/settoken <token>`.",
        )
        return False

    token = str(token).strip()
    if token.lower() == "none" or not token:
        await send_telegram(
            chat_id,
            "❌ Chowdeck returned an empty session token.\n\n"
            "Please try again or paste a token manually with `/settoken <token>`.",
        )
        return False

    linked_phone = data.get("phone") or phone
    store_slot_token(
        chat_str, slot, token, phone=linked_phone, origin="login",
        country_code=flow.get("country_code"),
    )
    set_slot_active_state(chat_str, slot, True)
    set_active_slot(chat_str, slot)
    clear_login_flow(chat_str)

    left = token_seconds_left(token)
    name_bits = [str(data.get(k) or "").strip() for k in ("first_name", "last_name")]
    name = " ".join(b for b in name_bits if b)
    linked_cc = flow.get("country_code") or CHOW_COUNTRY_CODE
    masked = phone_label(linked_cc, re.sub(r"\D", "", str(linked_phone or "")))
    expiry_txt = f"\n• Token valid for: `{human_seconds(left)}`" if left is not None else ""
    refresh_txt = (
        "\n• Auto-refresh: `ON` (bot-owned session)"
        if _refresh_allowed({"origin": "login", "token": token})
        else "\n• Auto-refresh: `OFF` (set `CHOW_AUTO_REFRESH=safe` or `on`)"
    )
    await send_telegram(
        chat_id,
        f"🔓 *Account locked in — Slot {slot}*\n\n"
        f"• Phone: `{masked}`"
        + (f"\n• Name: {name}" if name else "")
        + expiry_txt + refresh_txt +
        "\n\nThis is the bot's *own* session. Your browser session (if any) is "
        "untouched, and vice-versa. The slot is now ✅ enabled and will claim "
        "codes immediately.",
    )
    return True

async def resend_login_otp(chat_id, chat_str):
    flow = get_login_flow(chat_str)
    if not flow:
        await send_telegram(chat_id, "ℹ️ No login is waiting for a code. Start one with `/login <phone>`.")
        return
    now = time.time()
    wait = OTP_RESEND_COOLDOWN - (now - float(flow.get("last_resend") or 0))
    if wait > 0:
        await send_telegram(chat_id, f"⏳ Please wait `{int(wait) + 1}s` before requesting another code.")
        return
    ok, message = await chow_resend_otp(
        flow.get("phone"), flow.get("country_code"), flow.get("otp_type") or "sign_in"
    )
    if not ok:
        await send_telegram(chat_id, f"❌ {message}")
        return
    flow["resends"] = int(flow.get("resends") or 0) + 1
    flow["last_resend"] = now
    flow["ts"] = now
    set_login_flow(chat_str, flow)
    await send_telegram(
        chat_id,
        f"✅ New code sent to `{mask_phone(flow.get('phone'))}`. Send the code here.",
    )

def looks_like_otp(text):
    return bool(re.fullmatch(r"\d{4}|\d{6}", str(text or "").strip()))

async def maybe_handle_login_otp(chat_id, chat_str, text, reply_to, pending, msg_id=None):
    if not LOGIN_ENABLED:
        return False
    flow = get_login_flow(chat_str)
    if not flow:
        return False
    if not looks_like_otp(text):
        return False
    answering = (
        reply_to is not None
        and any((e or {}).get("msg_id") == reply_to for e in (pending or []))
    )
    if answering:
        return False
    if msg_id:
        try:
            await _TG_CLIENT.post(f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/deleteMessage", json={"chat_id": chat_id, "message_id": msg_id})
        except Exception:
            pass
    await complete_otp_login(chat_id, chat_str, str(text).strip(), flow)
    return True

# ---------------------------------------------------------------------------
# Feature 2 - AI security-answer assist (real-time web search)
# ---------------------------------------------------------------------------
_AI_MODELS = {
    "perplexity": "sonar",
    "openai": "gpt-4o-mini",
    "gemini": "gemini-3.8-flash",
}

_GEMINI_MODEL_CANDIDATES = (
    "gemini-3.8-flash",
    "gemini-3.5-flash-lite",
    "gemini-flash-latest",
)

_GEMINI_STATE = {"model": "", "available": [], "ts": 0.0}
_AI_MODEL_DISCOVER_TIMEOUT = float(os.getenv("AI_MODEL_DISCOVER_TIMEOUT", "2.0"))

_AI_CLIENT = httpx.AsyncClient(
    timeout=httpx.Timeout(AI_TIMEOUT, connect=4.0),
    proxy=PROXY_URL,
    limits=httpx.Limits(max_keepalive_connections=8, max_connections=16),
)
_AI_CLIENT_LATE = httpx.AsyncClient(
    timeout=httpx.Timeout(max(AI_LATE_DEADLINE, AI_TIMEOUT) + 2.0, connect=4.0),
    proxy=PROXY_URL,
    limits=httpx.Limits(max_keepalive_connections=8, max_connections=16),
)

_AI_CLIENT_CTX = contextvars.ContextVar("ai_client", default=None)

def _ai_client():
    return _AI_CLIENT_CTX.get() or _AI_CLIENT

_AI_MODEL_VARS = {
    "perplexity": lambda: PERPLEXITY_MODEL,
    "openai": lambda: OPENAI_MODEL,
    "gemini": lambda: GEMINI_MODEL,
}

def _ai_model_for(provider):
    override = (_AI_MODEL_VARS.get(provider) or (lambda: ""))()
    if override:
        return override
    if AI_MODEL:
        order = _ai_provider_order()
        if AI_PROVIDER == provider or (
            not AI_PROVIDER and order and order[0] == provider
        ):
            return AI_MODEL
    if provider == "gemini" and _GEMINI_STATE.get("model"):
        return str(_GEMINI_STATE["model"])
    return _AI_MODELS.get(provider, "")

_AI_PROMPT = (
    "You answer Chowdeck promo-code security questions. Chowdeck is a Nigerian "
    "food-delivery app; its security questions are short factual questions about "
    "Chowdeck itself, its vendors or partners, Nigerian and world events, sports "
    "clubs, or popular culture. Search the web, then put the single most likely "
    "answer first.\n"
    "Output rules: one answer per line and nothing else. No sentences, no "
    "explanation, no citations, no quotes, no numbering, no bullets. Each line is "
    "a bare value of 30 characters or fewer, for example `3500`, `Lagos` or "
    "`May 2024`. Give up to {n} lines, most likely first.\n\n"
    "Question: {question}"
)

def _ai_enabled():
    if AI_ASSIST_ENABLED in ("0", "false", "no", "off", "never"):
        return False
    if AI_ASSIST_ENABLED in ("1", "true", "yes", "on", "always"):
        return True
    return bool(PERPLEXITY_API_KEY or OPENAI_API_KEY or GEMINI_API_KEY or TAVILY_API_KEY)

def _ai_provider_order():
    available = []
    if PERPLEXITY_API_KEY:
        available.append("perplexity")
    if OPENAI_API_KEY:
        available.append("openai")
    if GEMINI_API_KEY:
        available.append("gemini")
    if TAVILY_API_KEY:
        available.append("tavily")
    if AI_PROVIDER and AI_PROVIDER in available:
        available.remove(AI_PROVIDER)
        available.insert(0, AI_PROVIDER)
    return available

def _parse_ai_answers(text, limit=None):
    limit = int(limit or AI_MAX_ANSWERS)
    text = str(text or "")
    out, seen = [], set()
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        line = re.sub(r"^\s*(?:[-*\u2022]|\d+[.)])\s*", "", line).strip()
        line = line.strip("'\"`*_ ").replace("`", "'").strip()
        if not line or len(line) > 60:
            continue
        key = line.lower()
        if key in seen:
            continue
        seen.add(key)
        out.append(line[:40])
        if len(out) >= limit:
            break
    if not out:
        out = _ai_prose_candidates(text, limit)
    return out

_AI_LAST = {"provider": "", "kind": "", "detail": "", "ok": False, "ts": 0.0}

def _ai_body_snippet(res, limit=160):
    try:
        body = re.sub(r"\s+", " ", str(res.text or "")).strip()
    except Exception:  # noqa: BLE001
        body = ""
    return body[:limit]

def _ai_note_error(provider, kind, detail=""):
    _AI_LAST.update({
        "provider": str(provider), "kind": str(kind),
        "detail": str(detail or ""), "ok": False, "ts": time.time(),
    })
    line = f"{provider}: {kind}"
    if detail:
        line += f" - {detail}"
    print(f"[ai] {line}", flush=True)

def _ai_note_ok(provider):
    _AI_LAST.update({
        "provider": str(provider), "kind": "", "detail": "",
        "ok": True, "ts": time.time(),
    })

def _ai_failure_note():
    ts = float(_AI_LAST.get("ts") or 0.0)
    if not ts:
        return "no lookup recorded yet"
    provider = str(_AI_LAST.get("provider") or "ai")
    label = _AI_PROVIDER_LABELS.get(provider, provider)
    kind = str(_AI_LAST.get("kind") or "").strip()
    detail = re.sub(r"[*_\[\]`]", " ", str(_AI_LAST.get("detail") or "")).strip()
    mins = int(max(0.0, time.time() - ts) // 60)
    age = f", {mins}m ago" if mins else ", just now"
    if _AI_LAST.get("ok"):
        return f"{label} answered{age}"
    if detail:
        return f"{label} returned {kind or 'an error'} ({detail}){age}"
    if kind:
        return f"{label}: {kind}{age}"
    return f"no usable answer{age}"

def _pending_question_open(chat_str, code):
    try:
        return any(
            str((entry or {}).get("code") or "") == str(code)
            for entry in list_pending(str(chat_str))
        )
    except Exception:  # noqa: BLE001
        return True

_AI_FILLER_RE = re.compile(
    r"^(?:the\s+answer\s+is\s*|the\s+answer\s*[:=-]\s*|answer\s*[:=-]\s*|"
    r"it\s+is\s+|it'?s\s+|i\s+(?:think|believe)\s+(?:the\s+answer\s+is\s+)?|"
    r"(?:the\s+)?(?:most\s+)?likely\s+answer\s*[:=-]?\s*|"
    r"based\s+on\s+[^,]{0,80},\s*(?:the\s+answer\s+is\s+)?|"
    r"according\s+to\s+[^,]{0,80},\s*)",
    re.IGNORECASE,
)
_AI_CITE_RE = re.compile(
    r"(?:\[\d+\]|\((?:source|sources|ref)\s*:[^)]*\)|\bsources?\s*:[^\n]*|https?://\S+)",
    re.IGNORECASE,
)

def _ai_clean_value(raw):
    value = str(raw or "").strip()
    if not value:
        return ""
    value = _AI_CITE_RE.sub(" ", value)
    value = _AI_FILLER_RE.sub("", value).strip()
    value = re.split(r"(?<=[.!?;])\s+|\s+[|\u2013\u2014]\s+", value, maxsplit=1)[0]
    value = value.strip().strip("'\"`*_ ")
    value = value.strip(" .;:,-")
    value = re.sub(r"\s+", " ", value)
    if not value or len(value) > 30:
        return ""
    return value

def _ai_prose_candidates(text, limit=None):
    limit = int(limit or AI_MAX_ANSWERS)
    out, seen = [], set()
    for raw_line in str(text or "").splitlines():
        line = re.sub(r"^\s*(?:[-*\u2022]|\d+[.)])\s*", "", raw_line).strip()
        if not line:
            continue
        for piece in [line] + re.split(r"[;!?]\s+|\.\s+", line):
            value = _ai_clean_value(piece)
            if not value:
                continue
            key = value.lower()
            if key in seen:
                continue
            seen.add(key)
            out.append(value[:40])
            if len(out) >= limit:
                return out
    return out

async def _ai_perplexity(question):
    client = _ai_client()
    model = _ai_model_for("perplexity")
    try:
        res = await client.post(
            "https://api.perplexity.ai/chat/completions",
            headers={
                "Authorization": f"Bearer {PERPLEXITY_API_KEY}",
                "Content-Type": "application/json",
            },
            json={
                "model": model,
                "temperature": 0.2,
                "messages": [{
                    "role": "user",
                    "content": _AI_PROMPT.format(n=AI_MAX_ANSWERS, question=question),
                }],
            },
        )
    except Exception as e:  # noqa: BLE001
        _ai_note_error("perplexity", type(e).__name__, str(e))
        return []
    if res.status_code != 200:
        _ai_note_error("perplexity", f"HTTP {res.status_code}", _ai_body_snippet(res))
        return []
    choices = res.json().get("choices") or []
    if not choices:
        _ai_note_error("perplexity", "empty completion")
        return []
    return _parse_ai_answers((choices[0].get("message") or {}).get("content"))

async def _ai_openai(question):
    model = _ai_model_for("openai")
    client = _ai_client()
    headers = {
        "Authorization": f"Bearer {OPENAI_API_KEY}",
        "Content-Type": "application/json",
    }
    prompt = _AI_PROMPT.format(n=AI_MAX_ANSWERS, question=question)
    try:
        res = await client.post(
            "https://api.openai.com/v1/responses",
            headers=headers,
            json={
                "model": model,
                "tools": [{"type": "web_search_preview"}],
                "input": prompt,
            },
        )
        if res.status_code == 200:
            body = res.json()
            text = body.get("output_text")
            if not text:
                chunks = []
                for item in body.get("output") or []:
                    for part in (item or {}).get("content") or []:
                        if isinstance(part, dict) and part.get("text"):
                            chunks.append(str(part["text"]))
                text = "\n".join(chunks)
            answers = _parse_ai_answers(text)
            if answers:
                return answers
        else:
            _ai_note_error("openai", f"HTTP {res.status_code}", _ai_body_snippet(res))
    except Exception as e:  # noqa: BLE001
        _ai_note_error("openai", type(e).__name__, str(e))
    try:
        res = await client.post(
            "https://api.openai.com/v1/chat/completions",
            headers=headers,
            json={
                "model": model,
                "temperature": 0.2,
                "messages": [{"role": "user", "content": prompt}],
            },
        )
        if res.status_code == 200:
            choices = res.json().get("choices") or []
            if choices:
                return _parse_ai_answers((choices[0].get("message") or {}).get("content"))
        else:
            _ai_note_error("openai", f"HTTP {res.status_code}", _ai_body_snippet(res))
    except Exception as e:  # noqa: BLE001
        _ai_note_error("openai", type(e).__name__, str(e))
    return []

_AI_MODEL_GONE_WORDS = (
    "no longer available", "not found", "does not exist", "deprecated",
    "update your code", "has been shut down", "decommissioned", "not available",
)
_AI_GROUNDING_WORDS = ("google_search", "search tool", "grounding", "grounded")

def _gemini_model_gone(text):
    lowered = str(text or "").lower()
    if not lowered:
        return False
    if any(w in lowered for w in _AI_GROUNDING_WORDS):
        return False
    return any(w in lowered for w in _AI_MODEL_GONE_WORDS)

def _gemini_error_model(detail):
    text = str(detail or "")
    if not _gemini_model_gone(text):
        return ""
    for name in re.findall(r"models/([A-Za-z0-9][A-Za-z0-9._\-]*)", text):
        if name != "models":
            return name
    return ""

def _gemini_rank(name):
    lowered = str(name or "").lower()
    if not lowered:
        return -1
    for bad in ("tts", "image", "imagen", "veo", "live", "native-audio",
                "transcribe", "embedding", "embed", "aqa", "robotics",
                "omni", "gemma", "learnlm", "thinking"):
        if bad in lowered:
            return -1
    nums = re.findall(r"(\d+)\.(\d+)", lowered)
    major, minor = (int(nums[0][0]), int(nums[0][1])) if nums else (0, 0)
    score = major * 100 + minor * 10
    if "flash-lite" in lowered:
        score += 4
    elif "flash" in lowered:
        score += 6
    else:
        score -= 25
    if "preview" in lowered or "exp" in lowered:
        score -= 10
    if "latest" in lowered:
        score += 1
    return score

async def _gemini_discover(client):
    now = time.time()
    if _GEMINI_STATE.get("available") and now - float(_GEMINI_STATE.get("ts") or 0) < 1800:
        return list(_GEMINI_STATE["available"])
    try:
        res = await client.get(
            "https://generativelanguage.googleapis.com/v1beta/models",
            headers={"x-goog-api-key": GEMINI_API_KEY},
        )
    except Exception as e:  # noqa: BLE001
        print(f"[ai] gemini model list failed: {type(e).__name__}: {e}", flush=True)
        return []
    if res.status_code != 200:
        _ai_note_error("gemini", f"HTTP {res.status_code} listing models",
                       _ai_body_snippet(res))
        return []
    names = []
    for entry in (res.json() or {}).get("models") or []:
        if not isinstance(entry, dict):
            continue
        methods = entry.get("supportedGenerationMethods")
        if isinstance(methods, list) and methods and "generateContent" not in methods:
            continue
        raw = str(entry.get("name") or "")
        if raw.startswith("models/"):
            raw = raw[len("models/"):]
        if raw and _gemini_rank(raw) >= 0:
            names.append(raw)
    names = sorted(set(names), key=_gemini_rank, reverse=True)
    _GEMINI_STATE.update({"available": names, "ts": now})
    if names:
        _GEMINI_STATE["model"] = names[0]
        print(f"[ai] gemini models available: {', '.join(names[:5])}", flush=True)
    else:
        print("[ai] gemini returned no usable generateContent model", flush=True)
    return names

def _gemini_candidates():
    out = []
    def add(name):
        name = str(name or "").strip()
        if name and name not in out:
            out.append(name)
    add(_ai_model_for("gemini"))
    add(_GEMINI_STATE.get("model"))
    for name in _GEMINI_STATE.get("available") or []:
        add(name)
    for name in _GEMINI_MODEL_CANDIDATES:
        add(name)
    return out[:4]

async def _ai_warm_models():
    if not GEMINI_API_KEY:
        return
    try:
        await _gemini_discover(_AI_CLIENT_LATE)
    except Exception as e:  # noqa: BLE001
        print(f"[ai] model warmup failed: {e}", flush=True)

async def _ai_gemini(question):
    client = _ai_client()
    prompt = _AI_PROMPT.format(n=AI_MAX_ANSWERS, question=question)

    if not _GEMINI_STATE.get("available"):
        try:
            await asyncio.wait_for(
                _gemini_discover(client), timeout=_AI_MODEL_DISCOVER_TIMEOUT
            )
        except Exception:  # noqa: BLE001
            pass

    async def ask(model, with_search):
        body = {"contents": [{"parts": [{"text": prompt}]}]}
        if with_search:
            body["tools"] = [{"google_search": {}}]
        try:
            res = await client.post(
                "https://generativelanguage.googleapis.com/v1beta/models/"
                f"{model}:generateContent",
                headers={
                    "x-goog-api-key": GEMINI_API_KEY,
                    "Content-Type": "application/json",
                },
                json=body,
            )
        except Exception as e:  # noqa: BLE001
            _ai_note_error("gemini", f"{type(e).__name__} on {model}", str(e))
            return "", []
        if res.status_code != 200:
            detail = _ai_body_snippet(res)
            _ai_note_error("gemini", f"HTTP {res.status_code} on {model}", detail)
            return detail, []
        payload = res.json() or {}
        chunks = []
        finish = ""
        for cand in payload.get("candidates") or []:
            finish = str((cand or {}).get("finishReason") or finish)
            for part in ((cand or {}).get("content") or {}).get("parts") or []:
                if isinstance(part, dict) and part.get("text"):
                    chunks.append(str(part["text"]))
        answers = _parse_ai_answers("\n".join(chunks))
        if not answers and finish:
            _ai_note_error("gemini", f"no text on {model} (finishReason {finish})")
        return finish, answers

    def _remember(model):
        _GEMINI_STATE["model"] = model
        print(f"[ai] gemini model in use: {model}", flush=True)

    tried = []
    for model in _gemini_candidates():
        if len(tried) >= 3:
            break
        tried.append(model)
        note, answers = await ask(model, True)
        if answers:
            _remember(model)
            return answers

        replacement = _gemini_error_model(note)
        if replacement and replacement not in tried:
            tried.append(replacement)
            replacement_answers = (await ask(replacement, True))[1]
            if replacement_answers:
                _remember(replacement)
                return replacement_answers
            continue
        if _gemini_model_gone(note):
            continue

        lowered = str(note or "").lower()
        if lowered and any(w in lowered for w in ("ground", "tool", "not supported")):
            fallback = (await ask(model, False))[1]
            if fallback:
                _remember(model)
                return fallback
            continue

        break
    return []

async def _ai_tavily(question):
    client = _ai_client()
    try:
        res = await client.post(
            "https://api.tavily.com/search",
            headers={"Content-Type": "application/json"},
            json={
                "api_key": TAVILY_API_KEY,
                "query": question,
                "search_depth": "basic",
                "include_answer": True,
                "max_results": 5,
            },
        )
    except Exception as e:  # noqa: BLE001
        _ai_note_error("tavily", type(e).__name__, str(e))
        return []
    if res.status_code != 200:
        _ai_note_error("tavily", f"HTTP {res.status_code}", _ai_body_snippet(res))
        return []
    body = res.json()
    lines = []
    if body.get("answer"):
        lines.append(str(body["answer"]).strip())
    for item in body.get("results") or []:
        title = str((item or {}).get("title") or "").strip()
        if title:
            lines.append(title)
    return _parse_ai_answers("\n".join(lines))

_AI_PROVIDER_FUNCS = {
    "perplexity": _ai_perplexity,
    "openai": _ai_openai,
    "gemini": _ai_gemini,
    "tavily": _ai_tavily,
}

_AI_PROVIDER_LABELS = {
    "perplexity": "Perplexity",
    "openai": "OpenAI",
    "gemini": "Gemini",
    "tavily": "Tavily",
}

async def _ai_with_client(func, client, question):
    token = _AI_CLIENT_CTX.set(client)
    try:
        return await func(question)
    finally:
        _AI_CLIENT_CTX.reset(token)

async def _ai_lookup_once(question, deadline, client):
    funcs = [(n, _AI_PROVIDER_FUNCS[n]) for n in _ai_provider_order()
             if _AI_PROVIDER_FUNCS.get(n)]
    if not funcs:
        _ai_note_error("ai", "no provider configured")
        return None, [], 0.0
    started = time.monotonic()

    async def call(name, func):
        try:
            return name, await asyncio.wait_for(
                _ai_with_client(func, client, question), timeout=deadline
            )
        except Exception as e:  # noqa: BLE001
            print(f"[ai] {name} failed: {e}", flush=True)
            return name, []

    if not AI_RACE or len(funcs) == 1:
        for name, func in funcs:
            got_name, answers = await call(name, func)
            if answers:
                _ai_note_ok(got_name)
                return got_name, answers, time.monotonic() - started
        return None, [], time.monotonic() - started

    tasks = {asyncio.create_task(call(name, func)): name for name, func in funcs}
    stop_at = started + deadline
    winner = (None, [])
    try:
        while tasks:
            budget = stop_at - time.monotonic()
            if budget <= 0:
                break
            done, _ = await asyncio.wait(
                set(tasks), timeout=budget, return_when=asyncio.FIRST_COMPLETED
            )
            if not done:
                break
            for task in done:
                tasks.pop(task, None)
                if winner[0] is None:
                    name, answers = task.result()
                    if answers:
                        winner = (name, answers)
            if winner[0] is not None:
                break
    finally:
        pending = [t for t in tasks if not t.done()]
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
    if winner[0] is not None:
        _ai_note_ok(winner[0])
    return winner[0], winner[1], time.monotonic() - started

async def ai_answer_candidates(question, late=False):
    question = str(question or "").strip()
    if not question or not _ai_enabled():
        return None, [], 0.0
    if late:
        return await _ai_lookup_once(question, AI_LATE_DEADLINE, _AI_CLIENT_LATE)
    return await _ai_lookup_once(question, AI_DEADLINE, _AI_CLIENT)

def ai_status_text():
    order = [n for n in _ai_provider_order() if _AI_PROVIDER_FUNCS.get(n)]
    labels = ", ".join(_AI_PROVIDER_LABELS.get(n, n) for n in order) or "*(none configured)*"
    models = ", ".join(
        f"{_AI_PROVIDER_LABELS.get(n, n)} `{_ai_model_for(n)}`"
        for n in order if _ai_model_for(n)
    ) or "*(provider default)*"
    late = (
        f"late pass `{AI_LATE_DEADLINE:g}s`"
        if AI_LATE_DEADLINE > AI_DEADLINE else "late pass `off`"
    )
    return (
        "🤖 *AI answer assist*\n\n"
        f"• Status: `{'ON' if _ai_enabled() else 'OFF'}`\n"
        f"• Providers: {labels}\n"
        f"• Models: {models}\n"
        f"• Lookup: `{'parallel race' if AI_RACE else 'sequential'}` · "
        f"fast pass `{AI_DEADLINE:g}s` · {late} · per-call cap `{AI_TIMEOUT:g}s`\n"
        f"• `AI_MODEL` override: `{AI_MODEL or 'not set'}`\n"
        f"• Failure notice: `{'ON' if AI_NOTIFY_FAILURE else 'OFF'}`\n"
        f"• Last lookup: {_ai_failure_note()}\n"
        + (
            f"• Gemini models seen: "
            f"{', '.join(_GEMINI_STATE.get('available') or [])[:120] or 'not resolved yet'}\n"
            if GEMINI_API_KEY else ""
        )
        + "\n"
        "• It runs automatically the moment a claim hits a security question: "
        "the likely answers arrive with tap-to-submit buttons.\n"
        "• `/ai <question>` — look one up right now.\n\n"
        "_A provider key is required (`PERPLEXITY_API_KEY`, `OPENAI_API_KEY`, "
        "`GEMINI_API_KEY` or `TAVILY_API_KEY`). With none set the assist stays "
        "off and the bot behaves exactly as before._"
    )

def set_pending_ai(chat_str, code, provider, answers):
    store = load_json(PENDING_PROMPT_FILE)
    bucket = list(store.get(str(chat_str), []))
    changed = False
    for entry in bucket:
        if isinstance(entry, dict) and entry.get("code") == code:
            entry["ai"] = {
                "provider": provider,
                "answers": list(answers),
                "ts": time.time(),
            }
            changed = True
    if changed:
        store[str(chat_str)] = bucket
        save_json(PENDING_PROMPT_FILE, store)

def ai_answer_keyboard(code, answers, submitted=None):
    rows = []
    for idx, answer in enumerate(answers):
        prefix = "✅" if submitted is not None and idx == submitted else "💡"
        rows.append([{
            "text": f"{prefix} {answer}"[:60],
            "callback_data": f"aians_{idx}_{code}",
        }])
    return {"inline_keyboard": rows} if rows else None

async def _ai_post_suggestions(chat_id, chat_str, code, question, provider, answers, elapsed):
    set_pending_ai(chat_str, code, provider, answers)
    label = _AI_PROVIDER_LABELS.get(provider, provider)
    tail = f" · {elapsed:.1f}s" if AI_SHOW_LATENCY else ""
    lines = [
        f"🤖 *AI answer assist* (via {label}{tail})",
        "",
        f"Question: \"{question}\"",
        "",
        "Likely answers — *tap one* to submit it instantly:",
    ]
    lines += [f"{idx}. `{answer}`" for idx, answer in enumerate(answers, 1)]
    lines += [
        "",
        "_The AI is only a suggestion — type a different answer yourself at any "
        "time and it will be submitted instead._",
    ]
    await send_telegram(
        chat_id, "\n".join(lines), reply_markup=ai_answer_keyboard(code, answers)
    )

async def assist_security_question(chat_id, chat_str, code, question):
    if not _ai_enabled():
        return
    question = str(question or "").strip()
    if not question:
        return

    provider, answers, elapsed = None, [], 0.0
    try:
        provider, answers, elapsed = await asyncio.wait_for(
            ai_answer_candidates(question), timeout=AI_DEADLINE + 2.0
        )
    except Exception as e:  # noqa: BLE001
        print(f"[ai] fast pass failed: {e}", flush=True)
    if answers:
        await _ai_post_suggestions(
            chat_id, chat_str, code, question, provider, answers, elapsed
        )
        return

    if AI_LATE_DEADLINE > AI_DEADLINE:
        try:
            provider, answers, elapsed = await asyncio.wait_for(
                ai_answer_candidates(question, late=True),
                timeout=AI_LATE_DEADLINE + 2.0,
            )
        except Exception as e:  # noqa: BLE001
            print(f"[ai] late pass failed: {e}", flush=True)
            provider, answers, elapsed = None, [], 0.0
        if answers:
            if _pending_question_open(chat_str, code):
                await _ai_post_suggestions(
                    chat_id, chat_str, code, question, provider, answers, elapsed
                )
            return

    if AI_NOTIFY_FAILURE and _pending_question_open(chat_str, code):
        await send_telegram(
            chat_id,
            "🤖 *AI answer assist* — no suggestion came back.\n\n"
            f"• Last lookup: {_ai_failure_note()}\n"
            f"• Budgets: fast `{AI_DEADLINE:g}s`, late `{AI_LATE_DEADLINE:g}s`.\n\n"
            "_The question is still open — answer it as usual._",
        )

# ---------------------------------------------------------------------------
# Telegram helpers
# ---------------------------------------------------------------------------
async def send_telegram(chat_id, text, reply_markup=None, parse_mode="Markdown"):
    if not chat_id or not TELEGRAM_BOT_TOKEN:
        return None
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {"chat_id": chat_id, "text": text}
    if parse_mode:
        payload["parse_mode"] = parse_mode
    if reply_markup:
        payload["reply_markup"] = reply_markup
    tg_pacer = _pacer_for("tg:" + str(chat_id), TG_RATE, TG_RATE_BURST)
    for attempt in range(3):
        await tg_pacer.acquire()
        try:
            res = await _TG_CLIENT.post(url, json=payload)
            if res.status_code == 200:
                return res.json().get("result", {}).get("message_id")
            if res.status_code == 429:
                wait = 1.0
                try:
                    wait = float(res.json().get("parameters", {}).get("retry_after", 1.0))
                except Exception:  # noqa: BLE001
                    pass
                if attempt < 2:
                    await asyncio.sleep(min(wait, 5.0) + 0.05)
                    continue
                print(f"[tg] flood control 429 persisting for {chat_id}", flush=True)
                return None
            body = res.text.lower()
            if attempt == 0 and ("parse" in body or "entit" in body):
                payload.pop("parse_mode", None)
                continue
            return None
        except Exception as e:  # noqa: BLE001
            if attempt < 2:
                continue
            print(f"[tg] send error to {chat_id}: {e}", flush=True)
            return None
    return None

async def broadcast_to_channel(text):
    if not TELEGRAM_CHANNEL_ID:
        return
    await send_telegram(TELEGRAM_CHANNEL_ID, text)

async def announce_channel(text):
    if not get_channel_announce():
        return
    await broadcast_to_channel(text)

def get_admin_claim_targets():
    targets = []
    if ADMIN_CHAT_ID:
        targets.append(ADMIN_CHAT_ID)
        for linked in get_linked_accounts(ADMIN_CHAT_ID):
            linked = str(linked)
            if linked not in targets:
                targets.append(linked)
    return targets

async def answer_callback_query(callback_query_id, text="", show_alert=False):
    if not TELEGRAM_BOT_TOKEN:
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/answerCallbackQuery"
    try:
        await _TG_CLIENT.post(
            url, json={"callback_query_id": callback_query_id, "text": text, "show_alert": show_alert}
        )
    except Exception as e:  # noqa: BLE001
        print(f"[tg] callback answer error: {e}", flush=True)

_BOT_USERNAME_CACHE = {"username": "", "fetched_at": 0.0}

async def get_bot_username(force=False):
    """Return the bot @username, cached via a direct getMe call on _TG_CLIENT."""
    cached = str(_BOT_USERNAME_CACHE.get("username") or "")
    if cached and not force:
        return cached
    if not TELEGRAM_BOT_TOKEN:
        return cached
    try:
        res = await _TG_CLIENT.get(f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getMe")
        if res.status_code == 200:
            uname = str((res.json().get("result") or {}).get("username") or "").strip().lstrip("@")
            if uname:
                _BOT_USERNAME_CACHE["username"] = uname
                _BOT_USERNAME_CACHE["fetched_at"] = time.time()
                return uname
    except Exception as e:  # noqa: BLE001
        print(f"[tg] getMe error: {e}", flush=True)
    return cached

async def edit_message_text(chat_id, message_id, text, reply_markup=None, parse_mode="Markdown"):
    if not TELEGRAM_BOT_TOKEN:
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/editMessageText"
    payload = {
        "chat_id": chat_id,
        "message_id": message_id,
        "text": text,
        "reply_markup": reply_markup,
    }
    if parse_mode:
        payload["parse_mode"] = parse_mode
    for attempt in range(2):
        try:
            res = await _TG_CLIENT.post(url, json=payload)
            if res.status_code == 200:
                return
            if attempt == 0 and ("parse" in res.text.lower() or "entit" in res.text.lower()):
                payload.pop("parse_mode", None)
                continue
            return
        except Exception as e:  # noqa: BLE001
            if attempt == 0:
                continue
            print(f"[tg] edit error: {e}", flush=True)

async def perform_ocr_on_image(image_bytes):
    try:
        files = {"file": ("screenshot.jpg", image_bytes, "image/jpeg")}
        data = {"apikey": OCR_API_KEY, "language": "eng", "isOverlayRequired": False}
        async with httpx.AsyncClient(timeout=15.0) as client:
            res = await client.post(
                "https://api.ocr.space/parse/image", files=files, data=data
            )
        if res.status_code == 200:
            parsed = res.json().get("ParsedResults", [])
            if parsed:
                return parsed[0].get("ParsedText", "")
    except Exception as e:  # noqa: BLE001
        print(f"[ocr] error: {e}", flush=True)
    return ""

# ---------------------------------------------------------------------------
# Keyboards
# ---------------------------------------------------------------------------
def build_control_keyboard(chat_str, is_admin):
    active_slot = get_active_slot(chat_str)
    max_slots = get_max_slots(chat_str)

    rows = [[], [], [], []]
    for i in range(1, max_slots + 1):
        s_str = str(i)
        icon = "✅" if is_slot_active_state(chat_str, s_str) else "❌"
        label = f"📌 S{i}" if s_str == active_slot else f"{icon} {i}"
        btn = {"text": label, "callback_data": f"slot_{i}"}
        if i <= 5:
            rows[0].append(btn)
        elif i <= 10:
            rows[1].append(btn)
        elif i <= 15:
            rows[2].append(btn)
        else:
            rows[3].append(btn)

    keyboard = [rows[0], rows[1]]
    for extra in (rows[2], rows[3]):
        if extra:
            keyboard.append(extra)

    keyboard.extend([
        [
            {"text": "💎 Subscription", "callback_data": "sub:status"},
            {"text": "👥 My Accounts", "callback_data": "btn_my_accounts"},
        ],
        [
            {"text": "💰 Portfolio", "callback_data": "btn_portfolio"},
        ],
        [
            {"text": "🩺 Accounts Health", "callback_data": "btn_health"},
            {"text": "🔐 Login (OTP)", "callback_data": "btn_login_help"},
        ],
        [
            {"text": "🔄 Refresh", "callback_data": "btn_status"},
            {"text": "📖 Guide / Help", "callback_data": "btn_guide"},
        ],
    ])

    if is_admin:
        keyboard.insert(0, [
            {"text": "👑 Admin Command Center", "callback_data": "adm:refresh"}
        ])
        keyboard.insert(len(keyboard) - 1, [
            {"text": "🛡 Admin Stats", "callback_data": "btn_admin_stats"},
            {"text": "🧪 Burner Panel", "callback_data": "btn_burner_menu"},
        ])
        keyboard.insert(len(keyboard) - 1, [
            {"text": "🔗 Linked Accounts", "callback_data": "btn_linked_menu"},
            {"text": "🔑 Invites", "callback_data": "btn_invites_menu"},
        ])
        keyboard.append([
            {"text": "⏸️ Pause", "callback_data": "btn_pause"},
            {"text": "▶️ Resume", "callback_data": "btn_resume"},
        ])
        chan_on = get_channel_announce()
        keyboard.append([
            {"text": f"📣 Channel: {'ON' if chan_on else 'OFF'}",
             "callback_data": "btn_toggle_channel"},
        ])
    return {"inline_keyboard": keyboard}

def build_accounts_keyboard(chat_str):
    tokens_db = load_json(TOKENS_FILE).get(str(chat_str), {})
    max_slots = get_max_slots(chat_str)
    rows, row = [], []
    for i in range(1, max_slots + 1):
        s_str = str(i)
        icon = "✅" if is_slot_active_state(chat_str, s_str) else "❌"
        phone_label = tokens_db.get(s_str, {}).get("phone")
        label = f"{icon} S{i}: {phone_label}" if phone_label else f"{icon} S{i} (Empty)"
        row.append({"text": label, "callback_data": f"toggle_acc_{i}"})
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([
        {"text": "🔄 Refresh Phones", "callback_data": "btn_refresh_phones"},
        {"text": "🔙 Main Menu", "callback_data": "btn_main_menu"},
    ])
    return {"inline_keyboard": rows}

def build_admin_burner_keyboard():
    return {"inline_keyboard": [
        [{"text": "🧪 Test Code (send /test CODE)", "callback_data": "burner_info"}],
        [{"text": "🔙 Back to Main Menu", "callback_data": "btn_main_menu"}],
    ]}

def build_admin_linked_keyboard():
    return {"inline_keyboard": [
        [{"text": "🔙 Back to Main Menu", "callback_data": "btn_main_menu"}],
    ]}

def build_admin_invites_keyboard():
    return {"inline_keyboard": [
        [{"text": "➕ Generate Invite Code", "callback_data": "btn_gen_invite"}],
        [{"text": "📋 List Whitelist", "callback_data": "btn_list_whitelist"}],
        [{"text": "🔙 Back to Main Menu", "callback_data": "btn_main_menu"}],
    ]}

# ---------------------------------------------------------------------------
# Claim core - hedged single-slot claim
# ---------------------------------------------------------------------------
def _retry_after_seconds(res, default=1.0):
    if res is None:
        return default
    raw = res.headers.get("Retry-After") or res.headers.get("retry-after")
    if not raw:
        return default
    raw = str(raw).strip()
    try:
        return max(0.0, float(raw))
    except ValueError:
        pass
    try:
        when = email.utils.parsedate_to_datetime(raw)
        if when is not None:
            if when.tzinfo is None:
                when = when.replace(tzinfo=datetime.timezone.utc)
            delta = (when - datetime.datetime.now(datetime.timezone.utc)).total_seconds()
            return max(0.0, delta)
    except Exception:  # noqa: BLE001
        pass
    return default

async def _raw_post(client, url, payload, headers, cookies):
    await _acquire_claim(_CLAIM_SCOPE.get())
    async with _REQUEST_SEM:
        try:
            res = await client.post(url, json=payload, headers=headers, cookies=cookies or None)
            if res.status_code == 407:
                spawn_bg(_notify_proxy_error(f"HTTP 407 Proxy Authentication Required at {url}"))
            if LOG_RAW_CLAIM:
                try:
                    print(
                        f"[claim-raw] {res.status_code} {url} -> {res.text[:500]}",
                        flush=True,
                    )
                except Exception:  # noqa: BLE001
                    pass
            return res, _safe_json(res)
        except Exception as e:
            err_str = str(e)
            if "proxy" in err_str.lower() or "connect" in err_str.lower() or "407" in err_str:
                spawn_bg(_notify_proxy_error(err_str))
            raise

async def _hedged_post(client, url, payload, headers, cookies, n):
    n = max(1, int(n))
    if n == 1:
        return await _raw_post(client, url, payload, headers, cookies)

    async def one(delay):
        if delay > 0:
            await asyncio.sleep(delay)
        return await _raw_post(client, url, payload, headers, cookies)

    tasks = [
        asyncio.create_task(one(random.uniform(0.0, 0.08) if idx else 0.0))
        for idx in range(n)
    ]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    best = None
    for item in results:
        if isinstance(item, BaseException) or item is None:
            continue
        res, body = item
        if res.status_code in (200, 201):
            return res, body
        if best is None:
            best = (res, body)
    if best is not None:
        return best
    return None, {"message": "network error"}

async def _apply_cart(client, headers, cookies, cart_info, code):
    cart_id = (cart_info or {}).get("cart_id")
    if not cart_id:
        return ""
    vendor_id = (cart_info or {}).get("vendor_id")
    payload = {"cart_id": cart_id, "promo_codes": [code]}
    if vendor_id:
        payload["vendor_id"] = vendor_id
    try:
        res = await client.post(
            "https://api.chowdeck.com/customer/discount/apply",
            json=payload,
            headers=headers,
            cookies=cookies or None,
        )
        return f"\nCart: `{res.status_code}` {res.text[:120]}"
    except Exception as e:  # noqa: BLE001
        return f"\nCart apply error: `{e}`"

async def claim_slot_worker(client, chat_id, slot_id, token_data, code, carts_db, lockouts_db, specific_answer=None, deadline=None, start_delay=0.0):
    chat_str = str(chat_id)
    slot_key = str(slot_id)

    _CLAIM_SCOPE.set(chat_str)

    if not is_slot_active_state(chat_str, slot_key):
        return {"slot": slot_key, "status": 0, "response": {"message": "skipped (inactive)"}}

    token = (token_data or {}).get("token")
    if not token:
        return {"slot": slot_key, "status": 0, "response": {"message": "skipped (no token)"}}

    if _token_needs_refresh(token_data):
        start_token_refresh(chat_str, slot_key, token_data)

    lockout_key = f"{chat_str}_{slot_key}"
    if not specific_answer and time.time() < lockouts_db.get(lockout_key, 0):
        return {"slot": slot_key, "status": 429, "response": {"message": "locked out"}}

    cookies = (token_data or {}).get("cookies", {})
    headers = chow_headers(token)
    url = f"https://api.chowdeck.com/customer/promo-code/{code}"

    if specific_answer:
        payload = {"code": code, "answer": specific_answer, "security_answer": specific_answer}
    else:
        payload = {"code": code, "answer": "", "security_answer": ""}

    if deadline is None:
        deadline = time.time() + CLAIM_WINDOW_SECONDS

    if start_delay and start_delay > 0:
        await asyncio.sleep(start_delay)

    last_res, last_json = None, {}
    rate_limited = False
    refreshed = False
    for attempt in range(CLAIM_MAX_ATTEMPTS):
        if time.time() >= deadline:
            break
        try:
            res, body = await _hedged_post(client, url, payload, headers, cookies, HEDGE_REQUESTS)
        except Exception as e:  # noqa: BLE001
            res, body = None, {"message": str(e)}

        if res is not None:
            last_res, last_json = res, body
            if res.status_code in (200, 201):
                break
            if res.status_code in (401, 403) and not refreshed and _refresh_allowed(token_data):
                refreshed = True
                new_token = await refresh_slot_token(chat_str, slot_key, token_data, force=True)
                if new_token:
                    token = new_token
                    token_data = {**token_data, "token": new_token}
                    headers = chow_headers(token)
                    continue
            msg = str(body.get("message", "")).lower()
            data_obj = body.get("data", {}) if isinstance(body.get("data"), dict) else {}
            sub_code = str(data_obj.get("code", ""))
            if res.status_code == 429:
                rate_limited = True
                wait = _retry_after_seconds(res)
                await _claim_backoff(_CLAIM_SCOPE.get(), wait)
                if wait >= 1.5:
                    break
            congested = (
                res.status_code in (429, 500, 502, 503, 504)
                or sub_code == "claim_busy"
                or "high demand" in msg
                or "try again" in msg
                or "server error" in msg
            )
            if not congested:
                break
        await asyncio.sleep(random.uniform(0.04, 0.14) * (attempt + 1))

    if last_res is None:
        return {"slot": slot_key, "status": 500, "response": {"message": "request failed"}}

    status = last_res.status_code
    msg_text = str(last_json.get("message", "")).lower()
    data_obj = last_json.get("data", {}) if isinstance(last_json.get("data"), dict) else {}

    if not specific_answer:
        question = data_obj.get("security_question") or data_obj.get("question")
        hard_fail = any(
            token_ in msg_text
            for token_ in ("does not exist", "invalid", "expired", "used", "high demand")
        )
        needs_prompt = bool(question) or (status in (400, 422) and not hard_fail)
        if needs_prompt:
            if not question:
                question = last_json.get("message") or "Security question required for this code."
            return {
                "slot": slot_key,
                "status": status,
                "needs_prompt": True,
                "question": str(question)[:300],
                "response": last_json,
            }

    if not specific_answer and "too many failed" in msg_text:
        lockouts_db[lockout_key] = time.time() + 900
        save_json(LOCKOUT_FILE, lockouts_db)
        return {"slot": slot_key, "status": status, "response": last_json,
                "message": "locked out after repeated failures"}

    cart_suffix = ""
    if status in (200, 201):
        cart_suffix = await _apply_cart(
            client, headers, cookies, carts_db.get(chat_str, {}).get(slot_key, {}), code
        )
        record_portfolio_win(chat_str, code, slot_key, amount=2000)

    return {
        "slot": slot_key,
        "status": status,
        "response": last_json,
        "cart_str": cart_suffix,
        "needs_prompt": False,
        "rate_limited": rate_limited,
    }

async def execute_burner_test(chat_id, code):
    chat_str = str(chat_id)
    token_data = get_burner_credentials(chat_str)
    token = token_data.get("token")
    if not token:
        return "❌ Burner account token not configured. Use `/setburnertoken` first."

    cookies = token_data.get("cookies", {})
    headers = chow_headers(token)
    url = f"https://api.chowdeck.com/customer/promo-code/{code}"
    payload = {"code": code, "answer": "", "security_answer": ""}
    try:
        res, body = await _hedged_post(_CD_CLIENT, url, payload, headers, cookies, 1)
        if res is None:
            return "❌ Burner test failed: no response from Chowdeck."
        cart_suffix = ""
        if res.status_code in (200, 201):
            cart_suffix = await _apply_cart(_CD_CLIENT, headers, cookies, get_burner_cart(chat_str), code)
        return (
            f"🧪 *Burner test for* `{code}`\n"
            f"Status: `{res.status_code}`\n"
            f"Response: `{json.dumps(body)[:400]}`{cart_suffix}"
        )
    except Exception as e:  # noqa: BLE001
        return f"❌ Burner test error: {e}"

# ---------------------------------------------------------------------------
# Code extraction / dedupe
# ---------------------------------------------------------------------------
_code_queue = asyncio.Queue(maxsize=5000)
loop_ref = None

_recent_lock = threading.Lock()
_recent_codes = {}

def reserve_code(code, ttl=180):
    now = time.time()
    with _recent_lock:
        for k in [k for k, v in _recent_codes.items() if now - v > ttl]:
            _recent_codes.pop(k, None)
        if code in _recent_codes:
            return False
        _recent_codes[code] = now
    return True

_AMOUNT_RE = re.compile(r"^(?:[N\u20a6#]?\d+)(?:\.\d+)?[KM]?$", re.IGNORECASE)
_CLOCK_RE = re.compile(r"^\d{1,2}(?:AM|PM)$", re.IGNORECASE)

def _is_paste_code_token(raw):
    if not raw or not any(c.isalpha() for c in raw):
        return False
    if _AMOUNT_RE.match(raw) or _CLOCK_RE.match(raw):
        return False
    has_digit = any(c.isdigit() for c in raw)
    if has_digit:
        return True
    if raw == raw.upper():
        return len(raw) >= 5
    return len(raw) >= 10

def extract_candidate_codes(text, min_len=5, require_caps=False, paste_mode=False):
    tokens = re.findall(r"[A-Za-z0-9]+", text or "")
    solo_mixed = (
        paste_mode
        and not require_caps
        and len(tokens) == 1
        and tokens[0].isalpha()
        and tokens[0] != tokens[0].upper()
        and tokens[0] != tokens[0].lower()
    )
    out = []
    for raw in tokens:
        if require_caps and (not any(c.isalpha() for c in raw) or raw != raw.upper()):
            continue
        if paste_mode and not solo_mixed and not _is_paste_code_token(raw):
            continue
        if (require_caps or paste_mode) and (_AMOUNT_RE.match(raw) or _CLOCK_RE.match(raw)):
            continue
        cleaned = robust_clean_code(raw)
        if not (min_len <= len(cleaned) <= 24):
            continue
        if cleaned in _IGNORE_TOKENS or cleaned.startswith("INVITE"):
            continue
        if cleaned.isdigit():
            continue
        out.append(cleaned)
    return list(dict.fromkeys(out))

def strong_code_signal(text):
    for raw in re.findall(r"[A-Za-z0-9]+", text or ""):
        if not _is_paste_code_token(raw):
            continue
        cleaned = robust_clean_code(raw)
        if not (5 <= len(cleaned) <= 24):
            continue
        if cleaned in _IGNORE_TOKENS or cleaned.startswith("INVITE") or cleaned.isdigit():
            continue
        if any(ch.isdigit() for ch in cleaned) or raw == raw.upper():
            return True
    return False

def format_slot_range(slots):
    vals = sorted({int(s) for s in slots if str(s).isdigit()})
    if not vals:
        return "Slots"
    if len(vals) == 1:
        return f"Slot {vals[0]}"
    if vals == list(range(vals[0], vals[-1] + 1)):
        return f"Slots {vals[0]}-{vals[-1]}"
    return "Slots " + ", ".join(map(str, vals))

def _to_int(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return None

# ---------------------------------------------------------------------------
# Claim orchestration
# ---------------------------------------------------------------------------
ACK_PROCESSING = "🔍 Processing personal code `{code}` across your active slots..."
ACK_PROCESSING_MIRROR = "🔗 *[Mirrored Admin Code]* Processing code `{code}` across secondary slots..."
ACK_ANSWER = (
    "⚡ *Emergency Answer Captured!* Blasting `{answer}` instantly across your "
    "active slots for `{code}`..."
)
ACK_ANSWER_MIRROR = (
    "🔗 *[Mirrored Admin Answer]* Blasting `{answer}` instantly across your "
    "secondary slots for `{code}`..."
)

def _safe_resp_text(resp_data):
    try:
        text = json.dumps(resp_data, ensure_ascii=False)
    except (TypeError, ValueError):
        text = str(resp_data)
    return text.replace("`", "'")

async def _claim_and_report(chat_str, code, *, label="Personal Code Target", mirror=False, ack_text=None, specific_answer=None, notify_empty=False, rearm_hint=None):
    chat_str = str(chat_str)
    chat_id = _to_int(chat_str)
    if chat_id is None:
        return {"ok": False, "prompted": False, "results": []}

    if ack_text:
        await send_telegram(chat_id, ack_text)

    tokens_db = load_json(TOKENS_FILE)
    carts_db = load_json(CARTS_FILE)
    lockouts_db = load_json(LOCKOUT_FILE)

    user_slots = tokens_db.get(chat_str, {}) or {}
    pending = [
        (str(sid), td) for sid, td in user_slots.items()
        if (td or {}).get("token") and is_slot_active_state(chat_str, str(sid))
    ]
    if not pending:
        if notify_empty and not mirror:
            await send_telegram(
                chat_id,
                "❌ No enabled accounts to claim with. Add a token with `/settoken <token>` "
                "and make sure the slot is ✅ enabled.",
            )
        return {"ok": False, "prompted": False, "results": []}

    head = "🔗 *[Mirrored]* " if mirror else ""
    deadline = time.time() + CLAIM_WINDOW_SECONDS
    tasks = [
        asyncio.create_task(
            claim_slot_worker(_CD_CLIENT, chat_id, sid, td, code, carts_db,
                              lockouts_db, specific_answer, deadline,
                              start_delay=idx * SLOT_STAGGER_SECONDS)
        )
        for idx, (sid, td) in enumerate(pending)
    ]

    collected = []
    prompt_slots = []
    congested_slots = []
    auth_failed_slots = []
    question = None
    state = {"sent": False}

    async def flush_prompt():
        await asyncio.sleep(0.12)
        if state["sent"] or not prompt_slots:
            return
        state["sent"] = True
        slot_range_str = format_slot_range(prompt_slots)
        prompt_msg = (
            f"{head}🔒 *Security Question Detected for `{code}` ({slot_range_str})!*\n"
            f"Question: *\"{question}\"*\n\n"
            f"⚡ *Type the answer right here in chat* to respond!"
        )
        msg_id = await send_telegram(chat_id, prompt_msg)
        add_or_update_pending(chat_str, {
            "code": code,
            "question": question,
            "slots": list(prompt_slots),
            "ts": time.time(),
            "msg_id": msg_id,
        })
        if _ai_enabled() and question:
            spawn_bg(assist_security_question(chat_id, chat_str, code, str(question)))

    for fut in asyncio.as_completed(tasks):
        try:
            res = await fut
        except Exception as e:  # noqa: BLE001
            res = {"slot": "?", "status": 500, "response": {"message": str(e)}}
        if not isinstance(res, dict):
            continue
        status = res.get("status")
        if status == 0:
            continue
        slot = res.get("slot")
        collected.append({"slot": slot, "status": status,
                          "response": res.get("response", {})})

        if res.get("needs_prompt"):
            if question is None:
                question = str(res.get("question") or "Security question required.")
            if str(slot) not in prompt_slots:
                prompt_slots.append(str(slot))
            if not state["sent"]:
                asyncio.create_task(flush_prompt())
            continue

        resp_data = res.get("response", {})
        msg_lower = str(resp_data.get("message", "")).lower() if isinstance(resp_data, dict) else ""
        cart_suffix = res.get("cart_str", "")
        if status in (401, 403):
            auth_failed_slots.append(str(slot))
            continue
        if status in (429, 500, 502, 503, 504) or "high demand" in msg_lower:
            congested_slots.append(str(slot))
            continue
        summary_msg = (
            f"{head}🎯 *{label}:* `{code}` (Slot {slot})\n"
            f"Status: `{status}`\n"
            f"Response: `{_safe_resp_text(resp_data)}`{cart_suffix}"
        )
        await send_telegram(chat_id, summary_msg)

    if congested_slots:
        slot_range_str = format_slot_range(congested_slots)
        await send_telegram(
            chat_id,
            f"{head}⚠️ *{label}:* `{code}` — congested: {slot_range_str}\n"
            f"Status: `429/5xx (Server congested)`\n"
            f"💡 Chowdeck throttled those slots; burst retries already completed. "
            f"Any slot that claimed successfully is reported above.",
        )

    if auth_failed_slots:
        slot_range_str = format_slot_range(auth_failed_slots)
        await send_telegram(
            chat_id,
            f"{head}🔑 *{label}:* `{code}` — not signed in: {slot_range_str}\n"
            f"💡 Those slots need a fresh session. Sign in with `/login <phone>` "
            f"(bot-owned token, auto-refreshed) or paste a new token with "
            f"`/settoken`.",
        )

    if prompt_slots and not state["sent"]:
        await flush_prompt()

    ok = any(r["status"] in (200, 201) for r in collected)
    if rearm_hint and not ok and not prompt_slots:
        if any(
            r["status"] in (400, 401, 422)
            and any(w in str(r["response"].get("message", "")).lower()
                    for w in ("answer", "question", "incorrect", "wrong"))
            for r in collected
            if isinstance(r.get("response"), dict)
        ):
            add_or_update_pending(chat_str, {
                "code": code,
                "question": rearm_hint,
                "slots": [],
                "ts": time.time(),
            })

    return {"ok": ok, "prompted": bool(prompt_slots), "results": collected}

async def claim_code_global(raw_code, announce=True):
    code = robust_clean_code(raw_code)
    if not code or len(code) < 4:
        return
    if not get_bot_active():
        return
    if not reserve_code(code):
        return

    tokens_db = load_json(TOKENS_FILE)
    targets = [c for c in get_admin_claim_targets() if tokens_db.get(c)]

    announce_text = (
        f"🚨 *New Chowdeck code detected!*\n\nCode: `{code}`\n"
        f"⚡ *Rush to your bot now — it will not wait.*"
    )
    announce_task = (
        asyncio.create_task(announce_channel(announce_text)) if announce else None
    )

    try:
        if targets:
            async def run_admin(c_str):
                mirror = str(c_str) != ADMIN_CHAT_ID
                try:
                    await _claim_and_report(
                        c_str, code,
                        label="Code Target",
                        mirror=mirror,
                        ack_text=(
                            ACK_PROCESSING_MIRROR.format(code=code) if mirror
                            else ACK_PROCESSING.format(code=code)
                        ),
                        notify_empty=not mirror,
                    )
                except Exception as e:  # noqa: BLE001
                    print(f"[claim] admin target {c_str} error: {e}", flush=True)

            await asyncio.gather(*(run_admin(c) for c in targets))
        elif ADMIN_CHAT_ID:
            await send_telegram(
                _to_int(ADMIN_CHAT_ID),
                f"🚨 Code `{code}` detected on X, but you have no configured slots.\n"
                f"Add a token with `/settoken <token>` to auto-claim future codes.",
            )
    finally:
        if announce_task is not None:
            await announce_task

async def claim_code_for_chat(chat_str, raw_code):
    chat_str = str(chat_str)
    code = robust_clean_code(raw_code)
    if not code or len(code) < 4:
        await send_telegram(_to_int(chat_str), "⚠️ That does not look like a valid promo code.")
        return

    is_admin = is_admin_chat(chat_str)
    if is_admin:
        await announce_channel(
            f"🚨 *New Chowdeck code detected!*\n\nCode: `{code}`\n"
            f"⚡ *Rush to your bot now — it will not wait.*"
        )

    targets = [chat_str]
    if is_admin:
        for linked in get_linked_accounts(chat_str):
            if linked not in targets:
                targets.append(linked)

    for c_str in targets:
        mirror = c_str != chat_str
        await _claim_and_report(
            c_str, code,
            label="Personal Code Target",
            mirror=mirror,
            ack_text=(
                ACK_PROCESSING_MIRROR.format(code=code) if mirror
                else ACK_PROCESSING.format(code=code)
            ),
            notify_empty=not mirror,
        )

async def handle_answer(chat_str, answer_text, pending_entry):
    chat_str = str(chat_str)
    answer_text = str(answer_text).strip()
    code = (pending_entry or {}).get("code")
    if not answer_text or not code:
        return

    is_admin = is_admin_chat(chat_str)

    targets = [chat_str]
    if is_admin:
        for linked in get_linked_accounts(chat_str):
            if linked not in targets:
                targets.append(linked)

    for c_str in targets:
        mirror = c_str != chat_str
        await _claim_and_report(
            c_str, code,
            label="Code Target",
            mirror=mirror,
            ack_text=(
                ACK_ANSWER_MIRROR.format(answer=answer_text, code=code) if mirror
                else ACK_ANSWER.format(answer=answer_text, code=code)
            ),
            specific_answer=answer_text,
            notify_empty=not mirror,
            rearm_hint=(pending_entry or {}).get("question") or "Security question required.",
        )

async def handle_ai_answer_callback(cq_id, chat_id, msg_id, chat_str, action):
    chat_str = str(chat_str)
    parts = action.split("_", 2)
    if len(parts) < 3:
        await answer_callback_query(cq_id, "That suggestion expired.")
        return
    try:
        idx = int(parts[1])
    except (TypeError, ValueError):
        await answer_callback_query(cq_id, "That suggestion expired.")
        return
    code = parts[2]

    entry = next(
        (e for e in list_pending(chat_str) if (e or {}).get("code") == code),
        None,
    )
    answers = list(((entry or {}).get("ai") or {}).get("answers") or [])
    if not entry or idx < 0 or idx >= len(answers):
        await answer_callback_query(cq_id, "That question is no longer open.")
        return
    answer = str(answers[idx]).strip()
    if not answer:
        await answer_callback_query(cq_id, "Empty suggestion.")
        return

    entry = pop_pending(chat_str, code=code) or entry
    await answer_callback_query(cq_id, f"Submitting: {answer[:40]}")
    try:
        await edit_message_text(
            chat_id, msg_id,
            f"🤖 *AI answer assist*\n\n"
            f"Question: \"{entry.get('question', '')}\"\n\n"
            f"✅ Submitting: `{answer}`",
            reply_markup=ai_answer_keyboard(code, answers, submitted=idx),
        )
    except Exception:  # noqa: BLE001
        pass
    await handle_answer(chat_str, answer, entry)

async def worker():
    while True:
        try:
            item = await _code_queue.get()
        except asyncio.CancelledError:
            raise
        try:
            kind, payload = item
            if kind == "global":
                await claim_code_global(payload)
            elif kind == "isolated":
                c_str, code = payload
                await claim_code_for_chat(c_str, code)
        except Exception as e:  # noqa: BLE001
            print(f"[worker] error: {e}", flush=True)
        finally:
            _code_queue.task_done()

async def process_text_global(text, require_caps=True):
    codes = extract_candidate_codes(text, min_len=5, require_caps=require_caps)
    for code in codes:
        try:
            _code_queue.put_nowait(("global", code))
        except asyncio.QueueFull:
            print("[queue] full, dropping code", flush=True)
    return codes

async def process_text_isolated(chat_str, text):
    codes = extract_candidate_codes(text, min_len=4, paste_mode=True)
    for code in codes:
        try:
            _code_queue.put_nowait(("isolated", (str(chat_str), code)))
        except asyncio.QueueFull:
            print("[queue] full, dropping code", flush=True)

# ---------------------------------------------------------------------------
# HTTP webhook server
# ---------------------------------------------------------------------------
class WebhookHandler(BaseHTTPRequestHandler):
    server_version = "ChowdeckBridge/2.0"
    protocol_version = "HTTP/1.1"

    def _authorized(self):
        if not WEBHOOK_SECRET:
            return bool(ALLOW_INSECURE_WEBHOOK)
        provided = (self.headers.get("X-Webhook-Secret") or "").strip()
        if not provided:
            auth = self.headers.get("Authorization", "")
            if auth.lower().startswith("bearer "):
                provided = auth[7:].strip()
        return bool(provided) and hmac.compare_digest(provided, WEBHOOK_SECRET)

    def _send_json(self, status, payload):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path in ("/", "/health"):
            self._send_json(200, {"status": "online"})
            return
        if path == "/paystack/callback":
            html = "<html><body style='font-family:sans-serif; text-align:center; padding-top:50px;'><h2>Payment received! Return to Telegram.</h2><p>You can close this window now.</p></body></html>".encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.send_header("Content-Length", str(len(html)))
            self.end_headers()
            self.wfile.write(html)
            return
        if path == "/status":
            if not self._authorized():
                self._send_json(401, {"status": "unauthorized"})
                return
            self._send_json(200, {"status": "online", "active": get_bot_active()})
            return
        self._send_json(404, {"status": "not_found"})

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        if path == "/paystack/webhook":
            sig = self.headers.get("x-paystack-signature", "")
            length = int(self.headers.get("Content-Length", 0))
            body_bytes = self.rfile.read(length) if length > 0 else b""
            if PAYSTACK_SECRET_KEY:
                computed = hmac.new(PAYSTACK_SECRET_KEY.encode("utf-8"), body_bytes, hashlib.sha512).hexdigest()
                if not hmac.compare_digest(computed, sig):
                    print(f"[paystack] webhook invalid signature", flush=True)
                    self._send_json(401, {"status": "invalid_signature"})
                    return
            try:
                ev = json.loads(body_bytes.decode("utf-8"))
                event_type = ev.get("event")
                data = ev.get("data", {})
                ref = data.get("reference")
                meta = data.get("metadata", {})
                uid = meta.get("user_id")
                ptype = meta.get("plan_type")
                print(f"[paystack] webhook event={event_type} ref={ref} status={data.get('status')}", flush=True)
                if event_type == "charge.success":
                    if ref and uid and ptype:
                        fulfill_paystack_txn(ref, str(uid), ptype)
            except Exception as e:
                print(f"[paystack] webhook error: {e}", flush=True)
            self._send_json(200, {"status": "received"})
            return

        if path not in ("/", "/tweet", "/webhook"):
            self._send_json(404, {"status": "not_found"})
            return
        if not self._authorized():
            self._send_json(401, {"status": "unauthorized"})
            return
        try:
            length = int(self.headers.get("Content-Length", 0) or 0)
            raw = self.rfile.read(length).decode("utf-8", "replace") if length else ""
            data = json.loads(raw) if raw else {}
            if not isinstance(data, dict):
                raise ValueError("body must be a JSON object")
        except Exception:
            self._send_json(400, {"status": "bad_request"})
            return

        text = str(data.get("text") or data.get("code") or "").strip()
        if not text:
            self._send_json(400, {"status": "no_text"})
            return
        if loop_ref is not None:
            asyncio.run_coroutine_threadsafe(
                process_text_global(text, require_caps=True), loop_ref
            )
        self._send_json(200, {"status": "ok"})

    def send_error(self, code, message=None, explain=None):
        if message and "Bad request version" in str(message):
            self.close_connection = True
            return
        super().send_error(code, message, explain)

    def log_error(self, fmt, *args):
        try:
            msg = fmt % args if args else str(fmt)
        except Exception:
            msg = str(fmt)
        if "Bad request version" in msg:
            return
        print(f"[webhook] {self.address_string()} - {msg}", flush=True)

    def log_message(self, fmt, *args):
        return

def run_http_server():
    if not WEBHOOK_SECRET and not ALLOW_INSECURE_WEBHOOK:
        print(
            "[http] WEBHOOK_SECRET is NOT set - /status and /tweet (POST) will reject every "
            "request until it is configured. Set the same WEBHOOK_SECRET on the bot and the "
            "bridge service. (ALLOW_INSECURE_WEBHOOK=true disables this check for local tests.)",
            flush=True,
        )
    try:
        server = ThreadingHTTPServer(("0.0.0.0", PORT), WebhookHandler)
    except OSError as e:
        print(f"[http] could not bind port {PORT}: {e}", flush=True)
        return
    server.daemon_threads = True
    print(f"[http] listening on 0.0.0.0:{PORT}", flush=True)
    try:
        server.serve_forever()
    except Exception as e:  # noqa: BLE001
        print(f"[http] server stopped: {e}", flush=True)

# ---------------------------------------------------------------------------
# Telegram menu / command handling
# ---------------------------------------------------------------------------
def build_dashboard_view(chat_str, is_admin=False):
    chat_str = str(chat_str)
    text = menu_text(chat_str)
    kb = build_control_keyboard(chat_str, is_admin)
    return text, kb

async def show_main_dashboard(chat_id, chat_str, message_id=None, is_admin=False):
    chat_str = str(chat_str)
    text, kb = build_dashboard_view(chat_str, is_admin)
    if message_id:
        try:
            await edit_message_text(chat_id, message_id, text, reply_markup=kb)
            return
        except Exception as e:
            if "message is not modified" in str(e).lower():
                return
    await send_telegram(chat_id, text, reply_markup=kb)

def menu_text(chat_str):
    chat_str = str(chat_str)
    max_slots = get_max_slots(chat_str)
    tokens_db = load_json(TOKENS_FILE).get(chat_str, {})
    enabled = sum(1 for i in range(1, max_slots + 1) if is_slot_active_state(chat_str, str(i)))
    return (
        f"🤖 *Chowdeck Multi-Account Sniper (1-{max_slots})*\n\n"
        f"• Active Slot: `Slot {get_active_slot(chat_str)}`\n"
        f"• Configured Slots: `{len(tokens_db)} / {max_slots}`\n"
        f"• Enabled Slots: `{enabled}`\n"
        f"• Mode: `PROMPT` — you supply the security answer on demand\n"
        f"• Phone login: `{'ON' if LOGIN_ENABLED else 'OFF'}` · "
        f"AI assist: `{'ON' if _ai_enabled() else 'OFF'}`\n\n"
        "Pick an option below."
    )

GUIDE_TEXT = (
    "📖 *How this bot works*\n\n"
    "1️⃣ `/settoken <token or cookie string>` — link a Chowdeck account to the active slot.\n"
    "2️⃣ `👥 My Accounts` — toggle slots ✅/❌ and review linked phones.\n"
    "3️⃣ When a promo code drops, the bot tries it on every enabled slot.\n"
    "4️⃣ If a code needs a security answer, the question is relayed to you — "
    "*reply with the answer and it is submitted instantly*. No stored answers are used.\n\n"
    "*Useful commands*\n"
    "• `/code <CODE>` — force a code through now\n"
    "• `/ans <answer>` — force an answer for the newest pending question\n"
    "• `/ans <CODE> <answer>` — answer a specific code\n"
    "• `/pending` — show open questions\n"
    "• `/cancel` — drop open questions\n"
    "• `/announce on|off` — toggle channel code broadcasts (admin)\n"
    "• `/portfolio` — your claim history\n"
    "• `/setcart <cart_id> [vendor_id]` — auto-apply won codes to a cart\n"
    "• `/accounts` — 🩺 live health of every slot (active / expired / empty)\n"
    "• `/refresh` — force a token refresh now\n\n"
    "*🔐 Sign in with a phone number (no more copy-pasting tokens)*\n"
    "• `/login <phone>` — the bot requests a Chowdeck code for that number\n"
    "• send the code back in the chat (or `/otp <code>`) — the bot signs in on "
    "its own and links the token to the active slot, which is then ✅ enabled\n"
    "• `/resendotp` — send a new code · `/cancelotp` — abort\n"
    "• The session is the bot's own, so it never disturbs a login on your "
    "browser, and it is refreshed automatically in the background.\n\n"
    "*🤖 AI answer assist (real-time web search)*\n"
    "• When a claim hits a security question, likely answers arrive with "
    "*tap-to-submit* buttons (Perplexity / OpenAI / Gemini / Tavily).\n"
    "• Two passes: a fast one (3s, lands with the prompt) and, when that is "
    "empty, a longer web-grounded pass (12s) — a late suggestion is still "
    "useful because the question stays open until you answer it.\n"
    "• If both passes come back empty the bot says so, quoting the provider's "
    "own reason, instead of staying silent.\n"
    "• `/ai` — show the AI status (on/off, providers, models, last lookup)\n"
    "• `/ai <question>` — look one up on demand (runs both passes)\n"
    "• It needs one provider key (`PERPLEXITY_API_KEY`, `OPENAI_API_KEY`, "
    "`GEMINI_API_KEY` or `TAVILY_API_KEY`); with no key it simply stays off.\n"
    "• It is only a suggestion: type your own answer any time and that is what "
    "gets submitted."
)

LOGIN_HELP_TEXT = (
    "🔐 *Sign in with a phone number*\n\n"
    "1️⃣ Send `/login <phone>` (e.g. `/login 08031234567`).\n"
    "2️⃣ Chowdeck texts you a code for the *active slot*.\n"
    "3️⃣ Send that code here (a bare 4- or 6-digit message is enough, or "
    "`/otp <code>`).\n"
    "4️⃣ The account is linked, the slot is ✅ enabled, and the token is "
    "refreshed automatically.\n\n"
    "*Why this is safe*: the bot performs its *own* sign-in, exactly like a "
    "second phone. You get an independent session token, so your browser login "
    "is never disturbed and a browser login never kicks the bot out.\n\n"
    "• `/resendotp` — new code · `/cancelotp` — abort\n"
    "• `/accounts` — check which linked accounts are still active"
)

async def refresh_all_phones(chat_str):
    chat_str = str(chat_str)
    tokens_db = load_json(TOKENS_FILE)
    user_slots = tokens_db.get(chat_str, {})
    updated = 0
    for slot_id, s_data in list(user_slots.items()):
        token = (s_data or {}).get("token")
        if not token:
            continue
        phone = await fetch_account_phone(token, (s_data or {}).get("cookies", {}))
        if phone:
            s_data["phone"] = str(phone)[:15]
            updated += 1
    if updated:
        save_json(TOKENS_FILE, tokens_db)
    return updated

# ---------------------------------------------------------------------------
# Batch 6: Channel deep-link alerts, flagged DM 1-tap, auto-claim & proof
# ---------------------------------------------------------------------------
_CLAIM_LINK_COOLDOWN = {}
_AUTO_CLAIM_SEM = asyncio.Semaphore(5)
_DM_SEND_SEM = asyncio.Semaphore(15)

def _safe_deeplink_code(code):
    return re.sub(r"[^A-Za-z0-9_-]", "", str(code or ""))[:58]

def _user_has_active_plan(user):
    if not isinstance(user, dict):
        return False
    if user.get("is_blocked"):
        return False
    pt = user.get("plan_type", "none")
    if pt == "lifetime":
        return True
    exp = user.get("expires_at")
    return bool(exp and exp > time.time())

async def send_channel_code_alert(code, tweet_id=None):
    """Broadcast a detected code to the channel with a deep-link claim button."""
    if not TELEGRAM_CHANNEL_ID or not get_channel_announce():
        return None
    clean_code = robust_clean_code(code) or str(code or "")
    safe_code = _safe_deeplink_code(clean_code)
    if not clean_code or not safe_code:
        return None
    bot_username = await get_bot_username()
    text = (
        f"⚡ *New Chowdeck code detected!*\n\n"
        f"Code: `{clean_code}`\n"
        f"⚡ Tap *Claim in Bot* before it runs out!"
    )
    reply_markup = None
    if bot_username:
        deep_link = f"https://t.me/{bot_username}?start=claim_{safe_code}"
        reply_markup = {"inline_keyboard": [[{"text": "⚡ Claim in Bot", "url": deep_link}]]}
    try:
        return await send_telegram(TELEGRAM_CHANNEL_ID, text, reply_markup=reply_markup)
    except Exception as e:  # noqa: BLE001
        print(f"[x-watcher] channel alert error: {e}", flush=True)
        return None

async def broadcast_dm_drop_alert(code):
    """Flagged: DM every active user a 1-tap 'Claim <code> Now' button."""
    if not ENABLE_DM_DROP_ALERTS:
        return
    clean_code = robust_clean_code(code)
    safe_code = _safe_deeplink_code(clean_code)
    if not clean_code or not safe_code:
        return
    users = load_json(USERS_FILE) or {}
    targets = []
    for chat_str, user in list(users.items()):
        if is_admin_chat(chat_str):
            continue
        if not _user_has_active_plan(user):
            continue
        chat_id = _to_int(chat_str)
        if chat_id is not None:
            targets.append(chat_id)
    if not targets:
        return

    async def _send_dm(chat_id):
        async with _DM_SEND_SEM:
            try:
                await send_telegram(
                    chat_id,
                    f"⚡ *Claim `{clean_code}` Now*",
                    reply_markup={"inline_keyboard": [[
                        {"text": f"⚡ Claim {clean_code} Now",
                         "callback_data": f"claim_now:{safe_code}"}
                    ]]},
                )
            except Exception as e:  # noqa: BLE001
                print(f"[x-watcher] DM drop error {chat_id}: {e}", flush=True)

    await asyncio.gather(*(_send_dm(cid) for cid in targets))

async def auto_claim_for_users(code):
    """Flagged: run the existing claim engine for active users, honouring pause."""
    clean_code = robust_clean_code(code)
    stats = {"users": 0, "claimed": 0, "prompted": 0, "congested": 0, "failed": 0}
    if not clean_code:
        return stats
    tokens_db = load_json(TOKENS_FILE) or {}
    users = load_json(USERS_FILE) or {}
    targets = []
    for chat_str, user in list(users.items()):
        if is_admin_chat(chat_str):
            continue
        if not _user_has_active_plan(user):
            continue
        if not (tokens_db.get(str(chat_str)) or {}):
            continue
        targets.append(str(chat_str))
    stats["users"] = len(targets)
    if not targets:
        return stats

    async def _claim_one(chat_str):
        async with _AUTO_CLAIM_SEM:
            if not get_bot_active():
                return None
            try:
                res = await _claim_and_report(
                    chat_str, clean_code,
                    label="Auto Claim",
                    ack_text=None,
                    notify_empty=False,
                )
                return res if isinstance(res, dict) else {}
            except Exception as e:  # noqa: BLE001
                print(f"[x-watcher] auto claim error {chat_str}: {e}", flush=True)
                return {}

    results = await asyncio.gather(*(_claim_one(c) for c in targets))
    congested_codes = {429, 500, 502, 503, 504}
    for res in results:
        if not isinstance(res, dict):
            continue
        if res.get("ok"):
            stats["claimed"] += 1
        if res.get("prompted"):
            stats["prompted"] += 1
        for row in (res.get("results") or []):
            if not isinstance(row, dict):
                continue
            status = row.get("status")
            body = str(row.get("response") or "").lower()
            if status in (200, 201):
                continue
            if status in congested_codes or "high demand" in body or "congest" in body:
                stats["congested"] += 1
            else:
                stats["failed"] += 1
    return stats

async def send_channel_proof_reply(code, stats):
    """Flagged: aggregate-only claim stats follow-up in the channel."""
    if not ENABLE_CHANNEL_PROOF_REPLY:
        return
    if not TELEGRAM_CHANNEL_ID or not get_channel_announce():
        return
    if not isinstance(stats, dict) or stats.get("users", 0) <= 0:
        return
    clean_code = robust_clean_code(code) or str(code or "")
    text = (
        f"📊 *Claim stats for* `{clean_code}`\n\n"
        f"👥 Users: `{stats.get('users', 0)}`\n"
        f"✅ Claimed: `{stats.get('claimed', 0)}`\n"
        f"⏳ Prompted: `{stats.get('prompted', 0)}`\n"
        f"🚦 Congested: `{stats.get('congested', 0)}`\n"
        f"❌ Failed: `{stats.get('failed', 0)}`"
    )
    try:
        await broadcast_to_channel(text)
    except Exception as e:  # noqa: BLE001
        print(f"[x-watcher] channel proof error: {e}", flush=True)

async def _dispatch_x_code(clean_code, source, tweet_id, tweet_text):
    if not get_bot_active():
        return
    try:
        await claim_code_global(clean_code, announce=False)
    except Exception as e:  # noqa: BLE001
        print(f"[x-watcher] admin claim error {clean_code}: {e}", flush=True)
    if ENABLE_DM_DROP_ALERTS:
        try:
            await broadcast_dm_drop_alert(clean_code)
        except Exception as e:  # noqa: BLE001
            print(f"[x-watcher] dm drop error: {e}", flush=True)
    stats = {"users": 0, "claimed": 0, "prompted": 0, "congested": 0, "failed": 0}
    if ENABLE_AUTO_CLAIM:
        try:
            stats = await auto_claim_for_users(clean_code)
        except Exception as e:  # noqa: BLE001
            print(f"[x-watcher] auto-claim error {clean_code}: {e}", flush=True)
    if ENABLE_CHANNEL_PROOF_REPLY:
        try:
            await send_channel_proof_reply(clean_code, stats)
        except Exception as e:  # noqa: BLE001
            print(f"[x-watcher] proof reply error: {e}", flush=True)

async def on_code_detected(code, source, tweet_id, tweet_text, image_url=None):
    """Called by x_watcher in-process when a new code is extracted."""
    clean_code = robust_clean_code(code)
    if not clean_code:
        return
    if not get_bot_active():
        print(f"[x-watcher] code={clean_code} source={source} paused; skipping", flush=True)
        return
    print(
        f"[x-watcher] detected code={clean_code} source={source} tweet={tweet_id}",
        flush=True,
    )
    try:
        await send_channel_code_alert(clean_code, tweet_id)
    except Exception as e:  # noqa: BLE001
        print(f"[x-watcher] channel alert failed: {e}", flush=True)
    spawn_bg(_dispatch_x_code(clean_code, source, tweet_id, tweet_text))

async def send_admin_alert(text):
    if not ADMIN_CHAT_ID:
        return
    admin_id = _to_int(ADMIN_CHAT_ID)
    if admin_id is None:
        return
    await send_telegram(admin_id, text)

async def handle_deeplink_start(chat_id, chat_str, arg, is_admin=False):
    """Handle /start claim_<CODE> from the channel button deep-link."""
    raw = str(arg or "").strip()
    if not raw.lower().startswith("claim_"):
        return False
    safe_code = raw.split("_", 1)[1] if "_" in raw else ""
    code = robust_clean_code(safe_code)
    if not (4 <= len(code) <= 24) or code in _IGNORE_TOKENS:
        await send_telegram(
            chat_id,
            "⚠️ That claim link is invalid or expired. Send /start to open your dashboard.",
        )
        return True
    now = time.time()
    key = (str(chat_str), code)
    if now - _CLAIM_LINK_COOLDOWN.get(key, 0.0) < 4.0:
        await send_telegram(chat_id, f"⏳ Already claiming `{code}` — hold on a second…")
        return True
    _CLAIM_LINK_COOLDOWN[key] = now
    if len(_CLAIM_LINK_COOLDOWN) > 2000:
        cutoff = now - 60.0
        for k in [k for k, ts in _CLAIM_LINK_COOLDOWN.items() if ts < cutoff]:
            _CLAIM_LINK_COOLDOWN.pop(k, None)
    print(f"[deeplink] claim_{safe_code} from chat {chat_str}", flush=True)
    try:
        _code_queue.put_nowait(("isolated", (str(chat_str), code)))
    except asyncio.QueueFull:
        await send_telegram(chat_id, "⚠️ Claim queue is busy, please try again.")
    return True

async def handle_command(chat_id, chat_str, text, is_admin):
    parts = text.split(" ", 1)
    cmd = parts[0].split("@", 1)[0].lower()
    arg = parts[1].strip() if len(parts) > 1 else ""

    if cmd in ("/start", "/help"):
        if cmd == "/start" and arg.lower().startswith("claim_"):
            if await handle_deeplink_start(chat_id, chat_str, arg, is_admin=is_admin):
                return
        await show_main_dashboard(chat_id, chat_str, is_admin=is_admin)
    elif cmd == "/guide":
        await send_telegram(chat_id, GUIDE_TEXT)
    elif cmd == "/subscribe":
        users = load_json(USERS_FILE)
        u = users.get(str(chat_str), {})
        pt = u.get("plan_type", "none")
        exp = u.get("expires_at")
        exp_str = "Lifetime / None"
        if exp:
            exp_str = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(exp))
        text = (
            "💎 *Subscription Status*\n\n"
            f"• *Current Plan*: `{pt.upper()}`\n"
            f"• *Expires*: `{exp_str}`\n"
            f"• *Monthly Price*: ₦{PAYSTACK_MONTHLY_PRICE_NGN:,}\n"
            f"• *Lifetime VIP Price*: ₦{PAYSTACK_LIFETIME_PRICE_NGN:,}"
        )
        kb = {
            "inline_keyboard": [
                [{"text": f"💳 Pay Monthly (₦{PAYSTACK_MONTHLY_PRICE_NGN:,})", "callback_data": "sub:pay:monthly"}],
                [{"text": f"👑 Pay Lifetime VIP (₦{PAYSTACK_LIFETIME_PRICE_NGN:,})", "callback_data": "sub:pay:lifetime"}],
                [{"text": "🎟️ Redeem Code", "callback_data": "gate:redeem_code"}]
            ]
        }
        await send_telegram(chat_id, text, reply_markup=kb)
        return
    elif cmd == "/redeem":
        if arg:
            # Simulate redeem code execution
            # We can invoke redemption logic or set awaiting promo
            _awaiting_promo[chat_str] = True
            await handle_text_update({
                "message": {
                    "chat": {"id": chat_id},
                    "from": {"id": chat_id, "username": "", "first_name": ""},
                    "text": arg
                }
            })
        else:
            _awaiting_promo[chat_str] = True
            await send_telegram(chat_id, "🎟️ Please send your bonus or gift code in this chat:")
        return
    elif cmd == "/admin":
        if not is_admin:
            await send_telegram(chat_id, "⛔ Admin only.")
            return
        await render_admin_dashboard(chat_id)
        return
    elif False: # old admin panel
        if not is_admin:
            await send_telegram(chat_id, "⛔ Admin only.")
            return
        u, s, c = get_admin_stats()
        await send_telegram(chat_id,
            f"🛡️ *Admin panel*\n\n"
            f"• Bot: {'🟢 active' if get_bot_active() else '⏸️ paused'}\n"
            f"• Channel broadcast: {'📣 ON' if get_channel_announce() else '🔇 OFF'}\n"
            f"• Users: `{u}`\n• Configured slots: `{s}`\n• Carts linked: `{c}`")
    elif cmd == "/geninvite":
        if not is_admin:
            await send_telegram(chat_id, "⛔ Admin only.")
            return
        code_val = "INVITE-" + "".join(random.choices("ABCDEFGHJKLMNPQRSTUVWXYZ23456789", k=6))
        inv = load_json(INVITE_CODES_FILE)
        inv[code_val] = {
            "code": code_val,
            "plan_type": "monthly",
            "duration_days": 30,
            "max_uses": 1,
            "used_count": 0,
            "used_by": [],
            "created_at": time.time()
        }
        save_json(INVITE_CODES_FILE, inv)
        await send_telegram(chat_id, f"✅ New invite code (30-day Monthly Pass):\n`{code_val}`\n\nShare it privately.")
    elif cmd == "/listwhitelist":
        if not is_admin:
            await send_telegram(chat_id, "⛔ Admin only.")
            return
        wl = load_json(WHITELIST_FILE)
        snippet = "\n".join(f"• `{uid}`" for uid in wl) if wl else "Nobody yet."
        await send_telegram(chat_id, f"📋 *Whitelist:*\n{snippet}")
    elif cmd == "/revokeinvite":
        if not is_admin:
            await send_telegram(chat_id, "⛔ Admin only.")
            return
        if not arg:
            await send_telegram(chat_id, "⚠️ Usage: `/revokeinvite <code_or_chat_id>`")
            return
        inv = load_json(INVITE_CODES_FILE)
        if arg in inv:
            del inv[arg]
            save_json(INVITE_CODES_FILE, inv)
            await send_telegram(chat_id, f"✅ Invite `{arg}` revoked.")
        else:
            wl = load_json(WHITELIST_FILE)
            if arg in wl:
                remove_from_whitelist(arg)
                await send_telegram(chat_id, f"✅ `{arg}` removed from whitelist.")
            else:
                await send_telegram(chat_id, "⚠️ Not found in invites or whitelist.")
    elif cmd == "/linkaccount":
        if not is_admin:
            await send_telegram(chat_id, "⛔ Admin only.")
            return
        if not arg:
            await send_telegram(chat_id, "⚠️ Usage: `/linkaccount <chat_id>`")
            return
        add_linked_account(chat_str, arg)
        await send_telegram(chat_id, f"✅ Linked `{arg}`. Codes and answers mirror there instantly.")
    elif cmd == "/unlinkaccount":
        if not is_admin:
            await send_telegram(chat_id, "⛔ Admin only.")
            return
        if not arg:
            await send_telegram(chat_id, "⚠️ Usage: `/unlinkaccount <chat_id>`")
            return
        remove_linked_account(chat_str, arg)
        await send_telegram(chat_id, f"✅ Unlinked `{arg}`.")
    elif cmd == "/listlinked":
        if not is_admin:
            await send_telegram(chat_id, "⛔ Admin only.")
            return
        linked = get_linked_accounts(chat_str)
        snippet = "\n".join(f"• `{a}`" for a in linked) if linked else "None linked."
        await send_telegram(chat_id, f"🔗 *Linked accounts:*\n{snippet}")
    elif cmd == "/settoken":
        if not arg:
            await send_telegram(chat_id, "⚠️ Usage: `/settoken <token or cookie string>`")
            return
        slot = get_active_slot(chat_str)
        parse_and_store_credentials(arg, chat_str, slot)
        slot_data = load_json(TOKENS_FILE).get(chat_str, {}).get(slot, {})
        await send_telegram(chat_id,
            f"✅ Credentials saved to *Slot {slot}*.\n"
            f"📞 Linked phone: `{slot_data.get('phone') or 'unknown'}`")
    elif cmd == "/setphone":
        if not arg:
            await send_telegram(chat_id, "⚠️ Usage: `/setphone <phone_or_label>`")
            return
        slot = get_active_slot(chat_str)
        tokens_db = load_json(TOKENS_FILE)
        tokens_db.setdefault(chat_str, {}).setdefault(slot, {})["phone"] = arg[:15]
        save_json(TOKENS_FILE, tokens_db)
        await send_telegram(chat_id, f"✅ Slot {slot} label set to `{arg[:15]}`.")
    elif cmd == "/refreshphones":
        await send_telegram(chat_id, "🔄 Reading profiles…")
        updated = await refresh_all_phones(chat_str)
        await send_telegram(chat_id, f"✅ Refreshed `{updated}` slot phone(s).")
    elif cmd in ("/login", "/loginotp"):
        await start_otp_login(chat_id, chat_str, arg)
    elif cmd == "/otp":
        if not arg:
            await send_telegram(chat_id, "⚠️ Usage: `/otp <code>`")
            return
        flow = get_login_flow(chat_str)
        if not flow:
            await send_telegram(chat_id, "ℹ️ No login is waiting for a code. Start one with `/login <phone>`.")
            return
        await complete_otp_login(chat_id, chat_str, arg.strip(), flow)
    elif cmd == "/resendotp":
        await resend_login_otp(chat_id, chat_str)
    elif cmd == "/cancelotp":
        clear_login_flow(chat_str)
        await send_telegram(chat_id, "🗑️ Login cancelled. Nothing was linked.")
    elif cmd in ("/accounts", "/health"):
        await send_telegram(chat_id, "🩺 Checking every slot against Chowdeck…")
        results = await check_all_slots(chat_str)
        await send_telegram(chat_id, format_accounts_health(results, chat_str))
    elif cmd == "/refresh":
        tokens_db = load_json(TOKENS_FILE)
        user_slots = tokens_db.get(chat_str, {}) or {}
        refreshed, failed, skipped = 0, 0, 0
        for sid, td in list(user_slots.items()):
            if not (td or {}).get("token"):
                continue
            if not _refresh_allowed(td):
                skipped += 1
                continue
            new_token = await refresh_slot_token(chat_str, sid, td, force=True)
            if new_token:
                refreshed += 1
            else:
                failed += 1
        note = ""
        if skipped and not refreshed:
            note = (
                "\nℹ️ `CHOW_AUTO_REFRESH=safe` only refreshes tokens minted by "
                "`/login`. Use `/login <phone>` for hands-free sessions."
            )
        tail = f" `{failed}` could not be refreshed." if failed else ""
        await send_telegram(chat_id, f"🔄 Refreshed `{refreshed}` slot token(s).{tail}{note}")
    elif cmd in ("/ai", "/ask"):
        if not _ai_enabled():
            await send_telegram(
                chat_id,
                "🤖 *AI assist is OFF* — no provider key is configured.\n\n"
                "Set one of `PERPLEXITY_API_KEY`, `OPENAI_API_KEY`, "
                "`GEMINI_API_KEY` or `TAVILY_API_KEY` on the deployment and it "
                "turns on by itself (`AI_ASSIST_ENABLED=auto`).\n\n"
                "Without a key the bot is otherwise unaffected: you still get the "
                "security question and answer it yourself.",
            )
            return
        if not arg:
            await send_telegram(chat_id, ai_status_text())
            return
        await send_telegram(chat_id, "🔎 Searching the web…")
        provider, answers, elapsed = await ai_answer_candidates(arg)
        if not answers and AI_LATE_DEADLINE > AI_DEADLINE:
            await send_telegram(
                chat_id,
                "⏳ Still searching — a web-grounded model can take up to "
                f"`{AI_LATE_DEADLINE:g}s`…",
            )
            provider, answers, elapsed = await ai_answer_candidates(arg, late=True)
        if not answers:
            await send_telegram(
                chat_id,
                "🤖 *No suggestion came back.*\n\n"
                f"• Last lookup: {_ai_failure_note()}\n"
                f"• Budgets: fast `{AI_DEADLINE:g}s`, late `{AI_LATE_DEADLINE:g}s`.\n\n"
                "Answer manually as usual.",
            )
            return
        label = _AI_PROVIDER_LABELS.get(provider, provider)
        tail = f" · {elapsed:.1f}s" if AI_SHOW_LATENCY else ""
        lines = [f"🤖 *AI suggestions* (via {label}{tail})", ""]
        lines += [f"{i}. `{a}`" for i, a in enumerate(answers, 1)]
        await send_telegram(chat_id, "\n".join(lines))
    elif cmd == "/setcart":
        if not arg:
            await send_telegram(chat_id, "⚠️ Usage: `/setcart <cart_id> [vendor_id]`")
            return
        sub = arg.split()
        carts_db = load_json(CARTS_FILE)
        carts_db.setdefault(chat_str, {})[get_active_slot(chat_str)] = {
            "cart_id": sub[0], "vendor_id": sub[1] if len(sub) > 1 else None,
        }
        save_json(CARTS_FILE, carts_db)
        await send_telegram(chat_id, f"✅ Cart `{sub[0]}` linked to Slot {get_active_slot(chat_str)}.")
    elif cmd == "/portfolio" or cmd == "/vouchers":
        data = load_json(PORTFOLIO_FILE).get(chat_str, {"items": [], "total_value": 0})
        items = data.get("items", [])
        snippet = "\n".join(
            f"• `{i.get('code', '?')}` (S{i.get('slot', '?')}) — ₦{i.get('amount', 2000):,}"
            for i in items[-15:]
        ) if items else "No claims recorded yet."
        await send_telegram(chat_id,
            f"💰 *Your claim portfolio*\n\n"
            f"• Slot wins: `{len(items)}`\n• Value saved: `₦{data.get('total_value', 0):,}`\n\n"
            f"📜 *Recent:*\n{snippet}")
    elif cmd == "/code":
        if not arg:
            await send_telegram(chat_id, "⚠️ Usage: `/code <CODE>`")
            return
        forced = robust_clean_code(arg) or arg.strip().upper()
        await claim_code_for_chat(chat_str, forced)
    elif cmd == "/ans" or cmd == "/answer":
        if not arg:
            await send_telegram(chat_id, "⚠️ Usage: `/ans <answer>` or `/ans <CODE> <answer>`")
            return
        sub = arg.split(None, 1)
        target_code = None
        answer = arg
        if len(sub) == 2 and robust_clean_code(sub[0]) and sub[0].upper() == sub[0]:
            target_code = robust_clean_code(sub[0])
            answer = sub[1].strip()
        entry = pop_pending(chat_str, code=target_code)
        if not entry:
            await send_telegram(chat_id, "⚠️ No open security question to answer.")
            return
        await handle_answer(chat_str, answer, entry)
    elif cmd == "/pending":
        items = list_pending(chat_str)
        if not items:
            await send_telegram(chat_id, "📭 No open questions.")
            return
        snippet = "\n".join(f"• `{e.get('code')}` — \"{e.get('question', '')}\"" for e in items)
        await send_telegram(chat_id, f"🔒 *Open questions:*\n{snippet}\n\nAnswer with `/ans <answer>`.")
    elif cmd == "/cancel":
        clear_pending(chat_str, robust_clean_code(arg) if arg else None)
        await send_telegram(chat_id, "🗑️ Open question(s) cleared.")
    elif cmd == "/setburnertoken":
        if not is_admin:
            await send_telegram(chat_id, "⛔ Admin only.")
            return
        if not arg:
            await send_telegram(chat_id, "⚠️ Usage: `/setburnertoken <token or cookies>`")
            return
        token = arg
        cookies = {}
        if ";" in arg and "=" in arg:
            for p in arg.split(";"):
                if "=" in p:
                    k, v = p.split("=", 1)
                    cookies[k.strip()] = v.strip()
                    if k.strip() == "user":
                        try:
                            token = json.loads(urllib.parse.unquote(v.strip())).get("token", token)
                        except Exception:
                            pass
        if token.lower().startswith("bearer "):
            token = token[7:].strip()
        save_burner_credentials(chat_str, {"token": token, "cookies": cookies})
        await send_telegram(chat_id, "✅ Burner token linked.")
    elif cmd == "/setburnercart":
        if not is_admin:
            await send_telegram(chat_id, "⛔ Admin only.")
            return
        if not arg:
            await send_telegram(chat_id, "⚠️ Usage: `/setburnercart <cart_id> [vendor_id]`")
            return
        sub = arg.split()
        save_burner_cart(chat_str, {"cart_id": sub[0], "vendor_id": sub[1] if len(sub) > 1 else None})
        await send_telegram(chat_id, f"✅ Burner cart `{sub[0]}` linked.")
    elif cmd == "/test":
        if not is_admin:
            await send_telegram(chat_id, "⛔ Admin only.")
            return
        if not arg:
            await send_telegram(chat_id, "⚠️ Usage: `/test <CODE>`")
            return
        test_code = robust_clean_code(arg)
        await send_telegram(chat_id, f"🔬 Testing `{test_code}` on the burner account…")
        await send_telegram(chat_id, await execute_burner_test(chat_chat_id_guard(chat_id), test_code))
    elif cmd == "/pause":
        if not is_admin:
            await send_telegram(chat_id, "⛔ Admin only.")
            return
        set_bot_active(False)
        await send_telegram(chat_id, "⏸️ Global claiming paused.")
    elif cmd == "/resume":
        if not is_admin:
            await send_telegram(chat_id, "⛔ Admin only.")
            return
        set_bot_active(True)
        await send_telegram(chat_id, "▶️ Global claiming resumed.")
    elif cmd in ("/announce", "/channel"):
        if not is_admin:
            await send_telegram(chat_id, "⛔ Admin only.")
            return
        val = arg.strip().lower()
        if val in ("on", "off"):
            set_channel_announce(val == "on")
        elif val:
            await send_telegram(chat_id, "⚠️ Usage: `/announce on` or `/announce off`")
            return
        state = "ON" if get_channel_announce() else "OFF"
        await send_telegram(
            chat_id,
            f"📣 *Code-detection channel notifications:* `{state}`\n"
            f"Usage: `/announce on` or `/announce off`",
        )
    else:
        await send_telegram(chat_id, "ℹ️ Unknown command. Send /help for the guide.")

def chat_chat_id_guard(chat_id):
    return chat_id

async def handle_callback(update, tg_client):
    cq = update["callback_query"]
    cq_id = cq["id"]
    chat_id = cq["message"]["chat"]["id"]
    msg_id = cq["message"]["message_id"]
    action = cq.get("data", "")
    chat_str = str(chat_id)

    from_user = cq.get("from", {})
    user = get_or_create_user(chat_id, from_user.get("username", ""), from_user.get("first_name", ""))
    if user.get("is_blocked") and not is_admin_chat(chat_str):
        await answer_callback_query(cq_id, "⛔ Your access has been suspended.", show_alert=True)
        return

    if action == "gate:verify_channel":
        is_joined = await check_channel_membership(chat_id)
        if not is_joined:
            await answer_callback_query(cq_id, "❌ You haven't joined the channel yet! Join first, then tap Verify.", show_alert=True)
        else:
            await answer_callback_query(cq_id, "✅ Channel membership verified!", show_alert=False)
            passed = await evaluate_user_access(update)
            if passed:
                await send_telegram(chat_id, "🎉 *Access Granted!*\n\nSend /start to open your dashboard.")
        return
    elif action == "gate:redeem_code":
        _awaiting_promo[str(chat_id)] = True
        await answer_callback_query(cq_id, "", show_alert=False)
        await send_telegram(chat_id, "🎟️ *Redeem Promo / Invite Code*\n\nPlease reply with your code now (or send /cancel to abort).")
        return
    elif action == "gate:check_sub":
        await answer_callback_query(cq_id, "Checking subscription...", show_alert=False)
        passed = await evaluate_user_access(update)
        if passed:
            await send_telegram(chat_id, "✅ *Active subscription confirmed!*\n\nSend /start to open the main menu.")
        return

    if not action.startswith("sub:") and not await evaluate_user_access(update):
        await answer_callback_query(cq_id, "Access restricted.")
        return

    is_admin = is_admin_chat(chat_str)
    max_slots = get_max_slots(chat_str)

    if action.startswith("claim_now:"):
        safe_code = action.split(":", 1)[1]
        code = robust_clean_code(safe_code)
        if not (4 <= len(code) <= 24) or code in _IGNORE_TOKENS:
            await answer_callback_query(cq_id, "⚠️ That code is invalid.", show_alert=True)
            return
        now = time.time()
        key = (str(chat_str), code)
        if now - _CLAIM_LINK_COOLDOWN.get(key, 0.0) < 4.0:
            await answer_callback_query(cq_id, f"⏳ Already claiming {code} — hold on…")
            return
        _CLAIM_LINK_COOLDOWN[key] = now
        await answer_callback_query(cq_id, f"⚡ Claiming {code} now…")
        try:
            _code_queue.put_nowait(("isolated", (str(chat_str), code)))
        except asyncio.QueueFull:
            await send_telegram(chat_id, "⚠️ Claim queue is busy, please try again.")
        return



    if action == "otp:resend":
        flow = get_login_flow(chat_str)
        if not flow:
            await answer_callback_query(cq_id, "No active login session.", show_alert=True)
            return
        ok, msg_res = await chow_resend_otp(flow.get("phone"), flow.get("country_code", "NG"), flow.get("otp_type", "sign_in"), flow.get("auth_payload"))
        await answer_callback_query(cq_id, msg_res, show_alert=True)
        return
    elif action == "otp:cancel":
        clear_login_flow(chat_str)
        await answer_callback_query(cq_id, "Login cancelled.")
        await edit_message_text(chat_id, msg_id, "❌ Login session cancelled.", reply_markup=None)
        return

    if action.startswith("sub:"):
        parts = action.split(":")
        sub_cmd = parts[1] if len(parts) > 1 else ""
        if sub_cmd == "pay":
            ptype = parts[2] if len(parts) > 2 else "monthly"
            auth_url, ref = await initialize_paystack_transaction(chat_id, ptype)
            if not auth_url:
                await answer_callback_query(cq_id, f"Error: {ref}", show_alert=True)
                return
            kb = {
                "inline_keyboard": [
                    [{"text": "🔗 Complete Payment on Paystack", "url": auth_url}],
                    [{"text": "✅ I've Paid — Verify Now", "callback_data": f"sub:verify:{ref}"}],
                    [{"text": "« Back", "callback_data": "gate:check_sub"}]
                ]
            }
            await edit_message_text(
                chat_id, msg_id,
                f"💳 *Paystack Checkout*\n\n• Plan: `{ptype.upper()}`\n• Reference: `{ref}`\n\nTap the button below to complete your payment securely on Paystack, then tap Verify.",
                reply_markup=kb
            )
            await answer_callback_query(cq_id, "Checkout initialized.")
            return
        elif sub_cmd == "verify":
            ref = parts[2] if len(parts) > 2 else ""
            ok, msg_res = await verify_paystack_transaction(ref, chat_id)
            await answer_callback_query(cq_id, msg_res, show_alert=True)
            if ok:
                await render_subscription_gate(chat_id, msg_id, chat_str)
            return
        elif sub_cmd == "status" or action == "sub:status":
            users = load_json(USERS_FILE)
            u = users.get(str(chat_str), {})
            pt = u.get("plan_type", "none")
            exp = u.get("expires_at")
            exp_str = "Lifetime / None"
            if exp:
                exp_str = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(exp))
            text = (
                "💎 *Subscription Status*\n\n"
                f"• *Current Plan*: `{pt.upper()}`\n"
                f"• *Expires*: `{exp_str}`\n"
                f"• *Monthly Price*: ₦{PAYSTACK_MONTHLY_PRICE_NGN:,}\n"
                f"• *Lifetime VIP Price*: ₦{PAYSTACK_LIFETIME_PRICE_NGN:,}"
            )
            kb = {
                "inline_keyboard": [
                    [{"text": f"💳 Pay Monthly (₦{PAYSTACK_MONTHLY_PRICE_NGN:,})", "callback_data": "sub:pay:monthly"}],
                    [{"text": f"👑 Pay Lifetime VIP (₦{PAYSTACK_LIFETIME_PRICE_NGN:,})", "callback_data": "sub:pay:lifetime"}],
                    [{"text": "🎟️ Redeem Bonus / Gift Code", "callback_data": "gate:redeem_code"}],
                    [{"text": "« Back to Menu", "callback_data": "btn_status"}]
                ]
            }
            await edit_message_text(chat_id, msg_id, text, reply_markup=kb)
            await answer_callback_query(cq_id, "")
            return

    if action.startswith("adm:"):
        await handle_admin_callbacks(cq_id, chat_id, msg_id, chat_str, action)
        return
    elif action.startswith("aians_"):
        await handle_ai_answer_callback(cq_id, chat_id, msg_id, chat_str, action)
    elif action.startswith("slot_"):
        slot_num = action.split("_", 1)[1]
        set_active_slot(chat_str, slot_num)
        await answer_callback_query(cq_id, f"Slot {slot_num} active")
        await edit_message_text(chat_id, msg_id, menu_text(chat_str),
                                build_control_keyboard(chat_str, is_admin))
    elif action.startswith("toggle_acc_"):
        s_num = action.split("_")[2]
        toggle_slot_state(chat_str, s_num)
        await answer_callback_query(cq_id, f"Slot {s_num} toggled")
        await show_accounts(chat_id, msg_id, chat_str, max_slots)
    elif action == "btn_my_accounts":
        await answer_callback_query(cq_id, "Accounts")
        await show_accounts(chat_id, msg_id, chat_str, max_slots)
    elif action == "btn_refresh_phones":
        await answer_callback_query(cq_id, "Refreshing…")
        await refresh_all_phones(chat_str)
        await show_accounts(chat_id, msg_id, chat_str, max_slots, refreshed=True)
    elif action == "btn_portfolio":
        await answer_callback_query(cq_id, "Portfolio")
        data = load_json(PORTFOLIO_FILE).get(chat_str, {"items": [], "total_value": 0})
        items = data.get("items", [])
        snippet = "\n".join(
            f"• `{i.get('code', '?')}` (S{i.get('slot', '?')}) — ₦{i.get('amount', 2000):,}"
            for i in items[-10:]
        ) if items else "No claims recorded yet."
        await send_telegram(chat_id,
            f"💰 *Your claim portfolio*\n\n"
            f"• Slot wins: `{len(items)}`\n• Value saved: `₦{data.get('total_value', 0):,}`\n\n"
            f"📜 *Recent:*\n{snippet}")
    elif action == "btn_status":
        await answer_callback_query(cq_id, "Refreshed")
        await show_main_dashboard(chat_id, chat_str, message_id=msg_id, is_admin=is_admin)
    elif action == "btn_guide":
        await answer_callback_query(cq_id, "Guide")
        await send_telegram(chat_id, GUIDE_TEXT)
    elif action == "btn_health":
        await answer_callback_query(cq_id, "Checking slots…")
        await send_telegram(chat_id, "🩺 Checking every slot against Chowdeck…")
        results = await check_all_slots(chat_str)
        async def _attach_vouchers(r):
            if r.get("state") == "active":
                r["vouchers_info"] = await fetch_slot_vouchers(r.get("entry") or {})
            return r
        await asyncio.gather(*(_attach_vouchers(r) for r in results))
        _last_health_results[chat_str] = results
        await send_telegram(chat_id, format_accounts_health(results, chat_str),
                            reply_markup=build_health_keyboard())
    elif action == "btn_slot_vouchers":
        await answer_callback_query(cq_id, "Vouchers")
        results = _last_health_results.get(chat_str)
        if not results:
            results = await check_all_slots(chat_str)
            async def _attach_vouchers2(r):
                if r.get("state") == "active":
                    r["vouchers_info"] = await fetch_slot_vouchers(r.get("entry") or {})
                return r
            await asyncio.gather(*(_attach_vouchers2(r) for r in results))
            _last_health_results[chat_str] = results
        await send_telegram(chat_id, format_slot_vouchers(results),
                            reply_markup=build_health_keyboard())
    elif action == "btn_login_help":
        await answer_callback_query(cq_id, "Phone login")
        await send_telegram(chat_id, LOGIN_HELP_TEXT)
    elif action == "btn_main_menu":
        await answer_callback_query(cq_id, "Main menu")
        await show_main_dashboard(chat_id, chat_str, message_id=msg_id, is_admin=is_admin)
    elif action == "btn_admin_stats":
        await answer_callback_query(cq_id, "Stats")
        if not is_admin:
            await send_telegram(chat_id, "⛔ Admin only.")
        else:
            u, s, c = get_admin_stats()
            await send_telegram(chat_id,
                f"🛡️ *Admin panel*\n\n"
                f"• Bot: {'🟢 active' if get_bot_active() else '⏸️ paused'}\n"
                f"• Channel broadcast: {'📣 ON' if get_channel_announce() else '🔇 OFF'}\n"
                f"• Users: `{u}`\n• Configured slots: `{s}`\n• Carts linked: `{c}`")
    elif action == "btn_pause":
        await answer_callback_query(cq_id, "Paused")
        if is_admin:
            set_bot_active(False)
            await send_telegram(chat_id, "⏸️ Global claiming paused.")
    elif action == "btn_resume":
        await answer_callback_query(cq_id, "Resumed")
        if is_admin:
            set_bot_active(True)
            await send_telegram(chat_id, "▶️ Global claiming resumed.")
    elif action == "btn_toggle_channel":
        if not is_admin:
            await answer_callback_query(cq_id, "Admin only")
            return
        new_val = not get_channel_announce()
        set_channel_announce(new_val)
        await answer_callback_query(cq_id, f"Channel {'ON' if new_val else 'OFF'}")
        await send_telegram(
            chat_id,
            "📣 *Code-detection channel notifications are now "
            f"{'ON' if new_val else 'OFF'}.*\n\n"
            + ("Detected codes will be broadcast to the channel so users can copy and claim."
               if new_val else
               "Detected codes will be served to your admin slots only — no public broadcast."),
        )
        await edit_message_text(chat_id, msg_id, menu_text(chat_str),
                                build_control_keyboard(chat_str, is_admin))
    elif action == "btn_burner_menu":
        await answer_callback_query(cq_id, "Burner panel")
        if is_admin:
            b_status = "🟢 linked" if get_burner_credentials(chat_str).get("token") else "🔴 not configured"
            await edit_message_text(chat_id, msg_id,
                f"🧪 *Burner account panel*\n\n• Status: {b_status}\n\n"
                "• `/setburnertoken <token>`\n• `/setburnercart <cart_id> [vendor_id]`\n• `/test <CODE>`",
                build_admin_burner_keyboard())
    elif action == "btn_linked_menu":
        await answer_callback_query(cq_id, "Linked accounts")
        if is_admin:
            linked = get_linked_accounts(chat_str)
            snippet = "\n".join(f"• `{a}`" for a in linked) if linked else "None linked yet."
            await edit_message_text(chat_id, msg_id,
                f"🔗 *Linked secondary accounts*\n\n{snippet}\n\n"
                "• `/linkaccount <chat_id>`\n• `/unlinkaccount <chat_id>`\n• `/listlinked`",
                build_admin_linked_keyboard())
    elif action == "btn_invites_menu":
        await answer_callback_query(cq_id, "Invites")
        if is_admin:
            inv = load_json(INVITE_CODES_FILE)
            snippet = "\n".join(f"• `{c}`" for c in inv) if inv else "No active invite codes."
            await edit_message_text(chat_id, msg_id,
                f"🔑 *Invite codes*\n\n{snippet}\n\n"
                "• `/geninvite`\n• `/revokeinvite <code>`\n• `/listwhitelist`",
                build_admin_invites_keyboard())
    elif action == "btn_gen_invite":
        await answer_callback_query(cq_id, "Generated")
        if is_admin:
            code_val = "INVITE-" + "".join(random.choices("ABCDEFGHJKLMNPQRSTUVWXYZ23456789", k=6))
            inv = load_json(INVITE_CODES_FILE)
            inv[code_val] = True
            save_json(INVITE_CODES_FILE, inv)
            await send_telegram(chat_id, f"✅ New invite code:\n`{code_val}`")
    elif action == "btn_list_whitelist":
        await answer_callback_query(cq_id, "Whitelist")
        if is_admin:
            wl = load_json(WHITELIST_FILE)
            snippet = "\n".join(f"• `{uid}`" for uid in wl) if wl else "Nobody yet."
            await send_telegram(chat_id, f"📋 *Whitelist:*\n{snippet}")
    elif action == "burner_info":
        await answer_callback_query(cq_id, "Use /test <CODE>")
    else:
        await answer_callback_query(cq_id, "Unknown action")

async def show_accounts(chat_id, msg_id, chat_str, max_slots, refreshed=False):
    enabled = sum(1 for i in range(1, max_slots + 1) if is_slot_active_state(chat_str, str(i)))
    extra = "\nPhones refreshed." if refreshed else "\n✅ = enabled & claiming | ❌ = disabled"
    await edit_message_text(
        chat_id, msg_id,
        f"💼 *My Chowdeck accounts (1-{max_slots})*\n"
        f"Enabled: `{enabled}`{extra}",
        build_accounts_keyboard(chat_str),
    )

# ---------------------------------------------------------------------------
# Telegram long polling
# ---------------------------------------------------------------------------

# --- Batch 4 Admin Functions Moved Up ---
async def handle_admin_callbacks(cq_id, chat_id, msg_id, chat_str, action):
    if not is_admin_chat(chat_str):
        await answer_callback_query(cq_id, "⛔ Admin only.", show_alert=True)
        return

    if action == "adm:refresh":
        await answer_callback_query(cq_id, "Dashboard refreshed.")
        await render_admin_dashboard(chat_id, msg_id)
    elif action == "adm:broadcast":
        _admin_input_state[chat_str] = "broadcast"
        await answer_callback_query(cq_id, "")
        await send_telegram(chat_id, "📢 *Broadcast Mode*\n\nSend the message (text, photo, video, or document) you want to broadcast to all users, or send /cancel to abort.")
    elif action == "adm:user_pass":
        _admin_input_state[chat_str] = "user_pass"
        await answer_callback_query(cq_id, "")
        await send_telegram(chat_id, "🎁 *Manage User Pass*\n\nPlease reply with the target user's Telegram ID or `@username`:")
    elif action == "adm:codes":
        inv = load_json(INVITE_CODES_FILE)
        active_codes = {k: v for k, v in inv.items() if isinstance(v, dict) and v.get("used_count", 0) < v.get("max_uses", 1)}
        snippet = ""
        for code, rec in list(active_codes.items())[:15]:
            snippet += f"• `{code}` — {rec.get('plan_type')} ({rec.get('duration_days')}d) | Used: {rec.get('used_count')}/{rec.get('max_uses')}\n"
        if not snippet:
            snippet = "No active promo codes found."

        text = f"🎟️ *Promo & Invite Codes Manager*\n\n{snippet}"
        kb = {
            "inline_keyboard": [
                [{"text": "➕ 3-Day Trial (1u)", "callback_data": "adm:gen:trial:3:1"}, {"text": "➕ 30-Day Monthly (1u)", "callback_data": "adm:gen:monthly:30:1"}],
                [{"text": "➕ 30-Day Multi (5u)", "callback_data": "adm:gen:monthly:30:5"}, {"text": "➕ Lifetime VIP (1u)", "callback_data": "adm:gen:lifetime:0:1"}],
                [{"text": "🗑️ Clear Exhausted", "callback_data": "adm:purge_codes"}, {"text": "« Back to Dashboard", "callback_data": "adm:refresh"}]
            ]
        }
        await answer_callback_query(cq_id, "")
        await edit_message_text(chat_id, msg_id, text, reply_markup=kb)
    elif action.startswith("adm:gen:"):
        parts = action.split(":")
        ptype = parts[2]
        dur = int(parts[3])
        max_u = int(parts[4])
        code_val = "CHOW-" + "".join(random.choices("ABCDEFGHJKLMNPQRSTUVWXYZ23456789", k=6))
        inv = load_json(INVITE_CODES_FILE)
        inv[code_val] = {
            "code": code_val,
            "plan_type": ptype,
            "duration_days": dur,
            "max_uses": max_u,
            "used_count": 0,
            "used_by": [],
            "created_at": time.time()
        }
        save_json(INVITE_CODES_FILE, inv)
        await answer_callback_query(cq_id, f"Generated {code_val}", show_alert=True)
        # Refresh codes view
        await handle_admin_callbacks(cq_id, chat_id, msg_id, chat_str, "adm:codes")
    elif action == "adm:purge_codes":
        inv = load_json(INVITE_CODES_FILE)
        cleaned = {k: v for k, v in inv.items() if isinstance(v, dict) and v.get("used_count", 0) < v.get("max_uses", 1)}
        save_json(INVITE_CODES_FILE, cleaned)
        await answer_callback_query(cq_id, "Exhausted codes cleared.", show_alert=True)
        await handle_admin_callbacks(cq_id, chat_id, msg_id, chat_str, "adm:codes")
    elif action == "adm:ban_menu":
        _admin_input_state[chat_str] = "ban_user"
        await answer_callback_query(cq_id, "")
        await send_telegram(chat_id, "🚫 *Ban / Unban User*\n\nPlease reply with the target user's Telegram ID or `@username` to toggle their suspend status:")
    elif action == "adm:activity":
        logs = load_json(ACTIVITY_LOGS_FILE)
        snippet = ""
        for entry in logs[:15]:
            dt = time.strftime("%m-%d %H:%M:%S", time.localtime(entry.get("timestamp", time.time())))
            snippet += f"• `{dt}` | `{entry.get('chat_str')}` | *{entry.get('action')}*: {entry.get('details')}\n"
        if not snippet:
            snippet = "No recent activity recorded."
        text = f"🕵️ *System Activity Logs (Last 15)*\n\n{snippet}"
        kb = {"inline_keyboard": [[{"text": "« Back to Dashboard", "callback_data": "adm:refresh"}]]}
        await answer_callback_query(cq_id, "")
        await edit_message_text(chat_id, msg_id, text, reply_markup=kb)
    elif action == "adm:toggle_alerts":
        st = load_json(STATE_FILE)
        curr = st.get("live_alerts", True)
        st["live_alerts"] = not curr
        save_json(STATE_FILE, st)
        await answer_callback_query(cq_id, f"Live alerts {'enabled' if not curr else 'disabled'}.", show_alert=True)
        await render_admin_dashboard(chat_id, msg_id)
    elif action.startswith("adm:grant:"):
        parts = action.split(":")
        mode = parts[2]
        target_uid = parts[3]
        users = load_json(USERS_FILE)
        u = users.get(target_uid)
        if not u:
            await answer_callback_query(cq_id, "User not found.", show_alert=True)
            return

        now = time.time()
        if mode == "7":
            curr_exp = u.get("expires_at")
            base = curr_exp if (curr_exp and curr_exp > now) else now
            u["expires_at"] = base + (7 * 86400)
            u["plan_type"] = "trial" if u.get("plan_type") == "none" else u.get("plan_type", "monthly")
        elif mode == "30":
            curr_exp = u.get("expires_at")
            base = curr_exp if (curr_exp and curr_exp > now) else now
            u["expires_at"] = base + (30 * 86400)
            u["plan_type"] = "monthly"
        elif mode == "life":
            u["plan_type"] = "lifetime"
            u["expires_at"] = None
        elif mode == "revoke":
            u["plan_type"] = "none"
            u["expires_at"] = None

        u["expiry_warned"] = False
        users[target_uid] = u
        save_json(USERS_FILE, users)
        record_activity("GRANT_PASS", chat_str, f"Admin updated pass for {target_uid} to {u.get('plan_type')}")

        try:
            await send_telegram(target_uid, f"🎁 *Your subscription pass has been updated by admin!*\n\nNew plan: `{u['plan_type'].upper()}`")
        except Exception:
            pass

        await answer_callback_query(cq_id, "Pass updated successfully!", show_alert=True)
        # Re-render user card
        await inspect_user_card(chat_id, msg_id, target_uid)
    elif action.startswith("adm:toggle_ban:"):
        target_uid = action.split(":")[2]
        users = load_json(USERS_FILE)
        u = users.get(target_uid)
        if u:
            u["is_blocked"] = not u.get("is_blocked", False)
            users[target_uid] = u
            save_json(USERS_FILE, users)
            status_str = "Suspended 🚫" if u["is_blocked"] else "Active ✅"
            await answer_callback_query(cq_id, f"User status: {status_str}", show_alert=True)
            record_activity("TOGGLE_BAN", chat_str, f"User {target_uid} is_blocked={u['is_blocked']}")
            await inspect_user_card(chat_id, msg_id, target_uid)

async def inspect_user_card(chat_id, msg_id, target_uid):
    users = load_json(USERS_FILE)
    u = users.get(str(target_uid))
    if not u:
        await edit_message_text(chat_id, msg_id, f"❌ User `{target_uid}` not found in database.", reply_markup={"inline_keyboard": [[{"text": "« Dashboard", "callback_data": "adm:refresh"}]]})
        return

    tokens_db = load_json(TOKENS_FILE)
    slots = tokens_db.get(str(target_uid), [])
    portfolio = load_json(PORTFOLIO_FILE).get(str(target_uid), {"items": [], "total_value": 0})

    pt = u.get("plan_type", "none")
    exp = u.get("expires_at")
    exp_str = "Lifetime / None"
    if exp:
        exp_str = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(exp))

    text = (
        f"👤 *User Inspection: `{target_uid}`*\n\n"
        f"• *Username*: @{u.get('username') or 'None'}\n"
        f"• *Name*: {u.get('first_name') or 'Unknown'}\n"
        f"• *Plan*: `{pt.upper()}`\n"
        f"• *Expires*: {exp_str}\n"
        f"• *Status*: {'Suspended 🚫' if u.get('is_blocked') else 'Active ✅'}\n"
        f"• *Linked Slots*: `{len(slots)}`\n"
        f"• *Claims Won*: `{len(portfolio.get('items', []))}` (₦{portfolio.get('total_value', 0):,})\n"
    )
    ban_btn_text = "✅ Unban User" if u.get("is_blocked") else "🚫 Suspend User"
    kb = {
        "inline_keyboard": [
            [{"text": "⏳ +7 Days", "callback_data": f"adm:grant:7:{target_uid}"}, {"text": "📅 +30 Days", "callback_data": f"adm:grant:30:{target_uid}"}],
            [{"text": "♾️ Lifetime", "callback_data": f"adm:grant:life:{target_uid}"}, {"text": "❌ Revoke", "callback_data": f"adm:grant:revoke:{target_uid}"}],
            [{"text": ban_btn_text, "callback_data": f"adm:toggle_ban:{target_uid}"}],
            [{"text": "« Back to Dashboard", "callback_data": "adm:refresh"}]
        ]
    }
    await edit_message_text(chat_id, msg_id, text, reply_markup=kb)

async def process_admin_text_input(chat_id, chat_str, text, msg):
    state = _admin_input_state.get(chat_str)
    if not state:
        return False

    if text.lower() == "/cancel":
        _admin_input_state[chat_str] = None
        await send_telegram(chat_id, "❌ Admin operation cancelled.")
        return True

    if state == "broadcast":
        _admin_input_state[chat_str] = None
        await send_telegram(chat_id, "📢 *Broadcast started...*\nDelivering message to all registered users.")
        users = load_json(USERS_FILE)
        sent = 0
        blocked = 0
        failed = 0
        now_ts = time.time()

        for uid_str in users:
            if uid_str == str(ADMIN_CHAT_ID):
                continue
            try:
                # Use Telegram copyMessage if original message has message_id, or send_telegram
                # For robustness, we use copyMessage or send_telegram depending on whether msg has forward/photo/etc.
                res = await _TG_CLIENT.post(
                    f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/copyMessage",
                    json={
                        "chat_id": uid_str,
                        "from_chat_id": chat_id,
                        "message_id": msg["message_id"]
                    }
                )
                if res.status_code == 200:
                    sent += 1
                else:
                    body = res.json()
                    err_code = body.get("error_code")
                    if err_code in (403, 400) and ("blocked" in str(body).lower() or "deactivated" in str(body).lower() or "chat not found" in str(body).lower()):
                        blocked += 1
                    else:
                        failed += 1
                await asyncio.sleep(0.04) # ~25 msgs/sec
            except Exception:
                failed += 1

        record_activity("BROADCAST", chat_str, f"Sent: {sent}, Blocked: {blocked}, Failed: {failed}")
        await send_telegram(
            chat_id,
            f"📢 *Broadcast Complete*\n\n"
            f"• ✅ Sent: `{sent}`\n"
            f"• 🚫 Blocked/Inactive: `{blocked}`\n"
            f"• ❌ Failed: `{failed}`"
        )
        return True

    elif state in ("user_pass", "ban_user"):
        _admin_input_state[chat_str] = None
        query = text.strip().lstrip("@")
        users = load_json(USERS_FILE)
        matched_uid = None
        for uid_str, u in users.items():
            if uid_str == query or u.get("username", "").lower() == query.lower():
                matched_uid = uid_str
                break
        if not matched_uid and query.isdigit():
            matched_uid = query
            get_or_create_user(query)

        if not matched_uid:
            await send_telegram(chat_id, f"❌ User `{text}` not found in database.")
            return True

        if state == "user_pass":
            msg_id = await send_telegram(chat_id, "🔍 Inspecting user...")
            await inspect_user_card(chat_id, msg_id, matched_uid)
        elif state == "ban_user":
            u = users.get(matched_uid, {})
            u["is_blocked"] = not u.get("is_blocked", False)
            users[matched_uid] = u
            save_json(USERS_FILE, users)
            status_str = "Suspended 🚫" if u["is_blocked"] else "Active ✅"
            await send_telegram(chat_id, f"✅ User `{matched_uid}` status updated: *{status_str}*")
        return True

    return False
async def handle_text_update(update):
    msg = update.get("message", {})
    chat_id = msg.get("chat", {}).get("id")
    text = (msg.get("text") or "").strip()
    if not chat_id or not text:
        return
    chat_str = str(chat_id)
    is_admin = is_admin_chat(chat_str)

    if await process_admin_text_input(chat_id, chat_str, text, msg):
        return
    if _awaiting_promo.get(chat_str):
        _awaiting_promo[chat_str] = False
        if text.lower() == "/cancel":
            await send_telegram(chat_id, "❌ Cancelled.")
            return
        from_user = msg.get("from", {})
        u = get_or_create_user(chat_id, from_user.get("username", ""), from_user.get("first_name", ""))
        if u.get("is_blocked") and not is_admin_chat(chat_str):
            await send_telegram(chat_id, "⛔ Your access to this bot has been suspended.")
            return
        code_input = robust_clean_code(text)
        inv = load_json(INVITE_CODES_FILE)
        code_rec = None
        found_key = None
        for k, v in inv.items():
            if k.lower() == text.lower() or k.lower() == code_input.lower():
                found_key = k
                code_rec = v
                break
        if not code_rec or not isinstance(code_rec, dict):
            await send_telegram(chat_id, "❌ *Invalid or expired promo code.*\n\nType `/start` or send another code.")
            return

        max_uses = code_rec.get("max_uses", 1)
        used_count = code_rec.get("used_count", 0)
        used_by = code_rec.get("used_by", [])
        if chat_id in used_by or (str(chat_id) in [str(uid) for uid in used_by]) or used_count >= max_uses:
            await send_telegram(chat_id, "⚠️ *You have already used this code or it has reached maximum uses.*")
            return

        plan_t = code_rec.get("plan_type", "monthly")
        dur_days = int(code_rec.get("duration_days", 30))

        users = load_json(USERS_FILE)
        u = users.get(chat_str, u)
        now = time.time()

        if plan_t == "lifetime" or dur_days == 0:
            u["plan_type"] = "lifetime"
            u["expires_at"] = None
        else:
            current_exp = u.get("expires_at")
            base_time = current_exp if (current_exp and current_exp > now) else now
            u["plan_type"] = plan_t
            u["expires_at"] = base_time + (dur_days * 86400)

        u["expiry_warned"] = False
        users[chat_str] = u
        save_json(USERS_FILE, users)

        code_rec["used_count"] = used_count + 1
        if chat_id not in code_rec["used_by"]:
            code_rec["used_by"].append(chat_id)
        inv[found_key] = code_rec
        save_json(INVITE_CODES_FILE, inv)

        await send_telegram(chat_id, "🎉 *Code redeemed successfully!*\n\nSend /start to open the main menu.")
        return

    if not await evaluate_user_access(update):
        return

    if text.startswith("/"):
        await handle_command(chat_id, chat_str, text, is_admin)
        return

    pending = list_pending(chat_str)
    reply_to = (msg.get("reply_to_message") or {}).get("message_id")

    if await maybe_handle_login_otp(chat_id, chat_str, text, reply_to, pending, msg.get('message_id')):
        return

    if pending:
        if reply_to is not None and any(e.get("msg_id") == reply_to for e in pending):
            entry = pop_pending(chat_str, reply_to=reply_to)
            await handle_answer(chat_str, text, entry)
            return
        if strong_code_signal(text):
            await process_text_isolated(chat_str, text)
            return
        entry = pop_pending(chat_str)
        await handle_answer(chat_str, text, entry)
        return

    if extract_candidate_codes(text, min_len=4, paste_mode=True):
        await process_text_isolated(chat_str, text)
        return

    await send_telegram(
        chat_id,
        "ℹ️ That does not look like a promo code. Send the code as text "
        "(e.g. `CHOW5K`), or paste a screenshot to OCR it.",
    )

async def handle_photo_update(update, tg_client):
    msg = update["message"]
    chat_id = msg["chat"]["id"]
    chat_str = str(chat_id)
    if not await evaluate_user_access(update):
        return
    file_id = msg["photo"][-1]["file_id"]
    base = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}"
    try:
        file_res = await tg_client.get(f"{base}/getFile", params={"file_id": file_id})
        if file_res.status_code != 200:
            return
        file_path = file_res.json().get("result", {}).get("file_path")
        if not file_path:
            return
        img_res = await tg_client.get(f"https://api.telegram.org/file/bot{TELEGRAM_BOT_TOKEN}/{file_path}")
        if img_res.status_code != 200:
            await send_telegram(chat_id, "❌ Could not download that image.")
            return
        await send_telegram(chat_id, "🔍 Screenshot received — reading text…")
        extracted = await perform_ocr_on_image(img_res.content)
        if extracted:
            await process_text_isolated(chat_str, extracted)
        else:
            await send_telegram(chat_id, "❌ No text found in that screenshot. Please send it as text.")
    except Exception as e:  # noqa: BLE001
        print(f"[photo] error: {e}", flush=True)

async def telegram_poller():
    global last_update_id
    if not TELEGRAM_BOT_TOKEN:
        print("[tg] TELEGRAM_BOT_TOKEN missing - Telegram polling disabled.", flush=True)
        while True:
            await asyncio.sleep(3600)

    # Drop webhook and pending updates if needed, or deleteWebhook
    try:
        async with httpx.AsyncClient(timeout=10.0) as init_client:
            await init_client.get(f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/deleteWebhook", params={"drop_pending_updates": "false"})
    except Exception as e:
        print(f"[tg] deleteWebhook warning: {e}", flush=True)

    print("[tg] poller active", flush=True)
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates"
    async with httpx.AsyncClient(timeout=httpx.Timeout(35.0, connect=10.0)) as tg_client:
        while True:
            try:
                res = await tg_client.get(
                    url, params={"offset": last_update_id + 1, "timeout": 25,
                                 "allowed_updates": json.dumps(["message", "callback_query"])}
                )
                if res.status_code == 200:
                    for update in res.json().get("result", []):
                        last_update_id = update.get("update_id", last_update_id)
                        try:
                            if "callback_query" in update:
                                await handle_callback(update, tg_client)
                            elif "message" in update and "photo" in update["message"]:
                                await handle_photo_update(update, tg_client)
                            elif "message" in update:
                                await handle_text_update(update)
                        except Exception as e:  # noqa: BLE001
                            print(f"[tg] update error: {e}", flush=True)
                elif res.status_code == 409:
                    print("[tg] 409 conflict - another poller/webhook is active.", flush=True)
                    await asyncio.sleep(5)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                print(f"[tg] poller error: {e}", flush=True)
                await asyncio.sleep(2)
            await asyncio.sleep(0.02)

# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------
last_update_id = 0
WORKER_COUNT = max(1, int(os.getenv("WORKER_COUNT", "3")))

async def main():
    global loop_ref
    loop_ref = asyncio.get_running_loop()
    start_store_writer()
    migrate_users_and_codes()
    threading.Thread(target=run_http_server, daemon=True).start()

    if not TELEGRAM_BOT_TOKEN:
        print("[boot] WARNING: TELEGRAM_BOT_TOKEN is not set.", flush=True)
    if not ADMIN_CHAT_ID:
        print("[boot] WARNING: ADMIN_CHAT_ID is not set - no user will have admin rights.", flush=True)

    if _ai_enabled():
        spawn_bg(_ai_warm_models())

    if TELEGRAM_BOT_TOKEN:
        async def _set_single_cmd():
            try:
                cmds = [
                    {"command": "start", "description": "Open main dashboard"}
                ]
                async with httpx.AsyncClient(timeout=10.0) as client:
                    await client.post(
                        f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/setMyCommands",
                        json={"commands": cmds}
                    )
            except Exception as e:
                print(f"[boot] setMyCommands error: {e}", flush=True)
        spawn_bg(_set_single_cmd())

    workers = [asyncio.create_task(worker()) for _ in range(WORKER_COUNT)]
    if X_WATCHER_ENABLED:
        try:
            watcher = x_watcher.XWatcher(
                on_code_detected=on_code_detected,
                load_json=load_json,
                save_json=save_json,
                seen_file=SEEN_TWEETS_FILE,
                dispatched_file=DISPATCHED_CODES_FILE,
                is_active=get_bot_active,
                alert_admin=send_admin_alert,
                logger=lambda msg: print(msg, flush=True),
            )
            spawn_bg(watcher.run())
            spawn_bg(get_bot_username())
            print("[x-watcher] background task scheduled", flush=True)
        except Exception as e:  # noqa: BLE001
            print(f"[x-watcher] failed to start: {e}", flush=True)
    try:
        await telegram_poller()
    finally:
        for w in workers:
            w.cancel()
        for task in list(_bg_tasks) + list(_refresh_tasks.values()):
            task.cancel()
        flush_store()
        try:
            await _CD_CLIENT.aclose()
            await _TG_CLIENT.aclose()
            await _AI_CLIENT.aclose()
            await _AI_CLIENT_LATE.aclose()
        except Exception:
            pass

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n🛑 Stopped.", flush=True)



