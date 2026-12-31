"""Batch 6: Free 24/7 FxTwitter X Watcher + Image OCR.

Isolated polling module for the Chowdeck Telegram bot. Started as a
background asyncio task from bot.py only when ENABLE_X_WATCHER=true.
It performs in-process integration with bot.py through injected callbacks
(no HTTP calls to /tweet or /status).

Provider chain (X_WATCHER_PROVIDERS, default "fxtwitter,weir,getxapi"):
  * fxtwitter - free, no key. Primary.
  * weir      - optional, requires WEIR_API_KEY, throttled >= 300s.
  * getxapi   - optional, requires TWITTER_API_KEYS, honours 429 cooldown.

The watcher never crashes on upstream 404/429/500/timeouts.
"""

import asyncio
import base64
import inspect
import os
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional

import httpx

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
FXTWITTER_BASE_DEFAULT = "https://api.fxtwitter.com"
WEIR_BASE_DEFAULT = "https://api.weirapp.io"
GETXAPI_BASE_DEFAULT = "https://api.getxapi.com"
OCR_SPACE_URL_DEFAULT = "https://api.ocr.space/parse/image"
GEMINI_API_BASE = "https://generativelanguage.googleapis.com/v1beta/models"

USER_AGENT = "ChowdeckWatcher/1.0"

GEMINI_OCR_PROMPT = (
    "Read the image and extract ONLY the Chowdeck promo/voucher code. "
    "The code is a short uppercase alphanumeric token such as CHOW5K. "
    "Reply with ONLY the code, nothing else. If no code is visible, reply NONE."
)

SEEN_TWEETS_FILE = "seen_tweets.json"
DISPATCHED_CODES_FILE = "dispatched_codes.json"
SEEN_TWEETS_CAP = 500
DISPATCHED_CODE_TTL = 30 * 60  # 30 minutes
FXTWITTER_FAIL_BACKOFF = 30.0  # seconds
FXTWITTER_PEAK_NO_BACKUP_BACKOFF = 15.0  # cap retry backoff during peak when no backups
FXTWITTER_FAIL_THRESHOLD = 2   # consecutive statuses failures before backups
FXTWITTER_ESCALATE_AFTER = FXTWITTER_FAIL_THRESHOLD
FXTWITTER_DOWN_ALERT_AFTER = 15 * 60  # 15 minutes
FXTWITTER_ALERT_EVERY = 60 * 60       # max once per hour
FXTWITTER_TIMEOUT = httpx.Timeout(connect=5.0, read=10.0, write=5.0, pool=5.0)
POST_SUCCESS_DISPATCH_GUARD = 120.0   # optional guard for fresh posts
OCR_SPACE_MAX_BYTES = 1024 * 1024     # 1 MB
MAX_TWEET_AGE_MINUTES = 10.0          # default max age for dispatch eligibility

PROMO_KEYWORDS = {
    "code", "codes", "promo", "promos", "voucher", "vouchers", "coupon",
    "coupons", "claim", "redeem", "discount", "off", "free", "drop",
    "giveaway", "deal", "deals", "chow", "chowdeck", "rush", "now",
    "limited", "flash", "sale", "credit", "naira", "ngn",
}

# Stronger subset used to gate uppercase-only tokens (avoids all-caps
# sentences like "AMAZING ... NOW" being mistaken for codes).
STRONG_PROMO_KEYWORDS = {
    "code", "codes", "promo", "promos", "voucher", "vouchers", "coupon",
    "coupons", "claim", "redeem", "discount", "drop", "drops", "giveaway",
    "chow", "chowdeck", "flash", "sale", "credit", "naira", "ngn",
}

# Explicit keywords that may immediately precede a code candidate in multi-word tweets.
EXPLICIT_PROMO_KEYWORDS = {
    "code", "codes", "promo", "promos", "voucher", "vouchers", "with", "use",
}

STOPWORDS = {
    "CHOWDECK", "TODAY", "ORDER", "DELIVERY", "FREE", "LUNCH", "ALL",
    "ABUJA", "LAGOS", "GHANA", "ISMAIL", "MAY", "JUNE", "JULY", "TRUE",
    "FALSE", "PROMO", "CODE", "CODES", "VOUCHER", "VOUCHERS", "PROMOS",
    "ANSWER", "HELP", "START", "STOP", "YES", "NO", "PLANS", "SLIGHT",
    "DROPS", "WILD", "SECONDS", "TOMORROW", "TONIGHT", "MAYBE", "LATER",
    "SOON", "SAME", "TIME", "NEXT", "CHANGE", "FIRST", "LATEST", "NEW",
    "POST", "HELLO", "HI", "HEY", "PLEASE", "THANKS", "THANK", "SORRY",
    "WELCOME", "OKAY", "NICE", "GREAT", "COOL", "MORNING", "EVENING",
    "NIGHT", "HAHA", "LOL", "CONGRATS", "CONGRATULATIONS", "USE", "GET",
    "WITH", "FROM", "THIS", "THAT", "YOUR", "HAVE", "WILL", "JUST",
    "WHAT", "WHEN", "WHERE", "WHICH", "THERE", "THEIR", "ABOUT", "AFTER",
    "BEFORE", "BEEN", "BEING", "WERE", "WAS", "ARE", "THE", "AND", "FOR",
    "YOU", "NOT", "BUT", "CAN", "HAS", "HAD", "OUR", "OUT", "WHO", "WHY",
    "HOW", "ITS", "IT'S", "DON'T", "DOES", "DID", "MORE", "MOST", "ONLY",
    "OVER", "INTO", "THAN", "THEN", "THEM", "THEY", "SOME", "SUCH", "VERY",
    "TOO", "ALSO", "THANK", "GOOD", "BEST", "BIG", "ONE", "TWO", "OUT",
    "RUN", "NOW", "OFF", "DAY", "DAYS", "WEEK", "WEEKEND", "FOOD", "EAT",
    "MEAL", "MEALS", "DEAL", "DEALS", "CLAIM", "REDEEM", "DISCOUNT",
    "LIMITED", "FLASH", "SALE", "CREDIT", "NGN", "NAIRA", "DROP", "DROPS",
    "GIVEAWAY", "RUSH", "COUPON", "COUPONS", "CHOW", "TIMESTAMP",
    "WALLET", "BANK", "MONEY", "CASH", "ALERT", "DATA", "AIRTIME",
    "WINNER", "PAYMENT", "TRANSFER", "REWARD", "BONUS", "LOYALTY",
    "REFERRAL", "ACCOUNT", "PROFILE", "FOLLOW", "REPOST", "COMMENT",
    "REPLY", "CLICK", "HOURS", "MINS", "YESTERDAY", "FASTEST",
    "FINGERS", "ELLADEYFORYOU", "YELLOTIDE", "MTN",
}

# ---------------------------------------------------------------------------
# Config (read at runtime so env can be changed in tests / reloads)
# ---------------------------------------------------------------------------
def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _env_float(name: str, default: float) -> float:
    try:
        raw = os.getenv(name, "").strip()
        return float(raw) if raw else default
    except (TypeError, ValueError):
        return default


def _env_list(name: str, default: str = "") -> List[str]:
    raw = os.getenv(name, default)
    return [p.strip() for p in raw.split(",") if p.strip()]


def load_config() -> Dict[str, Any]:
    raw_peak = os.getenv("X_PEAK_HOURS_WAT", "9-23")
    norm_peak, peak_warning = normalize_peak_hours(raw_peak)
    return {
        "enabled": _env_bool("ENABLE_X_WATCHER", False),
        "providers": _env_list("X_WATCHER_PROVIDERS", "fxtwitter,weir,getxapi"),
        "fxtwitter_check_media": _env_bool("FXTWITTER_CHECK_MEDIA", False),
        "fxtwitter_base": os.getenv("FXTWITTER_API_BASE", FXTWITTER_BASE_DEFAULT).strip().rstrip("/"),
        "weir_api_key": os.getenv("WEIR_API_KEY", "").strip(),
        "weir_base": os.getenv("WEIR_API_BASE", WEIR_BASE_DEFAULT).strip().rstrip("/"),
        "weir_min_interval": _env_float("WEIR_MIN_INTERVAL_SECONDS", 120.0),
        "fxtwitter_fail_threshold": max(1, int(_env_float("FXTWITTER_FAIL_THRESHOLD", float(FXTWITTER_FAIL_THRESHOLD)))),
        "twitter_api_keys": _env_list("TWITTER_API_KEYS"),
        "getxapi_base": os.getenv("GETXAPI_API_BASE", GETXAPI_BASE_DEFAULT).strip().rstrip("/"),
        "target_user_names": _env_list("TARGET_USER_NAMES", "Oyinlola6464"),
        "target_user_ids": _env_list("TARGET_USER_IDS", ""),
        "poll_interval": _env_float("X_POLL_INTERVAL_SECONDS", 20.0),
        "offpeak_interval": _env_float("X_OFFPEAK_POLL_INTERVAL_SECONDS", 90.0),
        "peak_hours_wat": norm_peak,
        "peak_hours_warning": peak_warning,
        "max_tweet_age_minutes": _env_float("MAX_TWEET_AGE_MINUTES", MAX_TWEET_AGE_MINUTES),
        "gemini_api_key": os.getenv("GEMINI_API_KEY", "").strip(),
        "gemini_ocr_model": os.getenv("GEMINI_OCR_MODEL", "gemini-3.5-flash-lite").strip() or "gemini-3.5-flash-lite",
        "ocr_space_api_key": os.getenv("OCR_SPACE_API_KEY", "").strip(),
        "ocr_space_url": os.getenv("OCR_SPACE_URL", OCR_SPACE_URL_DEFAULT).strip(),
    }


# ---------------------------------------------------------------------------
# Peak / off-peak scheduling (WAT = UTC+1, no DST)
# ---------------------------------------------------------------------------
def wat_hour(now_utc_ts: Optional[float] = None) -> int:
    now = datetime.fromtimestamp(now_utc_ts if now_utc_ts is not None else time.time(), tz=timezone.utc)
    return (now + timedelta(hours=1)).hour


def normalize_peak_hours(peak_hours: Any) -> tuple:
    """Return (normalized_range, warning_or_None) for X_PEAK_HOURS_WAT.

    Accepts ranges like "9-23". A single integer like "20" is treated as
    0-23 (all-day peak) with a warning instead of throttling most of the day.
    """
    raw = str(peak_hours if peak_hours is not None else "").strip()
    if "-" in raw:
        start_s, end_s = raw.split("-", 1)
        try:
            start, end = int(start_s.strip()), int(end_s.strip())
            if 0 <= start <= 23 and 0 <= end <= 23:
                return f"{start}-{end}", None
        except (TypeError, ValueError):
            pass
        return "9-23", f"invalid X_PEAK_HOURS_WAT={raw!r}; defaulting to 9-23"
    if raw:
        try:
            single = int(raw)
            if 0 <= single <= 23:
                return "0-23", (
                    f"X_PEAK_HOURS_WAT={raw!r} is a single hour; treating it as 0-23 "
                    "(all-day peak) to avoid throttling"
                )
        except (TypeError, ValueError):
            pass
    if raw:
        return "9-23", f"invalid X_PEAK_HOURS_WAT={raw!r}; defaulting to 9-23"
    return "9-23", None


def is_peak_wat(now_utc_ts: Optional[float] = None, peak_hours: str = "9-23") -> bool:
    normalized, _warning = normalize_peak_hours(peak_hours)
    try:
        start_s, end_s = normalized.split("-", 1)
        start, end = int(start_s), int(end_s)
    except Exception:
        start, end = 9, 23
    hour = wat_hour(now_utc_ts)
    if start == end:
        return True
    if start < end:
        return start <= hour < end
    return hour >= start or hour < end


def poll_interval_for(cfg: Dict[str, Any], now_utc_ts: Optional[float] = None) -> float:
    if is_peak_wat(now_utc_ts, cfg.get("peak_hours_wat", "9-23")):
        return max(5.0, float(cfg.get("poll_interval", 20.0)))
    return max(10.0, float(cfg.get("offpeak_interval", 90.0)))


# ---------------------------------------------------------------------------
# Strict code extraction (no whole-tweet fallback)
# ---------------------------------------------------------------------------
_URL_RE = re.compile(r"https?://\S+|www\.\S+|\bt\.co/\S+", re.IGNORECASE)
_HANDLE_RE = re.compile(r"(?<!\w)@[A-Za-z0-9_]{1,20}")
_HASHTAG_RE = re.compile(r"(?<!\w)#[A-Za-z0-9_]+")
_CLOCK_RE = re.compile(
    r"\b\d{1,2}[:.]\d{2}(?:[:.]\d{2})?\s*(?:am|pm|a\.m\.|p\.m\.)?\b", re.IGNORECASE
)
_AMOUNT_RE = re.compile(
    r"(?:[₦$€£]|\bngn\b|\bnaira\b|\bN(?=\d))\s?\d[\d,]*(?:\.\d+)?\s?(?:k|m)?\b"
    r"|\b\d[\d,]*(?:\.\d+)?\s?(?:k|m)?\s*(?:off|discount|naira|ngn|%)\b",
    re.IGNORECASE,
)
_SHORTHAND_RE = re.compile(r"^\d+(?:[.,]\d+)?[KMB]$", re.IGNORECASE)
_YEAR_RE = re.compile(r"^\d{4,6}$")


def strip_noise(text: str) -> str:
    """Strip URLs, @handles, #hashtags, timestamps and money amounts."""
    cleaned = str(text or "")
    cleaned = _URL_RE.sub(" ", cleaned)
    cleaned = _HANDLE_RE.sub(" ", cleaned)
    cleaned = _HASHTAG_RE.sub(" ", cleaned)
    cleaned = _CLOCK_RE.sub(" ", cleaned)
    cleaned = _AMOUNT_RE.sub(" ", cleaned)
    return cleaned


def _is_token_promo(tok: str) -> bool:
    return tok.strip().lower() in PROMO_KEYWORDS


def extract_codes_from_text(text: str) -> List[str]:
    """Return strict promo-code candidates from tweet/OCR text.

    Rules:
      * URLs, @handles, #hashtags, timestamps and amounts are stripped first.
      * Shorthand counts/amounts (100K, 2M), years (2026), pure-digit tokens
        and STOPWORDS are rejected.
      * Standalone 1-token tweets accept an all-caps alphanumeric token of
        length >= 6 that is not a stopword (e.g. MTNYELLOTID).
      * Multi-word tweets only accept:
          (a) uppercase tokens containing both letters and digits (5-20 chars),
              e.g. YELLOT1D3MTN, MTNYELLOTID3, 0AUCONVO2026, DECK11, OR
          (b) uppercase alphanumeric tokens (5-20 chars) that immediately
              follow an explicit promo keyword (code/promo/voucher/with/use).
    """
    raw_text = str(text or "")
    cleaned = strip_noise(raw_text)
    tokens = re.findall(r"[A-Za-z0-9]+", cleaned)
    if not tokens:
        return []

    strict_multi = len(raw_text.strip()) > 25 or len(tokens) > 2
    scored: List[tuple] = []
    seen = set()
    for i, raw in enumerate(tokens):
        code = raw.upper()
        if not (4 <= len(code) <= 24):
            continue
        if code in STOPWORDS or code.startswith("INVITE"):
            continue
        if code.isdigit() or _SHORTHAND_RE.match(code) or _YEAR_RE.match(code):
            continue
        has_digit = any(c.isdigit() for c in code)
        has_alpha = any(c.isalpha() for c in code)
        if not has_alpha:
            continue
        is_upper = raw == raw.upper() and raw != raw.lower()

        if len(tokens) == 1:
            if not (is_upper and 6 <= len(code) <= 20):
                continue
            score = 35
        else:
            mixed_upper_alnum = is_upper and has_digit and 5 <= len(code) <= 20
            follows_explicit_promo = (
                i > 0
                and tokens[i - 1].strip().lower() in EXPLICIT_PROMO_KEYWORDS
                and is_upper
                and 5 <= len(code) <= 20
            )
            if not (mixed_upper_alnum or follows_explicit_promo):
                continue
            score = 40 if mixed_upper_alnum else 30
            if follows_explicit_promo:
                score += 25
        if (not strict_multi) and len(tokens) > 1:
            score += 5
        if 5 <= len(code) <= 12:
            score += 5
        if code in seen:
            continue
        seen.add(code)
        scored.append((score, i, code))

    scored.sort(key=lambda item: (-item[0], item[1]))
    return [code for _, _, code in scored]


# ---------------------------------------------------------------------------
# Media extraction helpers
# ---------------------------------------------------------------------------
_IMAGE_EXT_RE = re.compile(r"\.(?:jpe?g|png|webp|gif|bmp)(?:\?|$)", re.IGNORECASE)


def _media_item_url(item: Any) -> Optional[str]:
    if isinstance(item, str):
        return item if item.startswith("http") else None
    if not isinstance(item, dict):
        return None
    for key in ("url", "media_url_https", "media_url", "previewUrl", "preview_url",
                "thumbnailUrl", "thumbnail_url", "src"):
        val = item.get(key)
        if isinstance(val, str) and val.startswith("http"):
            return val
    # some providers nest variants/sizes
    for key in ("variants", "sizes", "urls"):
        sub = item.get(key)
        if isinstance(sub, list):
            for sub_item in sub:
                url = _media_item_url(sub_item)
                if url:
                    return url
        elif isinstance(sub, dict):
            for sub_item in sub.values():
                url = _media_item_url(sub_item)
                if url:
                    return url
    return None


def _collect_photos_from_media(media: Any, out: List[str]) -> None:
    if not media:
        return
    items: List[Any] = []
    if isinstance(media, list):
        items = media
    elif isinstance(media, dict):
        # fxtwitter v2: {"photos": [...], "all": [...], "videos": [...]}
        for key in ("photos", "all", "images"):
            val = media.get(key)
            if isinstance(val, list):
                items.extend(val)
        if not items:
            url = _media_item_url(media)
            if url:
                out.append(url)
    for item in items:
        if not isinstance(item, dict):
            url = _media_item_url(item)
            if url:
                out.append(url)
            continue
        typ = str(item.get("type") or "").lower()
        if typ in ("video", "animated_gif"):
            continue
        url = _media_item_url(item)
        if url and (typ in ("photo", "image", "") or _IMAGE_EXT_RE.search(url)):
            out.append(url)


def extract_photo_urls(raw_tweet: Any) -> List[str]:
    """Extract photo URLs from fxtwitter/weir/getxapi tweet payloads.

    Looks at media.photos, media.all, media, quote.media, quotedPost.media
    and quoted_tweet.media. Returns de-duplicated URLs (max 4).
    """
    photos: List[str] = []

    def visit(obj: Any, depth: int = 0) -> None:
        if not isinstance(obj, dict) or depth > 4:
            return
        media = obj.get("media")
        _collect_photos_from_media(media, photos)
        for key in ("quote", "quotedPost", "quoted_tweet", "quoted"):
            sub = obj.get(key)
            if isinstance(sub, dict):
                _collect_photos_from_media(sub.get("media"), photos)
                visit(sub, depth + 1)
        ext = obj.get("extended_entities")
        if isinstance(ext, dict):
            _collect_photos_from_media(ext.get("media"), photos)

    if isinstance(raw_tweet, dict):
        visit(raw_tweet)
        # fxtwitter v1: media lives at tweet.media; v2 same shape
        if isinstance(raw_tweet.get("tweet"), dict):
            visit(raw_tweet["tweet"])
    deduped: List[str] = []
    for url in photos:
        if url not in deduped:
            deduped.append(url)
    return deduped[:4]


# ---------------------------------------------------------------------------
# Tweet normalisation
# ---------------------------------------------------------------------------
def _parse_created_ts(value: Any) -> float:
    """Parse epoch seconds/ms or date strings into a UTC epoch timestamp."""
    if value is None or value == "":
        return 0.0
    if isinstance(value, (int, float)):
        try:
            ts = float(value)
            if ts > 1e12:
                ts /= 1000.0
            return ts
        except (TypeError, ValueError):
            return 0.0
    s = str(value).strip()
    if not s:
        return 0.0
    try:
        ts = float(s)
        if ts > 1e12:
            ts /= 1000.0
        return ts
    except (TypeError, ValueError):
        pass
    try:
        return datetime.strptime(s, "%a %b %d %H:%M:%S %z %Y").timestamp()
    except Exception:
        pass
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
    except Exception:
        return 0.0


def normalize_fxtwitter(raw: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Normalise one fxtwitter /2 status result (or v1 tweet object)."""
    if not isinstance(raw, dict):
        return None
    if isinstance(raw.get("tweet"), dict) and not raw.get("id"):
        raw = raw["tweet"]
    tid = raw.get("id")
    if not tid:
        return None
    author = raw.get("author") if isinstance(raw.get("author"), dict) else {}
    replying_to = raw.get("replying_to")
    is_reply = bool(replying_to)
    if isinstance(replying_to, dict):
        is_reply = bool(replying_to.get("status") or replying_to.get("screen_name"))
    created_ts = _parse_created_ts(raw.get("created_timestamp"))
    if not created_ts:
        created_ts = _parse_created_ts(raw.get("created_at") or raw.get("createdAt"))
    return {
        "id": str(tid),
        "text": str(raw.get("text") or ""),
        "author": str(author.get("screen_name") or ""),
        "author_id": str(author.get("id") or raw.get("author_id") or ""),
        "created_ts": created_ts,
        "is_reply": is_reply,
        "is_repost": bool(raw.get("reposted_by")),
        "photos": extract_photo_urls(raw),
        "raw": raw,
    }


def normalize_weir(raw: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Normalise one Weir /v1/x/users/{user}/... post object."""
    if not isinstance(raw, dict):
        return None
    tid = raw.get("id")
    if not tid:
        return None
    author = raw.get("author") if isinstance(raw.get("author"), dict) else {}
    created = raw.get("createdAt")
    created_ts = 0.0
    if isinstance(created, (int, float)):
        created_ts = float(created)
    elif isinstance(created, str) and created:
        try:
            parsed = datetime.fromisoformat(created.replace("Z", "+00:00"))
            created_ts = parsed.timestamp()
        except Exception:
            created_ts = 0.0
    text = str(raw.get("text") or "")
    retweeted = raw.get("retweetedPost")
    if isinstance(retweeted, dict):
        if not text:
            text = str(retweeted.get("text") or "")
        if not raw.get("media") and retweeted.get("media"):
            raw = dict(raw)
            raw["media"] = retweeted.get("media")
    is_reply = bool(raw.get("isReply") or raw.get("inReplyToId") or raw.get("replyingTo"))
    return {
        "id": str(tid),
        "text": text,
        "author": str(author.get("username") or author.get("screen_name") or ""),
        "author_id": str(author.get("id") or raw.get("author_id") or ""),
        "created_ts": created_ts,
        "is_reply": is_reply,
        "is_repost": bool(retweeted),
        "photos": extract_photo_urls(raw),
        "raw": raw,
    }


def normalize_getxapi(raw: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Normalise one GetXAPI /twitter/user/tweets_and_replies tweet."""
    if not isinstance(raw, dict):
        return None
    tid = raw.get("id")
    if not tid:
        return None
    author = raw.get("author") if isinstance(raw.get("author"), dict) else {}
    created = raw.get("createdAt")
    created_ts = 0.0
    if isinstance(created, (int, float)):
        created_ts = float(created)
    elif isinstance(created, str) and created:
        for fmt in ("%a %b %d %H:%M:%S %z %Y",):
            try:
                created_ts = datetime.strptime(created, fmt).timestamp()
                break
            except Exception:
                continue
        if created_ts == 0.0:
            try:
                created_ts = datetime.fromisoformat(created.replace("Z", "+00:00")).timestamp()
            except Exception:
                created_ts = 0.0
    is_reply = bool(raw.get("isReply") or raw.get("inReplyToId") or raw.get("in_reply_to_status_id_str"))
    return {
        "id": str(tid),
        "text": str(raw.get("text") or ""),
        "author": str(author.get("userName") or author.get("username") or author.get("screen_name") or ""),
        "author_id": str(author.get("id") or raw.get("author_id") or ""),
        "created_ts": created_ts,
        "is_reply": is_reply,
        "is_repost": bool(raw.get("retweeted_tweet") or raw.get("retweeted")),
        "photos": extract_photo_urls(raw),
        "raw": raw,
    }


# ---------------------------------------------------------------------------
# Image download + OCR fallback (Gemini Vision -> OCR.space)
# ---------------------------------------------------------------------------
def guess_image_mime(data: bytes, url: str = "", content_type: str = "") -> str:
    ct = (content_type or "").split(";")[0].strip().lower()
    if ct.startswith("image/"):
        return ct
    if data[:3] == b"\xff\xd8\xff":
        return "image/jpeg"
    if data[:8] == b"\x89PNG\r\n\x1a\n":
        return "image/png"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    if data[:6] in (b"GIF87a", b"GIF89a"):
        return "image/gif"
    if data[:2] == b"BM":
        return "image/bmp"
    low = (url or "").lower()
    if ".png" in low:
        return "image/png"
    if ".webp" in low:
        return "image/webp"
    return "image/jpeg"


async def download_image(client: httpx.AsyncClient, url: str) -> Optional[tuple]:
    try:
        res = await client.get(url, headers={"User-Agent": USER_AGENT}, follow_redirects=True)
        if res.status_code != 200 or not res.content:
            return None
        return res.content, guess_image_mime(res.content, url, res.headers.get("content-type", ""))
    except Exception:
        return None


async def gemini_ocr_image(
    client: httpx.AsyncClient,
    image_bytes: bytes,
    mime: str,
    api_key: str,
    model: str,
) -> str:
    """Tier 1: Gemini Vision REST. No temperature/top_p/top_k set."""
    if not api_key:
        return ""
    url = f"{GEMINI_API_BASE}/{model}:generateContent"
    b64 = base64.b64encode(image_bytes).decode("ascii")
    payload = {
        "contents": [
            {
                "parts": [
                    {"text": GEMINI_OCR_PROMPT},
                    {"inline_data": {"mime_type": mime, "data": b64}},
                ]
            }
        ]
    }
    try:
        res = await client.post(url, params={"key": api_key}, json=payload)
        if res.status_code != 200:
            return ""
        data = res.json()
        parts = (((data.get("candidates") or [{}])[0].get("content") or {}).get("parts") or [])
        return "".join(str(p.get("text") or "") for p in parts if isinstance(p, dict)).strip()
    except Exception:
        return ""


async def ocr_space_image(
    client: httpx.AsyncClient,
    image_bytes: bytes,
    mime: str,
    api_key: str,
    url: str = OCR_SPACE_URL_DEFAULT,
) -> str:
    """Tier 2: OCR.space. Skips images larger than 1 MB."""
    if not api_key or len(image_bytes) > OCR_SPACE_MAX_BYTES:
        return ""
    try:
        ext = "png" if "png" in mime else "jpg"
        files = {"file": (f"image.{ext}", image_bytes, mime)}
        data = {"apikey": api_key, "language": "eng", "isOverlayRequired": False}
        res = await client.post(url, files=files, data=data)
        if res.status_code != 200:
            return ""
        body = res.json()
        if body.get("IsErroredOnProcessing"):
            return ""
        parsed = body.get("ParsedResults") or []
        if parsed and isinstance(parsed[0], dict):
            return str(parsed[0].get("ParsedText") or "")
    except Exception:
        return ""
    return ""


async def ocr_codes_from_photos(
    client: httpx.AsyncClient, cfg: Dict[str, Any], photos: List[str]
) -> tuple:
    """Try OCR on tweet photos. Returns (codes, image_url_used)."""
    used_url: Optional[str] = None
    for url in (photos or [])[:2]:
        downloaded = await download_image(client, url)
        if not downloaded:
            continue
        image_bytes, mime = downloaded
        if used_url is None:
            used_url = url
        # Tier 1: Gemini Vision REST
        if cfg.get("gemini_api_key"):
            text = await gemini_ocr_image(
                client, image_bytes, mime,
                cfg["gemini_api_key"], cfg.get("gemini_ocr_model", "gemini-3.5-flash-lite"),
            )
            codes = extract_codes_from_text(text)
            if codes:
                return codes, url
        # Tier 2: OCR.space
        if cfg.get("ocr_space_api_key") and len(image_bytes) <= OCR_SPACE_MAX_BYTES:
            text = await ocr_space_image(
                client, image_bytes, mime,
                cfg["ocr_space_api_key"], cfg.get("ocr_space_url", OCR_SPACE_URL_DEFAULT),
            )
            codes = extract_codes_from_text(text)
            if codes:
                return codes, url
    return [], used_url


# ---------------------------------------------------------------------------
# Provider fetchers. Each returns (tweets: list, error: Optional[str]).
# ---------------------------------------------------------------------------
def _fxtwitter_body_snippet(res: Any) -> str:
    try:
        text = res.text or ""
    except Exception:
        text = ""
    return str(text)[:180]


def _fx_headers() -> Dict[str, str]:
    return {"User-Agent": USER_AGENT, "Accept": "application/json"}


def _fx_id_cache(cfg: Dict[str, Any]) -> Dict[str, str]:
    cache = cfg.get("_fx_user_id_cache")
    if not isinstance(cache, dict):
        cache = {}
        cfg["_fx_user_id_cache"] = cache
    return cache


async def resolve_fxtwitter_user_id(
    client: httpx.AsyncClient, cfg: Dict[str, Any], handle: str
) -> str:
    """Resolve and cache a handle's numeric user id via /2/profile/{handle}."""
    raw_handle = str(handle or "").strip().lstrip("@")
    if not raw_handle:
        return ""
    if raw_handle.lower().startswith("id:"):
        bare = raw_handle[3:].strip()
        return bare if bare.isdigit() else ""
    cache = _fx_id_cache(cfg)
    cached = cache.get(raw_handle.lower())
    if cached:
        return cached
    base = cfg.get("fxtwitter_base", FXTWITTER_BASE_DEFAULT)
    url = f"{base}/2/profile/{raw_handle}"
    try:
        res = await client.get(url, headers=_fx_headers(), timeout=FXTWITTER_TIMEOUT)
    except Exception:
        return ""
    if res.status_code != 200:
        return ""
    try:
        data = res.json()
    except Exception:
        return ""
    if not isinstance(data, dict):
        return ""
    inner = data.get("data") if isinstance(data.get("data"), dict) else {}
    user = data.get("user") if isinstance(data.get("user"), dict) else (
        inner.get("user") if isinstance(inner.get("user"), dict) else (
            inner if inner else data
        )
    )
    uid = str(user.get("id") or data.get("id") or data.get("user_id") or "").strip()
    if uid.isdigit():
        cache[raw_handle.lower()] = uid
        return uid
    return ""


async def _fetch_fxtwitter_full(
    client: httpx.AsyncClient, cfg: Dict[str, Any], handle: str, media: bool = False
) -> tuple:
    """Return (tweets, error, http_status) using the verified no-count FxTwitter format."""
    base = cfg.get("fxtwitter_base", FXTWITTER_BASE_DEFAULT)
    endpoint = "media" if media else "statuses"
    raw_handle = str(handle or "").strip().lstrip("@")
    slug = raw_handle
    fallback_slug = raw_handle
    if raw_handle.lower().startswith("id:"):
        fallback_slug = raw_handle
    else:
        uid = await resolve_fxtwitter_user_id(client, cfg, raw_handle)
        if uid:
            slug = f"id:{uid}"

    async def _get(use_slug: str):
        url = f"{base}/2/profile/{use_slug}/{endpoint}"
        full_url = url if media else f"{url}?with_replies=1"
        res = await client.get(full_url, headers=_fx_headers(), timeout=FXTWITTER_TIMEOUT)
        return res, full_url

    try:
        res, full_url = await _get(slug)
    except Exception as e:
        return [], f"fxtwitter request error url={slug}: {e}", None

    # If the id: route fails, retry once with the original handle slug.
    if slug != fallback_slug and (res.status_code not in (200, 204) or _fx_json_code(res) not in (None, 200, 204)):
        try:
            res, full_url = await _get(fallback_slug)
        except Exception as e:
            return [], f"fxtwitter request error url={fallback_slug}: {e}", None

    status = res.status_code
    # 204 No Content is a valid "no new posts" response: not an error and no body to parse.
    if status == 204:
        return [], None, status
    if status != 200:
        snippet = _fxtwitter_body_snippet(res)
        return [], f"fxtwitter http {status} url={full_url} body={snippet!r}", status
    try:
        data = res.json()
    except Exception:
        snippet = _fxtwitter_body_snippet(res)
        return [], f"fxtwitter invalid json url={full_url} body={snippet!r}", status
    if not isinstance(data, dict):
        snippet = _fxtwitter_body_snippet(res)
        return [], f"fxtwitter unexpected payload url={full_url} body={snippet!r}", status
    code_val = data.get("code")
    if code_val is not None:
        try:
            code_int = int(code_val)
        except (TypeError, ValueError):
            code_int = None
        if code_int not in (200, 204):
            snippet = _fxtwitter_body_snippet(res)
            return [], f"fxtwitter json code {code_val} url={full_url} body={snippet!r}", status
    results = data.get("results")
    if not isinstance(results, list):
        return [], None, status
    profile = data.get("user") if isinstance(data.get("user"), dict) else {}
    if not profile and isinstance(data.get("profile"), dict):
        profile = data.get("profile")
    profile_id = str(profile.get("id") or data.get("user_id") or "").strip()
    tweets = []
    target_lower = raw_handle.lower()
    for item in results:
        norm = normalize_fxtwitter(item)
        if not norm or norm["is_reply"]:
            continue
        if not norm.get("author_id") and profile_id.isdigit():
            norm["author_id"] = profile_id
        # Reposts/quoted third-party items must not masquerade as the target's own drop.
        if not raw_handle.lower().startswith("id:") and norm.get("author"):
            if norm["author"].lstrip("@").lower() != target_lower:
                continue
        if norm.get("author_id") and not raw_handle.lower().startswith("id:"):
            _fx_id_cache(cfg).setdefault(target_lower, norm["author_id"])
        norm["source"] = "fxtwitter"
        norm["target_handle"] = raw_handle
        tweets.append(norm)
    return tweets, None, status


def _fx_json_code(res: Any) -> Any:
    try:
        data = res.json()
    except Exception:
        return None
    if isinstance(data, dict) and data.get("code") is not None:
        return data.get("code")
    return None


async def fetch_fxtwitter(
    client: httpx.AsyncClient, cfg: Dict[str, Any], handle: str, media: bool = False
) -> tuple:
    tweets, err, _status = await _fetch_fxtwitter_full(client, cfg, handle, media=media)
    return tweets, err


async def fetch_weir(
    client: httpx.AsyncClient, cfg: Dict[str, Any], handle: str, media: bool = False
) -> tuple:
    api_key = cfg.get("weir_api_key", "")
    if not api_key:
        return [], "weir key missing"
    base = cfg.get("weir_base", WEIR_BASE_DEFAULT)
    endpoint = "media" if media else "replies"
    url = f"{base}/v1/x/users/{handle}/{endpoint}"
    try:
        res = await client.get(
            url, params={"limit": 20},
            headers={"User-Agent": USER_AGENT, "Authorization": f"Bearer {api_key}"},
        )
    except Exception as e:
        return [], f"weir request error: {e}"
    if res.status_code != 200:
        return [], f"weir http {res.status_code}"
    try:
        data = res.json()
    except Exception:
        return [], "weir invalid json"
    rows = data.get("data") if isinstance(data, dict) else None
    if not isinstance(rows, list):
        return [], None
    tweets = []
    for item in rows:
        norm = normalize_weir(item)
        if not norm or norm["is_reply"]:
            continue
        norm["source"] = "weir"
        tweets.append(norm)
    return tweets, None


async def fetch_getxapi(
    client: httpx.AsyncClient, cfg: Dict[str, Any], handle: str, api_key: str, media: bool = False
) -> tuple:
    if not api_key:
        return [], "getxapi key missing"
    base = cfg.get("getxapi_base", GETXAPI_BASE_DEFAULT)
    endpoint = "media" if media else "tweets_and_replies"
    url = f"{base}/twitter/user/{endpoint}"
    try:
        res = await client.get(
            url, params={"userName": handle},
            headers={"User-Agent": USER_AGENT, "Authorization": f"Bearer {api_key}"},
        )
    except Exception as e:
        return [], f"getxapi request error: {e}"
    if res.status_code != 200:
        return [], f"getxapi http {res.status_code}"
    try:
        data = res.json()
    except Exception:
        return [], "getxapi invalid json"
    rows = None
    if isinstance(data, dict):
        rows = data.get("tweets") if isinstance(data.get("tweets"), list) else data.get("media")
    if not isinstance(rows, list):
        return [], None
    tweets = []
    for item in rows:
        norm = normalize_getxapi(item)
        if not norm or norm["is_reply"]:
            continue
        norm["source"] = "getxapi"
        tweets.append(norm)
    return tweets, None


# ---------------------------------------------------------------------------
# Watcher engine
# ---------------------------------------------------------------------------
SUPPORTED_PROVIDERS = ("fxtwitter", "weir", "getxapi")


class XWatcher:
    """Polling engine for target X accounts with in-process dispatch callbacks.

    Injected callables keep this module isolated from bot.py:
      * on_code_detected(code, source, tweet_id, tweet_text, image_url=None)
      * load_json(path) / save_json(path, data)  (Neon write-through storage)
      * is_active() -> bool  (bot's global pause state, read in-process)
      * alert_admin(text) -> awaitable/None  (optional admin DM alert)
    """

    def __init__(
        self,
        *,
        on_code_detected: Callable,
        load_json: Callable,
        save_json: Callable,
        seen_file: str,
        dispatched_file: str,
        is_active: Optional[Callable[[], bool]] = None,
        alert_admin: Optional[Callable] = None,
        logger: Optional[Callable[[str], None]] = None,
        cfg: Optional[Dict[str, Any]] = None,
    ):
        self.on_code_detected = on_code_detected
        self.load_json = load_json
        self.save_json = save_json
        self.seen_file = seen_file
        self.dispatched_file = dispatched_file
        self.is_active = is_active or (lambda: True)
        self.alert_admin = alert_admin
        self.logger = logger or (lambda msg: print(msg, flush=True))
        self.cfg = cfg or load_config()
        self.client: Optional[httpx.AsyncClient] = None

        self._seen_ids: List[str] = []
        self._seen_set = set()
        self._seen_initialized = False
        self._max_seen_id: Dict[str, int] = {}
        self._handle_id_cache: Dict[str, str] = {}
        self._dispatched: Dict[str, float] = {}
        self._primary_fails = 0
        self._statuses_consecutive_failures = 0
        self._fx_down_since: Optional[float] = None
        self._fx_last_alert = 0.0
        self._weir_last = 0.0
        self._gx_key_idx = 0
        self._gx_cooldown_until = 0.0
        self._load_state()

    # -- state -------------------------------------------------------------
    def log(self, msg: str) -> None:
        try:
            self.logger(msg)
        except Exception:
            pass

    def _load_state(self) -> None:
        seen = self.load_json(self.seen_file) or {}
        ids = seen.get("ids") if isinstance(seen, dict) else []
        if not isinstance(ids, list):
            ids = []
        self._seen_ids = [str(x) for x in ids if x][-SEEN_TWEETS_CAP:]
        self._seen_set = set(self._seen_ids)
        self._seen_initialized = bool(seen.get("initialized")) if isinstance(seen, dict) else False
        if self._seen_ids:
            self._seen_initialized = True
        raw_max = seen.get("max_seen_id") if isinstance(seen, dict) else {}
        self._max_seen_id = {}
        if isinstance(raw_max, dict):
            for handle_key, value in raw_max.items():
                try:
                    self._max_seen_id[str(handle_key).lower()] = int(value)
                except (TypeError, ValueError):
                    continue

        disp = self.load_json(self.dispatched_file) or {}
        codes = disp.get("codes") if isinstance(disp, dict) else {}
        if not isinstance(codes, dict):
            codes = {}
        now = time.time()
        self._dispatched = {
            str(k): float(v)
            for k, v in codes.items()
            if isinstance(v, (int, float)) and now - float(v) <= DISPATCHED_CODE_TTL
        }

    def _bump_max_seen(self, handle_key: str, tid: str) -> None:
        key = str(handle_key or "").strip().lower()
        if not key:
            return
        try:
            tid_int = int(str(tid))
        except (TypeError, ValueError):
            return
        if tid_int > self._max_seen_id.get(key, 0):
            self._max_seen_id[key] = tid_int

    def _record_seen(self, new_ids: List[str]) -> None:
        for tid in new_ids:
            tid = str(tid or "")
            if not tid or tid in self._seen_set:
                continue
            self._seen_ids.append(tid)
            self._seen_set.add(tid)
        if len(self._seen_ids) > SEEN_TWEETS_CAP:
            self._seen_ids = self._seen_ids[-SEEN_TWEETS_CAP:]
            self._seen_set = set(self._seen_ids)
        self.save_json(self.seen_file, {
            "ids": self._seen_ids,
            "max_seen_id": dict(self._max_seen_id),
            "initialized": True,
            "updated_at": time.time(),
        })

    def _should_dispatch(self, code: str) -> bool:
        now = time.time()
        pruned = {
            c: ts for c, ts in self._dispatched.items()
            if now - ts <= DISPATCHED_CODE_TTL
        }
        self._dispatched = pruned
        if code in pruned:
            return False
        pruned[code] = now
        self.save_json(self.dispatched_file, {
            "codes": pruned,
            "updated_at": now,
        })
        return True

    # -- targets -----------------------------------------------------------
    def _handles_for(self, provider: str) -> List[str]:
        names = [h.strip().lstrip("@") for h in (self.cfg.get("target_user_names") or []) if h and h.strip()]
        ids = [str(i).strip() for i in (self.cfg.get("target_user_ids") or []) if str(i).strip()]
        handles: List[str] = []
        for name in names:
            if name.lower().startswith("id:"):
                bare = name[3:].strip()
                if not bare.isdigit():
                    continue
                handles.append(f"id:{bare}" if provider == "fxtwitter" else bare)
                continue
            handles.append(name)
        for uid in ids:
            bare = uid[3:] if uid.lower().startswith("id:") else uid
            if not bare.isdigit():
                continue
            if provider == "fxtwitter":
                handles.append(f"id:{bare}")
            else:
                handles.append(bare)
        # De-duplicate case-insensitively while preserving order
        out: List[str] = []
        seen = set()
        for h in handles:
            key = h.lower()
            if key not in seen:
                seen.add(key)
                out.append(h)
        return out

    def _cache_author_ids(self, handle: str, tweets: List[Dict[str, Any]]) -> None:
        for tweet in tweets or []:
            author_id = str(tweet.get("author_id") or "").strip()
            if not author_id.isdigit():
                continue
            for key in (
                str(handle or "").strip().lower(),
                str(tweet.get("author") or "").strip().lstrip("@").lower(),
            ):
                if key and not key.startswith("id:"):
                    self._handle_id_cache[key] = author_id
                    _fx_id_cache(self.cfg)[key] = author_id
            break

    @staticmethod
    def _is_fx_404_500_error(err: str) -> bool:
        return bool(re.search(r"(?:http|json code)\s+(?:404|500)\b", str(err or "")))

    # -- providers ---------------------------------------------------------
    async def _poll_fxtwitter(self, tweets_out: List[Dict[str, Any]], cycle: int) -> bool:
        handles = self._handles_for("fxtwitter")
        if not handles:
            return False
        any_ok = False
        statuses_ok_all = True
        for handle in handles:
            res, err, status = await _fetch_fxtwitter_full(
                self.client, self.cfg, handle, media=False
            )
            if err:
                statuses_ok_all = False
                self.log(f"[x-watcher] fxtwitter {handle}: {err}")
                if self._is_fx_404_500_error(err):
                    self.log(f"[x-watcher] fxtwitter {handle}: statuses failed; trying /media fallback")
                    mres, merr, mstatus = await _fetch_fxtwitter_full(
                        self.client, self.cfg, handle, media=True
                    )
                    if merr:
                        code = mstatus if mstatus is not None else "err"
                        self.log(
                            f"[x-watcher] fxtwitter media fallback {handle} "
                            f"http={code} count=0 err={merr}"
                        )
                    else:
                        self.log(
                            f"[x-watcher] fxtwitter media fallback {handle} "
                            f"http={mstatus if mstatus is not None else 200} count={len(mres)}"
                        )
                        any_ok = True
                        self._cache_author_ids(handle, mres)
                        tweets_out.extend(mres)
                continue
            any_ok = True
            self._cache_author_ids(handle, res)
            tweets_out.extend(res)
            check_media = bool(self.cfg.get("fxtwitter_check_media")) or (cycle % 2 == 0)
            if check_media:
                mres, merr, mstatus = await _fetch_fxtwitter_full(
                    self.client, self.cfg, handle, media=True
                )
                if merr:
                    code = mstatus if mstatus is not None else "err"
                    self.log(f"[x-watcher] fxtwitter media {handle} http={code}: {merr}")
                else:
                    self.log(
                        f"[x-watcher] fxtwitter media {handle} "
                        f"http={mstatus if mstatus is not None else 200} count={len(mres)}"
                    )
                    self._cache_author_ids(handle, mres)
                    tweets_out.extend(mres)
        if statuses_ok_all:
            self._statuses_consecutive_failures = 0
        else:
            self._statuses_consecutive_failures += 1
        return any_ok

    async def _update_fxtwitter_health(self, ok: bool) -> None:
        now = time.time()
        if ok:
            self._fx_down_since = None
            return
        if self._fx_down_since is None:
            self._fx_down_since = now
            return
        if (
            now - self._fx_down_since >= FXTWITTER_DOWN_ALERT_AFTER
            and now - self._fx_last_alert >= FXTWITTER_ALERT_EVERY
        ):
            self._fx_last_alert = now
            if self.alert_admin:
                mins = int((now - self._fx_down_since) // 60)
                msg = (
                    f"⚠️ *FxTwitter watcher*: upstream has been down for `{mins}` min. "
                    "Backup providers will be used."
                )
                try:
                    res = self.alert_admin(msg)
                    if inspect.isawaitable(res):
                        await res
                except Exception as e:
                    self.log(f"[x-watcher] admin alert error: {e}")

    async def _poll_weir(self, tweets_out: List[Dict[str, Any]]) -> bool:
        if not self.cfg.get("weir_api_key"):
            return False
        min_interval = max(120.0, float(self.cfg.get("weir_min_interval", 120.0)))
        now = time.time()
        if now - self._weir_last < min_interval:
            return False
        self._weir_last = now
        handles = self._handles_for("weir")
        if not handles:
            return False
        any_ok = False
        for handle in handles:
            res, err = await fetch_weir(self.client, self.cfg, handle)
            if err:
                self.log(f"[x-watcher] weir {handle}: {err}")
                continue
            any_ok = True
            tweets_out.extend(res)
        return any_ok

    async def _poll_getxapi(self, tweets_out: List[Dict[str, Any]]) -> bool:
        keys = self.cfg.get("twitter_api_keys") or []
        if not keys:
            return False
        if time.time() < self._gx_cooldown_until:
            return False
        handles = self._handles_for("getxapi")
        if not handles:
            return False
        any_ok = False
        for handle in handles:
            key = keys[self._gx_key_idx % len(keys)]
            self._gx_key_idx += 1
            res, err = await fetch_getxapi(self.client, self.cfg, handle, key)
            if err:
                self.log(f"[x-watcher] getxapi {handle}: {err}")
                if "429" in err:
                    self._gx_cooldown_until = time.time() + 60.0
                    break
                continue
            any_ok = True
            tweets_out.extend(res)
        return any_ok

    # -- dispatch ----------------------------------------------------------
    async def _dispatch_tweet(self, tweet: Dict[str, Any]) -> None:
        text = str(tweet.get("text") or "")
        photos = tweet.get("photos") or []
        image_url = photos[0] if photos else None
        codes = extract_codes_from_text(text)
        if not codes and photos:
            ocr_codes, used_url = await ocr_codes_from_photos(self.client, self.cfg, photos)
            if used_url:
                image_url = used_url
            codes = ocr_codes
        if not codes:
            return
        if not self.is_active():
            self.log(f"[x-watcher] bot paused; skipping dispatch for {tweet.get('id')}")
            return
        for code in codes:
            if not self._should_dispatch(code):
                continue
            try:
                res = self.on_code_detected(
                    code,
                    tweet.get("source") or "x",
                    str(tweet.get("id") or ""),
                    text,
                    image_url,
                )
                if inspect.isawaitable(res):
                    await res
            except Exception as e:
                self.log(f"[x-watcher] on_code_detected error for {code}: {e}")

    @staticmethod
    def _tweet_handle_key(tweet: Dict[str, Any]) -> str:
        key = str(
            tweet.get("target_handle")
            or tweet.get("author")
            or ""
        ).strip().lstrip("@").lower()
        return key

    @staticmethod
    def _tweet_created_ts(tweet: Dict[str, Any]) -> float:
        try:
            created_ts = float(tweet.get("created_ts") or 0.0)
        except (TypeError, ValueError):
            created_ts = 0.0
        if created_ts > 0:
            return created_ts
        raw = tweet.get("raw") if isinstance(tweet.get("raw"), dict) else {}
        for key in ("created_timestamp", "created_at", "createdAt"):
            if key in raw and raw.get(key) not in (None, ""):
                parsed = _parse_created_ts(raw.get(key))
                if parsed > 0:
                    return parsed
        return 0.0

    async def handle_new_tweets(self, tweets: List[Dict[str, Any]]) -> None:
        ordered = sorted(
            tweets or [],
            key=lambda t: (
                float(t.get("created_ts") or 0.0),
                int(t["id"]) if str(t.get("id") or "").isdigit() else 0,
            ),
        )
        page_ids: List[str] = []
        page_seen = set()
        page_tweets: Dict[str, Dict[str, Any]] = {}
        for t in ordered:
            tid = str(t.get("id") or "")
            if not tid or tid in page_seen:
                continue
            if t.get("is_reply"):
                continue
            page_seen.add(tid)
            page_ids.append(tid)
            page_tweets[tid] = t

        if not self._seen_initialized:
            # First baseline: mark everything seen without firing old codes.
            for tid in page_ids:
                tweet = page_tweets.get(tid) or {}
                self._bump_max_seen(self._tweet_handle_key(tweet), tid)
            self._record_seen(page_ids)
            self._seen_initialized = True
            return

        try:
            max_age_minutes = float(
                self.cfg.get("max_tweet_age_minutes", MAX_TWEET_AGE_MINUTES)
            )
        except (TypeError, ValueError):
            max_age_minutes = MAX_TWEET_AGE_MINUTES
        max_age_seconds = max(0.0, max_age_minutes) * 60.0
        now = time.time()

        for tid in page_ids:
            tweet = page_tweets.get(tid) or {}
            hkey = self._tweet_handle_key(tweet)
            if tid in self._seen_set:
                self._bump_max_seen(hkey, tid)
                continue
            tid_int = int(tid) if tid.isdigit() else 0
            max_seen = self._max_seen_id.get(hkey, 0)
            if tid_int and max_seen and tid_int <= max_seen:
                self._record_seen([tid])
                continue
            created_ts = self._tweet_created_ts(tweet)
            if created_ts > 0 and max_age_seconds > 0 and (now - created_ts) > max_age_seconds:
                self._bump_max_seen(hkey, tid)
                self._record_seen([tid])
                continue
            self._bump_max_seen(hkey, tid)
            self._record_seen([tid])
            try:
                await self._dispatch_tweet(tweet)
            except Exception as e:
                self.log(f"[x-watcher] dispatch error for {tid}: {e}")

    # -- main loop ---------------------------------------------------------
    async def poll_once(self, cycle: int = 1) -> Optional[float]:
        providers = [p for p in (self.cfg.get("providers") or []) if p in SUPPORTED_PROVIDERS]
        if not providers:
            providers = ["fxtwitter"]
        primary = providers[0]
        tweets: List[Dict[str, Any]] = []
        ok = False

        statuses_healthy = True
        if primary == "fxtwitter":
            ok = await self._poll_fxtwitter(tweets, cycle)
            statuses_healthy = self._statuses_consecutive_failures == 0
            await self._update_fxtwitter_health(ok and statuses_healthy)
        elif primary == "weir":
            ok = await self._poll_weir(tweets)
        elif primary == "getxapi":
            ok = await self._poll_getxapi(tweets)

        primary_healthy = ok and statuses_healthy
        if primary_healthy:
            self._primary_fails = 0
        else:
            self._primary_fails += 1
            interval = poll_interval_for(self.cfg)
            threshold = max(
                1, int(self.cfg.get("fxtwitter_fail_threshold", FXTWITTER_FAIL_THRESHOLD))
            )
            if not ok and self._primary_fails < threshold:
                if primary == "fxtwitter":
                    backoff = max(FXTWITTER_FAIL_BACKOFF, interval)
                    has_backups = bool(
                        self.cfg.get("weir_api_key") or self.cfg.get("twitter_api_keys")
                    )
                    if (
                        not has_backups
                        and is_peak_wat(
                            None, self.cfg.get("peak_hours_wat", "9-23")
                        )
                    ):
                        backoff = min(backoff, FXTWITTER_PEAK_NO_BACKUP_BACKOFF)
                    return backoff
                return interval
            # Escalate to backups after the configured threshold of statuses failures,
            # even when /media succeeded.
            if self._primary_fails >= threshold:
                for backup in providers[1:]:
                    if backup == "weir":
                        bok = await self._poll_weir(tweets)
                    elif backup == "getxapi":
                        bok = await self._poll_getxapi(tweets)
                    else:
                        continue
                    if bok:
                        ok = True
                        break

        if ok:
            dedup: Dict[str, Dict[str, Any]] = {}
            for t in tweets:
                tid = str(t.get("id") or "")
                if tid and tid not in dedup:
                    dedup[tid] = t
            await self.handle_new_tweets(list(dedup.values()))
        return None

    async def close(self) -> None:
        if self.client is not None:
            try:
                await self.client.aclose()
            finally:
                self.client = None

    async def run(self) -> None:
        cfg = self.cfg
        if not cfg.get("enabled"):
            self.log("[x-watcher] disabled (ENABLE_X_WATCHER=false)")
            return
        if cfg.get("peak_hours_warning"):
            self.log(f"[x-watcher] WARNING: {cfg['peak_hours_warning']}")
        else:
            norm_peak, peak_warning = normalize_peak_hours(cfg.get("peak_hours_wat", "9-23"))
            if peak_warning:
                self.log(f"[x-watcher] WARNING: {peak_warning}")
            cfg["peak_hours_wat"] = norm_peak
        self.client = httpx.AsyncClient(
            timeout=httpx.Timeout(20.0, connect=10.0),
            headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
        )
        peak_range = cfg.get("peak_hours_wat", "9-23")
        cur_hour = wat_hour()
        is_peak = is_peak_wat(None, peak_range)
        peak_secs = max(5.0, float(cfg.get("poll_interval", 20.0)))
        offpeak_secs = max(10.0, float(cfg.get("offpeak_interval", 90.0)))
        self.log(
            f"[x-watcher] peak_hours={peak_range} WAT "
            f"(current_hour={cur_hour} -> PEAK {peak_secs:g}s | OFFPEAK {offpeak_secs:g}s)"
        )
        self.log(
            f"[x-watcher] started providers={','.join(cfg.get('providers') or [])} "
            f"targets={','.join(self._handles_for('fxtwitter'))}"
        )
        cycle = 0
        try:
            while True:
                cycle += 1
                wait_override = None
                try:
                    wait_override = await self.poll_once(cycle)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    self.log(f"[x-watcher] poll loop error: {e}")
                sleep_for = wait_override if wait_override is not None else poll_interval_for(cfg)
                await asyncio.sleep(max(1.0, float(sleep_for)))
        finally:
            await self.close()


async def run_x_watcher(**kwargs) -> None:
    """Convenience entrypoint: instantiate and run the watcher."""
    watcher = XWatcher(**kwargs)
    await watcher.run()
