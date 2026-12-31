# Licensed under the Attribution-NonCommercial-ShareAlike 4.0 International
# See LICENSE.txt for terms. No warranty; use at your own risk.
# Copyright (c) 2025 R4V3N. All rights reserved.

# telegram_bridge.py — Telegram → MT5 bridge (robust parser + global counter)
# Python 3.11+.  pip install telethon python-dotenv
import asyncio, json, logging, time, re, os, sys, unicodedata
from datetime import datetime, timedelta, timezone
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
# pyrefly: ignore[missing-import]
from telethon import TelegramClient, events
# pyrefly: ignore[missing-import]
from telethon.sessions import StringSession
from persistence import HistoryStore, NewSignal

# =====================================================================
# Helpers (normalization, numbers, env)
# =====================================================================

try:
    # pyrefly: ignore[missing-import]
    from dotenv import load_dotenv
except ImportError:
    raise SystemExit("Install python-dotenv: pip install python-dotenv")

def load_env():
    """Load .env from common locations (cwd, script dir, exe dir when frozen)."""
    candidates = [
        Path.cwd() / ".env",
        Path(__file__).resolve().parent / ".env",
    ]
    if getattr(sys, "frozen", False):  # if bundled via PyInstaller
        candidates.insert(0, Path(sys.executable).resolve().parent / ".env")

    for p in candidates:
        if p.exists():
            load_dotenv(p, override=False)
            print(f"[.env] loaded: {p}")
            break
    else:
        load_dotenv(override=False)

def normalize_spaces(s: str) -> str:
    """Normalize weird Unicode spaces, mathematical bold fonts, and fullwidth symbols."""
    if not s:
        return s
    s = unicodedata.normalize("NFKC", s)
    return (
        s.replace('\u00A0', ' ')  # NBSP
         .replace('\u202F', ' ')  # narrow NBSP
         .replace('\u2007', ' ')  # figure space
         .replace('\ufeff', ' ')  # BOM
         .replace('＠', '@')      # fullwidth '@'
    )

def normalize_price(num_str: str) -> float | None:
    """
    Convert strings like '109,840', '1,234.56', '1.234,56', '3391', '3391,5' to float.
    Assumes:
      - If both '.' and ',' appear, ',' are thousands and '.' is decimal (US style), OR
        '.' are thousands and ',' is decimal (EU style). We detect by final separator block length.
      - If only one of them appears, decide by rightmost group length (<=2 -> decimal).
    """
    s = num_str.strip()
    # Remove weird spaces
    s = s.replace('\u00A0', ' ').replace(' ', '')

    if ',' in s and '.' in s:
        # Decide decimal separator by last occurrence
        last_comma = s.rfind(',')
        last_dot   = s.rfind('.')
        if last_comma > last_dot:
            # comma as decimal, dots as thousands: 1.234,56
            s = s.replace('.', '')
            s = s.replace(',', '.')
        else:
            # dot as decimal, commas as thousands: 1,234.56
            s = s.replace(',', '')
    elif ',' in s:
        # Only comma present -> decide by group length after last comma
        right = s.split(',')[-1]
        if 1 <= len(right) <= 2:
            # comma is decimal
            s = s.replace('.', '')  # any stray dots were thousands
            s = s.replace(',', '.')
        else:
            # comma is thousands
            s = s.replace(',', '')
    elif '.' in s:
        # Only dot present -> decide by group length after last dot
        right = s.split('.')[-1]
        if not (1 <= len(right) <= 2):
            # dot is thousands
            s = s.replace('.', '')

    try:
        return float(s)
    except ValueError:
        return None

def num(s: str):
    """
    Robust numeric parser:
    - Tolerates thousands separators (',' or ' ' or NBSP) and apostrophes.
    - Handles decimal separator '.' or ','.
    """
    if s is None:
        return None
    x = s.strip()
    x = (x.replace(' ', '')
          .replace('\u00A0', '')
          .replace('\u202F', '')
          .replace('\u2007', '')
          .replace("’", "")
          .replace("'", ""))
    if ',' in x and '.' in x:
        # assume commas are thousands
        x2 = x.replace(',', '')
    else:
        if ',' in x:
            parts = x.split(',')
            if len(parts) > 1 and all(len(p) == 3 for p in parts[1:]):
                x2 = ''.join(parts)          # thousands commas
            else:
                x2 = x.replace(',', '.')     # decimal comma
        else:
            x2 = x
    try:
        return float(x2)
    except Exception:
        return None

load_env()

# =====================================================================
# Config & State
# =====================================================================

TELEGRAM_API_ID       = int(os.getenv("TELEGRAM_API_ID", "0"))
TELEGRAM_API_HASH     = os.getenv("TELEGRAM_API_HASH", "")
TELEGRAM_PHONE        = os.getenv("TELEGRAM_PHONE", "")
TELEGRAM_SESSION_NAME = os.getenv("SESSION_NAME", "tg_bridge_session")
TELEGRAM_SESSION_STRING = os.getenv("TELEGRAM_SESSION_STRING", "").strip()

# WATCH_CHATS: support JSON or comma/semicolon list
wc_json = os.getenv("WATCH_CHATS_JSON", "").strip()
if wc_json:
    WATCH_CHATS = json.loads(wc_json)
else:
    raw = os.getenv("WATCH_CHATS", "Saved Messages")
    WATCH_CHATS = [s.strip() for s in raw.replace(",", ";").split(";") if s.strip()]

# Execution backend: "mt5" (JSONL file drop), "ctrader" (cTrader Open API), or "both"
EXECUTION_MODE = os.getenv("EXECUTION_MODE", "mt5").strip().lower()
ALLOWED_SYMBOLS = {
    s.strip().upper()
    for s in os.getenv("ALLOWED_SYMBOLS", "XAUUSD").replace(",", ";").split(";")
    if s.strip()
}
REQUIRE_SL_TP = os.getenv("REQUIRE_SL_TP", "true").strip().lower() in {"1", "true", "yes"}

# MT5 file drop
MT5_FILES_DIR = os.getenv("MT5_FILES_DIR", str(Path.home() / "MQL5" / "Files"))
SIGNAL_FILE   = Path(MT5_FILES_DIR) / "telegram_signals.jsonl"
COUNTER_FILE  = Path(MT5_FILES_DIR) / "signal_counter.txt"

# Per-chat context
RECENT_SYMBOL_BY_CHAT: dict[str, str] = {}
LAST_OPEN_OID: dict[tuple[str, str], int] = {}
SEEN_OPEN: set[tuple[str, int]] = set()
# === Persistence (SQLite) ===
store = HistoryStore()  # one shared connection (WAL), safe for concurrent reads
# Track the latest signal_id per (channel, symbol) so we can attach edits/close
LAST_OPEN_SIGID: dict[tuple[str, str], int] = {}

# Global counter
GLOBAL_COUNTER = 0

def load_counter():
    global GLOBAL_COUNTER
    try:
        if COUNTER_FILE.exists():
            GLOBAL_COUNTER = int(COUNTER_FILE.read_text().strip())
            print(f"[COUNTER] Loaded: {GLOBAL_COUNTER}")
        else:
            GLOBAL_COUNTER = 0
            print("[COUNTER] Start at 0")
    except Exception as e:
        GLOBAL_COUNTER = 0
        print(f"[COUNTER] Load error: {e} -> 0")

def save_counter():
    try:
        COUNTER_FILE.write_text(str(GLOBAL_COUNTER))
    except Exception as e:
        print(f"[COUNTER] Save error: {e}")

def get_next_id():
    global GLOBAL_COUNTER
    GLOBAL_COUNTER += 1
    save_counter()
    return GLOBAL_COUNTER

# =====================================================================
# Aliases & Regex
# =====================================================================

ALIASES = {
    # Metals
    "XAUSD": "XAUUSD", "XAU": "XAUUSD", "GOLD": "XAUUSD",
    "XAG": "XAGUSD", "SILVER": "XAGUSD",

    # Indices
    "NAS100": "NAS100", "US100": "NAS100", "USTEC": "NAS100",
    "US30": "DJ30", "DJ30": "DJ30", "DOW": "DJ30",
    "SPX500": "SPX500", "SP500": "SPX500", "US500": "SPX500",
    "GER40": "DE40", "DAX": "DE40", "DAX40": "DE40",
    "UK100": "UK100", "FTSE100": "UK100",
    "JP225": "JP225", "NIKKEI": "JP225",

    # Oil
    "USOIL": "XTIUSD", "USOUSD": "XTIUSD", "WTI": "XTIUSD", "OIL": "XTIUSD", "XTIUSD": "XTIUSD",
    "BRENT": "XBRUSD", "UKOIL": "XBRUSD", "XBRUSD": "XBRUSD",
}
OIL_BASE_SYMBOLS = {"XTIUSD", "XBRUSD"}
OIL_SMALL_LOTS = 0.01

def normalize_symbol(s: str) -> str:
    return ALIASES.get((s or "").strip().upper(), (s or "").strip().upper())

SYM_RE = re.compile(
    r'(?:#)?\b([A-Z]{6}|[A-Z]{2,5}\d{2,3}|XAU|XAUSD|GOLD|SILVER|XAG|USOIL|USOUSD|WTI|OIL|XTIUSD|UKOIL|BRENT|XBRUSD|SPX500|SP500|US500|USTEC|US30|DJ30)\b',
    re.I
)
SIDE_RE = re.compile(r'\b(BUY|SELL)\b', re.I)
ENTRY_LINE_RE = re.compile(r'^\s*(?:ENTER|ENTRY)\b.*?(-?\d+(?:[.,]\d+)?)\b', re.I)

# SL / TP patterns (line-oriented)
SL_PATTERNS = [
    re.compile(r'\b(?:STOP\s*LOSS|STOPLOSS)\b[^0-9-]*?@?\s*(-?\d+(?:[.,]\d+)?)\b', re.I),
    re.compile(r'\bSL\b[^0-9-]*?@?\s*(-?\d+(?:[.,]\d+)?)\b', re.I),
    re.compile(r'^\s*SL\b[^0-9-]*?@?\s*(-?\d+(?:[.,]\d+)?)\b', re.I),
]
SL_RE = re.compile(
    r'(?im)^\s*(?:SL|S/L|STOP\s*LOSS|STOPLOSS)\s*(?:@|:)?\s*([+\-]?\d{1,3}(?:[.,]\d{3})*(?:[.,]\d+)?|\d+(?:[.,]\d+)?)\s*$'
)
TP_PATTERNS = [
    # "TP @ 198.600", "TP@198.600"
    re.compile(r'\bTP\d*\s*@\s*(-?\d+(?:[.,]\d+)?)\b(?!\s*(?:pips?|hit|done))', re.I),

    # Require either an explicit separator (at|=|->|:|.) or whitespace after TPn
    # so bare "TP2" / "Hold for TP3" never backtracks and parses 2.0 / 3.0 as a price.
    re.compile(r'\bTP(?:\d+)?(?:\s*(?:at|=|->|:|\.)\s*|\s+)(\d+(?:[.,]\d+)?)\b(?!\s*(?:pips?|hit|done))', re.I),
]

# Very tolerant whole-text SL fallback (handles NBSP / commas)
SL_FALLBACK = re.compile(r'\b(?:stop\s*loss|stoploss|sl)\b[^0-9-]{0,30}([0-9][\d.,]*)', re.I | re.S)

# Break-even hint
BE_HINT_RE = re.compile(r'\bSL\s*entry\s*at\s*TP\s*1\b', re.I)

# Risk controls
RISK_PCT_RE      = re.compile(r'\brisk\s*(\d+(?:[.,]\d+)?)\s*%?\b', re.I)
HALF_RISK_RE     = re.compile(r'\bHALF\s*RISK\b', re.I)
DOUBLE_RISK_RE   = re.compile(r'\bDOUBLE\s*RISK\b', re.I)
QUARTER_RISK_RE  = re.compile(r'\b(?:QUARTER|1/4)\s*RISK\b', re.I)
SMALL_LOTS_RE    = re.compile(r'\b(SMALL\s*LOTS|USE\s*SMALL\s*LOTS)\b', re.I)

# Close phrases (strictly trade-close imperatives; avoids "candle close", "market close", "do not close")
CLOSE_ANY_RE = re.compile(
    r'(?<!candle\s)(?<!market\s)(?<!do\snot\s)(?<!don\'t\s)(?<!dont\s)(?<!never\s)\b(?:close\s+(?:now|all|at\s+market|trade|trades|position|positions|xau\w*|gold)\b|flatten|exit\s+now|liquidate)\b|^\s*close\s*$',
    re.I | re.M
)
CLOSE_WITH_SYM_RE  = re.compile(r'\bclose\b.*?\b([A-Z]{3,6}|[A-Z]{2,5}\d{2,3}|xau|gold|us30|dj30|nas100|spx500|de40|xbrusd|xtiusd|usoil|wti|ukoil|brent)\b', re.I)

# Pending & inline header patterns (supports leading emojis, single price or range p1-p2, p1_p2, p1/p2)
HEADER_PENDING_FULL_RE = re.compile(
    r'^[^\w#\n]*#?\s*(?P<sym>[A-Z]{3,6}|[A-Z]{2,5}\d{2,3})\s+(?P<side>BUY|SELL)\s+(?P<ptype>LIMIT|STOP)\s*@?\s*(?P<price>-?\d+(?:[.,]\d+)?)(?:\s*[-_/]\s*(?P<price2>-?\d+(?:[.,]\d+)?))?',
    re.I | re.M
)
# Handles "#XAUUSD SELL ENTRY 3564 Limit 3568" or "#XAUUSD BUY ENTRY 3543-3540"
HEADER_ENTRY_LIMIT_RE = re.compile(
    r'^[^\w#\n]*#?\s*(?P<sym>[A-Z]{3,6}|[A-Z]{2,5}\d{2,3})\s+(?P<side>BUY|SELL)\s+(?:ENTRY|ENTER)\s*@?\s*(?P<price>-?\d+(?:[.,]\d+)?)(?:\s*(?:[-_/]|LIMIT|TO)\s*(?P<price2>-?\d+(?:[.,]\d+)?))?',
    re.I | re.M
)
HEADER_INLINE_PRICE_RE = re.compile(
    r'^[^\w#\n]*#?\s*(?P<sym>[A-Z]{3,6}|[A-Z]{2,5}\d{2,3})\s+(?P<side>BUY|SELL)\s+(?:NOW\s+)?@?\s*(?P<price>-?\d+(?:[.,]\d+)?)(?:\s*[-_/]\s*(?P<price2>-?\d+(?:[.,]\d+)?))?',
    re.I | re.M
)

# TP move variants
TP_MOVE_PATTERNS = [
    re.compile(r'\b(?:move|set|raise|adjust|shift)\s*tp\s*(\d{1,2})\s*(?:to|->)\s*(-?\d+(?:[.,]\d+)?)\b', re.I),
    re.compile(r'\btp\s*(\d{1,2})\s*(?:moved\s*to|now\s*(?:at|to)?|=|->)\s*(-?\d+(?:[.,]\d+)?)\b', re.I),
    re.compile(r'\boriginal\s*tp\s*(\d{1,2})\b.*?\btp\s*\1\s*(?:moved\s*to|now\s*(?:at|to)?|=|->)\s*(-?\d+(?:[.,]\d+)?)\b', re.I | re.S),
    re.compile(r'\btp\s*(?:moved\s*to|now\s*(?:at|to)?|=|->)\s*(-?\d+(?:[.,]\d+)?)\b', re.I),
    re.compile(r'\b(?:move|set|raise|adjust|shift)\s*tp\s*(?:to|->)\s*(-?\d+(?:[.,]\d+)?)\b', re.I),
]

UPDATED_PREFIX_RE = re.compile(r'^\s*updated\b', re.I)
CORR_SL_TYP0_RE   = re.compile(r'\b(?:typo|correct|correction).*\bSL\b.*?(?:was\s*)?(-?\d+(?:[.,]\d+)?).*(?:not|now)\s*(-?\d+(?:[.,]\d+)?)', re.I)
CORR_SL_TO_RE     = re.compile(r'\b(edit(?:ing)?|update(?:d)?)\b.*\bSL\b.*\bto\b\s*(-?\d+(?:[.,]\d+)?)', re.I)
SYMBOL_HINT_RE    = re.compile(r'\b(gold|xauusd|xau|nas100|us100|ustec|dj30|us30|dow|spx500|sp500|us500|de40|dax|ger40|gbpjpy|xbrusd|xtiusd|usoil|wti|ukoil|brent)\b', re.I)

# Skip signals explicitly marked risky (matches "Risky" and "Verry Risky"/"Very Risky")
RISKY_RE = re.compile(r'\b(?:ver+y\s+)?risky\b', re.I)

# Execution / intent cues
NOW_MARKET_RE   = re.compile(r'\b(?:BUY\s+NOW|SELL\s+NOW|AT\s+MARKET|@\s*MARKET)\b', re.I)
PENDING_PAIR_RE = re.compile(r'\b(BUY|SELL)\s+(LIMIT|STOP)\b', re.I)


# =====================================================================
# Parsing helpers
# =====================================================================

def parse_tp_moves(text: str):
    t = normalize_spaces(text).strip()
    moves = []
    for pat in TP_MOVE_PATTERNS:
        for m in pat.finditer(t):
            price_str = m.group(m.lastindex)
            to_val = num(price_str)
            if to_val is None:
                continue
            slot = 1
            if m.lastindex >= 1:
                g1 = m.group(1)
                if g1 and re.fullmatch(r'\d{1,2}', g1):
                    slot = int(g1)
            moves.append({"slot": slot, "to": to_val})
    if not moves:
        return None
    ms = SYM_RE.search(t)
    sym = normalize_symbol(ms.group(1)) if ms else ""
    return {"symbol": sym, "moves": moves}

def _sanitize_price(v):
    if v is None:
        return None
    # Negative prices are almost never intended in FX/CFD signals;
    # many channels write "SL- 95.34" with a hyphen as a separator.
    return abs(v)

def try_extract_sl(line: str):
    line = normalize_spaces(line)
    for pat in SL_PATTERNS:
        m = pat.search(line)
        if m:
            v = num(m.group(1))
            if v is not None:
                return _sanitize_price(v)
    return None

def try_extract_tp(line: str):
    line = normalize_spaces(line)
    for pat in TP_PATTERNS:
        m = pat.search(line)
        if m:
            v = num(m.group(1))
            if v is not None:
                return _sanitize_price(v)
    return None

def parse_correction(text: str):
    t = normalize_spaces(text).strip()
    low = t.lower()
    is_update_like = bool(UPDATED_PREFIX_RE.search(t)) or any(w in low for w in ("typo","edit","updated","correction"))
    if not is_update_like:
        return None

    # Do NOT hijack a brand-new complete OPEN signal (with symbol + side + SL + TP)
    # just because it contains a word like "updated" or "edited" without an explicit SL correction cue.
    pb = parse_block_style(t)
    has_corr_cue = bool(CORR_SL_TYP0_RE.search(t)) or bool(CORR_SL_TO_RE.search(t))
    if pb and pb.get("symbol") and pb.get("side") and pb.get("sl") is not None and pb.get("tps") and not has_corr_cue:
        return None

    sym = None
    ms = SYMBOL_HINT_RE.search(t)
    if ms:
        sym = normalize_symbol(ms.group(1))

    new_sl = None
    m = CORR_SL_TYP0_RE.search(t)
    if m:
        new_sl = num(m.group(2))
    else:
        m = CORR_SL_TO_RE.search(t)
        if m:
            new_sl = num(m.group(2))

    new_tps = []
    if pb:
        if pb.get("sl") is not None: new_sl = pb["sl"]
        if pb.get("tps"): new_tps = pb["tps"]
        if not sym and pb.get("symbol"): sym = pb["symbol"]

    if new_sl is not None or new_tps:
        return {"symbol": sym, "new_sl": new_sl, "new_tps": new_tps}
    return None

CLOSE_NON_SYMBOLS = {"SOME", "ALL", "PARTIAL", "HALF", "PROFIT", "PROFITS", "NOW", "TRADE", "TRADES", "IT"}

RECAP_RE = re.compile(
    r'\b(?:running\s+profit|tp\d*\s*hit|all\s+tp\s+hit|target\s+\S*\s*complete|daily\s+.*\s*performance|pips\s+(?:profit|done))\b',
    re.I,
)

MOVE_BE_RE = re.compile(
    r'\b(?:move|set|shift)\s*(?:sl|stop\s*loss)?\s*(?:to|@)?\s*#?\s*(?:break\s*even|be|entry)\b',
    re.I,
)

def parse_breakeven(text: str):
    t = normalize_spaces(text)
    if not MOVE_BE_RE.search(t):
        return None
    ms = SYMBOL_HINT_RE.search(t)
    return normalize_symbol(ms.group(1)) if ms else ""

def parse_close(text: str):
    t = normalize_spaces(text)
    if not CLOSE_ANY_RE.search(t):
        return None
    m = CLOSE_WITH_SYM_RE.search(t)
    if m:
        sym = normalize_symbol(m.group(1))
        if sym not in CLOSE_NON_SYMBOLS:
            return sym
    return ""  # sentinel -> use last symbol in this chat

# =====================================================================
# Block parser
# =====================================================================

def _parse_entry_range(p1_str: str | None, p2_str: str | None):
    if not p1_str:
        return None, None, None
    v1 = num(p1_str)
    if v1 is None:
        return None, None, None
    if p2_str:
        v2 = num(p2_str)
        if v2 is not None:
            return round((v1 + v2) / 2.0, 4), min(v1, v2), max(v1, v2)
    return v1, v1, v1

def _avg_entry(p1_str: str | None, p2_str: str | None):
    avg, _, _ = _parse_entry_range(p1_str, p2_str)
    return avg

def parse_block_style(text: str):
    t = normalize_spaces(text)
    lines = [l.strip() for l in t.splitlines() if l.strip()]
    if not lines:
        return None

    side = None
    symbol = None
    entry = None
    entry_low = None
    entry_high = None
    sl = None
    tps = []
    be_on_tp = 1 if BE_HINT_RE.search(t) else 0

    # NEW: default to MARKET unless we see LIMIT/STOP explicitly
    order_type = "MARKET"
    header_locked_type = False

    # 1) Header with LIMIT/STOP and price (or range)
    m = HEADER_PENDING_FULL_RE.search(t)
    if m:
        symbol = normalize_symbol(m.group('sym'))
        side   = m.group('side').upper()
        entry, entry_low, entry_high = _parse_entry_range(m.group('price'), m.group('price2'))
        ptype  = (m.group('ptype') or "").upper()
        if ptype in ("LIMIT", "STOP"):
            order_type = ptype  # LIMIT or STOP
            header_locked_type = True
    else:
        # 2) Header with "ENTRY p1 Limit p2" or inline price (single or range):
        #    Always treat as LIMIT at exact/averaged price (even if "Now" is written);
        #    ctrader_executor handles live spot MARKET, 15-pip chase, and TP1 skip.
        m2 = HEADER_ENTRY_LIMIT_RE.search(t) or HEADER_INLINE_PRICE_RE.search(t)
        if m2:
            symbol = normalize_symbol(m2.group('sym'))
            side   = m2.group('side').upper()
            entry, entry_low, entry_high = _parse_entry_range(m2.group('price'), m2.group('price2'))
            order_type = "LIMIT"
            header_locked_type = True

    # 3) Fallback scan for side/symbol
    for ln in lines:
        if side is None:
            md = SIDE_RE.search(ln)
            if md:
                side = md.group(1).upper()
        if symbol is None:
            ms = SYM_RE.search(ln)
            if ms:
                symbol = normalize_symbol(ms.group(1))

    # 4) Entry via "ENTER/ENTRY ..."
    if entry is None:
        for ln in lines:
            m = ENTRY_LINE_RE.search(ln)
            if m:
                entry = num(m.group(1))
                if entry is not None:
                    break
                
    # 5) --- Risky & recap filter ---
    if RISKY_RE.search(t):
        print("[SKIP] Risky signal ignored")
        return None
    if RECAP_RE.search(t):
        return None

    # 6) SL & TPs (unchanged)
    for ln in lines:
        low = ln.lower()
        if any(w in low for w in ('sl','stop','stoploss')):
            if 'entry' in low:
                continue
            v = try_extract_sl(ln)
            if v is not None and sl is None:
                sl = v
                continue
        if 'tp' in low:
            v = try_extract_tp(ln)
            if v is not None:
                tps.append(v)
                continue

    if sl is None:
        m = SL_FALLBACK.search(t)
        if m:
            v = num(m.group(1))
            if v is not None:
                sl = v

    if not side or not symbol:
        return None

    if ALLOWED_SYMBOLS and symbol.upper() not in ALLOWED_SYMBOLS:
        return None

    if REQUIRE_SL_TP and (sl is None or not tps):
        return None

    # 7)--- Global cues override / confirm order_type (only when header did not already lock LIMIT/STOP)
    if not header_locked_type:
        pm = PENDING_PAIR_RE.search(t)
        if pm:
            order_type = pm.group(2).upper()  # LIMIT or STOP
            if side is None:
                side = pm.group(1).upper()
        elif NOW_MARKET_RE.search(t) and entry is None:
            order_type = "MARKET"

    # 8) # --- Risk & lots overrides ---
    risk_percent = None
    m = RISK_PCT_RE.search(t)
    if m:
        risk_percent = num(m.group(1))               # "risk 0.75" or "risk 75%"
        # If author writes "risk 75%", you can convert to 0.75 if you prefer:
        # if risk_percent and risk_percent > 2: risk_percent = risk_percent / 100.0
    elif HALF_RISK_RE.search(t):     risk_percent = 0.5
    elif DOUBLE_RISK_RE.search(t):   risk_percent = 2.0
    elif QUARTER_RISK_RE.search(t):  risk_percent = 0.25

    lots_override = None
    if SMALL_LOTS_RE.search(t) and normalize_symbol(symbol) in OIL_BASE_SYMBOLS:
        lots_override = OIL_SMALL_LOTS

    # IMPORTANT: if MARKET, do not let 'entry' accidentally cause a pending.
    entry_ref = entry
    if order_type == "MARKET":
        entry = None

    return {
        "side": side,
        "symbol": symbol,
        "entry": entry,             # None for MARKET
        "entry_ref": entry_ref,     # keep reference for logs
        "entry_low": entry_low,
        "entry_high": entry_high,
        "sl": sl,
        "tps": tps,
        "be_on_tp": be_on_tp,
        "risk_percent": risk_percent,
        "lots": lots_override,
        "order_type": order_type    # MARKET | LIMIT | STOP
    }

# =====================================================================
# Runner
# =====================================================================

IST_TZ = timezone(timedelta(hours=5, minutes=30))


def next_friday_9pm_ist(now: datetime | None = None) -> datetime:
    """Return the next Friday 21:00:00 IST datetime strictly after `now`."""
    cur = now.astimezone(IST_TZ) if now else datetime.now(IST_TZ)
    days_ahead = (4 - cur.weekday()) % 7  # Friday == 4
    target = cur.replace(hour=21, minute=0, second=0, microsecond=0) + timedelta(days=days_ahead)
    if target <= cur:
        target += timedelta(days=7)
    return target


async def weekly_report_loop(ctrader_exec) -> None:
    """Send a weekly trade report email every Friday at 9:00 PM IST."""
    from email_notifier import is_email_configured, send_weekly_report_sync

    while True:
        nxt = next_friday_9pm_ist()
        wait_secs = max(1.0, (nxt - datetime.now(IST_TZ)).total_seconds())
        logging.info("[WeeklyReport] Next report scheduled for %s (in %.0fs)", nxt.isoformat(), wait_secs)
        await asyncio.sleep(wait_secs)
        if ctrader_exec is not None and is_email_configured():
            try:
                summary = await asyncio.to_thread(ctrader_exec.get_weekly_summary, 7)
                await asyncio.to_thread(send_weekly_report_sync, summary)
            except Exception as exc:
                logging.warning("[WeeklyReport] Failed: %s", exc)


async def dispatch_signal(rec: dict, ctrader_exec=None):
    """Forward a parsed signal record to MT5 JSONL and/or cTrader Open API."""
    if EXECUTION_MODE in ("mt5", "both"):
        with open(SIGNAL_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=True) + "\n")
    if ctrader_exec is not None:
        try:
            res = await ctrader_exec.execute_signal(rec)
            print(f"[cTrader] {rec.get('action')} {rec.get('symbol')} -> {res}")
            if rec.get("action") == "OPEN" and res.get("ok"):
                from email_notifier import send_order_email_sync
                await asyncio.to_thread(send_order_email_sync, rec, res)
        except Exception as exc:
            print(f"[cTrader ERROR] {rec.get('action')} {rec.get('symbol')}: {exc}")

async def main():
    load_counter()
    if EXECUTION_MODE in ("mt5", "both"):
        SIGNAL_FILE.parent.mkdir(parents=True, exist_ok=True)

    ctrader_exec = None
    if EXECUTION_MODE in ("ctrader", "both"):
        from ctrader_executor import CTraderExecutor
        ctrader_exec = CTraderExecutor.from_env()
        ctrader_exec.start()

    session = StringSession(TELEGRAM_SESSION_STRING) if TELEGRAM_SESSION_STRING else TELEGRAM_SESSION_NAME
    client = TelegramClient(session, TELEGRAM_API_ID, TELEGRAM_API_HASH)
    await client.start()

    watch_titles = {str(x).strip().lstrip("@").lower() for x in WATCH_CHATS}
    watch_ids    = set()
    for x in WATCH_CHATS:
        try:
            watch_ids.add(int(str(x).strip()))
        except ValueError:
            pass
    want_saved   = any(x in ("me","saved messages","self") for x in watch_titles)
    me           = await client.get_me()
    my_id        = me.id

    print("=== TELEGRAM BRIDGE (robust decimals + SL fallback) ===")
    print("Execution mode:", EXECUTION_MODE)
    print("Watching:", ", ".join(map(str, WATCH_CHATS)))
    if EXECUTION_MODE in ("mt5", "both"):
        print("Writing to:", SIGNAL_FILE)
    print(f"Global counter: {GLOBAL_COUNTER}")
    print("=======================================================")

    @client.on(events.NewMessage)
    async def handler(event):
        # Filter chats
        title = ""
        is_ok = False
        if event.is_private and event.chat_id == my_id and want_saved:
            title = "Saved Messages"; is_ok = True
        else:
            chat = await event.get_chat()
            title = (getattr(chat, "title", None) or getattr(chat, "username", None) or "").strip()
            uname = (getattr(chat, "username", None) or "").strip().lower()
            if (event.chat_id in watch_ids) or (title.lower() in watch_titles) or (uname and uname in watch_titles):
                is_ok = True
        if not is_ok:
            return

        raw = event.raw_text or ""
        txt = normalize_spaces(raw)
        print(f"\n[NEW] {title}")
        print(f"[RAW] {repr(txt)}")

        # BREAKEVEN?
        be_sym = parse_breakeven(txt)
        if be_sym is not None:
            sym = be_sym if be_sym else RECENT_SYMBOL_BY_CHAT.get(title)
            if not sym:
                print("[BREAKEVEN] No symbol context; skip")
                return
            gid = get_next_id()
            rec = {
                "action": "BREAKEVEN",
                "id": str(gid),
                "t": int(time.time()),
                "source": title,
                "symbol": sym,
                "original_event_id": str(event.id),
            }
            await dispatch_signal(rec, ctrader_exec)
            print(f"[SAVED] BREAKEVEN {sym} (gid={gid})")
            return

        # CLOSE?
        close_sym = parse_close(txt)
        if close_sym is not None:
            sym = close_sym if close_sym else RECENT_SYMBOL_BY_CHAT.get(title)
            if not sym:
                print("[CLOSE] No symbol context; skip")
                return
            oid = LAST_OPEN_OID.get((title, sym), 0)
            gid = get_next_id()
            rec = {
                "action": "CLOSE",
                "id": str(gid),
                "t": int(time.time()),
                "source": title,
                "symbol": sym,
                "oid": str(oid),
                "original_event_id": str(event.id)
            }
            await dispatch_signal(rec, ctrader_exec)
            print(f"[SAVED] CLOSE {sym} (oid={oid}, gid={gid})")

            # Persist close intent against the last open signal for this channel/symbol
            sig_id = LAST_OPEN_SIGID.get((title, sym))
            if sig_id:
                store.mark_event(sig_id, "MANUAL_CLOSE", note="Close via Telegram", ts_ms=int(time.time()*1000))
            return

        # MODIFY_TP?
        tp_mod = parse_tp_moves(txt)
        if tp_mod:
            sym = tp_mod.get("symbol") or RECENT_SYMBOL_BY_CHAT.get(title)
            if not sym:
                print("[MODIFY_TP] No symbol context; skip")
                return
            for mv in (tp_mod.get("moves") or []):
                tp_slot = int(mv.get("slot") or 1)
                tp_to   = mv.get("to")
                gid = get_next_id()
                rec = {
                    "action": "MODIFY_TP",
                    "id": str(gid),
                    "t": int(time.time()),
                    "source": title,
                    "symbol": sym,
                    "tp_slot": tp_slot,
                    "tp_to": tp_to,
                    "original_event_id": str(event.id)
                }
                await dispatch_signal(rec, ctrader_exec)
                print(f"[SAVED] MODIFY_TP {sym} TP{tp_slot}->{tp_to} (gid={gid})")

                # Persist TP adjustment
                sig_id = LAST_OPEN_SIGID.get((title, sym))
                if sig_id:
                    store.mark_event(sig_id, "MODIFY", price=tp_to, note=f"TP{tp_slot} -> {tp_to}", ts_ms=int(time.time()*1000))
            return

        # MODIFY?
        corr = parse_correction(txt)
        if corr:
            sym = corr["symbol"] or RECENT_SYMBOL_BY_CHAT.get(title)
            if not sym:
                print("[MODIFY] No symbol context; skip")
                return
            gid = get_next_id()
            rec = {
                "action": "MODIFY",
                "id": str(gid),
                "t": int(time.time()),
                "source": title,
                "symbol": sym,
                "new_sl": corr["new_sl"],
                "new_tps_csv": ",".join(str(x) for x in (corr["new_tps"] or [])) if corr["new_tps"] else "",
                "original_event_id": str(event.id)
            }
            await dispatch_signal(rec, ctrader_exec)
            print(f"[SAVED] MODIFY {sym} SL->{corr['new_sl']} TPs->{rec['new_tps_csv']} (gid={gid})")

            # Persist SL/TP corrections
            sig_id = LAST_OPEN_SIGID.get((title, sym))
            if sig_id:
                note_bits = []
                if corr["new_sl"] is not None: note_bits.append(f"SL -> {corr['new_sl']}")
                if corr["new_tps"]:           note_bits.append(f"TPs -> {','.join(map(str, corr['new_tps']))}")
                store.mark_event(sig_id, "MODIFY", note="; ".join(note_bits), ts_ms=int(time.time()*1000))
            return

        # Dedupe OPEN per (title, message id)
        if (title, int(event.id)) in SEEN_OPEN:
            print("[DEDUP] OPEN already handled")
            return

        # OPEN?
        parsed = parse_block_style(txt)
        if not parsed:
            print("[PARSE] No valid signal")
            return
        
        sym = parsed["symbol"]
        # Persist the *signal* itself (independent of trade fill)
        sig_id = store.add_signal(NewSignal(
            ts_ms=int(time.time()*1000),
            channel=title,
            message_id=str(event.id),
            symbol=sym,
            side=parsed["side"],
            sl=parsed["sl"],
            entry=parsed.get("entry_ref"),   # keep original header price for reference
            tps=parsed.get("tps") or [],
            raw_text=txt.strip()
        ))
        LAST_OPEN_SIGID[(title, sym)] = sig_id  # remember for subsequent edits/close

        RECENT_SYMBOL_BY_CHAT[title] = sym
        risk = 1.0 if parsed["risk_percent"] is None else parsed["risk_percent"]

        gid = get_next_id()
        rec = {
            "action": "OPEN",
            "id": str(gid),
            "t": int(time.time()),
            "source": title,
            "raw": txt.strip(),
            "side": parsed["side"],
            "symbol": sym,
            "entry": parsed["entry"],                      # None for MARKET
            "entry_ref": parsed.get("entry_ref"),          # just reference/logging
            "entry_low": parsed.get("entry_low"),
            "entry_high": parsed.get("entry_high"),
            "order_type": parsed.get("order_type", "MARKET"),
            "sl": parsed["sl"],
            "tp": None,
            "risk_percent": risk,
            "lots": parsed["lots"],
            "tps_csv": ",".join(str(x) for x in (parsed["tps"] or [])) if parsed["tps"] else "",
            "be_on_tp": int(parsed["be_on_tp"] or 0),
            "original_event_id": str(event.id)
        }

        print(f"[RECORD] {json.dumps(rec, indent=2)}")
        LAST_OPEN_OID[(title, sym)] = gid
        SEEN_OPEN.add((title, int(event.id)))

        await dispatch_signal(rec, ctrader_exec)
        print(f"[SAVED] OPEN {sym} {parsed['side']} [{parsed.get('order_type','MARKET')}] SL={parsed['sl']} TPs={rec['tps_csv']} (gid={gid})")

    @client.on(events.MessageEdited)
    async def edited(event):
        print("[EDIT] processing as new…")
        await handler(event)

    if ctrader_exec is not None:
        asyncio.create_task(weekly_report_loop(ctrader_exec))

    await client.run_until_disconnected()

if __name__ == "__main__":
    asyncio.run(main())
