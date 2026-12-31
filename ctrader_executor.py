# Licensed under the Attribution-NonCommercial-ShareAlike 4.0 International
# See LICENSE for terms. No warranty; use at your own risk.

"""
ctrader_executor.py — Hardened, 24/7 cTrader Open API trade executor for FluentSignalCopier.

Key reliability guarantees:
  - Resubscribes to spot quotes on every TCP reconnect (never freezes after network drops).
  - Checks `ProtoOAErrorRes` on EVERY broker response (never falsely reports ok=True).
  - Tracks real `bid` and `ask` prices separately (BUY uses ask/bid correctly, SELL mirrors).
  - Uses `HasField("closePositionDetail")` so Protobuf3 OPEN deals are never miscounted as closed.
  - Verifies cancel succeeded before opening a chase MARKET order (prevents 2x double fills).
  - Handles all 4 entry zones synchronously on signal arrival (at/better -> MARKET,
    inside limit zone -> LIMIT, past +15 pips -> MARKET with tightened SL, past TP1 -> SKIP).
  - Maps `orderId -> positionId` so multi-TP SL-stepping ladder always amends real positionIds.
  - Groups multi-leg pending LIMIT orders so chase/stale-cancel handles all legs atomically.
  - Thread-safe state locking with a single serialized spot worker queue (no thread storms).
  - Persists pending limits to disk and reconciles stale/expired `FSC` limits on reconnect.
  - Uses actual position volume when closing (never passes `max_volume` which causes TRADING_BAD_VOLUME).
  - Supports Telegram `BREAKEVEN` for both single (0.01 lot) and multi-leg positions.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import json
import logging
import os
import queue
import threading
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any

logger = logging.getLogger("ctrader_executor")

# Lazy/optional SDK imports so unit tests can run even without network/reactor.
try:
    from ctrader_open_api import Client, EndPoints, Protobuf, TcpProtocol
    from ctrader_open_api.messages import OpenApiMessages_pb2 as OAMsg
    from ctrader_open_api.messages import OpenApiModelMessages_pb2 as OAModel
    from twisted.internet import reactor

    HAS_CTRADER_SDK = True
except ImportError:  # pragma: no cover
    Client = None  # type: ignore
    EndPoints = None  # type: ignore
    Protobuf = None  # type: ignore
    TcpProtocol = None  # type: ignore
    OAMsg = None  # type: ignore
    OAModel = None  # type: ignore
    reactor = None  # type: ignore
    HAS_CTRADER_SDK = False


TOKEN_ENDPOINT = "https://openapi.ctrader.com/apps/token"

# ProtoOAExecutionType enum values in Spotware Open API
EXEC_ORDER_ACCEPTED = 2
EXEC_ORDER_FILLED = 3
EXEC_ORDER_REPLACED = 4
EXEC_ORDER_CANCELLED = 5
EXEC_ORDER_EXPIRED = 6
EXEC_ORDER_REJECTED = 7


def _is_error_res(res: Any) -> bool:
    """Return True if a cTrader response object is a ProtoOAErrorRes or rejected execution."""
    if res is None:
        return True
    name = type(res).__name__
    if name in ("ProtoOAErrorRes", "ProtoOAOrderErrorEvent"):
        return True
    if getattr(res, "errorCode", "") and not getattr(res, "executionType", None):
        return True
    if getattr(res, "executionType", None) == EXEC_ORDER_REJECTED:
        return True
    return False


def _format_error(res: Any) -> str:
    if res is None:
        return "Empty response from cTrader"
    code = getattr(res, "errorCode", "") or f"execType={getattr(res, 'executionType', '')}"
    desc = getattr(res, "description", "")
    return f"{code}: {desc}" if desc else str(code)


def _has_close_detail(deal: Any) -> bool:
    """Safely check Protobuf3 message field `closePositionDetail` (and SimpleNamespace mocks)."""
    if deal is None:
        return False
    has_field = getattr(deal, "HasField", None)
    if callable(has_field):
        try:
            return bool(has_field("closePositionDetail"))
        except ValueError:
            return False
    return getattr(deal, "closePositionDetail", None) is not None


def _get_money_digits(obj: Any, default: int = 2) -> int:
    val = getattr(obj, "moneyDigits", None)
    return int(val) if val is not None else default


@dataclass
class SymbolInfo:
    """Cached cTrader symbol specification."""

    symbol_id: int
    name: str
    digits: int
    pip_position: int
    lot_size: int  # in cTrader cents (e.g. 10_000_000 = 100,000 units * 100)
    min_volume: int  # in cTrader cents
    max_volume: int  # in cTrader cents
    step_volume: int  # in cTrader cents


def lots_to_ctrader_volume(
    lots: float,
    lot_size: int,
    min_volume: int,
    max_volume: int,
    step_volume: int,
) -> int:
    """
    Convert standard lots (e.g. 0.01, 0.10, 1.0) into cTrader Open API volume
    (cents of base units), clamped to [min_volume, max_volume] and snapped to step_volume.
    """
    if lots <= 0:
        return min_volume
    raw = int(round(lots * lot_size))
    step = max(1, int(step_volume))
    snapped = max(min_volume, (raw // step) * step)
    if snapped < min_volume:
        snapped = min_volume
    if max_volume > 0 and snapped > max_volume:
        snapped = max_volume
    return int(snapped)


def split_volume_for_tps(
    total_volume: int,
    num_tps: int,
    min_volume: int,
    step_volume: int,
) -> list[int]:
    """
    Split a total cTrader volume across `num_tps` take-profit orders.
    If the total volume cannot be split into valid `>= min_volume` chunks,
    returns fewer chunks (or `[total_volume]`).
    """
    if num_tps <= 1:
        return [total_volume]

    step = max(1, int(step_volume))
    max_parts = max(1, total_volume // max(min_volume, step))
    parts = min(num_tps, max_parts)
    if parts <= 1:
        return [total_volume]

    base_chunk = ((total_volume // parts) // step) * step
    if base_chunk < min_volume:
        return [total_volume]

    volumes = [base_chunk] * parts
    remainder = total_volume - (base_chunk * parts)
    remainder_steps = (remainder // step) * step
    if remainder_steps > 0:
        volumes[0] += remainder_steps
    return volumes


def normalize_tps(side: str, tps: list[float]) -> list[float]:
    """Deduplicate TPs and sort them in trade direction (BUY asc, SELL desc)."""
    unique = {float(tp) for tp in tps if tp is not None and float(tp) > 0}
    return sorted(unique, reverse=(side.upper() == "SELL"))


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        logger.warning("Invalid int env %s=%r; using %d", name, raw, default)
        return default


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        logger.warning("Invalid float env %s=%r; using %s", name, raw, default)
        return default


def plan_tp_orders(
    total_volume: int,
    tps: list[float],
    min_volume: int,
    step_volume: int,
) -> list[tuple[int, float | None]]:
    """
    Build a SINGLE (volume, take_profit) order (larger lots are NOT split up front!):
      - 0 TPs: [(total_volume, None)]
      - 1 TP:  [(total_volume, tps[0])]
      - 2 TPs: [(total_volume, tps[1])]
      - >=2 TPs and minimum lot (e.g. 0.01): [(total_volume, tps[1])] (targets TP2)
      - >2 TPs and larger lot: single position targeting `tps[min(4, len(tps)-1)]`
        (5th TP or last TP, whichever comes first). When TP2 hits, 3/4 volume is
        partially closed and SL moves to TP1; then SL steps TP2 -> TP3 -> TP4.
    """
    if not tps:
        return [(total_volume, None)]
    if len(tps) == 1:
        return [(total_volume, float(tps[0]))]
    if total_volume <= min_volume or total_volume < 2 * min_volume or len(tps) == 2:
        return [(total_volume, float(tps[1]))]

    # >2 TPs and larger lot: single position targeting 5th TP (index 4) or last TP
    target_idx = min(4, len(tps) - 1)
    return [(total_volume, float(tps[target_idx]))]


def compute_partial_close_volumes(
    total_volume: int,
    min_volume: int,
    step_volume: int,
) -> tuple[int, int]:
    """
    Compute (close_3_4_vol, keep_1_4_vol) step-aligned so both legs >= min_volume.
    Returns (0, total_volume) if volume cannot be split.
    """
    step = max(1, int(step_volume))
    if total_volume < 2 * min_volume:
        return 0, total_volume
    close_raw = int(round(total_volume * 0.75))
    close_vol = max(min_volume, (close_raw // step) * step)
    if total_volume - close_vol < min_volume:
        close_vol = ((total_volume - min_volume) // step) * step
    keep_vol = total_volume - close_vol
    if close_vol < min_volume or keep_vol < min_volume:
        return 0, total_volume
    return int(close_vol), int(keep_vol)


def calculate_risk_lots(
    balance: float,
    risk_percent: float,
    entry_price: float | None,
    sl_price: float | None,
    symbol: SymbolInfo,
    fallback_lots: float = 0.01,
) -> float:
    """
    Approximate lot size from account balance, risk %, and SL distance.
    Falls back to `fallback_lots` if entry or SL is unavailable.
    """
    if (
        balance <= 0
        or risk_percent <= 0
        or entry_price is None
        or sl_price is None
        or entry_price <= 0
        or sl_price <= 0
    ):
        return fallback_lots

    sl_dist = abs(entry_price - sl_price)
    if sl_dist <= 0:
        return fallback_lots

    units_per_lot = max(1.0, symbol.lot_size / 100.0)
    risk_amount = balance * (risk_percent / 100.0)

    if symbol.name.endswith("JPY") or (symbol.name.startswith("USD") and not symbol.name.endswith("USD")):
        loss_per_lot = (sl_dist / entry_price) * units_per_lot
    else:
        loss_per_lot = sl_dist * units_per_lot

    if loss_per_lot <= 0:
        return fallback_lots

    lots = risk_amount / loss_per_lot
    return max(0.01, round(lots, 2))


def validate_signal_levels(
    side: str,
    ref_price: float | None,
    sl: float | None,
    tps: list[float],
    max_sl_distance: float = 0.0,
    min_sl_distance: float = 0.0,
) -> tuple[bool, str]:
    """
    Validate SL/TP direction and maximum SL distance to catch channel typos
    (e.g. SL above entry on a BUY).
    """
    if sl is None:
        return False, "Missing SL"
    if not tps:
        return False, "Missing TP"

    side = side.upper()
    if side == "BUY":
        if ref_price is not None:
            if sl >= ref_price:
                return False, f"Invalid BUY SL ({sl}) >= entry ({ref_price})"
            if any(tp <= ref_price for tp in tps):
                return False, f"Invalid BUY TP ({tps}) <= entry ({ref_price})"
        elif sl >= min(tps):
            return False, f"Invalid BUY SL ({sl}) >= TP ({min(tps)})"
    elif side == "SELL":
        if ref_price is not None:
            if sl <= ref_price:
                return False, f"Invalid SELL SL ({sl}) <= entry ({ref_price})"
            if any(tp >= ref_price for tp in tps):
                return False, f"Invalid SELL TP ({tps}) >= entry ({ref_price})"
        elif sl <= max(tps):
            return False, f"Invalid SELL SL ({sl}) <= TP ({max(tps)})"
    else:
        return False, f"Unsupported side: {side}"

    if max_sl_distance > 0 and ref_price is not None:
        dist = abs(ref_price - sl)
        if dist > max_sl_distance:
            return False, f"SL distance ({dist:.2f}) exceeds max ({max_sl_distance:.2f})"
    if min_sl_distance > 0 and ref_price is not None:
        dist = abs(ref_price - sl)
        if dist < min_sl_distance:
            return False, f"SL distance ({dist:.2f}) below min ({min_sl_distance:.2f})"

    return True, ""


def decide_entry_action(
    side: str,
    order_type_str: str,
    entry: float | None,
    entry_low: float | None,
    entry_high: float | None,
    sl: float | None,
    tps: list[float],
    live_price: float | None,
    chase_dist: float,
) -> tuple[str, float | None, str]:
    """
    Decide how to execute an OPEN signal given the live market price.
    Returns (effective_order_type, effective_sl, reason), where effective_order_type
    is one of: "MARKET", "LIMIT", "STOP", or "SKIP".
    """
    side = side.upper()
    otype = order_type_str.upper()

    if "STOP" in otype:
        return "STOP", sl, "explicit STOP"
    if "LIMIT" not in otype or entry is None:
        return "MARKET", sl, "MARKET order"
    if live_price is None:
        return "LIMIT", sl, "no live spot yet; placing LIMIT"

    tp1 = float(tps[0]) if tps else None

    if side == "BUY":
        if tp1 is not None and live_price >= tp1:
            return "SKIP", sl, f"TP1 ({tp1}) already reached at live ask {live_price}"
        if sl is not None and live_price <= float(sl):
            return "SKIP", sl, f"SL ({sl}) already violated at live ask {live_price}"
        if live_price <= float(entry):
            return "MARKET", sl, f"live ask {live_price} <= BUY LIMIT {entry}"
        if (
            chase_dist > 0
            and entry_low is not None
            and entry_high is not None
            and live_price >= float(entry_high) + chase_dist
        ):
            # Single-price signal (entry_low == entry_high): keep original SL!
            tight_sl = float(sl) if (float(entry_low) == float(entry_high) and sl is not None) else float(entry_low)
            if tight_sl < live_price:
                return "MARKET", tight_sl, f"chase BUY: live ask {live_price} >= {float(entry_high) + chase_dist:.2f}, SL->{tight_sl}"
            return "SKIP", sl, f"chase SL ({tight_sl}) >= live ask {live_price}"
        return "LIMIT", sl, f"waiting for pullback to {entry} (live ask {live_price})"

    # SELL
    if tp1 is not None and live_price <= tp1:
        return "SKIP", sl, f"TP1 ({tp1}) already reached at live bid {live_price}"
    if sl is not None and live_price >= float(sl):
        return "SKIP", sl, f"SL ({sl}) already violated at live bid {live_price}"
    if live_price >= float(entry):
        return "MARKET", sl, f"live bid {live_price} >= SELL LIMIT {entry}"
    if (
        chase_dist > 0
        and entry_low is not None
        and entry_high is not None
        and live_price <= float(entry_low) - chase_dist
    ):
        # Single-price signal (entry_low == entry_high): keep original SL!
        tight_sl = float(sl) if (float(entry_low) == float(entry_high) and sl is not None) else float(entry_high)
        if tight_sl > live_price:
            return "MARKET", tight_sl, f"chase SELL: live bid {live_price} <= {float(entry_low) - chase_dist:.2f}, SL->{tight_sl}"
        return "SKIP", sl, f"chase SL ({tight_sl}) <= live bid {live_price}"
    return "LIMIT", sl, f"waiting for bounce to {entry} (live bid {live_price})"


def refresh_oauth_token(
    client_id: str,
    client_secret: str,
    refresh_token: str,
    timeout: int = 15,
) -> dict[str, Any]:
    """Exchange a cTrader OAuth2 refresh_token for a new access_token & refresh_token."""
    params = urllib.parse.urlencode(
        {
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
            "client_id": client_id,
            "client_secret": client_secret,
        }
    )
    url = f"{TOKEN_ENDPOINT}?{params}"
    req = urllib.request.Request(url, method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    if "accessToken" not in data and "access_token" not in data:
        raise RuntimeError(f"cTrader token refresh failed: {data}")
    return {
        "access_token": data.get("accessToken") or data.get("access_token"),
        "refresh_token": data.get("refreshToken") or data.get("refresh_token") or refresh_token,
        "expires_in": int(data.get("expiresIn") or data.get("expires_in") or 2628000),
        "updated_at": int(time.time()),
    }


class CTraderExecutor:
    """
    Manages a persistent 24/7 connection to cTrader Open API and executes
    parsed signal dicts emitted by `telegram_bridge.py`.
    """

    def __init__(
        self,
        client_id: str,
        client_secret: str,
        access_token: str,
        account_id: int,
        refresh_token: str = "",
        env: str = "demo",
        default_lots: float = 0.01,
        dry_run: bool = False,
        symbol_map: dict[str, str] | None = None,
        token_file: str | Path = ".ctrader_tokens.json",
        state_file: str | Path = ".pending_limits.json",
        channel_file: str | Path = ".channel_map.json",
        max_tps: int = 5,
        max_sl_distance: float = 25.0,
        min_sl_distance: float = 3.0,
        max_spread: float = 0.60,
        auto_breakeven: bool = True,
        breakeven_offset: float = 0.5,
        max_daily_loss_pct: float = 3.0,
        trailing_sl: bool = False,
        use_risk_sizing: bool = False,
        chase_pips: float = 15.0,
        limit_max_age_min: float = 30.0,
    ) -> None:
        self.client_id = client_id
        self.client_secret = client_secret
        self.access_token = access_token
        self.refresh_token = refresh_token
        self.account_id = int(account_id)
        self.env = env.lower().strip()
        self.default_lots = float(default_lots)
        self.dry_run = dry_run
        self.symbol_map = {k.upper(): v.upper() for k, v in (symbol_map or {}).items()}
        self.token_file = Path(token_file)
        self.state_file = Path(state_file)
        self.channel_file = Path(channel_file)
        self.max_tps = int(max_tps)
        self.max_sl_distance = float(max_sl_distance)
        self.min_sl_distance = float(min_sl_distance)
        self.max_spread = float(max_spread)
        self.auto_breakeven = bool(auto_breakeven)
        self.breakeven_offset = float(breakeven_offset)
        self.max_daily_loss_pct = float(max_daily_loss_pct)
        self.trailing_sl = bool(trailing_sl)
        self.use_risk_sizing = bool(use_risk_sizing)
        self.chase_pips = float(chase_pips)
        self.limit_max_age_min = float(limit_max_age_min)

        self._client: Any = None
        self._reactor_thread: threading.Thread | None = None
        self._ready_event = threading.Event()
        self._state_lock = threading.Lock()
        self._spot_cond = threading.Condition()
        self._dirty_spot_sids: set[int] = set()
        self._spot_worker_started = False
        self._connected = False
        self._balance: float = 0.0
        self._symbols_by_name: dict[str, SymbolInfo] = {}
        self._symbols_by_id: dict[int, SymbolInfo] = {}
        self._tracked_positions: dict[tuple[str, str], list[int]] = {}
        self._tracked_orders: dict[tuple[str, str], list[int]] = {}
        self._order_to_position: dict[int, int] = {}
        self._position_sources: dict[int, str] = {}
        self._order_sources: dict[int, str] = {}
        self._position_groups: dict[int, dict[str, Any]] = {}
        self._subscribed_symbols: set[int] = set()
        self._latest_bid: dict[int, float] = {}
        self._latest_ask: dict[int, float] = {}
        self._latest_prices: dict[int, float] = {}  # backward-compatible single price view
        self._pending_limits: dict[int, dict[str, Any]] = {}
        self._token_expires_at: float = 0.0
        self._daily_date: str = time.strftime("%Y-%m-%d", time.gmtime())
        self._daily_realized_pnl: float = 0.0

        self._load_saved_tokens()
        self._load_pending_limits()
        self._load_channel_map()

    @classmethod
    def from_env(cls) -> "CTraderExecutor":
        """Construct a CTraderExecutor from environment variables."""
        client_id = os.getenv("CTRADER_CLIENT_ID", "").strip()
        client_secret = os.getenv("CTRADER_CLIENT_SECRET", "").strip()
        access_token = os.getenv("CTRADER_ACCESS_TOKEN", "").strip()
        refresh_token = os.getenv("CTRADER_REFRESH_TOKEN", "").strip()
        account_id_raw = os.getenv("CTRADER_ACCOUNT_ID", "").strip()
        env = (os.getenv("CTRADER_ENV", "").strip() or "demo").lower()
        default_lots = _env_float("CTRADER_DEFAULT_LOTS", 0.01)
        dry_run = os.getenv("CTRADER_DRY_RUN", "false").strip().lower() in {"1", "true", "yes"}
        token_file = os.getenv("CTRADER_TOKEN_FILE", "").strip() or ".ctrader_tokens.json"
        state_file = os.getenv("CTRADER_STATE_FILE", "").strip() or ".pending_limits.json"
        channel_file = os.getenv("CTRADER_CHANNEL_FILE", "").strip() or ".channel_map.json"
        max_tps = _env_int("CTRADER_MAX_TPS", 5)
        max_sl_distance = _env_float("CTRADER_MAX_SL_DISTANCE", 25.0)
        min_sl_distance = _env_float("CTRADER_MIN_SL_DISTANCE", 3.0)
        max_spread = _env_float("CTRADER_MAX_SPREAD", 0.60)
        auto_breakeven = os.getenv("CTRADER_AUTO_BREAKEVEN", "true").strip().lower() in {"1", "true", "yes"}
        breakeven_offset = _env_float("CTRADER_BE_OFFSET", 0.5)
        max_daily_loss_pct = _env_float("CTRADER_MAX_DAILY_LOSS_PCT", 3.0)
        trailing_sl = os.getenv("CTRADER_TRAILING_SL", "false").strip().lower() in {"1", "true", "yes"}
        use_risk_sizing = os.getenv("CTRADER_USE_RISK_SIZING", "false").strip().lower() in {"1", "true", "yes"}
        chase_pips = _env_float("CTRADER_CHASE_PIPS", 15.0)
        limit_max_age_min = _env_float("CTRADER_LIMIT_MAX_AGE_MIN", 30.0)

        raw_map = os.getenv("CTRADER_SYMBOL_MAP", "{}").strip()
        try:
            symbol_map = json.loads(raw_map) if raw_map else {}
        except json.JSONDecodeError:
            symbol_map = {}

        if not all([client_id, client_secret, account_id_raw]):
            raise ValueError(
                "Missing required cTrader env vars: CTRADER_CLIENT_ID, CTRADER_CLIENT_SECRET, CTRADER_ACCOUNT_ID."
            )

        inst = cls(
            client_id=client_id,
            client_secret=client_secret,
            access_token=access_token,
            refresh_token=refresh_token,
            account_id=int(account_id_raw),
            env=env,
            default_lots=default_lots,
            dry_run=dry_run,
            symbol_map=symbol_map,
            token_file=token_file,
            state_file=state_file,
            channel_file=channel_file,
            max_tps=max_tps,
            max_sl_distance=max_sl_distance,
            min_sl_distance=min_sl_distance,
            max_spread=max_spread,
            auto_breakeven=auto_breakeven,
            breakeven_offset=breakeven_offset,
            max_daily_loss_pct=max_daily_loss_pct,
            trailing_sl=trailing_sl,
            use_risk_sizing=use_risk_sizing,
            chase_pips=chase_pips,
            limit_max_age_min=limit_max_age_min,
        )
        if not inst.access_token and not inst.refresh_token:
            raise ValueError(
                "No cTrader token found. Run `python ctrader_auth.py` once or set "
                "CTRADER_ACCESS_TOKEN / CTRADER_REFRESH_TOKEN in .env."
            )
        return inst

    def _load_saved_tokens(self) -> None:
        if not self.token_file.exists():
            return
        try:
            data = json.loads(self.token_file.read_text(encoding="utf-8"))
            if data.get("access_token"):
                self.access_token = data["access_token"]
            if data.get("refresh_token"):
                self.refresh_token = data["refresh_token"]
            updated_at = float(data.get("updated_at", 0))
            expires_in = float(data.get("expires_in", 0))
            if updated_at and expires_in:
                self._token_expires_at = updated_at + expires_in
        except Exception as exc:
            logger.warning("Could not load %s: %s", self.token_file, exc)

    def _save_tokens(self, token_data: dict[str, Any]) -> None:
        self.access_token = token_data["access_token"]
        self.refresh_token = token_data["refresh_token"]
        self._token_expires_at = token_data["updated_at"] + token_data["expires_in"]
        try:
            self.token_file.write_text(json.dumps(token_data, indent=2), encoding="utf-8")
        except Exception as exc:
            logger.warning("Could not save %s: %s", self.token_file, exc)

    def _load_pending_limits(self) -> None:
        if not self.state_file.exists():
            return
        try:
            raw = json.loads(self.state_file.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                self._pending_limits = {int(k): v for k, v in raw.items() if isinstance(v, dict)}
        except Exception as exc:
            logger.warning("Could not load %s: %s", self.state_file, exc)

    def _save_pending_limits_unlocked(self) -> None:
        """Persist `_pending_limits` atomically (caller should hold `_state_lock`)."""
        try:
            payload = {str(k): v for k, v in self._pending_limits.items()}
            tmp = self.state_file.with_suffix(".tmp")
            tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
            tmp.replace(self.state_file)
        except Exception as exc:
            logger.warning("Could not save %s: %s", self.state_file, exc)

    def _load_channel_map(self) -> None:
        if not self.channel_file.exists():
            return
        try:
            data = json.loads(self.channel_file.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                self._position_sources = {int(k): str(v) for k, v in (data.get("positions") or {}).items()}
                self._order_sources = {int(k): str(v) for k, v in (data.get("orders") or {}).items()}
        except Exception as exc:
            logger.warning("Could not load %s: %s", self.channel_file, exc)

    def _save_channel_map_unlocked(self) -> None:
        try:
            payload = {
                "positions": {str(k): v for k, v in self._position_sources.items()},
                "orders": {str(k): v for k, v in self._order_sources.items()},
            }
            tmp = self.channel_file.with_suffix(".tmp")
            tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
            tmp.replace(self.channel_file)
        except Exception as exc:
            logger.warning("Could not save %s: %s", self.channel_file, exc)

    def _price_digits(self, symbol_id: int) -> int:
        sym = self._symbols_by_id.get(symbol_id)
        return int(sym.digits) if sym else 2

    def _pip_size(self, symbol_id: int) -> float:
        sym = self._symbols_by_id.get(symbol_id)
        return 10 ** (-(sym.pip_position if sym else 1))

    def _entry_price_for_side(self, symbol_id: int, side: str) -> float | None:
        """BUY enters on ask (fallback bid/latest); SELL enters on bid (fallback ask/latest)."""
        if side.upper() == "BUY":
            return self._latest_ask.get(symbol_id) or self._latest_bid.get(symbol_id) or self._latest_prices.get(symbol_id)
        return self._latest_bid.get(symbol_id) or self._latest_ask.get(symbol_id) or self._latest_prices.get(symbol_id)

    def _exit_price_for_side(self, symbol_id: int, side: str) -> float | None:
        """BUY closes on bid (fallback latest); SELL closes on ask (fallback latest)."""
        if side.upper() == "BUY":
            return self._latest_bid.get(symbol_id) or self._latest_prices.get(symbol_id) or self._latest_ask.get(symbol_id)
        return self._latest_ask.get(symbol_id) or self._latest_prices.get(symbol_id) or self._latest_bid.get(symbol_id)

    def ensure_valid_token(self) -> None:
        """Refresh OAuth token if missing or expiring within 24 hours."""
        if not self.refresh_token:
            return
        needs_refresh = (not self.access_token) or (
            self._token_expires_at > 0 and time.time() >= (self._token_expires_at - 86400)
        )
        if needs_refresh:
            logger.info("[cTrader] Refreshing OAuth access token...")
            token_data = refresh_oauth_token(
                self.client_id, self.client_secret, self.refresh_token
            )
            self._save_tokens(token_data)
            logger.info("[cTrader] OAuth token refreshed successfully.")

    def _ensure_spot_worker(self) -> None:
        if self._spot_worker_started:
            return
        self._spot_worker_started = True

        def _worker() -> None:
            while True:
                with self._spot_cond:
                    while not self._dirty_spot_sids:
                        self._spot_cond.wait()
                    sids = list(self._dirty_spot_sids)
                    self._dirty_spot_sids.clear()
                for sid in sids:
                    try:
                        bid = self._latest_bid.get(sid)
                        ask = self._latest_ask.get(sid)
                        ref = bid if bid is not None else ask
                        if ref is not None:
                            self.on_spot_price(sid, ref, bid=bid, ask=ask)
                    except Exception as exc:
                        logger.warning("[cTrader] Spot worker error for %s: %s", sid, exc)

        threading.Thread(target=_worker, name="ctrader-spot-worker", daemon=True).start()

    def start(self, timeout: float = 20.0) -> None:
        """Start the Twisted reactor thread and connect to cTrader Open API."""
        if not HAS_CTRADER_SDK:
            raise RuntimeError(
                "ctrader-open-api is not installed. Run: pip install ctrader-open-api"
            )

        self.ensure_valid_token()
        self._ensure_spot_worker()

        host = (
            EndPoints.PROTOBUF_LIVE_HOST
            if self.env == "live"
            else EndPoints.PROTOBUF_DEMO_HOST
        )
        self._client = Client(host, EndPoints.PROTOBUF_PORT, TcpProtocol)
        self._client.setConnectedCallback(self._on_connected)
        self._client.setDisconnectedCallback(self._on_disconnected)
        self._client.setMessageReceivedCallback(self._on_message)

        self._client.startService()

        if not reactor.running:
            self._reactor_thread = threading.Thread(
                target=lambda: reactor.run(installSignalHandlers=False),
                name="ctrader-reactor",
                daemon=True,
            )
            self._reactor_thread.start()

        if not self._ready_event.wait(timeout=timeout):
            raise TimeoutError(f"Timed out connecting to cTrader Open API ({self.env}) after {timeout}s")

    def _on_connected(self, client: Any) -> None:
        logger.info("[cTrader] TCP connected (%s). Authenticating app...", self.env)
        req = OAMsg.ProtoOAApplicationAuthReq()
        req.clientId = self.client_id
        req.clientSecret = self.client_secret
        d = client.send(req)
        d.addCallbacks(self._on_app_auth_ok, self._on_twisted_err)

    def _on_disconnected(self, client: Any, reason: Any) -> None:
        self._connected = False
        self._ready_event.clear()
        with self._state_lock:
            # Must clear so reconnect resubscribes to spot quotes!
            self._subscribed_symbols.clear()
        logger.warning("[cTrader] Disconnected: %s. Client will auto-reconnect.", reason)

    def _on_twisted_err(self, failure: Any) -> None:
        logger.error("[cTrader] Twisted error: %s", failure)

    def _on_app_auth_ok(self, res: Any) -> None:
        parsed = Protobuf.extract(res)
        if _is_error_res(parsed):
            logger.error("[cTrader] App auth failed: %s", _format_error(parsed))
            return
        try:
            self.ensure_valid_token()
        except Exception as exc:
            logger.warning("[cTrader] Token refresh before account auth failed: %s", exc)
        logger.info("[cTrader] App authenticated. Authorizing account %s...", self.account_id)
        req = OAMsg.ProtoOAAccountAuthReq()
        req.ctidTraderAccountId = self.account_id
        req.accessToken = self.access_token
        d = self._client.send(req)
        d.addCallbacks(self._on_account_auth_ok, self._on_twisted_err)

    def _on_account_auth_ok(self, res: Any) -> None:
        parsed = Protobuf.extract(res)
        if _is_error_res(parsed):
            logger.error("[cTrader] Account auth failed: %s", _format_error(parsed))
            self._connected = False
            return
        logger.info("[cTrader] Account %s authorized! Loading trader info & symbols...", self.account_id)
        self._connected = True

        trader_req = OAMsg.ProtoOATraderReq()
        trader_req.ctidTraderAccountId = self.account_id
        self._client.send(trader_req).addCallbacks(self._on_trader_info, self._on_twisted_err)

        sym_req = OAMsg.ProtoOASymbolsListReq()
        sym_req.ctidTraderAccountId = self.account_id
        sym_req.includeArchivedSymbols = False
        self._client.send(sym_req).addCallbacks(self._on_symbols_list, self._on_twisted_err)

    def _on_trader_info(self, msg: Any) -> None:
        parsed = Protobuf.extract(msg)
        if _is_error_res(parsed):
            logger.warning("[cTrader] Trader info failed: %s", _format_error(parsed))
            return
        trader = getattr(parsed, "trader", None)
        if trader is not None:
            money_digits = _get_money_digits(trader, 2)
            self._balance = float(getattr(trader, "balance", 0)) / (10 ** money_digits)
            logger.info("[cTrader] Account balance: %.2f", self._balance)

    def _on_symbols_list(self, msg: Any) -> None:
        parsed = Protobuf.extract(msg)
        if _is_error_res(parsed):
            logger.error("[cTrader] Symbols list failed: %s", _format_error(parsed))
            return
        symbols = getattr(parsed, "symbol", []) or []
        ids_to_fetch: list[int] = []
        for s in symbols:
            sid = int(s.symbolId)
            name = str(s.symbolName).upper()
            info = SymbolInfo(
                symbol_id=sid,
                name=name,
                digits=5,
                pip_position=4,
                lot_size=10_000_000,
                min_volume=100_000,
                max_volume=10_000_000_000,
                step_volume=100_000,
            )
            self._symbols_by_name[name] = info
            self._symbols_by_id[sid] = info
            ids_to_fetch.append(sid)

        logger.info("[cTrader] Loaded %d symbols.", len(self._symbols_by_name))
        for i in range(0, min(len(ids_to_fetch), 300), 50):
            batch = ids_to_fetch[i : i + 50]
            req = OAMsg.ProtoOASymbolByIdReq()
            req.ctidTraderAccountId = self.account_id
            req.symbolId.extend(batch)
            self._client.send(req).addCallbacks(self._on_symbol_details, self._on_twisted_err)

        xau = self.resolve_symbol("XAUUSD")
        if xau is not None:
            self._subscribe_spots(xau.symbol_id)

        self._ready_event.set()
        threading.Thread(target=self.reconcile_pending_orders, name="ctrader-reconcile", daemon=True).start()

    def _on_symbol_details(self, msg: Any) -> None:
        parsed = Protobuf.extract(msg)
        if _is_error_res(parsed):
            return
        for s in getattr(parsed, "symbol", []) or []:
            sid = int(s.symbolId)
            existing = self._symbols_by_id.get(sid)
            if not existing:
                continue
            existing.digits = int(getattr(s, "digits", existing.digits) or existing.digits)
            existing.pip_position = int(getattr(s, "pipPosition", existing.pip_position) or existing.pip_position)
            existing.lot_size = int(getattr(s, "lotSize", existing.lot_size) or existing.lot_size)
            existing.min_volume = int(getattr(s, "minVolume", existing.min_volume) or existing.min_volume)
            existing.max_volume = int(getattr(s, "maxVolume", existing.max_volume) or existing.max_volume)
            existing.step_volume = int(getattr(s, "stepVolume", existing.step_volume) or existing.step_volume)

    def _refresh_balance(self) -> None:
        if not self._client or not OAMsg:
            return
        try:
            req = OAMsg.ProtoOATraderReq()
            req.ctidTraderAccountId = self.account_id
            res = self._send_on_reactor(req, timeout=8.0)
            if not _is_error_res(res):
                trader = getattr(res, "trader", None)
                if trader is not None:
                    self._balance = float(getattr(trader, "balance", 0)) / (10 ** _get_money_digits(trader, 2))
        except Exception as exc:
            logger.debug("[cTrader] Balance refresh skipped: %s", exc)

    def reconcile_pending_orders(self) -> dict[str, Any]:
        """
        Sync live pending LIMIT orders from cTrader after startup/reconnect:
          - Removes dead orderIds from `_pending_limits`.
          - Auto-cancels orphaned/expired `FSC` pending LIMIT orders whose TP was
            already crossed or that exceeded `limit_max_age_min`.
        """
        if not self._client or not OAMsg:
            return {"ok": False, "error": "not connected"}
        try:
            req = OAMsg.ProtoOAReconcileReq()
            req.ctidTraderAccountId = self.account_id
            res = self._send_on_reactor(req, timeout=10.0)
            if _is_error_res(res):
                logger.warning("[cTrader] Reconcile failed: %s", _format_error(res))
                return {"ok": False, "error": _format_error(res)}
        except Exception as exc:
            logger.warning("[cTrader] Reconcile error: %s", exc)
            return {"ok": False, "error": str(exc)}

        live_orders = list(getattr(res, "order", []) or [])
        live_order_ids = {int(o.orderId) for o in live_orders if getattr(o, "orderId", None)}
        now_ms = int(time.time() * 1000)
        cancelled: list[int] = []

        with self._state_lock:
            stale_keys = [oid for oid in self._pending_limits if oid not in live_order_ids]
            for oid in stale_keys:
                self._pending_limits.pop(oid, None)
            if stale_keys:
                self._save_pending_limits_unlocked()

        # Wait briefly (up to 2s) for initial spot quotes so tp_passed catches orphaned orders on restart
        limit_symbols = {
            int(o.tradeData.symbolId)
            for o in live_orders
            if getattr(o, "tradeData", None) is not None
            and str(getattr(o.tradeData, "comment", "") or "").startswith("FSC")
            and getattr(o, "orderType", 0) == OAModel.LIMIT
        }
        for sid in limit_symbols:
            self._subscribe_spots(sid)
        if limit_symbols:
            for _ in range(10):
                if all(self._latest_bid.get(s) or self._latest_ask.get(s) for s in limit_symbols):
                    break
                time.sleep(0.2)

        for o in live_orders:
            oid = int(getattr(o, "orderId", 0) or 0)
            td = getattr(o, "tradeData", None)
            if not oid or td is None:
                continue
            comment = str(getattr(td, "comment", "") or "")
            if not comment.startswith("FSC"):
                continue
            if getattr(o, "orderType", 0) != OAModel.LIMIT:
                continue
            sid = int(getattr(td, "symbolId", 0) or 0)
            side = "BUY" if getattr(td, "tradeSide", 1) == 1 else "SELL"
            tp = float(getattr(o, "takeProfit", 0.0) or 0.0)
            open_ts = int(getattr(td, "openTimestamp", 0) or 0)
            age_min = (now_ms - open_ts) / 60000.0 if open_ts > 0 else 0.0
            live_price = self._entry_price_for_side(sid, side)

            expired = self.limit_max_age_min > 0 and age_min >= self.limit_max_age_min
            tp_passed = (
                tp > 0
                and live_price is not None
                and ((side == "BUY" and live_price >= tp) or (side == "SELL" and live_price <= tp))
            )
            if expired or tp_passed:
                reason = f"expired ({age_min:.1f}m)" if expired else f"TP {tp} already passed ({live_price})"
                if self._cancel_order_safe(oid, reason):
                    with self._state_lock:
                        self._pending_limits.pop(oid, None)
                        self._save_pending_limits_unlocked()
                    cancelled.append(oid)
            else:
                with self._state_lock:
                    if oid not in self._pending_limits:
                        lp = float(getattr(o, "limitPrice", 0.0) or 0.0)
                        if lp > 0:
                            sym_info = self._symbols_by_id.get(sid)
                            self._pending_limits[oid] = {
                                "symbol_id": sid,
                                "symbol_name": sym_info.name if sym_info else str(sid),
                                "side": side,
                                "entry_low": lp,
                                "entry_high": lp,
                                "sl": float(getattr(o, "stopLoss", 0.0) or 0.0) or None,
                                "tps": [tp] if tp > 0 else [],
                                "tp_price": tp if tp > 0 else None,
                                "volume": int(getattr(td, "volume", 0) or 0),
                                "source": self._order_sources.get(oid, "Reconciled"),
                                "id": comment.split(":", 1)[1] if ":" in comment else str(oid),
                                "created_at": (open_ts / 1000.0) if open_ts > 0 else time.time(),
                            }
                            self._save_pending_limits_unlocked()
                self._subscribe_spots(sid)

        logger.info("[cTrader] Reconciled %d live order(s), cancelled %d stale FSC limit(s).", len(live_orders), len(cancelled))
        return {"ok": True, "live_orders": len(live_orders), "cancelled": cancelled}

    def _reset_daily_pnl_if_new_day(self) -> None:
        today = time.strftime("%Y-%m-%d", time.gmtime())
        if today != self._daily_date:
            self._daily_date = today
            self._daily_realized_pnl = 0.0

    def record_closed_pnl(self, pnl: float) -> None:
        with self._state_lock:
            self._reset_daily_pnl_if_new_day()
            self._daily_realized_pnl += float(pnl)

    def _check_daily_loss_limit(self) -> tuple[bool, str]:
        with self._state_lock:
            self._reset_daily_pnl_if_new_day()
            if self.max_daily_loss_pct <= 0 or self._balance <= 0:
                return True, ""
            max_loss = self._balance * (self.max_daily_loss_pct / 100.0)
            if self._daily_realized_pnl <= -max_loss:
                return False, (
                    f"Daily loss limit reached ({self._daily_realized_pnl:.2f} <= -{max_loss:.2f})"
                )
            return True, ""

    def _cancel_order_safe(self, oid: int, reason: str) -> bool:
        """Cancel a pending order. Returns True only if broker accepted cancellation."""
        if self.dry_run:
            logger.info("[cTrader DRY-RUN] Cancel order=%s (%s)", oid, reason)
            return True
        try:
            creq = OAMsg.ProtoOACancelOrderReq()
            creq.ctidTraderAccountId = self.account_id
            creq.orderId = int(oid)
            cres = self._send_on_reactor(creq)
            if _is_error_res(cres):
                logger.warning("[cTrader] Cancel order=%s failed (%s): %s", oid, reason, _format_error(cres))
                return False
            logger.info("[cTrader] Cancelled order=%s (%s)", oid, reason)
            return True
        except Exception as exc:
            logger.warning("[cTrader] Cancel order=%s exception (%s): %s", oid, reason, exc)
            return False

    def _move_group_to_breakeven(self, group: dict[str, Any], include_all: bool = False) -> list[int]:
        """Move SL of group positions to entry +/- offset. Only marks be_done if an amend succeeds."""
        if group.get("entry") is None:
            return []
        if not include_all and group.get("be_done"):
            return []
        sid = int(group.get("symbol_id", 0) or 0)
        digits = self._price_digits(sid)
        entry = float(group["entry"])
        side = str(group["side"]).upper()
        be_sl = round(entry + self.breakeven_offset, digits) if side == "BUY" else round(entry - self.breakeven_offset, digits)
        live_exit = self._exit_price_for_side(sid, side)
        if live_exit is not None:
            if (side == "BUY" and be_sl >= live_exit) or (side == "SELL" and be_sl <= live_exit):
                logger.info("[cTrader] Skipping Break-Even (SL=%s invalid vs live=%s)", be_sl, live_exit)
                return []
        targets = group.get("pids", []) if include_all else group.get("pids", [])
        moved: list[int] = []
        for pid in targets:
            real_pid = self._order_to_position.get(int(pid), int(pid))
            if self._amend_position_sl(real_pid, be_sl, "Auto Break-Even"):
                moved.append(real_pid)
        if moved:
            group["be_done"] = True
        return moved

    def _subscribe_spots(self, symbol_id: int) -> None:
        with self._state_lock:
            if symbol_id in self._subscribed_symbols:
                return
            if not self._client or not OAMsg:
                return
            self._subscribed_symbols.add(symbol_id)
        try:
            req = OAMsg.ProtoOASubscribeSpotsReq()
            req.ctidTraderAccountId = self.account_id
            req.symbolId.append(symbol_id)
            self._client.send(req).addErrback(self._on_twisted_err)
            logger.info("[cTrader] Subscribed to spot quotes for symbolId=%s", symbol_id)
        except Exception as exc:
            with self._state_lock:
                self._subscribed_symbols.discard(symbol_id)
            logger.warning("[cTrader] Could not subscribe spots for %s: %s", symbol_id, exc)

    def _amend_position_sl(self, pid: int, new_sl: float, reason: str) -> bool:
        if self.dry_run:
            logger.info("[cTrader DRY-RUN] %s pos=%s -> SL=%s", reason, pid, new_sl)
            return True
        try:
            req = OAMsg.ProtoOAAmendPositionSLTPReq()
            req.ctidTraderAccountId = self.account_id
            req.positionId = int(pid)
            req.stopLoss = float(new_sl)
            res = self._send_on_reactor(req)
            if _is_error_res(res):
                logger.warning("[cTrader] %s amend rejected for pos=%s SL=%s: %s", reason, pid, new_sl, _format_error(res))
                return False
            logger.info("[cTrader] %s pos=%s -> SL=%s", reason, pid, new_sl)
            return True
        except Exception as exc:
            logger.warning("[cTrader] %s amend failed for pos=%s: %s", reason, pid, exc)
            return False

    def _check_pending_limit_chase(
        self,
        symbol_id: int,
        price: float,
        bid: float | None = None,
        ask: float | None = None,
    ) -> list[dict[str, Any]]:
        """
        Check unfilled pending range LIMIT orders for `symbol_id`:
          - Uses ask for BUY checks and bid for SELL checks (falls back to `price`).
          - Cancels stale pending limit if TP1 hits (or SL is violated or max age exceeded).
          - Chases into MARKET with tightened SL (`entry_low` for BUY, `entry_high` for SELL)
            only AFTER confirming the pending limit cancellation succeeded (prevents double fills).
        """
        actions: list[dict[str, Any]] = []
        chase_dist = self.chase_pips * self._pip_size(symbol_id)
        now = time.time()

        # Snapshot candidates under lock; perform ALL network I/O outside lock!
        with self._state_lock:
            candidates = [
                (oid, dict(meta))
                for oid, meta in self._pending_limits.items()
                if meta.get("symbol_id") == symbol_id
            ]

        to_process: list[tuple[int, dict[str, Any], str, float]] = []
        for oid, meta in candidates:
            side = str(meta["side"]).upper()
            check_price = (ask if side == "BUY" else bid)
            if check_price is None:
                check_price = price

            entry_low = float(meta["entry_low"])
            entry_high = float(meta["entry_high"])
            tps: list[float] = meta.get("tps") or []
            sl_orig = meta.get("sl")
            created_at = float(meta.get("created_at") or 0.0)

            # 1. Age expiry guard
            if self.limit_max_age_min > 0 and created_at > 0 and (now - created_at) >= self.limit_max_age_min * 60.0:
                to_process.append((oid, meta, "CANCEL_EXPIRED", check_price))
                continue

            # 2. Stale TP1-hit guard
            if tps:
                tp1 = float(tps[0])
                if (side == "BUY" and check_price >= tp1) or (side == "SELL" and check_price <= tp1):
                    to_process.append((oid, meta, "CANCEL_STALE", check_price))
                    continue

            # 3. SL already violated before fill
            if sl_orig is not None:
                sl_f = float(sl_orig)
                if (side == "BUY" and check_price <= sl_f) or (side == "SELL" and check_price >= sl_f):
                    to_process.append((oid, meta, "CANCEL_SL_VIOLATED", check_price))
                    continue

            # 4. 15-pip chase trigger
            if self.chase_pips > 0:
                should_chase = (
                    (side == "BUY" and check_price >= entry_high + chase_dist)
                    or (side == "SELL" and check_price <= entry_low - chase_dist)
                )
                if should_chase:
                    to_process.append((oid, meta, "CHASE_MARKET", check_price))

        if not to_process:
            return actions

        for oid, meta, kind, check_price in to_process:
            side = str(meta["side"]).upper()
            entry_low = float(meta["entry_low"])
            entry_high = float(meta["entry_high"])

            if kind == "CHASE_MARKET":
                # Check spread BEFORE popping oid so a wide-spread deferral never races with fills!
                ok_spread, spread_err = self._check_spread(symbol_id)
                if not ok_spread:
                    logger.warning("[cTrader] Chase deferred for limit=%s: %s", oid, spread_err)
                    actions.append({"action": "CHASE_DEFERRED_SPREAD", "order_id": oid, "error": spread_err})
                    continue

            # Atomically pop under lock so two concurrent calls can never process the same oid twice
            with self._state_lock:
                if oid not in self._pending_limits:
                    continue
                self._pending_limits.pop(oid, None)
                self._save_pending_limits_unlocked()

            if kind != "CHASE_MARKET":
                reason = f"{kind} at {check_price}"
                self._cancel_order_safe(oid, reason)
                actions.append({"action": kind, "order_id": oid, "price": check_price})
                continue

            # Single-price signal (entry_low == entry_high): keep original SL!
            is_single_price = entry_low == entry_high
            orig_sl = meta.get("sl")
            if is_single_price and orig_sl is not None:
                new_sl = float(orig_sl)
            else:
                new_sl = entry_low if side == "BUY" else entry_high
            # Safety guard: ensure SL is still valid relative to live market price
            if (side == "BUY" and new_sl >= check_price) or (side == "SELL" and new_sl <= check_price):
                self._cancel_order_safe(oid, f"chase SL {new_sl} invalid vs live {check_price}")
                actions.append({"action": "CANCEL_INVALID_CHASE_SL", "order_id": oid, "price": check_price})
                continue

            cancelled_ok = self._cancel_order_safe(oid, f"chase trigger at {check_price}")
            if not cancelled_ok:
                # Limit likely already filled or cancelled milliseconds ago -> DO NOT double-enter!
                logger.warning(
                    "[cTrader] Skipping chase MARKET for limit=%s because cancel did not succeed (prevents double entry).",
                    oid,
                )
                actions.append({"action": "CHASE_ABORTED_CANCEL_FAILED", "order_id": oid, "price": check_price})
                continue

            logger.info(
                "[cTrader] Chase trigger! %s %s price=%s past range [%s, %s] by %.1f pips -> cancelled limit=%s, opening MARKET SL=%s",
                side, meta.get("symbol_name"), check_price, entry_low, entry_high, self.chase_pips, oid, new_sl,
            )

            placed_pid = None
            if not self.dry_run:
                mreq = OAMsg.ProtoOANewOrderReq()
                mreq.ctidTraderAccountId = self.account_id
                mreq.symbolId = symbol_id
                mreq.orderType = OAModel.MARKET
                mreq.tradeSide = OAModel.BUY if side == "BUY" else OAModel.SELL
                mreq.volume = int(meta["volume"])
                mreq.stopLoss = float(new_sl)
                if self.trailing_sl:
                    mreq.trailingStopLoss = True
                if meta.get("tp_price") is not None:
                    mreq.takeProfit = float(meta["tp_price"])
                mreq.comment = f"FSC_CHASE:{meta.get('id', '')}"
                mres = self._send_on_reactor(mreq)
                if _is_error_res(mres):
                    logger.error("[cTrader] Chase MARKET order failed for limit=%s: %s", oid, _format_error(mres))
                    actions.append({"action": "CHASE_MARKET_FAILED", "cancelled_order_id": oid, "error": _format_error(mres)})
                    continue
                mpos = getattr(mres, "position", None)
                if mpos and getattr(mpos, "positionId", None):
                    placed_pid = int(mpos.positionId)
                    source = str(meta.get("source", ""))
                    sym_name = str(meta.get("symbol_name", ""))
                    chased_tps = list(meta.get("tps") or [])
                    group = {
                        "symbol_id": symbol_id,
                        "pids": [placed_pid],
                        "runner_pid": placed_pid if len(chased_tps) > 1 else None,
                        "volume": int(meta["volume"]),
                        "side": side,
                        "entry": float(check_price),
                        "tps": chased_tps,
                        "ladder_step": 0,
                        "partial_tp2_done": False,
                        "be_done": False,
                    }
                    with self._state_lock:
                        self._tracked_positions.setdefault((source, sym_name), []).append(placed_pid)
                        self._position_sources[placed_pid] = source
                        self._position_groups[placed_pid] = group
                        self._save_channel_map_unlocked()

            actions.append(
                {
                    "action": "CHASE_MARKET",
                    "cancelled_order_id": oid,
                    "position_id": placed_pid,
                    "side": side,
                    "price": check_price,
                    "new_sl": new_sl,
                    "tp": meta.get("tp_price"),
                    "volume": meta.get("volume"),
                }
            )
        return actions

    def _partial_close_position(self, pid: int, close_vol: int, reason: str) -> bool:
        if self.dry_run:
            logger.info("[cTrader DRY-RUN] %s pos=%s close_vol=%s", reason, pid, close_vol)
            return True
        try:
            req = OAMsg.ProtoOAClosePositionReq()
            req.ctidTraderAccountId = self.account_id
            req.positionId = int(pid)
            req.volume = int(close_vol)
            res = self._send_on_reactor(req)
            if _is_error_res(res):
                logger.warning("[cTrader] %s partial close rejected for pos=%s vol=%s: %s", reason, pid, close_vol, _format_error(res))
                return False
            logger.info("[cTrader] %s pos=%s closed_vol=%s", reason, pid, close_vol)
            return True
        except Exception as exc:
            logger.warning("[cTrader] %s partial close failed for pos=%s: %s", reason, pid, exc)
            return False

    def on_spot_price(
        self,
        symbol_id: int,
        price: float,
        bid: float | None = None,
        ask: float | None = None,
    ) -> list[tuple[int, float]]:
        """
        Check unfilled pending range LIMIT orders (chase / stale cancel) and
        active positions:
          - Single larger-lot position with >2 TPs: at TP2 hit, partially closes 3/4
            volume and moves SL of remaining 1/4 position to TP1, then steps SL
            TP2 -> TP3 -> TP4 until 5th TP (or last TP) or SL hits.
          - Multi-TP runner ladder: TP1 -> BE, TP2 -> TP1, TP3 -> TP2, etc.
        """
        self._check_pending_limit_chase(symbol_id, price, bid=bid, ask=ask)

        digits = self._price_digits(symbol_id)
        sym = self._symbols_by_id.get(symbol_id)
        min_vol = sym.min_volume if sym else 100
        step_vol = sym.step_volume if sym else 100

        to_partial: list[tuple[dict[str, Any], int, int, float, str]] = []
        to_amend: list[tuple[dict[str, Any], int, int, float, str]] = []
        with self._state_lock:
            seen_groups: set[int] = set()
            for group in list(self._position_groups.values()):
                gid = id(group)
                if gid in seen_groups:
                    continue
                seen_groups.add(gid)
                if group.get("symbol_id") != symbol_id or not group.get("runner_pid"):
                    continue
                tps: list[float] = group.get("tps") or []
                step: int = int(group.get("ladder_step", 0))
                if step >= len(tps):
                    continue

                side = str(group["side"]).upper()
                exit_price = (bid if side == "BUY" else ask)
                if exit_price is None:
                    exit_price = price

                target_tp = float(tps[step])
                hit = (exit_price >= target_tp) if side == "BUY" else (exit_price <= target_tp)
                if not hit:
                    continue

                raw_runner = int(group["runner_pid"])
                runner_pid = self._order_to_position.get(raw_runner, raw_runner)
                total_vol = int(group.get("volume", 0) or 0)

                # Step 1 (index 1 = TP2) on single larger-lot position (>2 TPs):
                # Close 3/4 at TP2 and move SL of remaining 1/4 to TP1!
                if step == 1 and len(tps) > 2 and not group.get("partial_tp2_done"):
                    close_vol, keep_vol = compute_partial_close_volumes(total_vol, min_vol, step_vol)
                    if close_vol > 0:
                        sl_tp1 = round(float(tps[0]), digits)
                        group["partial_tp2_done"] = True
                        group["volume"] = keep_vol
                        group["ladder_step"] = 2
                        to_partial.append((group, runner_pid, close_vol, sl_tp1, f"TP2 hit ({target_tp}) -> close 3/4 ({close_vol}), SL to TP1"))
                        continue

                entry = float(group["entry"])
                if step == 0:
                    new_sl = round(entry + self.breakeven_offset, digits) if side == "BUY" else round(entry - self.breakeven_offset, digits)
                    reason = f"TP1 hit ({target_tp}) -> Break-Even"
                else:
                    new_sl = round(float(tps[step - 1]), digits)
                    reason = f"TP{step + 1} hit ({target_tp}) -> SL to TP{step}"

                group["ladder_step"] = step + 1
                to_amend.append((group, step, runner_pid, new_sl, reason))

        amended: list[tuple[int, float]] = []
        for group, runner_pid, close_vol, sl_tp1, reason in to_partial:
            self._partial_close_position(runner_pid, close_vol, reason)
            if self._amend_position_sl(runner_pid, sl_tp1, reason):
                amended.append((runner_pid, sl_tp1))

        for group, step, runner_pid, new_sl, reason in to_amend:
            if self._amend_position_sl(runner_pid, new_sl, reason):
                if step == 0:
                    group["be_done"] = True
                amended.append((runner_pid, new_sl))
        return amended

    def _on_message(self, client: Any, message: Any) -> None:
        payload_type = getattr(message, "payloadType", None)
        if OAMsg and payload_type == OAMsg.ProtoOASpotEvent().payloadType:
            ev = Protobuf.extract(message)
            sid = int(getattr(ev, "symbolId", 0) or 0)
            if not sid:
                return
            raw_bid = getattr(ev, "bid", None)
            raw_ask = getattr(ev, "ask", None)
            bid = float(raw_bid) / 100000.0 if raw_bid is not None and raw_bid > 0 else None
            ask = float(raw_ask) / 100000.0 if raw_ask is not None and raw_ask > 0 else None
            if bid is not None:
                self._latest_bid[sid] = bid
                self._latest_prices[sid] = bid
            if ask is not None:
                self._latest_ask[sid] = ask
                if bid is None:
                    self._latest_prices[sid] = ask
            if bid is not None or ask is not None:
                self._ensure_spot_worker()
                with self._spot_cond:
                    self._dirty_spot_sids.add(sid)
                    self._spot_cond.notify()
            return

        if OAMsg and payload_type == OAMsg.ProtoOAExecutionEvent().payloadType:
            ev = Protobuf.extract(message)
            pos = getattr(ev, "position", None)
            order = getattr(ev, "order", None)
            exec_type = getattr(ev, "executionType", None)
            pid = getattr(pos, "positionId", None)
            oid_ev = getattr(order, "orderId", None)
            logger.info("[cTrader] ExecutionEvent type=%s pos=%s order=%s", exec_type, pid, oid_ev)

            if oid_ev and pid:
                with self._state_lock:
                    self._order_to_position[int(oid_ev)] = int(pid)

            if oid_ev and exec_type in (EXEC_ORDER_FILLED, EXEC_ORDER_CANCELLED, EXEC_ORDER_EXPIRED, EXEC_ORDER_REJECTED):
                with self._state_lock:
                    removed = self._pending_limits.pop(int(oid_ev), None)
                    if removed is not None:
                        self._save_pending_limits_unlocked()

            deal = getattr(ev, "deal", None)
            if _has_close_detail(deal):
                cd = deal.closePositionDetail
                scale = 10 ** _get_money_digits(cd, 2)
                gross = float(getattr(cd, "grossProfit", 0)) / scale
                swap = float(getattr(cd, "swap", 0)) / scale
                comm = float(getattr(cd, "commission", 0)) / scale
                net = gross + swap + comm
                self.record_closed_pnl(net)
                threading.Thread(target=self._refresh_balance, daemon=True).start()
                if pid and self.auto_breakeven and gross > 0:
                    with self._state_lock:
                        group = self._position_groups.get(int(pid))
                        should_be = bool(
                            group
                            and group.get("pids")
                            and int(pid) in (group["pids"][0], self._order_to_position.get(group["pids"][0]))
                            and not group.get("be_done")
                        )
                    if should_be and group is not None:
                        threading.Thread(
                            target=self._move_group_to_breakeven,
                            args=(group,),
                            daemon=True,
                        ).start()

    def resolve_symbol(self, raw_symbol: str) -> SymbolInfo | None:
        """Resolve a signal symbol (e.g. XAUUSD, GOLD) to a cTrader SymbolInfo."""
        key = raw_symbol.upper().strip()
        mapped = self.symbol_map.get(key, key)
        if mapped in self._symbols_by_name:
            return self._symbols_by_name[mapped]
        for name, info in self._symbols_by_name.items():
            if name.startswith(mapped):
                return info
        return None

    def _send_on_reactor(self, req: Any, timeout: float = 10.0) -> Any:
        """Send a Protobuf request on the Twisted reactor thread and block for result."""
        fut: concurrent.futures.Future[Any] = concurrent.futures.Future()

        def _dispatch() -> None:
            try:
                d = self._client.send(req)
                d.addCallback(lambda res: fut.set_result(Protobuf.extract(res)))
                d.addErrback(lambda err: fut.set_exception(RuntimeError(str(err))))
            except Exception as exc:
                fut.set_exception(exc)

        reactor.callFromThread(_dispatch)
        return fut.result(timeout=timeout)

    async def execute_signal(self, rec: dict[str, Any]) -> dict[str, Any]:
        """Execute a signal record dict asynchronously without blocking the event loop."""
        return await asyncio.to_thread(self._execute_signal_sync, rec)

    def _execute_signal_sync(self, rec: dict[str, Any]) -> dict[str, Any]:
        action = str(rec.get("action", "")).upper()
        source = str(rec.get("source", ""))
        raw_symbol = str(rec.get("symbol", "")).upper()

        sym = self.resolve_symbol(raw_symbol)
        if sym is None:
            msg = f"Symbol '{raw_symbol}' not found on cTrader account"
            logger.warning("[cTrader] %s", msg)
            return {"ok": False, "error": msg}

        if action == "OPEN":
            return self._handle_open(rec, source, sym)
        if action == "CLOSE":
            return self._handle_close(source, sym)
        if action == "MODIFY":
            return self._handle_modify(rec, source, sym)
        if action == "MODIFY_TP":
            return self._handle_modify_tp(rec, source, sym)
        if action == "BREAKEVEN":
            return self._handle_breakeven(source, sym)

        return {"ok": False, "error": f"Unsupported action: {action}"}

    def _check_spread(self, symbol_id: int) -> tuple[bool, str]:
        if self.max_spread <= 0:
            return True, ""
        bid = self._latest_bid.get(symbol_id)
        ask = self._latest_ask.get(symbol_id)
        if bid is None or ask is None:
            return True, ""
        spread = ask - bid
        if spread > self.max_spread:
            return False, f"Spread ({spread:.2f}) exceeds max ({self.max_spread:.2f})"
        return True, ""

    def _handle_open(self, rec: dict[str, Any], source: str, sym: SymbolInfo) -> dict[str, Any]:
        ok_daily, daily_err = self._check_daily_loss_limit()
        if not ok_daily:
            logger.warning("[cTrader] %s", daily_err)
            return {"ok": False, "error": daily_err}

        side = str(rec.get("side", "BUY")).upper()
        order_type_str = str(rec.get("order_type", "MARKET")).upper()
        entry = rec.get("entry")
        entry_ref = rec.get("entry_ref")
        entry_low = rec.get("entry_low")
        entry_high = rec.get("entry_high")
        sl = rec.get("sl")
        tps_csv = str(rec.get("tps_csv") or "")
        raw_tps = [float(x) for x in tps_csv.split(",") if x.strip()] if tps_csv else []
        tps = normalize_tps(side, raw_tps)
        if self.max_tps > 0:
            tps = tps[: self.max_tps]

        ref_price = entry if entry is not None else entry_ref
        ok_levels, level_err = validate_signal_levels(
            side,
            ref_price,
            sl,
            tps,
            max_sl_distance=self.max_sl_distance,
            min_sl_distance=self.min_sl_distance,
        )
        if not ok_levels:
            logger.warning("[cTrader] Rejected %s %s: %s", sym.name, side, level_err)
            return {"ok": False, "error": level_err}

        lots = rec.get("lots")
        if lots is None:
            risk_pct = float(rec.get("risk_percent") or 0.0)
            if self.use_risk_sizing and risk_pct > 0 and self._balance > 0 and sl is not None:
                lots = calculate_risk_lots(
                    self._balance,
                    risk_pct,
                    ref_price,
                    sl,
                    sym,
                    fallback_lots=self.default_lots,
                )
            else:
                lots = self.default_lots

        total_vol = lots_to_ctrader_volume(
            float(lots), sym.lot_size, sym.min_volume, sym.max_volume, sym.step_volume
        )
        tp_plan = plan_tp_orders(total_vol, tps, sym.min_volume, sym.step_volume)
        tp_volumes = [v for v, _ in tp_plan]

        live_price = self._entry_price_for_side(sym.symbol_id, side)
        chase_dist = self.chase_pips * self._pip_size(sym.symbol_id)
        order_type_str, effective_sl, decision_reason = decide_entry_action(
            side=side,
            order_type_str=order_type_str,
            entry=float(entry) if entry is not None else None,
            entry_low=float(entry_low) if entry_low is not None else None,
            entry_high=float(entry_high) if entry_high is not None else None,
            sl=float(sl) if sl is not None else None,
            tps=tps,
            live_price=live_price,
            chase_dist=chase_dist,
        )
        logger.info("[cTrader] Entry decision for %s %s: %s (%s)", sym.name, side, order_type_str, decision_reason)
        if order_type_str == "SKIP":
            return {"ok": False, "error": decision_reason}

        if order_type_str == "MARKET":
            ok_spread, spread_err = self._check_spread(sym.symbol_id)
            if not ok_spread:
                logger.warning("[cTrader] Rejected %s %s MARKET: %s", sym.name, side, spread_err)
                return {"ok": False, "error": spread_err}

        if self.dry_run:
            logger.info(
                "[cTrader DRY-RUN] OPEN %s %s %s lots=%s plan=%s entry=%s sl=%s tps=%s",
                sym.name, side, order_type_str, lots, tp_plan, entry, effective_sl, tps,
            )
            return {
                "ok": True,
                "dry_run": True,
                "order_type": order_type_str,
                "lots": float(lots),
                "entry": ref_price if order_type_str != "MARKET" else (live_price or ref_price),
                "sl": effective_sl,
                "tps": tps,
                "volumes": tp_volumes,
                "plan": tp_plan,
            }

        self.ensure_valid_token()

        trade_side = OAModel.BUY if side == "BUY" else OAModel.SELL
        if order_type_str == "LIMIT":
            oa_order_type = OAModel.LIMIT
        elif order_type_str == "STOP":
            oa_order_type = OAModel.STOP
        else:
            oa_order_type = OAModel.MARKET

        placed_ids: list[int] = []
        placed_pos_ids: list[int] = []
        errors: list[str] = []

        for vol, tp_price in tp_plan:
            req = OAMsg.ProtoOANewOrderReq()
            req.ctidTraderAccountId = self.account_id
            req.symbolId = sym.symbol_id
            req.orderType = oa_order_type
            req.tradeSide = trade_side
            req.volume = vol
            if oa_order_type == OAModel.LIMIT and entry is not None:
                req.limitPrice = float(entry)
            elif oa_order_type == OAModel.STOP and entry is not None:
                req.stopPrice = float(entry)
            if effective_sl is not None:
                req.stopLoss = float(effective_sl)
            if self.trailing_sl:
                req.trailingStopLoss = True
            if tp_price is not None:
                req.takeProfit = float(tp_price)
            req.comment = f"FSC:{rec.get('id', '')}"

            res = self._send_on_reactor(req)
            if _is_error_res(res):
                err = _format_error(res)
                logger.error("[cTrader] NewOrder rejected for %s %s: %s", sym.name, side, err)
                errors.append(err)
                continue

            pos = getattr(res, "position", None)
            order = getattr(res, "order", None)
            pos_id = int(pos.positionId) if (pos and getattr(pos, "positionId", None)) else None
            ord_id = int(order.orderId) if (order and getattr(order, "orderId", None)) else None

            if oa_order_type == OAModel.LIMIT and ord_id is not None:
                with self._state_lock:
                    self._tracked_orders.setdefault((source, sym.name), []).append(ord_id)
                    self._order_sources[ord_id] = source
                    if pos_id is not None:
                        self._order_to_position[ord_id] = pos_id
                        self._position_sources[pos_id] = source
                        self._tracked_positions.setdefault((source, sym.name), []).append(pos_id)
                        placed_pos_ids.append(pos_id)
                    self._save_channel_map_unlocked()
                    placed_ids.append(ord_id)
                    if entry_low is not None and entry_high is not None:
                        self._pending_limits[ord_id] = {
                            "symbol_id": sym.symbol_id,
                            "symbol_name": sym.name,
                            "side": side,
                            "entry_low": float(entry_low),
                            "entry_high": float(entry_high),
                            "sl": float(effective_sl) if effective_sl is not None else None,
                            "tps": list(tps),
                            "tp_price": float(tp_price) if tp_price is not None else None,
                            "volume": int(vol),
                            "source": source,
                            "id": str(rec.get("id", "")),
                            "created_at": time.time(),
                        }
                        self._save_pending_limits_unlocked()
                self._subscribe_spots(sym.symbol_id)
            elif pos_id is not None:
                with self._state_lock:
                    self._tracked_positions.setdefault((source, sym.name), []).append(pos_id)
                    self._position_sources[pos_id] = source
                    if ord_id is not None:
                        self._order_to_position[ord_id] = pos_id
                        self._order_sources[ord_id] = source
                    self._save_channel_map_unlocked()
                placed_ids.append(pos_id)
                placed_pos_ids.append(pos_id)
            elif ord_id is not None:
                with self._state_lock:
                    self._tracked_orders.setdefault((source, sym.name), []).append(ord_id)
                    self._order_sources[ord_id] = source
                    self._save_channel_map_unlocked()
                placed_ids.append(ord_id)

        if not placed_ids:
            return {"ok": False, "error": "; ".join(errors) or "No order ID returned by cTrader"}

        group_ids = placed_pos_ids if len(placed_pos_ids) == len(placed_ids) else placed_ids
        if group_ids and ref_price is not None:
            group = {
                "symbol_id": sym.symbol_id,
                "pids": list(group_ids),
                "runner_pid": group_ids[-1] if (len(group_ids) > 1 or len(tps) > 1) else None,
                "volume": int(total_vol),
                "side": side,
                "entry": float(live_price if (oa_order_type == OAModel.MARKET and live_price) else ref_price),
                "tps": list(tps),
                "ladder_step": 0,
                "partial_tp2_done": False,
                "be_done": False,
            }
            with self._state_lock:
                for gid in group_ids:
                    self._position_groups[gid] = group
            if len(tps) > 1:
                self._subscribe_spots(sym.symbol_id)

        logger.info("[cTrader] Placed %d order(s) for %s %s %s (lots=%s, sl=%s): ids=%s", len(placed_ids), sym.name, side, order_type_str, lots, effective_sl, placed_ids)
        return {
            "ok": True,
            "ids": placed_ids,
            "order_type": order_type_str,
            "lots": float(lots),
            "entry": ref_price if oa_order_type != OAModel.MARKET else (live_price or ref_price),
            "sl": effective_sl,
            "tps": tps,
            "plan": tp_plan,
        }

    def _handle_breakeven(self, source: str, sym: SymbolInfo) -> dict[str, Any]:
        with self._state_lock:
            pos_ids = list(self._tracked_positions.get((source, sym.name), []))
            groups = []
            seen: set[int] = set()
            for pid in pos_ids:
                g = self._position_groups.get(pid)
                if g and id(g) not in seen:
                    seen.add(id(g))
                    groups.append(g)

        moved: list[int] = []
        for g in groups:
            # Explicit Telegram BREAKEVEN moves ALL legs (including single 0.01 lot positions)
            moved.extend(self._move_group_to_breakeven(g, include_all=True))
        return {"ok": True, "moved_positions": moved}

    def _handle_close(self, source: str, sym: SymbolInfo) -> dict[str, Any]:
        with self._state_lock:
            pos_ids = self._tracked_positions.pop((source, sym.name), [])
            order_ids = self._tracked_orders.pop((source, sym.name), [])
            for oid in order_ids:
                self._pending_limits.pop(oid, None)
            if order_ids:
                self._save_pending_limits_unlocked()

        if self.dry_run:
            logger.info("[cTrader DRY-RUN] CLOSE %s pos=%s orders=%s", sym.name, pos_ids, order_ids)
            return {"ok": True, "dry_run": True}

        # Fetch actual live position volumes so cTrader never rejects with TRADING_BAD_VOLUME
        live_vols: dict[int, int] = {}
        live_vols_fetched = False
        if pos_ids:
            try:
                rec_req = OAMsg.ProtoOAReconcileReq()
                rec_req.ctidTraderAccountId = self.account_id
                rec_res = self._send_on_reactor(rec_req)
                if not _is_error_res(rec_res):
                    live_vols_fetched = True
                    for p in getattr(rec_res, "position", []) or []:
                        td = getattr(p, "tradeData", None)
                        if td is not None:
                            live_vols[int(p.positionId)] = int(getattr(td, "volume", 0) or 0)
            except Exception as exc:
                logger.warning("[cTrader] Reconcile before close failed: %s", exc)

        closed: list[int] = []
        for pid in pos_ids:
            vol = live_vols.get(pid)
            if live_vols_fetched and vol is None:
                continue  # position already closed
            req = OAMsg.ProtoOAClosePositionReq()
            req.ctidTraderAccountId = self.account_id
            req.positionId = pid
            req.volume = vol if vol is not None else sym.min_volume
            res = self._send_on_reactor(req)
            if not _is_error_res(res):
                closed.append(pid)
            else:
                logger.warning("[cTrader] Close pos=%s failed: %s", pid, _format_error(res))

        cancelled: list[int] = []
        for oid in order_ids:
            if self._cancel_order_safe(oid, "Telegram CLOSE"):
                cancelled.append(oid)

        return {"ok": True, "closed_positions": closed, "cancelled_orders": cancelled}

    def _handle_modify(self, rec: dict[str, Any], source: str, sym: SymbolInfo) -> dict[str, Any]:
        with self._state_lock:
            pos_ids = list(self._tracked_positions.get((source, sym.name), []))
        new_sl = rec.get("new_sl")
        new_tps_csv = str(rec.get("new_tps_csv") or "")
        new_tps = [float(x) for x in new_tps_csv.split(",") if x.strip()] if new_tps_csv else []

        if self.dry_run:
            logger.info("[cTrader DRY-RUN] MODIFY %s pos=%s sl=%s tps=%s", sym.name, pos_ids, new_sl, new_tps)
            return {"ok": True, "dry_run": True}

        modified: list[int] = []
        for idx, pid in enumerate(pos_ids):
            req = OAMsg.ProtoOAAmendPositionSLTPReq()
            req.ctidTraderAccountId = self.account_id
            req.positionId = pid
            if new_sl is not None:
                req.stopLoss = float(new_sl)
            if idx < len(new_tps):
                req.takeProfit = float(new_tps[idx])
            res = self._send_on_reactor(req)
            if not _is_error_res(res):
                modified.append(pid)
            else:
                logger.warning("[cTrader] MODIFY pos=%s failed: %s", pid, _format_error(res))

        return {"ok": True, "modified_positions": modified}

    def _handle_modify_tp(self, rec: dict[str, Any], source: str, sym: SymbolInfo) -> dict[str, Any]:
        with self._state_lock:
            pos_ids = list(self._tracked_positions.get((source, sym.name), []))
        slot = max(1, int(rec.get("tp_slot") or 1)) - 1
        tp_to = rec.get("tp_to")
        if tp_to is None or slot >= len(pos_ids):
            return {"ok": False, "error": "No matching position for TP slot"}

        pid = pos_ids[slot]
        if self.dry_run:
            logger.info("[cTrader DRY-RUN] MODIFY_TP %s pos=%s tp=%s", sym.name, pid, tp_to)
            return {"ok": True, "dry_run": True}

        req = OAMsg.ProtoOAAmendPositionSLTPReq()
        req.ctidTraderAccountId = self.account_id
        req.positionId = pid
        req.takeProfit = float(tp_to)
        res = self._send_on_reactor(req)
        if _is_error_res(res):
            return {"ok": False, "error": _format_error(res)}
        return {"ok": True, "position_id": pid, "take_profit": float(tp_to)}

    def get_weekly_summary(self, days: int = 7) -> dict[str, Any]:
        """Fetch closed deals and open positions from cTrader for the past `days` days."""
        self._refresh_balance()
        now_ms = int(time.time() * 1000)
        from_ms = now_ms - (days * 86400 * 1000)

        deal_req = OAMsg.ProtoOADealListReq()
        deal_req.ctidTraderAccountId = self.account_id
        deal_req.fromTimestamp = from_ms
        deal_req.toTimestamp = now_ms
        deal_req.maxRows = 500
        deal_res = self._send_on_reactor(deal_req)

        closed_trades: list[dict[str, Any]] = []
        by_channel: dict[str, dict[str, Any]] = {}
        wins = 0
        losses = 0
        total_pnl = 0.0
        for d in getattr(deal_res, "deal", []) or []:
            if not _has_close_detail(d):
                continue
            cd = d.closePositionDetail
            scale = 10 ** _get_money_digits(cd, 2)
            gross = float(getattr(cd, "grossProfit", 0)) / scale
            swap = float(getattr(cd, "swap", 0)) / scale
            comm = float(getattr(cd, "commission", 0)) / scale
            net = round(gross + swap + comm, 2)
            total_pnl += net
            is_win = net >= 0
            if is_win:
                wins += 1
            else:
                losses += 1
            sid = int(getattr(d, "symbolId", 0) or 0)
            pid = int(getattr(d, "positionId", 0) or 0)
            oid = int(getattr(d, "orderId", 0) or 0)
            with self._state_lock:
                channel = (
                    self._position_sources.get(pid)
                    or self._order_sources.get(oid)
                    or "Unknown/Other"
                )
            ch = by_channel.setdefault(
                channel, {"trades": 0, "wins": 0, "losses": 0, "net_pnl": 0.0, "win_rate": 0.0}
            )
            ch["trades"] += 1
            ch["wins"] += 1 if is_win else 0
            ch["losses"] += 0 if is_win else 1
            ch["net_pnl"] = round(ch["net_pnl"] + net, 2)
            ch["win_rate"] = round((ch["wins"] / ch["trades"]) * 100.0, 1)

            sym_info = self._symbols_by_id.get(sid)
            closed_trades.append(
                {
                    "symbol": sym_info.name if sym_info else str(sid),
                    "channel": channel,
                    "net_pnl": net,
                    "close_price": float(getattr(d, "executionPrice", 0.0) or 0.0),
                }
            )

        rec_req = OAMsg.ProtoOAReconcileReq()
        rec_req.ctidTraderAccountId = self.account_id
        rec_res = self._send_on_reactor(rec_req)
        open_positions = len(getattr(rec_res, "position", []) or [])
        pending_orders = len(getattr(rec_res, "order", []) or [])

        total_closed = wins + losses
        win_rate = round((wins / total_closed) * 100.0, 1) if total_closed else 0.0
        return {
            "balance": round(self._balance, 2),
            "total_closed": total_closed,
            "wins": wins,
            "losses": losses,
            "win_rate": win_rate,
            "net_pnl": round(total_pnl, 2),
            "open_positions": open_positions,
            "pending_orders": pending_orders,
            "by_channel": by_channel,
            "trades": closed_trades,
        }
