# Licensed under the Attribution-NonCommercial-ShareAlike 4.0 International
# See LICENSE for terms. No warranty; use at your own risk.

"""
ctrader_executor.py — Free, 24/7 cTrader Open API trade executor for FluentSignalCopier.

Connects directly to Spotware / Fusion Markets cTrader Open API over TCP/Protobuf
using the official `ctrader-open-api` SDK (Twisted reactor in a background thread),
with automatic OAuth2 token refresh, heartbeat/reconnect, symbol metadata caching,
and asyncio-friendly `execute_signal(rec)` dispatch.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import json
import logging
import os
import threading
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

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
    # Give any leftover step-aligned remainder to the first TP order
    remainder_steps = (remainder // step) * step
    if remainder_steps > 0:
        volumes[0] += remainder_steps
    return volumes


def plan_tp_orders(
    total_volume: int,
    tps: list[float],
    min_volume: int,
    step_volume: int,
) -> list[tuple[int, float | None]]:
    """
    Build (volume, take_profit) leg(s) for a signal:
      - 0 TPs: single order with no TP
      - 1 TP: single order at TP1
      - >=2 TPs and minimum lot (e.g. 0.01): single order targeting TP2 (`tps[1]`)
      - 2 TPs and larger lot: 1/4 leg at TP1 + 3/4 leg at TP2
      - >2 TPs and larger lot: 3/4 leg closes at TP2 (`tps[1]`) + 1/4 runner leg
        targets final TP (`tps[-1]`) and trails SL along the TP ladder.
    """
    if not tps:
        return [(total_volume, None)]
    if len(tps) == 1:
        return [(total_volume, float(tps[0]))]

    step = max(1, int(step_volume))
    if total_volume <= min_volume or total_volume < 2 * min_volume:
        return [(total_volume, float(tps[1]))]

    # 3/4 of volume + 1/4 of volume (both >= min_volume, step-aligned)
    major_raw = int(round(total_volume * 0.75))
    major_vol = max(min_volume, (major_raw // step) * step)
    if total_volume - major_vol < min_volume:
        major_vol = ((total_volume - min_volume) // step) * step
    minor_vol = total_volume - major_vol

    if minor_vol < min_volume or major_vol < min_volume:
        return [(total_volume, float(tps[1]))]

    if len(tps) == 2:
        # 2 TPs: 1/4 at TP1, 3/4 at TP2
        return [(minor_vol, float(tps[0])), (major_vol, float(tps[1]))]

    # >2 TPs: close 3/4 at TP2, trail only 1/4 runner for TPs above TP2
    return [(major_vol, float(tps[1])), (minor_vol, float(tps[-1]))]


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

    # lot_size in cTrader is units * 100 (e.g. 100_000 * 100 = 10_000_000)
    units_per_lot = max(1.0, symbol.lot_size / 100.0)
    risk_amount = balance * (risk_percent / 100.0)

    # Approximate quote-to-USD conversion: for USD-quoted pairs (e.g. XAUUSD, EURUSD)
    # 1 lot risk = sl_dist * units_per_lot. For non-USD quote (e.g. USDJPY), divide by entry_price.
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

    if max_sl_distance > 0 and ref_price is not None:
        dist = abs(ref_price - sl)
        if dist > max_sl_distance:
            return False, f"SL distance ({dist:.2f}) exceeds max ({max_sl_distance:.2f})"

    return True, ""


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
        max_tps: int = 3,
        max_sl_distance: float = 25.0,
        auto_breakeven: bool = True,
        breakeven_offset: float = 0.5,
        max_daily_loss_pct: float = 3.0,
        trailing_sl: bool = False,
        use_risk_sizing: bool = False,
        chase_pips: float = 15.0,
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
        self.max_tps = int(max_tps)
        self.max_sl_distance = float(max_sl_distance)
        self.auto_breakeven = bool(auto_breakeven)
        self.breakeven_offset = float(breakeven_offset)
        self.max_daily_loss_pct = float(max_daily_loss_pct)
        self.trailing_sl = bool(trailing_sl)
        self.use_risk_sizing = bool(use_risk_sizing)
        self.chase_pips = float(chase_pips)

        self._client: Any = None
        self._reactor_thread: threading.Thread | None = None
        self._ready_event = threading.Event()
        self._connected = False
        self._balance: float = 0.0
        self._symbols_by_name: dict[str, SymbolInfo] = {}
        self._symbols_by_id: dict[int, SymbolInfo] = {}
        # Track open positions/orders per (source, symbol) -> list of position/order IDs
        self._tracked_positions: dict[tuple[str, str], list[int]] = {}
        self._tracked_orders: dict[tuple[str, str], list[int]] = {}
        self._position_groups: dict[int, dict[str, Any]] = {}
        self._subscribed_symbols: set[int] = set()
        self._latest_prices: dict[int, float] = {}
        self._pending_limits: dict[int, dict[str, Any]] = {}
        self._token_expires_at: float = 0.0
        self._daily_date: str = time.strftime("%Y-%m-%d", time.gmtime())
        self._daily_realized_pnl: float = 0.0

        self._load_saved_tokens()

    @classmethod
    def from_env(cls) -> "CTraderExecutor":
        """Construct a CTraderExecutor from environment variables."""
        client_id = os.getenv("CTRADER_CLIENT_ID", "").strip()
        client_secret = os.getenv("CTRADER_CLIENT_SECRET", "").strip()
        access_token = os.getenv("CTRADER_ACCESS_TOKEN", "").strip()
        refresh_token = os.getenv("CTRADER_REFRESH_TOKEN", "").strip()
        account_id_raw = os.getenv("CTRADER_ACCOUNT_ID", "0").strip()
        env = os.getenv("CTRADER_ENV", "demo").strip().lower()
        default_lots = float(os.getenv("CTRADER_DEFAULT_LOTS", "0.01"))
        dry_run = os.getenv("CTRADER_DRY_RUN", "false").strip().lower() in {"1", "true", "yes"}
        token_file = os.getenv("CTRADER_TOKEN_FILE", ".ctrader_tokens.json").strip()
        max_tps = int(os.getenv("CTRADER_MAX_TPS", "3"))
        max_sl_distance = float(os.getenv("CTRADER_MAX_SL_DISTANCE", "25.0"))
        auto_breakeven = os.getenv("CTRADER_AUTO_BREAKEVEN", "true").strip().lower() in {"1", "true", "yes"}
        breakeven_offset = float(os.getenv("CTRADER_BE_OFFSET", "0.5"))
        max_daily_loss_pct = float(os.getenv("CTRADER_MAX_DAILY_LOSS_PCT", "3.0"))
        trailing_sl = os.getenv("CTRADER_TRAILING_SL", "false").strip().lower() in {"1", "true", "yes"}
        use_risk_sizing = os.getenv("CTRADER_USE_RISK_SIZING", "false").strip().lower() in {"1", "true", "yes"}
        chase_pips = float(os.getenv("CTRADER_CHASE_PIPS", "15.0"))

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
            max_tps=max_tps,
            max_sl_distance=max_sl_distance,
            auto_breakeven=auto_breakeven,
            breakeven_offset=breakeven_offset,
            max_daily_loss_pct=max_daily_loss_pct,
            trailing_sl=trailing_sl,
            use_risk_sizing=use_risk_sizing,
            chase_pips=chase_pips,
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

    def start(self, timeout: float = 20.0) -> None:
        """Start the Twisted reactor thread and connect to cTrader Open API."""
        if not HAS_CTRADER_SDK:
            raise RuntimeError(
                "ctrader-open-api is not installed. Run: pip install ctrader-open-api"
            )

        self.ensure_valid_token()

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
        logger.warning("[cTrader] Disconnected: %s. Client will auto-reconnect.", reason)

    def _on_twisted_err(self, failure: Any) -> None:
        logger.error("[cTrader] Twisted error: %s", failure)

    def _on_app_auth_ok(self, res: Any) -> None:
        parsed = Protobuf.extract(res)
        if type(parsed).__name__ == "ProtoOAErrorRes":
            logger.error("[cTrader] App auth failed: %s - %s", getattr(parsed, "errorCode", ""), getattr(parsed, "description", ""))
            return
        logger.info("[cTrader] App authenticated. Authorizing account %s...", self.account_id)
        req = OAMsg.ProtoOAAccountAuthReq()
        req.ctidTraderAccountId = self.account_id
        req.accessToken = self.access_token
        d = self._client.send(req)
        d.addCallbacks(self._on_account_auth_ok, self._on_twisted_err)

    def _on_account_auth_ok(self, res: Any) -> None:
        parsed = Protobuf.extract(res)
        if type(parsed).__name__ == "ProtoOAErrorRes":
            logger.error("[cTrader] Account auth failed: %s - %s", getattr(parsed, "errorCode", ""), getattr(parsed, "description", ""))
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
        trader = getattr(parsed, "trader", None)
        if trader is not None:
            money_digits = getattr(trader, "moneyDigits", 2) or 2
            self._balance = float(getattr(trader, "balance", 0)) / (10 ** money_digits)
            logger.info("[cTrader] Account balance: %.2f", self._balance)

    def _on_symbols_list(self, msg: Any) -> None:
        parsed = Protobuf.extract(msg)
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
        # Fetch detailed specs in batches of 50 so lotSize / minVolume / stepVolume are exact
        for i in range(0, min(len(ids_to_fetch), 300), 50):
            batch = ids_to_fetch[i : i + 50]
            req = OAMsg.ProtoOASymbolByIdReq()
            req.ctidTraderAccountId = self.account_id
            req.symbolId.extend(batch)
            self._client.send(req).addCallbacks(self._on_symbol_details, self._on_twisted_err)

        # Subscribe to XAUUSD spot quotes right away so live price is ready before signals arrive
        xau = self.resolve_symbol("XAUUSD")
        if xau is not None:
            self._subscribe_spots(xau.symbol_id)

        self._ready_event.set()

    def _on_symbol_details(self, msg: Any) -> None:
        parsed = Protobuf.extract(msg)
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

    def _reset_daily_pnl_if_new_day(self) -> None:
        today = time.strftime("%Y-%m-%d", time.gmtime())
        if today != self._daily_date:
            self._daily_date = today
            self._daily_realized_pnl = 0.0

    def record_closed_pnl(self, pnl: float) -> None:
        self._reset_daily_pnl_if_new_day()
        self._daily_realized_pnl += float(pnl)

    def _check_daily_loss_limit(self) -> tuple[bool, str]:
        self._reset_daily_pnl_if_new_day()
        if self.max_daily_loss_pct <= 0 or self._balance <= 0:
            return True, ""
        max_loss = self._balance * (self.max_daily_loss_pct / 100.0)
        if self._daily_realized_pnl <= -max_loss:
            return False, (
                f"Daily loss limit reached ({self._daily_realized_pnl:.2f} <= -{max_loss:.2f})"
            )
        return True, ""

    def _move_group_to_breakeven(self, group: dict[str, Any]) -> None:
        if group.get("be_done") or group.get("entry") is None:
            return
        group["be_done"] = True
        entry = float(group["entry"])
        side = str(group["side"]).upper()
        be_sl = round(entry + self.breakeven_offset, 2) if side == "BUY" else round(entry - self.breakeven_offset, 2)
        for pid in group.get("pids", [])[1:]:
            if self.dry_run:
                logger.info("[cTrader DRY-RUN] Auto Break-Even pos=%s -> SL=%s", pid, be_sl)
                continue
            try:
                req = OAMsg.ProtoOAAmendPositionSLTPReq()
                req.ctidTraderAccountId = self.account_id
                req.positionId = pid
                req.stopLoss = be_sl
                self._send_on_reactor(req)
                logger.info("[cTrader] Auto Break-Even pos=%s -> SL=%s", pid, be_sl)
            except Exception as exc:
                logger.warning("[cTrader] Break-Even amend failed for pos=%s: %s", pid, exc)

    def _subscribe_spots(self, symbol_id: int) -> None:
        if symbol_id in self._subscribed_symbols or not self._client or not OAMsg:
            return
        self._subscribed_symbols.add(symbol_id)
        try:
            req = OAMsg.ProtoOASubscribeSpotsReq()
            req.ctidTraderAccountId = self.account_id
            req.symbolId.append(symbol_id)
            self._client.send(req).addErrback(self._on_twisted_err)
            logger.info("[cTrader] Subscribed to spot quotes for symbolId=%s", symbol_id)
        except Exception as exc:
            logger.warning("[cTrader] Could not subscribe spots for %s: %s", symbol_id, exc)

    def _amend_position_sl(self, pid: int, new_sl: float, reason: str) -> None:
        if self.dry_run:
            logger.info("[cTrader DRY-RUN] %s pos=%s -> SL=%s", reason, pid, new_sl)
            return
        try:
            req = OAMsg.ProtoOAAmendPositionSLTPReq()
            req.ctidTraderAccountId = self.account_id
            req.positionId = pid
            req.stopLoss = float(new_sl)
            self._send_on_reactor(req)
            logger.info("[cTrader] %s pos=%s -> SL=%s", reason, pid, new_sl)
        except Exception as exc:
            logger.warning("[cTrader] %s amend failed for pos=%s: %s", reason, pid, exc)

    def _check_pending_limit_chase(self, symbol_id: int, price: float) -> list[dict[str, Any]]:
        """
        Check unfilled pending range LIMIT orders for `symbol_id`:
          - BUY: if price >= entry_high + chase_dist (e.g. 15 pips = 1.50 on XAUUSD)
                 and below TP1 -> cancel pending limit, open MARKET BUY with SL=entry_low.
          - SELL: if price <= entry_low - chase_dist and above TP1
                  -> cancel pending limit, open MARKET SELL with SL=entry_high.
          - If price already reached TP1 before fill -> cancel stale pending limit.
        """
        actions: list[dict[str, Any]] = []
        sym = self._symbols_by_id.get(symbol_id)
        pip_size = 10 ** (-(sym.pip_position if sym else 1))
        chase_dist = self.chase_pips * pip_size

        for oid in list(self._pending_limits.keys()):
            meta = self._pending_limits.get(oid)
            if not meta or meta.get("symbol_id") != symbol_id:
                continue
            side = str(meta["side"]).upper()
            entry_low = float(meta["entry_low"])
            entry_high = float(meta["entry_high"])
            tps: list[float] = meta.get("tps") or []

            # Cancel stale limit if TP1 already hit before entry filled
            if tps:
                tp1 = float(tps[0])
                tp1_hit = (price >= tp1) if side == "BUY" else (price <= tp1)
                if tp1_hit:
                    self._pending_limits.pop(oid, None)
                    if not self.dry_run:
                        try:
                            creq = OAMsg.ProtoOACancelOrderReq()
                            creq.ctidTraderAccountId = self.account_id
                            creq.orderId = oid
                            self._send_on_reactor(creq)
                        except Exception as exc:
                            logger.warning("[cTrader] Cancel stale limit %s failed: %s", oid, exc)
                    logger.info("[cTrader] Cancelled stale pending LIMIT order=%s (TP1 %s already hit at %s)", oid, tp1, price)
                    actions.append({"action": "CANCEL_STALE", "order_id": oid, "price": price})
                    continue

            if self.chase_pips <= 0:
                continue

            should_chase = (
                (side == "BUY" and price >= entry_high + chase_dist)
                or (side == "SELL" and price <= entry_low - chase_dist)
            )
            if not should_chase:
                continue

            self._pending_limits.pop(oid, None)
            new_sl = entry_low if side == "BUY" else entry_high
            logger.info(
                "[cTrader] Chase trigger! %s %s price=%s past range [%s, %s] by %.1f pips -> cancel limit=%s, MARKET with SL=%s",
                side, meta.get("symbol_name"), price, entry_low, entry_high, self.chase_pips, oid, new_sl,
            )

            if not self.dry_run:
                try:
                    creq = OAMsg.ProtoOACancelOrderReq()
                    creq.ctidTraderAccountId = self.account_id
                    creq.orderId = oid
                    self._send_on_reactor(creq)
                except Exception as exc:
                    logger.warning("[cTrader] Cancel limit %s before chase failed: %s", oid, exc)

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
                self._send_on_reactor(mreq)

            actions.append(
                {
                    "action": "CHASE_MARKET",
                    "cancelled_order_id": oid,
                    "side": side,
                    "price": price,
                    "new_sl": new_sl,
                    "tp": meta.get("tp_price"),
                    "volume": meta.get("volume"),
                }
            )
        return actions

    def on_spot_price(self, symbol_id: int, price: float) -> list[tuple[int, float]]:
        """
        Check active multi-TP runner groups and unfilled pending range LIMIT orders
        for `symbol_id`.
        Returns list of (position_id, new_sl) amendments triggered.
        """
        self._check_pending_limit_chase(symbol_id, price)
        amended: list[tuple[int, float]] = []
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
            target_tp = float(tps[step])
            hit = (price >= target_tp) if side == "BUY" else (price <= target_tp)
            if not hit:
                continue

            entry = float(group["entry"])
            if step == 0:
                new_sl = round(entry + self.breakeven_offset, 2) if side == "BUY" else round(entry - self.breakeven_offset, 2)
                reason = f"TP1 hit ({target_tp}) -> Break-Even"
                group["be_done"] = True
            else:
                new_sl = round(float(tps[step - 1]), 2)
                reason = f"TP{step + 1} hit ({target_tp}) -> SL to TP{step}"

            group["ladder_step"] = step + 1
            runner_pid = int(group["runner_pid"])
            self._amend_position_sl(runner_pid, new_sl, reason)
            amended.append((runner_pid, new_sl))
        return amended

    def _on_message(self, client: Any, message: Any) -> None:
        payload_type = getattr(message, "payloadType", None)
        if OAMsg and payload_type == OAMsg.ProtoOASpotEvent().payloadType:
            ev = Protobuf.extract(message)
            sid = int(getattr(ev, "symbolId", 0) or 0)
            # Spot bid/ask arrive scaled by 10**5 in Spotware Open API
            raw_bid = getattr(ev, "bid", None)
            raw_ask = getattr(ev, "ask", None)
            price = None
            if raw_bid is not None and raw_bid > 0:
                price = float(raw_bid) / 100000.0
            elif raw_ask is not None and raw_ask > 0:
                price = float(raw_ask) / 100000.0
            if sid and price is not None:
                self._latest_prices[sid] = price
                threading.Thread(target=self.on_spot_price, args=(sid, price), daemon=True).start()
            return

        if OAMsg and payload_type == OAMsg.ProtoOAExecutionEvent().payloadType:
            ev = Protobuf.extract(message)
            pos = getattr(ev, "position", None)
            order = getattr(ev, "order", None)
            exec_type = getattr(ev, "executionType", None)
            pid = getattr(pos, "positionId", None)
            oid_ev = getattr(order, "orderId", None)
            logger.info("[cTrader] ExecutionEvent type=%s pos=%s order=%s", exec_type, pid, oid_ev)
            if oid_ev and exec_type in (3, 4, 5):  # FILLED, CANCELLED, EXPIRED
                self._pending_limits.pop(int(oid_ev), None)

            deal = getattr(ev, "deal", None)
            close_detail = getattr(deal, "closePositionDetail", None) if deal is not None else None
            if close_detail is not None:
                money_digits = getattr(close_detail, "moneyDigits", 2) or 2
                gross = float(getattr(close_detail, "grossProfit", 0)) / (10 ** money_digits)
                self.record_closed_pnl(gross)
                if pid and self.auto_breakeven and gross > 0:
                    group = self._position_groups.get(int(pid))
                    if group and group.get("pids") and int(pid) == group["pids"][0] and not group.get("be_done"):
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
        # Try common prefix/suffix match (e.g. XAUUSD.pro)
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

    def _handle_open(self, rec: dict[str, Any], source: str, sym: SymbolInfo) -> dict[str, Any]:
        ok_daily, daily_err = self._check_daily_loss_limit()
        if not ok_daily:
            logger.warning("[cTrader] %s", daily_err)
            return {"ok": False, "error": daily_err}

        side = str(rec.get("side", "BUY")).upper()
        order_type_str = str(rec.get("order_type", "MARKET")).upper()
        entry = rec.get("entry")
        entry_ref = rec.get("entry_ref")
        sl = rec.get("sl")
        tps_csv = str(rec.get("tps_csv") or "")
        tps = [float(x) for x in tps_csv.split(",") if x.strip()] if tps_csv else []
        if self.max_tps > 0:
            tps = tps[: self.max_tps]

        ref_price = entry if entry is not None else entry_ref
        ok_levels, level_err = validate_signal_levels(
            side, ref_price, sl, tps, max_sl_distance=self.max_sl_distance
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
                    entry if entry is not None else entry_ref,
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

        if self.dry_run:
            logger.info(
                "[cTrader DRY-RUN] OPEN %s %s %s lots=%s plan=%s entry=%s sl=%s tps=%s",
                sym.name, side, order_type_str, lots, tp_plan, entry, sl, tps,
            )
            return {
                "ok": True,
                "dry_run": True,
                "lots": float(lots),
                "entry": ref_price,
                "sl": sl,
                "tps": tps,
                "volumes": tp_volumes,
                "plan": tp_plan,
            }

        self.ensure_valid_token()

        trade_side = OAModel.BUY if side == "BUY" else OAModel.SELL
        live_price = self._latest_prices.get(sym.symbol_id)
        if "LIMIT" in order_type_str and entry is not None and live_price is not None:
            if side == "BUY" and live_price <= float(entry):
                logger.info("[cTrader] Live price %.2f <= BUY LIMIT %.2f -> executing MARKET", live_price, float(entry))
                order_type_str = "MARKET"
            elif side == "SELL" and live_price >= float(entry):
                logger.info("[cTrader] Live price %.2f >= SELL LIMIT %.2f -> executing MARKET", live_price, float(entry))
                order_type_str = "MARKET"

        if "LIMIT" in order_type_str:
            oa_order_type = OAModel.LIMIT
        elif "STOP" in order_type_str:
            oa_order_type = OAModel.STOP
        else:
            oa_order_type = OAModel.MARKET

        placed_ids: list[int] = []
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
            if sl is not None:
                req.stopLoss = float(sl)
            if self.trailing_sl:
                req.trailingStopLoss = True
            if tp_price is not None:
                req.takeProfit = float(tp_price)
            req.comment = f"FSC:{rec.get('id', '')}"

            res = self._send_on_reactor(req)
            pos = getattr(res, "position", None)
            order = getattr(res, "order", None)
            if pos and getattr(pos, "positionId", None):
                pid = int(pos.positionId)
                self._tracked_positions.setdefault((source, sym.name), []).append(pid)
                placed_ids.append(pid)
            elif order and getattr(order, "orderId", None):
                oid = int(order.orderId)
                self._tracked_orders.setdefault((source, sym.name), []).append(oid)
                placed_ids.append(oid)
                if (
                    oa_order_type == OAModel.LIMIT
                    and rec.get("entry_low") is not None
                    and rec.get("entry_high") is not None
                ):
                    self._pending_limits[oid] = {
                        "symbol_id": sym.symbol_id,
                        "symbol_name": sym.name,
                        "side": side,
                        "entry_low": float(rec["entry_low"]),
                        "entry_high": float(rec["entry_high"]),
                        "sl": float(sl) if sl is not None else None,
                        "tps": list(tps),
                        "tp_price": float(tp_price) if tp_price is not None else None,
                        "volume": int(vol),
                        "source": source,
                        "id": str(rec.get("id", "")),
                    }
                    self._subscribe_spots(sym.symbol_id)

        if len(placed_ids) > 1 and ref_price is not None:
            group = {
                "symbol_id": sym.symbol_id,
                "pids": list(placed_ids),
                "runner_pid": placed_ids[-1],
                "side": side,
                "entry": float(ref_price),
                "tps": list(tps),
                "ladder_step": 0,
                "be_done": False,
            }
            for pid in placed_ids:
                self._position_groups[pid] = group
            self._subscribe_spots(sym.symbol_id)

        logger.info("[cTrader] Placed %d order(s) for %s %s (lots=%s): ids=%s", len(tp_volumes), sym.name, side, lots, placed_ids)
        return {
            "ok": True,
            "ids": placed_ids,
            "order_type": order_type_str,
            "lots": float(lots),
            "entry": ref_price,
            "sl": sl,
            "tps": tps,
            "plan": tp_plan,
        }

    def _handle_breakeven(self, source: str, sym: SymbolInfo) -> dict[str, Any]:
        pos_ids = self._tracked_positions.get((source, sym.name), [])
        moved: list[int] = []
        for pid in pos_ids:
            group = self._position_groups.get(pid)
            if group and not group.get("be_done"):
                self._move_group_to_breakeven(group)
                moved.extend(group.get("pids", [])[1:])
        return {"ok": True, "moved_positions": moved}

    def _handle_close(self, source: str, sym: SymbolInfo) -> dict[str, Any]:
        pos_ids = self._tracked_positions.pop((source, sym.name), [])
        order_ids = self._tracked_orders.pop((source, sym.name), [])

        if self.dry_run:
            logger.info("[cTrader DRY-RUN] CLOSE %s pos=%s orders=%s", sym.name, pos_ids, order_ids)
            return {"ok": True, "dry_run": True}

        for pid in pos_ids:
            req = OAMsg.ProtoOAClosePositionReq()
            req.ctidTraderAccountId = self.account_id
            req.positionId = pid
            req.volume = sym.max_volume  # cTrader closes up to full position volume
            self._send_on_reactor(req)

        for oid in order_ids:
            req = OAMsg.ProtoOACancelOrderReq()
            req.ctidTraderAccountId = self.account_id
            req.orderId = oid
            self._send_on_reactor(req)

        return {"ok": True, "closed_positions": pos_ids, "cancelled_orders": order_ids}

    def _handle_modify(self, rec: dict[str, Any], source: str, sym: SymbolInfo) -> dict[str, Any]:
        pos_ids = self._tracked_positions.get((source, sym.name), [])
        new_sl = rec.get("new_sl")
        new_tps_csv = str(rec.get("new_tps_csv") or "")
        new_tps = [float(x) for x in new_tps_csv.split(",") if x.strip()] if new_tps_csv else []

        if self.dry_run:
            logger.info("[cTrader DRY-RUN] MODIFY %s pos=%s sl=%s tps=%s", sym.name, pos_ids, new_sl, new_tps)
            return {"ok": True, "dry_run": True}

        for idx, pid in enumerate(pos_ids):
            req = OAMsg.ProtoOAAmendPositionSLTPReq()
            req.ctidTraderAccountId = self.account_id
            req.positionId = pid
            if new_sl is not None:
                req.stopLoss = float(new_sl)
            if idx < len(new_tps):
                req.takeProfit = float(new_tps[idx])
            self._send_on_reactor(req)

        return {"ok": True, "modified_positions": pos_ids}

    def _handle_modify_tp(self, rec: dict[str, Any], source: str, sym: SymbolInfo) -> dict[str, Any]:
        pos_ids = self._tracked_positions.get((source, sym.name), [])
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
        self._send_on_reactor(req)
        return {"ok": True, "position_id": pid, "take_profit": float(tp_to)}

    def get_weekly_summary(self, days: int = 7) -> dict[str, Any]:
        """Fetch closed deals and open positions from cTrader for the past `days` days."""
        now_ms = int(time.time() * 1000)
        from_ms = now_ms - (days * 86400 * 1000)

        deal_req = OAMsg.ProtoOADealListReq()
        deal_req.ctidTraderAccountId = self.account_id
        deal_req.fromTimestamp = from_ms
        deal_req.toTimestamp = now_ms
        deal_req.maxRows = 500
        deal_res = self._send_on_reactor(deal_req)

        closed_trades: list[dict[str, Any]] = []
        wins = 0
        losses = 0
        total_pnl = 0.0
        for d in getattr(deal_res, "deal", []) or []:
            cd = getattr(d, "closePositionDetail", None)
            if cd is None:
                continue
            money_digits = getattr(cd, "moneyDigits", 2) or 2
            scale = 10 ** money_digits
            gross = float(getattr(cd, "grossProfit", 0)) / scale
            swap = float(getattr(cd, "swap", 0)) / scale
            comm = float(getattr(cd, "commission", 0)) / scale
            net = round(gross + swap + comm, 2)
            total_pnl += net
            if net >= 0:
                wins += 1
            else:
                losses += 1
            sid = int(getattr(d, "symbolId", 0) or 0)
            sym_info = self._symbols_by_id.get(sid)
            closed_trades.append(
                {
                    "symbol": sym_info.name if sym_info else str(sid),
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
            "trades": closed_trades,
        }
