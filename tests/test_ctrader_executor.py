import asyncio
from types import SimpleNamespace
# pyrefly: ignore[missing-import]
import pytest

from ctrader_executor import (
    CTraderExecutor,
    SymbolInfo,
    calculate_risk_lots,
    lots_to_ctrader_volume,
    plan_tp_orders,
    split_volume_for_tps,
    validate_signal_levels,
)


def make_eurusd() -> SymbolInfo:
    return SymbolInfo(
        symbol_id=1,
        name="EURUSD",
        digits=5,
        pip_position=4,
        lot_size=10_000_000,   # 100,000 units * 100
        min_volume=100_000,    # 0.01 lot
        max_volume=1_000_000_000,
        step_volume=100_000,   # 0.01 lot step
    )


def make_xauusd() -> SymbolInfo:
    return SymbolInfo(
        symbol_id=41,
        name="XAUUSD",
        digits=2,
        pip_position=1,
        lot_size=10_000,       # 100 oz * 100
        min_volume=100,        # 0.01 lot
        max_volume=1_000_000,
        step_volume=100,       # 0.01 lot step
    )


def test_lots_to_ctrader_volume_clamping_and_snapping():
    eur = make_eurusd()
    assert lots_to_ctrader_volume(0.01, eur.lot_size, eur.min_volume, eur.max_volume, eur.step_volume) == 100_000
    assert lots_to_ctrader_volume(0.15, eur.lot_size, eur.min_volume, eur.max_volume, eur.step_volume) == 1_500_000
    assert lots_to_ctrader_volume(0.001, eur.lot_size, eur.min_volume, eur.max_volume, eur.step_volume) == 100_000
    assert lots_to_ctrader_volume(0.0, eur.lot_size, eur.min_volume, eur.max_volume, eur.step_volume) == 100_000


def test_split_volume_for_tps():
    assert split_volume_for_tps(300_000, 3, 100_000, 100_000) == [100_000, 100_000, 100_000]
    assert split_volume_for_tps(100_000, 3, 100_000, 100_000) == [100_000]
    assert split_volume_for_tps(400_000, 3, 100_000, 100_000) == [200_000, 100_000, 100_000]


def test_calculate_risk_lots():
    xau = make_xauusd()
    # Balance $1000, 1% risk = $10; entry=2000, sl=1995 (dist=5, 100 oz/lot => $500/lot => 0.02 lots)
    lots = calculate_risk_lots(1000.0, 1.0, 2000.0, 1995.0, xau, fallback_lots=0.01)
    assert lots == 0.02
    # Missing SL falls back safely
    assert calculate_risk_lots(1000.0, 1.0, 2000.0, None, xau, fallback_lots=0.05) == 0.05


def test_resolve_symbol_and_dry_run_execution(tmp_path):
    ex = CTraderExecutor(
        client_id="cid",
        client_secret="csec",
        access_token="tok",
        account_id=12345,
        dry_run=True,
        symbol_map={"GOLD": "XAUUSD"},
        token_file=tmp_path / "tokens.json",
    )
    xau = make_xauusd()
    ex._symbols_by_name = {"XAUUSD": xau, "EURUSD.PRO": make_eurusd()}
    ex._symbols_by_id = {41: xau, 1: ex._symbols_by_name["EURUSD.PRO"]}
    ex._balance = 1000.0

    assert ex.resolve_symbol("GOLD") == xau
    assert ex.resolve_symbol("EURUSD") == ex._symbols_by_name["EURUSD.PRO"]
    assert ex.resolve_symbol("UNKNOWN") is None

    res = asyncio.run(
        ex.execute_signal(
            {
                "action": "OPEN",
                "id": "1",
                "source": "VIP",
                "symbol": "GOLD",
                "side": "BUY",
                "order_type": "MARKET",
                "entry": None,
                "entry_ref": 2000.0,
                "sl": 1995.0,
                "tps_csv": "2005,2010",
                "risk_percent": 1.0,
                "lots": None,
            }
        )
    )
    assert res["ok"] is True
    assert res["dry_run"] is True
    # use_risk_sizing=False by default -> obeys default_lots (0.01 = 100) even when risk_percent=1.0
    assert res["lots"] == 0.01
    assert res["volumes"] == [100]


def test_mocked_reactor_open_modify_close(tmp_path):
    ex = CTraderExecutor(
        client_id="cid",
        client_secret="csec",
        access_token="tok",
        account_id=12345,
        dry_run=False,
        use_risk_sizing=True,
        token_file=tmp_path / "tokens.json",
    )
    xau = make_xauusd()
    ex._symbols_by_name = {"XAUUSD": xau}
    ex._symbols_by_id = {41: xau}
    ex._balance = 1000.0

    sent_requests = []
    next_pid = 900

    def fake_send(req, timeout=10.0):
        nonlocal next_pid
        sent_requests.append(type(req).__name__)
        if type(req).__name__ == "ProtoOANewOrderReq":
            next_pid += 1
            return SimpleNamespace(position=SimpleNamespace(positionId=next_pid), order=None)
        return SimpleNamespace()

    ex._send_on_reactor = fake_send

    open_res = asyncio.run(
        ex.execute_signal(
            {
                "action": "OPEN",
                "id": "10",
                "source": "ChanA",
                "symbol": "XAUUSD",
                "side": "BUY",
                "order_type": "MARKET",
                "entry": None,
                "entry_ref": 2000.0,
                "sl": 1995.0,
                "tps_csv": "2005,2010",
                "risk_percent": 1.0,
                "lots": None,
            }
        )
    )
    assert open_res["ok"] is True
    assert open_res["ids"] == [901, 902]

    mod_res = asyncio.run(
        ex.execute_signal(
            {
                "action": "MODIFY",
                "source": "ChanA",
                "symbol": "XAUUSD",
                "new_sl": 2000.0,
                "new_tps_csv": "",
            }
        )
    )
    assert mod_res == {"ok": True, "modified_positions": [901, 902]}

    tp_res = asyncio.run(
        ex.execute_signal(
            {
                "action": "MODIFY_TP",
                "source": "ChanA",
                "symbol": "XAUUSD",
                "tp_slot": 2,
                "tp_to": 2015.0,
            }
        )
    )
    assert tp_res == {"ok": True, "position_id": 902, "take_profit": 2015.0}

    close_res = asyncio.run(
        ex.execute_signal({"action": "CLOSE", "source": "ChanA", "symbol": "XAUUSD"})
    )
    assert close_res == {"ok": True, "closed_positions": [901, 902], "cancelled_orders": []}
    assert sent_requests == [
        "ProtoOANewOrderReq",
        "ProtoOANewOrderReq",
        "ProtoOAAmendPositionSLTPReq",
        "ProtoOAAmendPositionSLTPReq",
        "ProtoOAAmendPositionSLTPReq",
        "ProtoOAClosePositionReq",
        "ProtoOAClosePositionReq",
    ]


def test_sanity_checks_tp_cap_daily_loss_and_breakeven(tmp_path):
    # 1. Direction sanity check catches ALL STAR typo (BUY @3672 with SL 3761)
    ok, err = validate_signal_levels("BUY", 3672.0, 3761.0, [3680.0], max_sl_distance=25.0)
    assert not ok
    assert "Invalid BUY SL" in err

    # 2. Max SL distance guard
    ok2, err2 = validate_signal_levels("BUY", 3672.0, 3630.0, [3680.0], max_sl_distance=25.0)
    assert not ok2
    assert "exceeds max" in err2

    # 3. TP cap + BREAKEVEN + Daily loss guard
    ex = CTraderExecutor(
        client_id="cid",
        client_secret="csec",
        access_token="tok",
        account_id=12345,
        dry_run=False,
        max_tps=3,
        max_sl_distance=25.0,
        breakeven_offset=0.5,
        max_daily_loss_pct=3.0,
        token_file=tmp_path / "tokens.json",
    )
    xau = make_xauusd()
    ex._symbols_by_name = {"XAUUSD": xau}
    ex._symbols_by_id = {41: xau}
    ex._balance = 1000.0

    amended_sls = []
    next_pid = 100

    def fake_send(req, timeout=10.0):
        nonlocal next_pid
        if type(req).__name__ == "ProtoOANewOrderReq":
            next_pid += 1
            return SimpleNamespace(position=SimpleNamespace(positionId=next_pid), order=None)
        if type(req).__name__ == "ProtoOAAmendPositionSLTPReq":
            amended_sls.append((req.positionId, req.stopLoss))
        return SimpleNamespace()

    ex._send_on_reactor = fake_send

    # 5 TPs should be capped to 3 TPs, split into 2 legs:
    # 0.03 lots (300) -> 1/4 leg (100) @ TP1 (3658), 3/4 runner leg (200) @ TP3 (3665)
    res = asyncio.run(
        ex.execute_signal(
            {
                "action": "OPEN",
                "id": "20",
                "source": "ChanA",
                "symbol": "XAUUSD",
                "side": "BUY",
                "order_type": "MARKET",
                "entry": None,
                "entry_ref": 3652.0,
                "sl": 3643.0,
                "tps_csv": "3658,3661,3665,3669,3673",
                "lots": 0.03,
            }
        )
    )
    assert res["ok"] is True
    assert res["ids"] == [101, 102]

    # BREAKEVEN moves remaining runner position (102) to entry + 0.5 = 3652.5
    be_res = asyncio.run(
        ex.execute_signal({"action": "BREAKEVEN", "source": "ChanA", "symbol": "XAUUSD"})
    )
    assert be_res == {"ok": True, "moved_positions": [102]}
    assert amended_sls == [(102, 3652.5)]

    # Daily loss guard blocks new trades once realized PnL <= -$30 (3% of $1000)
    ex.record_closed_pnl(-35.0)
    blocked = asyncio.run(
        ex.execute_signal(
            {
                "action": "OPEN",
                "id": "21",
                "source": "ChanA",
                "symbol": "XAUUSD",
                "side": "BUY",
                "order_type": "MARKET",
                "entry": None,
                "entry_ref": 3652.0,
                "sl": 3643.0,
                "tps_csv": "3658",
                "lots": 0.01,
            }
        )
    )
    assert blocked["ok"] is False
    assert "Daily loss limit reached" in blocked["error"]


def test_plan_tp_orders_and_sl_ladder(tmp_path):
    # 0.01 lot (100) with multiple TPs -> single order targeting TP2
    assert plan_tp_orders(100, [3658.0, 3661.0, 3665.0], 100, 100) == [(100, 3661.0)]
    # 0.04 lot (400) with 3 TPs (>2 TPs) -> 3/4 (300) @ TP2, 1/4 runner (100) @ TP3
    assert plan_tp_orders(400, [3658.0, 3661.0, 3665.0], 100, 100) == [
        (300, 3661.0),
        (100, 3665.0),
    ]
    # 0.04 lot (400) with 2 TPs -> 1/4 (100) @ TP1, 3/4 (300) @ TP2
    assert plan_tp_orders(400, [3658.0, 3661.0], 100, 100) == [
        (100, 3658.0),
        (300, 3661.0),
    ]

    # Spot price ladder steps SL: TP1 -> BE, TP2 -> TP1, TP3 -> TP2
    ex = CTraderExecutor(
        client_id="cid",
        client_secret="csec",
        access_token="tok",
        account_id=12345,
        dry_run=False,
        breakeven_offset=0.5,
        token_file=tmp_path / "tokens.json",
    )
    amended = []
    ex._send_on_reactor = lambda req, timeout=10.0: amended.append((req.positionId, req.stopLoss))

    group = {
        "symbol_id": 41,
        "pids": [201, 202],
        "runner_pid": 202,
        "side": "BUY",
        "entry": 3652.0,
        "tps": [3658.0, 3661.0, 3665.0],
        "ladder_step": 0,
        "be_done": False,
    }
    ex._position_groups = {201: group, 202: group}

    assert ex.on_spot_price(41, 3655.0) == []                  # below TP1
    assert ex.on_spot_price(41, 3658.2) == [(202, 3652.5)]     # TP1 hit -> BE
    assert ex.on_spot_price(41, 3661.5) == [(202, 3658.0)]     # TP2 hit -> SL to TP1
    assert ex.on_spot_price(41, 3665.1) == [(202, 3661.0)]     # TP3 hit -> SL to TP2
    assert amended == [(202, 3652.5), (202, 3658.0), (202, 3661.0)]


def test_default_lots_obeyed_and_email_formatting(tmp_path):
    from datetime import datetime
    from email_notifier import build_order_email, build_weekly_report_email
    from telegram_bridge import IST_TZ, next_friday_9pm_ist

    ex = CTraderExecutor(
        client_id="cid",
        client_secret="csec",
        access_token="tok",
        account_id=12345,
        default_lots=0.04,
        dry_run=True,
        token_file=tmp_path / "tokens.json",
    )
    xau = make_xauusd()
    ex._symbols_by_name = {"XAUUSD": xau}
    ex._symbols_by_id = {41: xau}
    ex._balance = 10000.0

    rec = {
        "action": "OPEN",
        "id": "55",
        "source": "ALL STAR FOREX",
        "symbol": "XAUUSD",
        "side": "BUY",
        "order_type": "LIMIT",
        "entry": 3614.0,
        "entry_ref": 3614.0,
        "sl": 3603.0,
        "tps_csv": "3622,3630,3650",
        "risk_percent": 1.0,
        "lots": None,
        "raw": "GOLD Buy Limit 3616-3612",
    }
    res = asyncio.run(ex.execute_signal(rec))
    assert res["ok"] is True
    assert res["lots"] == 0.04
    assert res["volumes"] == [300, 100]  # 3/4 @ TP2, 1/4 @ TP3

    subj, body = build_order_email(rec, res)
    assert "Pending Limit Placed" in subj
    assert "XAUUSD BUY (0.04 lots)" in subj
    assert "3614.0" in body
    assert "3603.0" in body
    assert "[3622.0, 3630.0, 3650.0]" in body

    w_subj, w_body = build_weekly_report_email(
        {
            "balance": 10050.0,
            "total_closed": 3,
            "wins": 2,
            "losses": 1,
            "win_rate": 66.7,
            "net_pnl": 50.0,
            "open_positions": 1,
            "pending_orders": 0,
            "trades": [{"symbol": "XAUUSD", "close_price": 3653.0, "net_pnl": 50.0}],
        }
    )
    assert "Weekly Trade Report: +$50.00 (3 closed, 66.7% WR)" in w_subj
    assert "Account Balance:  $10050.00" in w_body
    assert "XAUUSD @ 3653.0 -> +$50.00" in w_body

    # Thursday 12:00 IST -> Friday 21:00 IST next day
    thu = datetime(2026, 12, 24, 12, 0, tzinfo=IST_TZ)
    nxt = next_friday_9pm_ist(thu)
    assert (nxt.year, nxt.month, nxt.day, nxt.hour, nxt.minute) == (2026, 12, 25, 21, 0)
    # Friday 21:05 IST -> next week's Friday 21:00 IST
    fri_late = datetime(2026, 12, 25, 21, 5, tzinfo=IST_TZ)
    nxt2 = next_friday_9pm_ist(fri_late)
    assert (nxt2.year, nxt2.month, nxt2.day, nxt2.hour, nxt2.minute) == (2027, 1, 1, 21, 0)


def test_smart_limit_vs_market_by_live_spot_price(tmp_path):
    # pyrefly: ignore[missing-import]
    from ctrader_open_api.messages import OpenApiModelMessages_pb2 as OAModel

    ex = CTraderExecutor(
        client_id="cid",
        client_secret="csec",
        access_token="tok",
        account_id=12345,
        dry_run=False,
        token_file=tmp_path / "tokens.json",
    )
    xau = make_xauusd()
    ex._symbols_by_name = {"XAUUSD": xau}
    ex._symbols_by_id = {41: xau}
    ex._balance = 10000.0

    sent_types = []

    def fake_send(req, timeout=10.0):
        sent_types.append(req.orderType)
        return SimpleNamespace(position=None, order=SimpleNamespace(orderId=501))

    ex._send_on_reactor = fake_send

    sell_limit_rec = {
        "action": "OPEN",
        "id": "60",
        "source": "GS98",
        "symbol": "XAUUSD",
        "side": "SELL",
        "order_type": "LIMIT",
        "entry": 3662.0,
        "entry_ref": 3662.0,
        "sl": 3670.0,
        "tps_csv": "3655,3653",
        "lots": 0.01,
    }

    # Market is 3656.0 (below 3662.0) -> keep SELL LIMIT @ 3662.0
    ex._latest_prices[41] = 3656.0
    asyncio.run(ex.execute_signal(sell_limit_rec))
    assert sent_types[-1] == OAModel.LIMIT

    # Market is 3663.5 (above 3662.0) -> switch to MARKET immediately
    ex._latest_prices[41] = 3663.5
    asyncio.run(ex.execute_signal(sell_limit_rec))
    assert sent_types[-1] == OAModel.MARKET


def test_pending_limit_15pip_chase_and_stale_tp1_cancel(tmp_path):
    from ctrader_open_api.messages import OpenApiModelMessages_pb2 as OAModel
    from preview_signals import interpret_message

    msg = "XAUUSD BUY 3610/3607\nTP1. 3614\nTP2. 3617\nTP3. 3621\nTP4. 3637\nSL. 3597"
    parsed = interpret_message(msg, "Gold98", {})
    assert parsed is not None
    assert parsed["entry"] == 3608.5
    assert parsed["entry_low"] == 3607.0
    assert parsed["entry_high"] == 3610.0

    ex = CTraderExecutor(
        client_id="cid",
        client_secret="csec",
        access_token="tok",
        account_id=12345,
        dry_run=False,
        chase_pips=15.0,
        token_file=tmp_path / "tokens.json",
    )
    xau = make_xauusd()  # pip_position=1 -> 15 pips = 1.50
    ex._symbols_by_name = {"XAUUSD": xau}
    ex._symbols_by_id = {41: xau}
    ex._balance = 10000.0
    ex._latest_prices[41] = 3609.5  # above 3608.5 -> pending BUY LIMIT

    sent_reqs = []

    def fake_send(req, timeout=10.0):
        sent_reqs.append(req)
        if type(req).__name__ == "ProtoOANewOrderReq" and req.orderType == OAModel.LIMIT:
            return SimpleNamespace(position=None, order=SimpleNamespace(orderId=701))
        return SimpleNamespace(position=SimpleNamespace(positionId=702), order=None)

    ex._send_on_reactor = fake_send

    rec = {
        "action": "OPEN",
        "id": "99",
        "source": "Gold98",
        "symbol": "XAUUSD",
        "side": "BUY",
        "order_type": "LIMIT",
        "entry": 3608.5,
        "entry_ref": 3608.5,
        "entry_low": 3607.0,
        "entry_high": 3610.0,
        "sl": 3597.0,
        "tps_csv": "3614,3617,3621,3637",
        "lots": 0.01,
    }
    asyncio.run(ex.execute_signal(rec))
    assert 701 in ex._pending_limits

    # At 3610.5 (only 5 pips above 3610.0) -> still pending
    assert ex._check_pending_limit_chase(41, 3610.5) == []
    assert 701 in ex._pending_limits

    # At 3611.5 (15 pips above 3610.0) -> cancel limit 701, MARKET BUY with SL=3607.0, TP=3617.0
    acts = ex._check_pending_limit_chase(41, 3611.5)
    assert len(acts) == 1
    assert acts[0]["action"] == "CHASE_MARKET"
    assert acts[0]["cancelled_order_id"] == 701
    assert acts[0]["new_sl"] == 3607.0
    assert acts[0]["tp"] == 3617.0
    assert 701 not in ex._pending_limits
    assert type(sent_reqs[-2]).__name__ == "ProtoOACancelOrderReq"
    assert sent_reqs[-2].orderId == 701
    assert type(sent_reqs[-1]).__name__ == "ProtoOANewOrderReq"
    assert sent_reqs[-1].orderType == OAModel.MARKET
    assert sent_reqs[-1].stopLoss == 3607.0
    assert sent_reqs[-1].takeProfit == 3617.0

    # Stale TP1 hit cancels pending limit without chasing
    ex._pending_limits[801] = {
        "symbol_id": 41,
        "symbol_name": "XAUUSD",
        "side": "BUY",
        "entry_low": 3607.0,
        "entry_high": 3610.0,
        "sl": 3597.0,
        "tps": [3614.0, 3617.0],
        "tp_price": 3617.0,
        "volume": 100,
        "source": "Gold98",
        "id": "100",
    }
    stale = ex._check_pending_limit_chase(41, 3614.1)
    assert stale == [{"action": "CANCEL_STALE", "order_id": 801, "price": 3614.1}]
    assert 801 not in ex._pending_limits
