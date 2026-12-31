from preview_signals import format_order_preview, interpret_message


def test_interpret_open_modify_and_close_sequence():
    recent: dict[str, str] = {}

    open_msg = "XAUUSD BUY Limit\nEntry: 2650.50\nSL: 2640\nTP: 2660\nTP: 2670"
    order1 = interpret_message(open_msg, "VIP Gold", recent)
    assert order1 is not None
    assert order1["action"] == "OPEN"
    assert order1["symbol"] == "XAUUSD"
    assert order1["side"] == "BUY"
    assert order1["order_type"] == "LIMIT"
    assert order1["entry"] == 2650.50
    assert order1["sl"] == 2640.0
    assert order1["tps"] == [2660.0, 2670.0]
    assert "split across 2 TP orders" not in format_order_preview(order1)

    mod_msg = "Updated: SL to 2651"
    order2 = interpret_message(mod_msg, "VIP Gold", recent)
    assert order2 is not None
    assert order2["action"] == "MODIFY"
    assert order2["symbol"] == "XAUUSD"
    assert order2["new_sl"] == 2651.0

    close_msg = "Close XAUUSD now"
    order3 = interpret_message(close_msg, "VIP Gold", recent)
    assert order3 is not None
    assert order3["action"] == "CLOSE"
    assert order3["symbol"] == "XAUUSD"


def test_interpret_non_signal_and_recap_messages():
    recent: dict[str, str] = {}
    res = interpret_message("Good morning traders, market opens soon!", "VIP Gold", recent)
    assert res is None
    assert format_order_preview(res) == "-> [IGNORED] Not a trading signal"

    # Recap / missing SL or TP must be ignored
    assert interpret_message("XAUUSD Sell | RUNNING PROFIT 130+ PIPS", "VIP Gold", recent) is None
    assert interpret_message("XAUUSD BUY\nTP2 HIT 80+ PIPS PROFIT DONE", "VIP Gold", recent) is None
    assert interpret_message("EURUSD BUY\nSL 1.0800\nTP 1.0900", "VIP Gold", recent) is None
    assert interpret_message("XAUUSD BUY\nSL 2640", "VIP Gold", recent) is None

    # CLOSE with non-symbol word should not return "SOME"
    close_res = interpret_message("CLOSE XAUUSD", "VIP Gold", recent)
    assert close_res == {"action": "CLOSE", "symbol": "XAUUSD", "source": "VIP Gold"}
    # Normal chat mentioning "close" must NOT trigger CLOSE
    assert interpret_message("Wait for candle close before entering", "VIP Gold", recent) is None
    assert interpret_message("Do not close your trade yet", "VIP Gold", recent) is None
    # Bare TP2 / Hold for TP3 must NOT parse 2.0 / 3.0 as take-profit price
    assert interpret_message("XAUUSD SELL 3610\nSL 3620\nTP 3600\nHold for TP2!", "VIP Gold", recent)["tps"] == [3600.0]
    # Complete OPEN signal containing "Updated" must NOT be hijacked as MODIFY
    upd_open = interpret_message("Updated: XAUUSD BUY 3610/3607\nTP 3614\nSL 3597", "VIP Gold", recent)
    assert upd_open is not None and upd_open["action"] == "OPEN"
    # Body text mentioning "sell stop" must NOT override header LIMIT
    body_stop = interpret_message("XAUUSD BUY 3610/3607\nTP 3614\nSL 3597\nDo not place sell stop", "VIP Gold", recent)
    assert body_stop is not None and body_stop["order_type"] == "LIMIT"


def test_three_channel_formats_with_range_averaging():
    recent: dict[str, str] = {}

    # 1. ALL STAR FOREX (Limit with hyphen range)
    allstar = "GOLD Buy Limit 3674-3670\n\nTP 3680\nTP 3687\nTP 3700\n\nSL 3761"
    o1 = interpret_message(allstar, "ALL STAR", recent)
    assert o1 is not None
    assert o1["symbol"] == "XAUUSD"
    assert o1["side"] == "BUY"
    assert o1["order_type"] == "LIMIT"
    assert o1["entry"] == 3672.0
    assert o1["sl"] == 3761.0
    assert o1["tps"] == [3680.0, 3687.0, 3700.0]

    # 2. Vincent Gold (underscore range + 7 TPs -> LIMIT at avg 3652.0)
    vincent = (
        "XAUUSD BUY 3655_3649\n\n"
        "TP 3658\nTP 3661\nTP 3665\nTP 3669\nTP 3673\nTP 3679\nTP 3685\n\nSL 3643"
    )
    o2 = interpret_message(vincent, "Vincent", recent)
    assert o2 is not None
    assert o2["symbol"] == "XAUUSD"
    assert o2["side"] == "BUY"
    assert o2["order_type"] == "LIMIT"
    assert o2["entry"] == 3652.0
    assert o2["sl"] == 3643.0
    assert o2["tps"] == [3658.0, 3661.0, 3665.0, 3669.0, 3673.0, 3679.0, 3685.0]

    # 3. Gold Signals 98% (slash range + Arabic + TP1./SL. -> LIMIT at avg 3695.5)
    gs98 = (
        "XAUUSD Sell 3694/3697\n"
        "بيع الذهب\n"
        "TP1. 3690\nTP2. 3687\nTP3. 3683\nTP4. 3664\n\n"
        "SL. 3707\n"
        "استخدام إدارة الأمو\n\nUse Money Management."
    )
    o3 = interpret_message(gs98, "Gold98", recent)
    assert o3 is not None
    assert o3["symbol"] == "XAUUSD"
    assert o3["side"] == "SELL"
    assert o3["order_type"] == "LIMIT"
    assert o3["entry"] == 3695.5
    assert o3["sl"] == 3707.0
    assert o3["tps"] == [3690.0, 3687.0, 3683.0, 3664.0]

    # 3b. "Buy Now" with range ALSO uses LIMIT at averaged entry (no blind immediate MARKET)
    buy_now = "GOLD Buy Now 3628-3624\nTP 3634\nTP 3641\nSL 3615"
    o3b = interpret_message(buy_now, "ALL STAR", recent)
    assert o3b is not None
    assert o3b["order_type"] == "LIMIT"
    assert o3b["entry"] == 3626.0
    assert o3b["entry_low"] == 3624.0
    assert o3b["entry_high"] == 3628.0

    # 3c. Single price (e.g. FOREX GOLD MARKET) -> LIMIT at exact price with entry_low == entry_high
    fgm = "Gold sell 3608\nTP 3605\nTP 3602\nTP 3599\nSL 3626"
    o3c = interpret_message(fgm, "FOREX GOLD MARKET", recent)
    assert o3c is not None
    assert o3c["order_type"] == "LIMIT"
    assert o3c["entry"] == 3608.0
    assert o3c["entry_low"] == 3608.0
    assert o3c["entry_high"] == 3608.0

    # 4. Break-Even message from ALL STAR FOREX
    be_msg = "#GOLD #Buy HIT #TP 1\n#BOOK 60 #Pips #Profit\n#Move SL to #Break Even"
    be_res = interpret_message(be_msg, "ALL STAR", recent)
    assert be_res == {"action": "BREAKEVEN", "symbol": "XAUUSD", "source": "ALL STAR"}


def test_trading_king_and_gold_expert_formats():
    recent = {}

    # 1. TRADING KING QUOTEX: leading emoji + NOW + single price + superscript TP + emoji SL
    tkq = (
        "💞XAUUSD SELL NOW 3595\n\n"
        "✅TP¹   3591\n✅TP²   3587\n✅TP³   3583\n✅TP⁴   3579\n\n"
        "❣️STOP LOSS🔊3604"
    )
    o1 = interpret_message(tkq, "TRADING KING QUOTEX", recent)
    assert o1 is not None
    assert o1["action"] == "OPEN"
    assert o1["symbol"] == "XAUUSD"
    assert o1["side"] == "SELL"
    assert o1["order_type"] == "LIMIT"
    assert o1["entry"] == 3595.0
    assert o1["entry_low"] == 3595.0
    assert o1["entry_high"] == 3595.0
    assert o1["sl"] == 3604.0
    assert o1["tps"] == [3591.0, 3587.0, 3583.0, 3579.0]

    # 2. GOLD EXPERT TRADING: "#XAUUSD SELL ENTRY 3564 Limit 3568"
    get_sell = (
        "#XAUUSD SELL ENTRY\u00a03564 Limit 3568\n\n"
        "✔️TP     3561\n✔️TP     3558\n✔️TP     3555\n✔️TP     3552\n✔️TP     3549\n\n"
        "🚫Sl.  3580"
    )
    o2 = interpret_message(get_sell, "GOLD EXPERT TRADING", recent)
    assert o2 is not None
    assert o2["action"] == "OPEN"
    assert o2["symbol"] == "XAUUSD"
    assert o2["side"] == "SELL"
    assert o2["order_type"] == "LIMIT"
    assert o2["entry"] == 3566.0
    assert o2["entry_low"] == 3564.0
    assert o2["entry_high"] == 3568.0
    assert o2["sl"] == 3580.0
    assert o2["tps"] == [3561.0, 3558.0, 3555.0, 3552.0, 3549.0]

    # 3. GOLD EXPERT TRADING BUY reversed range
    get_buy = (
        "#XAUUSD BUY ENTRY\u00a03543 Limit 3540\n\n"
        "✔️TP     3546\n✔️TP     3549\n✔️TP     3552\n✔️TP     3555\n✔️TP     3558\n\n"
        "🚫Sl.  3531"
    )
    o3 = interpret_message(get_buy, "GOLD EXPERT TRADING", recent)
    assert o3 is not None
    assert o3["order_type"] == "LIMIT"
    assert o3["entry"] == 3541.5
    assert o3["entry_low"] == 3540.0
    assert o3["entry_high"] == 3543.0
    assert o3["sl"] == 3531.0
    assert o3["tps"] == [3546.0, 3549.0, 3552.0, 3555.0, 3558.0]
