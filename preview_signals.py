# Licensed under the Attribution-NonCommercial-ShareAlike 4.0 International
# See LICENSE.txt for terms. No warranty; use at your own risk.

"""
preview_signals.py — Read previous (and optional live) Telegram messages and
show the exact orders FluentSignalCopier + cTrader would place, without needing
cTrader credentials yet.

Usage:
  python preview_signals.py                # fetch last 20 messages per watched chat
  python preview_signals.py --limit 50     # fetch last 50 messages per watched chat
  python preview_signals.py --list-chats   # list your Telegram channels/groups
  python preview_signals.py --live         # also keep watching new messages in dry-run
"""

from __future__ import annotations

import argparse
import asyncio
import os
from typing import Any

# pyrefly: ignore[missing-import]
from telethon import TelegramClient, events
# pyrefly: ignore[missing-import]
from telethon.sessions import StringSession

import telegram_bridge as tb


def interpret_message(
    raw_text: str,
    chat_title: str,
    recent_symbol_by_chat: dict[str, str],
) -> dict[str, Any] | None:
    """
    Run `telegram_bridge`'s exact parser on a single message and return a
    human-readable order preview dict, or None if not a signal.
    """
    txt = tb.normalize_spaces(raw_text or "")
    if not txt.strip():
        return None

    # 0. BREAKEVEN
    be_sym = tb.parse_breakeven(txt)
    if be_sym is not None:
        sym = be_sym if be_sym else recent_symbol_by_chat.get(chat_title)
        if not sym:
            return {"action": "SKIP", "reason": "BREAKEVEN without symbol context"}
        return {"action": "BREAKEVEN", "symbol": sym, "source": chat_title}

    # 1. CLOSE
    close_sym = tb.parse_close(txt)
    if close_sym is not None:
        sym = close_sym if close_sym else recent_symbol_by_chat.get(chat_title)
        if not sym:
            return {"action": "SKIP", "reason": "CLOSE without symbol context"}
        return {"action": "CLOSE", "symbol": sym, "source": chat_title}

    # 2. MODIFY_TP
    tp_mod = tb.parse_tp_moves(txt)
    if tp_mod:
        sym = tp_mod.get("symbol") or recent_symbol_by_chat.get(chat_title)
        if not sym:
            return {"action": "SKIP", "reason": "MODIFY_TP without symbol context"}
        return {
            "action": "MODIFY_TP",
            "symbol": sym,
            "moves": tp_mod.get("moves") or [],
            "source": chat_title,
        }

    # 3. MODIFY
    corr = tb.parse_correction(txt)
    if corr:
        sym = corr["symbol"] or recent_symbol_by_chat.get(chat_title)
        if not sym:
            return {"action": "SKIP", "reason": "MODIFY without symbol context"}
        return {
            "action": "MODIFY",
            "symbol": sym,
            "new_sl": corr["new_sl"],
            "new_tps": corr["new_tps"] or [],
            "source": chat_title,
        }

    # 4. OPEN
    parsed = tb.parse_block_style(txt)
    if not parsed:
        return None

    sym = parsed["symbol"]
    recent_symbol_by_chat[chat_title] = sym
    risk = 1.0 if parsed["risk_percent"] is None else parsed["risk_percent"]
    return {
        "action": "OPEN",
        "source": chat_title,
        "symbol": sym,
        "side": parsed["side"],
        "order_type": parsed.get("order_type", "MARKET"),
        "entry": parsed["entry"],
        "entry_ref": parsed.get("entry_ref"),
        "entry_low": parsed.get("entry_low"),
        "entry_high": parsed.get("entry_high"),
        "sl": parsed["sl"],
        "tps": parsed.get("tps") or [],
        "risk_percent": risk,
        "lots": parsed["lots"],
        "be_on_tp": int(parsed["be_on_tp"] or 0),
    }


def format_order_preview(order: dict[str, Any] | None) -> str:
    """Format an interpreted signal dict into a clear order summary."""
    if order is None:
        return "-> [IGNORED] Not a trading signal"

    action = order["action"]
    if action == "SKIP":
        return f"-> [SKIPPED] {order['reason']}"
    if action == "BREAKEVEN":
        return f"-> [ORDER: BREAKEVEN] {order['symbol']} (move SL to entry)"
    if action == "CLOSE":
        return f"-> [ORDER: CLOSE] {order['symbol']} (close open positions / cancel pending orders)"
    if action == "MODIFY_TP":
        moves = ", ".join(f"TP{m.get('slot', 1)}->{m.get('to')}" for m in order["moves"])
        return f"-> [ORDER: MODIFY_TP] {order['symbol']} | {moves}"
    if action == "MODIFY":
        return (
            f"-> [ORDER: MODIFY] {order['symbol']} | "
            f"New SL={order['new_sl']} | New TPs={order['new_tps']}"
        )

    tps = order["tps"]
    tp_text = ", ".join(str(x) for x in tps) if tps else "None"
    entry_text = (
        f"@{order['entry']}"
        if order["entry"] is not None
        else f"MARKET (ref={order['entry_ref']})"
    )
    use_risk = os.getenv("CTRADER_USE_RISK_SIZING", "false").strip().lower() in {"1", "true", "yes"}
    default_lots = os.getenv("CTRADER_DEFAULT_LOTS", "0.01").strip() or "0.01"
    size_text = (
        f"{order['lots']} lots"
        if order["lots"] is not None
        else (f"{order['risk_percent']}% risk" if use_risk else f"{default_lots} lots (CTRADER_DEFAULT_LOTS)")
    )
    return (
        f"-> [ORDER: OPEN] {order['symbol']} {order['side']} [{order['order_type']}] "
        f"{entry_text} | SL={order['sl']} | TPs=[{tp_text}] | Size={size_text}"
    )


async def run_preview(limit: int, list_chats: bool, live: bool, trades_only: int = 0) -> None:
    if not tb.TELEGRAM_API_ID or not tb.TELEGRAM_API_HASH:
        raise SystemExit(
            "Missing TELEGRAM_API_ID or TELEGRAM_API_HASH in .env.\n"
            "Get them free from https://my.telegram.org -> API development tools."
        )

    session = StringSession(tb.TELEGRAM_SESSION_STRING) if tb.TELEGRAM_SESSION_STRING else tb.TELEGRAM_SESSION_NAME
    client = TelegramClient(session, tb.TELEGRAM_API_ID, tb.TELEGRAM_API_HASH)
    await client.start(phone=tb.TELEGRAM_PHONE or None)

    dialogs = await client.get_dialogs()
    if list_chats:
        print("\n=== YOUR TELEGRAM CHATS / CHANNELS ===")
        for d in dialogs:
            username = getattr(d.entity, "username", None)
            uname_str = f" (@{username})" if username else ""
            print(f"- {d.name}{uname_str}  [id={d.id}]")
        await client.disconnect()
        return

    watch_items = {str(x).strip().lstrip("@").lower() for x in tb.WATCH_CHATS}
    watch_ids = set()
    for x in tb.WATCH_CHATS:
        try:
            watch_ids.add(int(str(x).strip()))
        except ValueError:
            pass
    want_saved = any(x in ("me", "saved messages", "self") for x in watch_items)
    me = await client.get_me()

    matched_dialogs = []
    for d in dialogs:
        name = (d.name or "").strip()
        username = (getattr(d.entity, "username", None) or "").strip()
        if (
            (d.id == me.id and want_saved)
            or (d.id in watch_ids)
            or (name.lower() in watch_items)
            or (username and username.lower() in watch_items)
        ):
            matched_dialogs.append((name or "Saved Messages", d.entity))

    if not matched_dialogs:
        print(f"No matching chats found for WATCH_CHATS={tb.WATCH_CHATS}.")
        print("Run `python preview_signals.py --list-chats` to see exact chat names.")
        await client.disconnect()
        return

    recent_symbol_by_chat: dict[str, str] = {}
    if trades_only > 0:
        print(f"\n=== LAST {trades_only} TRADE ENTRIES PER WATCHED CHAT ===")
        for title, entity in matched_dialogs:
            print(f"\n--- {title} ---")
            found: list[tuple[str, str, dict[str, Any]]] = []
            async for m in client.iter_messages(entity, limit=max(limit, 300)):
                raw = m.raw_text or ""
                if not raw.strip():
                    continue
                order = interpret_message(raw, title, recent_symbol_by_chat)
                if order and order.get("action") == "OPEN":
                    ts = m.date.strftime("%Y-%m-%d %H:%M") if m.date else ""
                    found.append((ts, raw.replace("\n", " | "), order))
                    if len(found) >= trades_only:
                        break
            if not found:
                print(f"   (No valid XAUUSD SL+TP trade entries found in last {max(limit, 300)} messages)")
            for ts, raw_line, order in reversed(found):
                if len(raw_line) > 140:
                    raw_line = raw_line[:137] + "..."
                print(f"[{ts}] {raw_line}")
                print(f"   {format_order_preview(order)}")
    else:
        print(f"\n=== PREVIEWING LAST {limit} MESSAGES PER WATCHED CHAT ===")
        for title, entity in matched_dialogs:
            print(f"\n--- {title} ---")
            msgs = await client.get_messages(entity, limit=limit)
            # Process oldest -> newest so CLOSE/MODIFY context matches live order
            for m in reversed(msgs):
                raw = m.raw_text or ""
                if not raw.strip():
                    continue
                ts = m.date.strftime("%Y-%m-%d %H:%M") if m.date else ""
                preview = raw.replace("\n", " | ")
                if len(preview) > 140:
                    preview = preview[:137] + "..."
                order = interpret_message(raw, title, recent_symbol_by_chat)
                print(f"[{ts}] {preview}")
                print(f"   {format_order_preview(order)}")

    if live:
        print("\n=== LIVE DRY-RUN LISTENER ACTIVE (Ctrl+C to stop) ===")

        @client.on(events.NewMessage)
        async def on_new(event):
            if event.is_private and event.chat_id == me.id and want_saved:
                title = "Saved Messages"
            else:
                chat = await event.get_chat()
                title = (
                    getattr(chat, "title", None)
                    or getattr(chat, "username", None)
                    or ""
                ).strip()
                if (
                    (event.chat_id not in watch_ids)
                    and (title.lower() not in watch_items)
                    and (getattr(chat, "username", "") or "").strip().lower() not in watch_items
                ):
                    return
            raw = event.raw_text or ""
            order = interpret_message(raw, title, recent_symbol_by_chat)
            print(f"\n[LIVE NEW] {title}: {raw.replace(chr(10), ' | ')}")
            print(f"   {format_order_preview(order)}")

        await client.run_until_disconnected()
    else:
        await client.disconnect()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Preview orders FluentSignalCopier would place from previous Telegram messages."
    )
    parser.add_argument("--limit", type=int, default=20, help="Messages to fetch per chat (default: 20)")
    parser.add_argument("--list-chats", action="store_true", help="List available Telegram chats and exit")
    parser.add_argument("--trades", type=int, default=0, help="Show last N valid OPEN trade entries per chat")
    parser.add_argument("--live", action="store_true", help="Keep listening for new messages in dry-run")
    args = parser.parse_args()
    asyncio.run(run_preview(limit=args.limit, list_chats=args.list_chats, live=args.live, trades_only=args.trades))


if __name__ == "__main__":
    main()
