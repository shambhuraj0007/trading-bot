"""
email_notifier.py — Lightweight SMTP email alerts for FluentSignalCopier.

Sends an email whenever an OPEN order is placed (or dry-run simulated),
showing channel, symbol, side, order type, calculated entry, SL, TPs, lot size,
and cTrader order/position IDs. Uses Python's built-in smtplib (no extra deps).
"""

from __future__ import annotations

import logging
import os
import smtplib
from email.message import EmailMessage
from typing import Any

logger = logging.getLogger("email_notifier")


def _get_smtp_config() -> dict[str, Any]:
    to_addr = (
        os.getenv("NOTIFY_EMAIL_TO", "").strip()
        or os.getenv("ADMIN_NOTIFICATION_EMAIL", "").strip()
    )
    smtp_host = os.getenv("SMTP_HOST", "").strip() or "smtp.gmail.com"
    port_raw = os.getenv("SMTP_PORT", "").strip()
    try:
        smtp_port = int(port_raw) if port_raw else 587
    except ValueError:
        smtp_port = 587
    smtp_user = os.getenv("SMTP_USER", "").strip()
    smtp_pass = (
        os.getenv("SMTP_PASSWORD", "").strip()
        or os.getenv("SMTP_PASS", "").strip()
    )
    from_addr = os.getenv("EMAIL_FROM", "").strip() or smtp_user
    return {
        "to_addr": to_addr,
        "host": smtp_host,
        "port": smtp_port,
        "user": smtp_user,
        "pass": smtp_pass,
        "from_addr": from_addr,
    }


def is_email_configured() -> bool:
    cfg = _get_smtp_config()
    return bool(cfg["to_addr"] and cfg["user"] and cfg["pass"])


def build_order_email(rec: dict[str, Any], exec_res: dict[str, Any]) -> tuple[str, str]:
    """Build (subject, body) for an opened order notification."""
    symbol = rec.get("symbol", "UNKNOWN")
    side = rec.get("side", "")
    order_type = rec.get("order_type", "MARKET")
    source = rec.get("source", "Telegram")
    entry = exec_res.get("entry") or rec.get("entry") or rec.get("entry_ref") or "Market"
    sl = exec_res.get("sl") if exec_res.get("sl") is not None else rec.get("sl")
    tps = exec_res.get("tps") or rec.get("tps_csv") or "None"
    lots = exec_res.get("lots") or rec.get("lots") or os.getenv("CTRADER_DEFAULT_LOTS", "0.01")
    ids = exec_res.get("ids") or []
    env_name = os.getenv("CTRADER_ENV", "demo").upper()
    dry_tag = "[DRY-RUN] " if exec_res.get("dry_run") else ""
    status_label = "Pending Limit Placed" if "LIMIT" in str(exec_res.get("order_type", order_type)).upper() else "Order Sent"

    subject = f"{dry_tag}[{env_name}] {status_label}: {symbol} {side} ({lots} lots)"
    body = (
        f"FluentSignalCopier {status_label} ({env_name})\n"
        f"{'=' * 48}\n"
        f"Channel:    {source}\n"
        f"Symbol:     {symbol}\n"
        f"Side:       {side} ({exec_res.get('order_type', order_type)})\n"
        f"Lot Size:   {lots}\n"
        f"Entry:      {entry}\n"
        f"Stop Loss:  {sl}\n"
        f"TP(s):      {tps}\n"
        f"Order/Pos:  {ids}\n"
        f"Dry Run:    {bool(exec_res.get('dry_run'))}\n\n"
        f"Raw Signal:\n{rec.get('raw', '')}\n"
    )
    return subject, body


def _fmt_usd(val: float) -> str:
    return f"+${val:.2f}" if val >= 0 else f"-${abs(val):.2f}"


def build_weekly_report_email(summary: dict[str, Any]) -> tuple[str, str]:
    """Build (subject, body) for the Friday 9:00 PM IST weekly trading report."""
    env_name = os.getenv("CTRADER_ENV", "demo").upper()
    net_pnl = float(summary.get("net_pnl", 0.0))
    subject = (
        f"[{env_name}] Weekly Trade Report: {_fmt_usd(net_pnl)} "
        f"({summary.get('total_closed', 0)} closed, {summary.get('win_rate', 0.0)}% WR)"
    )

    lines = [
        f"FluentSignalCopier Weekly Report ({env_name})",
        "=" * 48,
        f"Account Balance:  ${summary.get('balance', 0.0):.2f}",
        f"Closed Trades:    {summary.get('total_closed', 0)} (Wins: {summary.get('wins', 0)}, Losses: {summary.get('losses', 0)})",
        f"Win Rate:         {summary.get('win_rate', 0.0)}%",
        f"Weekly Net PnL:   {_fmt_usd(net_pnl)}",
        f"Open Positions:   {summary.get('open_positions', 0)}",
        f"Pending Orders:   {summary.get('pending_orders', 0)}",
        "",
        "By Channel:",
    ]
    by_channel = summary.get("by_channel") or {}
    if not by_channel:
        lines.append("  (No per-channel data)")
    else:
        for ch_name, stats in by_channel.items():
            cpnl = float(stats.get("net_pnl", 0.0))
            lines.append(
                f"  - {ch_name}: {stats.get('trades', 0)} trades "
                f"(W:{stats.get('wins', 0)} L:{stats.get('losses', 0)}, {stats.get('win_rate', 0.0)}% WR) "
                f"-> {_fmt_usd(cpnl)}"
            )
    lines.extend(["", "Closed Trades Breakdown:"])
    trades = summary.get("trades") or []
    if not trades:
        lines.append("  (No closed trades this week)")
    else:
        for idx, t in enumerate(trades, 1):
            tpnl = float(t.get("net_pnl", 0.0))
            ch = f" [{t.get('channel')}]" if t.get("channel") else ""
            lines.append(f"  {idx}.{ch} {t.get('symbol')} @ {t.get('close_price')} -> {_fmt_usd(tpnl)}")

    return subject, "\n".join(lines) + "\n"


def send_weekly_report_sync(summary: dict[str, Any]) -> bool:
    """Send the weekly trading summary email via SMTP."""
    if not is_email_configured():
        return False
    subject, body = build_weekly_report_email(summary)
    return _send_smtp(subject, body)


def _send_smtp(subject: str, body: str) -> bool:
    cfg = _get_smtp_config()
    if not (cfg["to_addr"] and cfg["user"] and cfg["pass"]):
        return False

    msg = EmailMessage()
    msg["From"] = cfg["from_addr"]
    msg["To"] = cfg["to_addr"]
    msg["Subject"] = subject
    msg.set_content(body)

    password = cfg["pass"].replace(" ", "") if "gmail" in cfg["host"].lower() else cfg["pass"]
    try:
        if cfg["port"] == 465:
            with smtplib.SMTP_SSL(cfg["host"], cfg["port"], timeout=15) as server:
                server.login(cfg["user"], password)
                server.send_message(msg)
        else:
            with smtplib.SMTP(cfg["host"], cfg["port"], timeout=15) as server:
                server.starttls()
                server.login(cfg["user"], password)
                server.send_message(msg)
        logger.info("[Email] Notification sent to %s: %s", cfg["to_addr"], subject)
        return True
    except Exception as exc:
        logger.warning("[Email] Failed to send notification: %s", exc)
        return False


def send_order_email_sync(rec: dict[str, Any], exec_res: dict[str, Any]) -> bool:
    """Send an order-opened email via SMTP. Returns True if sent, False otherwise."""
    if not is_email_configured():
        return False
    subject, body = build_order_email(rec, exec_res)
    return _send_smtp(subject, body)
