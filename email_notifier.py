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


def is_email_configured() -> bool:
    return bool(
        os.getenv("NOTIFY_EMAIL_TO", "").strip()
        and os.getenv("SMTP_USER", "").strip()
        and os.getenv("SMTP_PASSWORD", "").strip()
    )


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

    subject = f"{dry_tag}[{env_name}] Order Opened: {symbol} {side} ({lots} lots)"
    body = (
        f"FluentSignalCopier Trade Notification ({env_name})\n"
        f"{'=' * 48}\n"
        f"Channel:    {source}\n"
        f"Symbol:     {symbol}\n"
        f"Side:       {side} ({order_type})\n"
        f"Lot Size:   {lots}\n"
        f"Entry:      {entry}\n"
        f"Stop Loss:  {sl}\n"
        f"TP(s):      {tps}\n"
        f"Order/Pos:  {ids}\n"
        f"Dry Run:    {bool(exec_res.get('dry_run'))}\n\n"
        f"Raw Signal:\n{rec.get('raw', '')}\n"
    )
    return subject, body


def send_order_email_sync(rec: dict[str, Any], exec_res: dict[str, Any]) -> bool:
    """Send an order-opened email via SMTP. Returns True if sent, False otherwise."""
    if not is_email_configured():
        return False

    to_addr = os.getenv("NOTIFY_EMAIL_TO", "").strip()
    smtp_host = os.getenv("SMTP_HOST", "smtp.gmail.com").strip()
    smtp_port = int(os.getenv("SMTP_PORT", "587"))
    smtp_user = os.getenv("SMTP_USER", "").strip()
    smtp_pass = os.getenv("SMTP_PASSWORD", "").strip()

    subject, body = build_order_email(rec, exec_res)
    msg = EmailMessage()
    msg["From"] = smtp_user
    msg["To"] = to_addr
    msg["Subject"] = subject
    msg.set_content(body)

    try:
        with smtplib.SMTP(smtp_host, smtp_port, timeout=15) as server:
            server.starttls()
            server.login(smtp_user, smtp_pass)
            server.send_message(msg)
        logger.info("[Email] Order notification sent to %s", to_addr)
        return True
    except Exception as exc:
        logger.warning("[Email] Failed to send notification: %s", exc)
        return False
