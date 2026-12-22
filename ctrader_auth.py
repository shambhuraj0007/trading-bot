"""
ctrader_auth.py — One-time OAuth2 helper for cTrader Open API.

Reads CTRADER_CLIENT_ID and CTRADER_CLIENT_SECRET from .env, opens Spotware's
login/consent page in your browser, catches http://localhost:8080/callback,
exchanges the authorization code for access_token + refresh_token, and saves
them to .ctrader_tokens.json so you don't have to paste tokens into .env.
"""

from __future__ import annotations

import json
import os
import time
import urllib.parse
import urllib.request
import webbrowser
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from dotenv import load_dotenv

REDIRECT_URI = os.getenv("CTRADER_REDIRECT_URI", "http://localhost:8080/callback")
AUTH_URL = "https://connect.spotware.com/apps/auth"
TOKEN_URL = "https://connect.spotware.com/apps/token"


def main() -> None:
    load_dotenv()
    client_id = os.getenv("CTRADER_CLIENT_ID", "").strip()
    client_secret = os.getenv("CTRADER_CLIENT_SECRET", "").strip()
    token_file = Path(os.getenv("CTRADER_TOKEN_FILE", ".ctrader_tokens.json").strip())

    if not client_id or not client_secret:
        raise SystemExit("Set CTRADER_CLIENT_ID and CTRADER_CLIENT_SECRET in .env first.")

    auth_code_holder: dict[str, str] = {}

    class CallbackHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            qs = urllib.parse.parse_qs(parsed.query)
            if "code" in qs:
                auth_code_holder["code"] = qs["code"][0]
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.end_headers()
                self.wfile.write(
                    b"<h2>cTrader authorized! You can close this tab and return to terminal.</h2>"
                )
            else:
                self.send_response(400)
                self.end_headers()
                self.wfile.write(b"Missing authorization code.")

        def log_message(self, format: str, *args) -> None:
            return

    parsed_redir = urllib.parse.urlparse(REDIRECT_URI)
    port = parsed_redir.port or 8080
    server = HTTPServer(("127.0.0.1", port), CallbackHandler)

    params = urllib.parse.urlencode(
        {
            "client_id": client_id,
            "redirect_uri": REDIRECT_URI,
            "scope": "trading",
        }
    )
    url = f"{AUTH_URL}?{params}"
    print("Opening cTrader authorization page in your browser...")
    print(url)
    webbrowser.open(url)

    while "code" not in auth_code_holder:
        server.handle_request()
    server.server_close()

    token_params = urllib.parse.urlencode(
        {
            "grant_type": "authorization_code",
            "code": auth_code_holder["code"],
            "redirect_uri": REDIRECT_URI,
            "client_id": client_id,
            "client_secret": client_secret,
        }
    )
    req = urllib.request.Request(f"{TOKEN_URL}?{token_params}", method="GET")
    with urllib.request.urlopen(req, timeout=20) as resp:
        data = json.loads(resp.read().decode("utf-8"))

    access_token = data.get("accessToken") or data.get("access_token")
    refresh_token = data.get("refreshToken") or data.get("refresh_token")
    if not access_token:
        raise SystemExit(f"Token exchange failed: {data}")

    payload = {
        "access_token": access_token,
        "refresh_token": refresh_token or "",
        "expires_in": int(data.get("expiresIn") or data.get("expires_in") or 2628000),
        "updated_at": int(time.time()),
    }
    token_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    print(f"Saved cTrader tokens to {token_file}! You can leave CTRADER_ACCESS_TOKEN blank in .env.")


if __name__ == "__main__":
    main()
