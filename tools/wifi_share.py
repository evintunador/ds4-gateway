#!/usr/bin/env python3
"""LAN chat front door: share the local model with whoever is on this wifi.

The gateway deliberately binds 127.0.0.1 and trusts identity headers ONLY
because of that (see docs/DESIGN.md "Identity model"). So LAN access is not
"rebind the gateway" -- it is this separate process, which binds the LAN,
serves a self-contained chat page, and proxies exactly two API paths to the
gateway over loopback. Security properties, in order of importance:

- Proxy headers are built from scratch; NOTHING a guest sends is forwarded.
  A guest claiming `Tailscale-User-Login: <owner>` or `X-DS4-Client` gets
  those headers dropped on the floor.
- Every guest is stamped `Tailscale-User-Login: wifi:<their-ip>` -- a
  per-device identity the gateway schedules at default weight (1), below the
  owner (4), and battery-gates like any other non-owner. The owner's own
  browser through this front door is also just a guest: this path never
  grants owner powers, even from localhost.
- Only `POST /v1/chat/completions` and `GET /v1/models` are proxied. /admin,
  /v1/slots, and everything else 404 here without touching the gateway.
- Optional `--code WORD` requires guests to enter a shared code once
  (compared constant-time; sent as `X-Share-Code` on every API call).

The "prettier link" is Bonjour/mDNS: we advertise `<name>.local` (default
`ds4.local`) via `dns-sd -P` and re-register when the LAN IP changes (new
network, DHCP lease). `.local` resolves on iOS/macOS/Windows; Android
browsers are unreliable with mDNS, so the raw IP URL is always printed too.

Stdlib only, and 3.9-compatible: like tools/ds4_mcp.py this is meant to run
under the system interpreter, outside the gateway's uv environment
(`bin/ds4ctl share` launches it that way).
"""

from __future__ import annotations

import argparse
import hmac
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TS_LOGIN_HEADER = "Tailscale-User-Login"
GUEST_PREFIX = "wifi:"
CODE_HEADER = "X-Share-Code"
# Same probe order ds4ctl / tools/ds4_mcp.py use: blue then green.
CANDIDATE_PORTS = (9001, 9002)
# Matches the gateway's own sock_read ceiling for the slowest real cold
# prefill; a guest resuming a huge conversation is exactly that case.
UPSTREAM_TIMEOUT_S = 14400
MAX_BODY_BYTES = 16 * 1024 * 1024
HTML_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "wifi_chat.html")
DEFAULT_MODEL = os.environ.get("DS4_MODEL", "deepseek-v4-flash")

ALLOWED = {("POST", "/v1/chat/completions"), ("GET", "/v1/models")}

_gw_lock = threading.Lock()
_gw_url: list = []  # cached base URL, invalidated on connection failure


def _probe_gateway() -> str:
    override = os.environ.get("DS4_GATEWAY_URL")
    candidates = [override] if override else [
        "http://127.0.0.1:%d" % p for p in CANDIDATE_PORTS]
    for url in candidates:
        try:
            urllib.request.urlopen(url + "/admin/status", timeout=3).read()
            return url
        except Exception:
            continue
    raise ConnectionError("no gateway answering on %s" % (candidates,))


def gateway_url(force: bool = False) -> str:
    with _gw_lock:
        if force:
            del _gw_url[:]
        if not _gw_url:
            _gw_url.append(_probe_gateway())
        return _gw_url[0]


def _json_bytes(obj) -> bytes:
    return json.dumps(obj).encode()


def _error_body(status: int, code: str, message: str) -> bytes:
    # Same shape the gateway uses, so the chat page has one error parser.
    return _json_bytes({"error": {"message": message, "type": "share_error",
                                  "code": code, "status": status}})


class Handler(BaseHTTPRequestHandler):
    # HTTP/1.0 + Connection: close means the response body is close-delimited,
    # so SSE streams through without us implementing chunked encoding. New
    # connection per request is irrelevant at LAN scale.
    protocol_version = "HTTP/1.0"
    server_version = "ds4-wifi-share"

    # set by main() on the class
    access_code: "str | None" = None

    def log_message(self, fmt, *args):
        sys.stderr.write("[wifi-share] %s %s\n" %
                         (self.client_address[0], fmt % args))

    # ---- plumbing --------------------------------------------------------

    def _send(self, status: int, body: bytes, ctype: str = "application/json"):
        try:
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _check_code(self) -> bool:
        if not self.access_code:
            return True
        got = self.headers.get(CODE_HEADER, "")
        return hmac.compare_digest(got.encode(), self.access_code.encode())

    # ---- routes ----------------------------------------------------------

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path in ("/", "/index.html"):
            try:
                with open(HTML_PATH, "rb") as f:
                    page = f.read()
            except OSError:
                return self._send(500, _error_body(
                    500, "page_missing", "wifi_chat.html not found next to wifi_share.py"))
            return self._send(200, page, "text/html; charset=utf-8")
        if path == "/share/info":
            return self._send(200, _json_bytes({
                "model": DEFAULT_MODEL,
                "code_required": bool(self.access_code),
                "host": socket.gethostname().split(".")[0],
            }))
        if ("GET", path) in ALLOWED:
            return self._proxy("GET", path)
        self._send(404, _error_body(404, "not_found", "not served here"))

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        if ("POST", path) in ALLOWED:
            return self._proxy("POST", path)
        self._send(404, _error_body(404, "not_found", "not served here"))

    # ---- the proxy -------------------------------------------------------

    def _proxy(self, method: str, path: str):
        if not self._check_code():
            return self._send(401, _error_body(
                401, "share_code_required",
                "this share requires an access code -- ask the person hosting it"))
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        if length > MAX_BODY_BYTES:
            return self._send(413, _error_body(413, "body_too_large",
                                               "request body too large"))
        body = self.rfile.read(length) if length else None

        # Fresh headers only -- forwarding anything a guest sent would let
        # them impersonate tailnet users (the gateway trusts loopback headers).
        headers = {
            TS_LOGIN_HEADER: GUEST_PREFIX + self.client_address[0],
            "Content-Type": self.headers.get("Content-Type") or "application/json",
            "Accept": self.headers.get("Accept") or "*/*",
        }

        upstream = None
        for attempt in (1, 2):  # second attempt re-probes: blue/green flips
            try:
                req = urllib.request.Request(
                    gateway_url(force=(attempt == 2)) + path,
                    data=body, headers=headers, method=method)
                upstream = urllib.request.urlopen(req, timeout=UPSTREAM_TIMEOUT_S)
                break
            except urllib.error.HTTPError as e:
                # HTTP-level rejection (503 battery_gated, 429 queue_full...):
                # forward the gateway's JSON body as-is. These are small; read
                # fully rather than streaming (HTTPError lacks read1()).
                with e:
                    payload = e.read()
                return self._send(e.code, payload,
                                  e.headers.get("Content-Type", "application/json"))
            except Exception:
                if attempt == 2:
                    return self._send(502, _error_body(
                        502, "gateway_unreachable",
                        "the model gateway is not running on the host machine"))

        try:
            self.send_response(upstream.status)
            ctype = upstream.headers.get("Content-Type", "application/json")
            self.send_header("Content-Type", ctype)
            clen = upstream.headers.get("Content-Length")
            if clen:
                self.send_header("Content-Length", clen)
            self.send_header("Connection", "close")
            if "text/event-stream" in ctype:
                self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            while True:
                # read1: return whatever is available, don't block for a full
                # buffer -- this is what keeps SSE tokens flowing live.
                chunk = upstream.read1(65536)
                if not chunk:
                    break
                self.wfile.write(chunk)
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass  # guest closed the tab mid-stream
        finally:
            try:
                upstream.close()
            except Exception:
                pass


# ---- pretty link (Bonjour) ----------------------------------------------


def lan_ip() -> str:
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 80))  # UDP connect: routes, sends nothing
        return s.getsockname()[0]
    except Exception:
        return "127.0.0.1"
    finally:
        s.close()


def local_hostname() -> str:
    try:
        out = subprocess.run(["scutil", "--get", "LocalHostName"],
                             capture_output=True, text=True, timeout=3)
        if out.returncode == 0 and out.stdout.strip():
            return out.stdout.strip()
    except Exception:
        pass
    return socket.gethostname().split(".")[0]


class Advertiser(threading.Thread):
    """Keep `<name>.local` registered via dns-sd, re-registering on IP change."""

    def __init__(self, name: str, port: int):
        super().__init__(daemon=True)
        self.name = name
        self.port = port
        self.proc = None
        self._stop = threading.Event()

    def _register(self, ip: str):
        self._kill()
        try:
            self.proc = subprocess.Popen(
                ["dns-sd", "-P", self.name, "_http._tcp", "local",
                 str(self.port), self.name + ".local", ip],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        except OSError:
            self.proc = None

    def _kill(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        self.proc = None

    def run(self):
        ip = None
        while not self._stop.wait(0 if ip is None else 20):
            now = lan_ip()
            if now != ip and now != "127.0.0.1":
                ip = now
                self._register(ip)
        self._kill()

    def stop(self):
        self._stop.set()


def main():
    ap = argparse.ArgumentParser(
        prog="wifi_share",
        description="Share a chat UI for the local model with the current wifi network.")
    ap.add_argument("--port", type=int, default=8080, help="LAN port to listen on")
    ap.add_argument("--bind", default="0.0.0.0",
                    help="bind address (127.0.0.1 for local-only testing)")
    ap.add_argument("--code", default=None,
                    help="require this access code from guests")
    ap.add_argument("--name", default="ds4",
                    help="Bonjour name: guests open http://<name>.local:<port>")
    ap.add_argument("--no-mdns", action="store_true",
                    help="don't advertise <name>.local via dns-sd")
    args = ap.parse_args()

    if not re.fullmatch(r"[a-z0-9-]{1,32}", args.name):
        sys.exit("--name must be lowercase letters/digits/dashes (it becomes <name>.local)")

    try:
        gw = gateway_url()
        print("gateway: %s" % gw)
    except ConnectionError:
        print("WARNING: no gateway is answering on 127.0.0.1:%s -- guests will "
              "see errors until it is up (start it, or check `ds4ctl status`)"
              % (CANDIDATE_PORTS,))

    Handler.access_code = args.code
    httpd = ThreadingHTTPServer((args.bind, args.port), Handler)
    httpd.daemon_threads = True

    adv = None
    loopback_only = args.bind.startswith("127.") or args.bind == "::1"
    if not args.no_mdns and not loopback_only and shutil.which("dns-sd"):
        adv = Advertiser(args.name, args.port)
        adv.start()

    ip = lan_ip()
    print("sharing the chat UI on this network:")
    if adv:
        print("  http://%s.local:%d       (pretty link, Bonjour)" % (args.name, args.port))
    if not loopback_only:
        print("  http://%s.local:%d   (hostname link; iPhone/Mac/Windows)"
              % (local_hostname().lower(), args.port))
        print("  http://%s:%d       (raw IP; works everywhere incl. Android)"
              % (ip, args.port))
    else:
        print("  http://127.0.0.1:%d  (loopback-only bind)" % args.port)
    if args.code:
        print("access code required: %r" % args.code)
    else:
        print("no access code -- ANYONE on this wifi can chat (add --code WORD to gate it)")
    print("guests are identified as wifi:<ip>: fair-queued at weight 1, battery-gated")
    print("Ctrl-C to stop sharing.")

    def shutdown(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, shutdown)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        if adv:
            adv.stop()
        httpd.server_close()
        print("\nstopped sharing")


if __name__ == "__main__":
    main()
