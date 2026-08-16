"""LAN chat front door test: real gateway + mock ds4-server + wifi_share proxy.

What matters here is the security boundary, not the chat UI: the front door
must stamp every guest with its own `wifi:<ip>` identity, strip anything a
guest sends that the gateway would trust from loopback (Tailscale-User-Login,
X-DS4-Client), refuse to proxy anything but the two whitelisted paths, pass
SSE streams through, enforce the optional access code, and leave guests
subject to the battery gate (they are non-owners even though the proxy
connects over loopback).

Run:  uv run python tests/test_wifi_share.py
(pipe output to a file -- the spawned gateway inherits stdout)
"""

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
MOCK_PORT = 18021
GW_PORT = 19021
SHARE_PORT = 18930
SHARE_CODE_PORT = 18931
GW = f"http://127.0.0.1:{GW_PORT}"
SHARE = f"http://127.0.0.1:{SHARE_PORT}"
OWNER = "evintunador@github"

CONFIG = f"""
[gateway]
host = "127.0.0.1"
port = {GW_PORT}
state_dir = "{{state_dir}}"

[owner]
login = "{OWNER}"

[power]
min_battery_percent = 80
poll_interval_s = 3600

[model]
ds4_dir = "{ROOT}"
host = "127.0.0.1"
port = {MOCK_PORT}
managed = false
autostart = true
log_file = "{{log_file}}"

[scheduler]
default_weight = 1
max_queued_per_user = 3
queue_timeout_s = 30

[metrics]
enabled = true
"""

PASS = 0
FAIL = 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ok    {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name}  {detail}")


def req(url, payload=None, headers=None, method=None):
    """Return (status, headers, body-bytes); HTTP errors are results, not raises."""
    data = json.dumps(payload).encode() if payload is not None else None
    h = {"Content-Type": "application/json"}
    h.update(headers or {})
    r = urllib.request.Request(url, data=data, headers=h,
                               method=method or ("POST" if data else "GET"))
    try:
        with urllib.request.urlopen(r, timeout=30) as resp:
            return resp.status, dict(resp.headers), resp.read()
    except urllib.error.HTTPError as e:
        with e:
            return e.code, dict(e.headers), e.read()


def wait_http(url, timeout=15):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            urllib.request.urlopen(url, timeout=2)
            return
        except Exception:
            time.sleep(0.3)
    raise RuntimeError(f"{url} never came up")


def usage_rows(state_dir):
    path = os.path.join(state_dir, "usage.jsonl")
    if not os.path.exists(path):
        return []
    with open(path) as f:
        return [json.loads(line) for line in f if line.strip()]


def last_usage_user(state_dir, deadline_s=5):
    """The gateway writes usage after the response completes; poll briefly."""
    deadline = time.time() + deadline_s
    while time.time() < deadline:
        rows = usage_rows(state_dir)
        if rows:
            return rows[-1].get("user")
        time.sleep(0.2)
    return None


def stream_chat(port, payload, headers=None):
    """Raw-socket SSE read so we see the stream exactly as a browser would."""
    body = json.dumps(payload).encode()
    lines = [
        f"POST /v1/chat/completions HTTP/1.1",
        f"Host: 127.0.0.1:{port}",
        "Content-Type: application/json",
        f"Content-Length: {len(body)}",
        "Connection: close",
    ]
    for k, v in (headers or {}).items():
        lines.append(f"{k}: {v}")
    raw = ("\r\n".join(lines) + "\r\n\r\n").encode() + body
    s = socket.create_connection(("127.0.0.1", port), timeout=30)
    s.sendall(raw)
    chunks = b""
    s.settimeout(30)
    try:
        while True:
            data = s.recv(4096)
            if not data:
                break
            chunks += data
    finally:
        s.close()
    return chunks


def run_tests(state_dir):
    print("== page and info ==")
    st, hdrs, body = req(SHARE + "/")
    check("serves the chat page", st == 200 and b"<title>" in body and b"chat" in body.lower())
    st, _, body = req(SHARE + "/share/info")
    info = json.loads(body)
    check("share info: no code required", st == 200 and info["code_required"] is False, info)

    print("== path whitelist ==")
    st, _, _ = req(SHARE + "/admin/status")
    check("admin is not proxied", st == 404)
    st, _, _ = req(SHARE + "/admin/off", payload={})
    check("admin POST is not proxied", st == 404)
    st, _, _ = req(SHARE + "/v1/slots")
    check("/v1/slots is not proxied", st == 404)

    print("== identity stamping ==")
    st, _, body = req(SHARE + "/v1/chat/completions",
                      payload={"messages": [{"role": "user", "content": "hi"}],
                               "user": "claimed-someone"})
    check("guest chat succeeds", st == 200, body[:200])
    user = last_usage_user(state_dir)
    check("guest logged as wifi:<ip>", user == "wifi:127.0.0.1", user)

    st, _, body = req(SHARE + "/v1/chat/completions",
                      payload={"messages": [{"role": "user", "content": "hi again"}]},
                      headers={"Tailscale-User-Login": OWNER,
                               "X-DS4-Client": "agent",
                               "X-Forwarded-For": "100.64.0.9"})
    check("spoofed headers still succeed", st == 200, body[:200])
    user = last_usage_user(state_dir)
    check("spoofed owner/agent headers are stripped", user == "wifi:127.0.0.1", user)

    print("== models proxy ==")
    st, _, body = req(SHARE + "/v1/models")
    check("models list proxied", st == 200 and b"deepseek" in body, body[:200])

    print("== streaming ==")
    raw = stream_chat(SHARE_PORT, {"messages": [{"role": "user", "content": "hi"}],
                                   "stream": True})
    check("SSE stream passes through",
          b"text/event-stream" in raw and b"mock" in raw and b"[DONE]" in raw,
          raw[:300])

    print("== battery gate applies to guests ==")
    st, _, _ = req(GW + "/admin/power_override", payload={"on_ac": False, "percent": 50})
    check("power override set (owner via loopback)", st == 200)
    st, _, body = req(SHARE + "/v1/chat/completions",
                      payload={"messages": [{"role": "user", "content": "hi"}]})
    err = {}
    try:
        err = json.loads(body).get("error", {})
    except ValueError:
        pass
    check("guest is battery_gated", st == 503 and err.get("code") == "battery_gated",
          (st, body[:200]))
    # back to "on AC" (not clear: the host's real power state must not leak in)
    st, _, _ = req(GW + "/admin/power_override", payload={"on_ac": True, "percent": 100})
    check("power override restored", st == 200)

    print("== access code ==")
    base = f"http://127.0.0.1:{SHARE_CODE_PORT}"
    st, _, body = req(base + "/share/info")
    check("gated share reports code_required", json.loads(body)["code_required"] is True)
    st, _, _ = req(base + "/v1/chat/completions",
                   payload={"messages": [{"role": "user", "content": "hi"}]})
    check("no code -> 401", st == 401)
    st, _, _ = req(base + "/v1/chat/completions",
                   payload={"messages": [{"role": "user", "content": "hi"}]},
                   headers={"X-Share-Code": "wrong"})
    check("wrong code -> 401", st == 401)
    st, _, _ = req(base + "/v1/chat/completions",
                   payload={"messages": [{"role": "user", "content": "hi"}]},
                   headers={"X-Share-Code": "hunter2"})
    check("right code -> 200", st == 200)
    st, _, _ = req(base + "/")
    check("page itself is not code-gated", st == 200)


def main():
    tmp = tempfile.mkdtemp(prefix="ds4-wifi-test-")
    cfg_path = os.path.join(tmp, "config.toml")
    with open(cfg_path, "w") as f:
        f.write(CONFIG.format(state_dir=tmp,
                              log_file=os.path.join(tmp, "ds4.log")))
    env = dict(os.environ, DS4_GATEWAY_URL=GW)
    mock = subprocess.Popen([sys.executable, os.path.join(HERE, "mock_backend.py"),
                             "--port", str(MOCK_PORT)])
    gw = share = share_coded = None
    try:
        wait_http(f"http://127.0.0.1:{MOCK_PORT}/v1/models")
        gw = subprocess.Popen([sys.executable, "-m", "ds4gateway", "--config", cfg_path],
                              cwd=ROOT)
        wait_http(f"{GW}/admin/status")
        share = subprocess.Popen(
            [sys.executable, os.path.join(ROOT, "tools", "wifi_share.py"),
             "--bind", "127.0.0.1", "--port", str(SHARE_PORT), "--no-mdns"], env=env)
        share_coded = subprocess.Popen(
            [sys.executable, os.path.join(ROOT, "tools", "wifi_share.py"),
             "--bind", "127.0.0.1", "--port", str(SHARE_CODE_PORT), "--no-mdns",
             "--code", "hunter2"], env=env)
        wait_http(f"{SHARE}/share/info")
        wait_http(f"http://127.0.0.1:{SHARE_CODE_PORT}/share/info")
        # make the gate state deterministic regardless of the host's battery
        req(GW + "/admin/power_override", payload={"on_ac": True, "percent": 100})
        run_tests(tmp)
    finally:
        for p in (share, share_coded, gw, mock):
            if p:
                p.terminate()
                try:
                    p.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    p.kill()
    print(f"\n{PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)


if __name__ == "__main__":
    main()
