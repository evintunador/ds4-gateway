"""MCP server test: real stdio JSON-RPC against a mock ds4-server + gateway.

Verifies the thing agents actually touch -- the handshake, the tool list, and
that a refusal comes back as an error whose TEXT tells the model to fall back
(that string is the enforcement mechanism, so it is worth a test).

Run:  uv run python tests/test_mcp.py
"""

import json
import os
import subprocess
import sys
import tempfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
MOCK_PORT = 18011
GW_PORT = 19011
GW = f"http://127.0.0.1:{GW_PORT}"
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

[agent]
weight = 0.1
max_queued = 0
queue_timeout_s = 5
battery_gated = true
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


class MCPClient:
    """Minimal stdio JSON-RPC client, enough to exercise the server."""

    def __init__(self, proc):
        self.proc = proc
        self._next_id = 0
        self._replies = {}
        self._lock = threading.Condition()
        threading.Thread(target=self._reader, daemon=True).start()

    def _reader(self):
        for line in self.proc.stdout:
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except ValueError:
                continue
            if "id" in msg:
                with self._lock:
                    self._replies[msg["id"]] = msg
                    self._lock.notify_all()

    def call(self, method, params=None, timeout=120):
        self._next_id += 1
        rid = self._next_id
        req = {"jsonrpc": "2.0", "id": rid, "method": method}
        if params is not None:
            req["params"] = params
        self.proc.stdin.write(json.dumps(req) + "\n")
        self.proc.stdin.flush()
        deadline = time.time() + timeout
        with self._lock:
            while rid not in self._replies:
                if not self._lock.wait(timeout=max(0.1, deadline - time.time())):
                    if time.time() > deadline:
                        raise RuntimeError(f"timeout waiting for {method}")
            return self._replies.pop(rid)

    def notify(self, method):
        self.proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": method}) + "\n")
        self.proc.stdin.flush()


def admin(path, payload=None):
    import urllib.request
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(GW + path, data=data,
                                 headers={"Content-Type": "application/json"},
                                 method="POST" if data else "GET")
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read().decode())


def text_of(reply):
    return "".join(c.get("text", "")
                   for c in reply["result"].get("content", []))


def run_tests(mcp):
    print("== handshake ==")
    r = mcp.call("initialize", {"protocolVersion": "2025-06-18",
                                "capabilities": {},
                                "clientInfo": {"name": "test", "version": "0"}})
    check("initialize responds", r.get("result", {}).get("serverInfo", {}).get("name") == "ds4", r)
    check("echoes client protocol version",
          r["result"]["protocolVersion"] == "2025-06-18", r["result"])
    mcp.notify("notifications/initialized")

    r = mcp.call("tools/list")
    tools = {t["name"]: t for t in r["result"]["tools"]}
    check("advertises both tools", set(tools) == {"ds4_ask", "ds4_explore"}, list(tools))
    # The description IS the dispatch policy; if it stops saying this, agents
    # start asking permission or retrying instead of falling back.
    check("ask description tells the model not to check capacity first",
          "do NOT need to check" in tools["ds4_ask"]["description"].lower()
          or "not need to check" in tools["ds4_ask"]["description"].lower(),
          tools["ds4_ask"]["description"][:200])
    check("ask description tells the model not to retry on failure",
          "not retry" in tools["ds4_ask"]["description"].lower(),
          tools["ds4_ask"]["description"][-200:])

    print("== dispatch ==")
    admin("/admin/power_override", {"on_ac": True, "percent": 100})
    r = mcp.call("tools/call", {"name": "ds4_ask",
                                "arguments": {"prompt": "summarize this"}})
    check("ds4_ask reaches the model", r["result"].get("isError") is False
          and "mock reply" in text_of(r), r["result"])

    print("== refusal carries the fallback instruction ==")
    admin("/admin/power_override", {"on_ac": False, "percent": 50})
    r = mcp.call("tools/call", {"name": "ds4_ask",
                                "arguments": {"prompt": "summarize this"}})
    body = text_of(r)
    check("battery refusal surfaces as a tool error",
          r["result"].get("isError") is True, r["result"])
    check("refusal text tells the agent to fall back",
          "Do NOT retry" in body and "your own" in body, body[:300])
    admin("/admin/power_override", {"on_ac": True, "percent": 100})

    print("== robustness ==")
    r = mcp.call("tools/call", {"name": "nope", "arguments": {}})
    check("unknown tool is an error, not a crash",
          r["result"].get("isError") is True, r["result"])
    r = mcp.call("tools/call", {"name": "ds4_ask", "arguments": {}})
    check("missing required arg is an error, not a crash",
          r["result"].get("isError") is True, r["result"])
    r = mcp.call("tools/list")
    check("server still alive after errors", "tools" in r.get("result", {}), r)


def wait_http(url, timeout=15):
    import urllib.request
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            urllib.request.urlopen(url, timeout=2)
            return
        except Exception:
            time.sleep(0.3)
    raise RuntimeError(f"{url} never came up")


def main():
    tmp = tempfile.mkdtemp(prefix="ds4mcp-test-")
    cfg_path = os.path.join(tmp, "config.toml")
    with open(cfg_path, "w") as f:
        f.write(CONFIG.format(state_dir=tmp,
                              log_file=os.path.join(tmp, "ds4.log")))
    mock = subprocess.Popen([sys.executable, os.path.join(HERE, "mock_backend.py"),
                             "--port", str(MOCK_PORT)])
    gw = mcp_proc = None
    try:
        wait_http(f"http://127.0.0.1:{MOCK_PORT}/v1/models")
        gw = subprocess.Popen([sys.executable, "-m", "ds4gateway", "--config", cfg_path],
                              cwd=ROOT)
        wait_http(f"{GW}/admin/status")
        env = dict(os.environ, DS4_GATEWAY_URL=GW)
        mcp_proc = subprocess.Popen(
            [sys.executable, os.path.join(ROOT, "tools", "ds4_mcp.py")],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env)
        run_tests(MCPClient(mcp_proc))
    finally:
        for p in (mcp_proc, gw, mock):
            if p:
                p.terminate()
                p.wait(timeout=10)
    print(f"\n{PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)


if __name__ == "__main__":
    main()
