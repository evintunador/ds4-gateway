"""Resolve who is making a request.

Priority order:
1. Tailscale-User-Login header — injected by `tailscale serve`, unspoofable
   (the gateway binds 127.0.0.1, so only the local tailscaled proxy or local
   processes can connect).
2. `tailscale whois` on the X-Forwarded-For address — authoritative fallback.
3. Bare loopback connection with no forwarding header — a local process
   (ds4ctl, local curl): treated as the machine owner.
4. Self-reported "user" field from the request body — a label only, prefixed
   so it can never collide with a real tailscale login.
"""

import asyncio
import json
import time

TS_LOGIN_HEADER = "Tailscale-User-Login"
LOCAL_USER = "local"

# Self-declared client class. A coding agent (Claude Code / Codex handing a
# sub-task to the local model instead of to a paid one) sends
# `X-DS4-Client: agent` and is scheduled as a separate, deliberately
# worse-served identity: battery-gated even when local, near-zero queue depth,
# low stride weight. The header needs no authentication because claiming it can
# only DOWNGRADE your own service -- there is nothing to gain by lying, and a
# remote agent honestly declaring itself is exactly what we want. No header at
# all means interactive, i.e. today's behavior for every existing client.
CLIENT_HEADER = "X-DS4-Client"
AGENT_CLASS = "agent"
INTERACTIVE_CLASS = "interactive"
# Suffix gives agent traffic its own scheduler bucket and usage-log identity
# while keeping it traceable to the human whose machine it runs on.
AGENT_SUFFIX = "#agent"


def client_class(request) -> str:
    """Return the self-declared client class ('agent' or 'interactive')."""
    if request.headers.get(CLIENT_HEADER, "").strip().lower() == AGENT_CLASS:
        return AGENT_CLASS
    return INTERACTIVE_CLASS

_whois_cache: dict[str, tuple[float, str | None]] = {}
_WHOIS_TTL_S = 300


async def _whois(ip: str) -> str | None:
    hit = _whois_cache.get(ip)
    if hit and time.time() - hit[0] < _WHOIS_TTL_S:
        return hit[1]
    login = None
    try:
        proc = await asyncio.create_subprocess_exec(
            "tailscale", "whois", "--json", ip,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
        )
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=5)
        login = json.loads(out).get("UserProfile", {}).get("LoginName")
    except Exception:
        pass
    _whois_cache[ip] = (time.time(), login)
    return login


async def identify(request, body_user: str | None = None) -> tuple[str, str]:
    """Return (login, source)."""
    login = request.headers.get(TS_LOGIN_HEADER)
    if login:
        return login, "header"
    fwd = request.headers.get("X-Forwarded-For")
    if fwd:
        ip = fwd.split(",")[0].strip()
        login = await _whois(ip)
        if login:
            return login, "whois"
    elif request.remote in ("127.0.0.1", "::1"):
        return LOCAL_USER, "loopback"
    if body_user:
        return f"claimed:{body_user}", "self-reported"
    return f"ip:{request.remote}", "peer-ip"
