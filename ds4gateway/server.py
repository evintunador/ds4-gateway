"""The gateway HTTP server: gating, fairness, and streaming proxy to ds4-server.

Request flow for /v1/*:
  identify user + client class -> manual-disable gate -> power gate (the
  interactive owner bypasses; agent clients never do) -> fair-scheduler turn
  -> proxy (streaming) to the active ds4-server.

Admin API (/admin/*) is allowed for the owner's tailscale login, or for bare
loopback connections (ds4ctl, local curl). Non-owner tailnet users are denied.

Clients that declare `X-DS4-Client: agent` (see identity.py) are shed rather
than queued whenever the local model can't serve them promptly, and every
rejection tells the calling agent -- in the error body it will actually read --
to fall back to its own cloud model instead of retrying. The gateway never
proxies to a paid API itself: that would put API credentials inside a service
tailnet users can reach, and the caller already has cloud access anyway.
"""

import asyncio
import hashlib
import json
import os
import signal
import time
from pathlib import Path

import aiohttp
from aiohttp import web

from .admission import AdmissionPolicy
from .backend import ModelManager
from .identity import (AGENT_CLASS, AGENT_SUFFIX, TS_LOGIN_HEADER,
                       client_class, identify)
from .metrics import INFERENCE_PATHS, UsageLog
from .power import PowerMonitor, PowerState
from .scheduler import FairScheduler, QueueFull, QueueTimeout
from .watchdog import Watchdog

_FORWARD_REQ_HEADERS = {"content-type", "accept"}
_SKIP_RESP_HEADERS = {"transfer-encoding", "connection", "content-length",
                      "content-encoding", "x-ds4-slot"}


def _convo_key(parsed) -> str | None:
    """Return a stable, non-persisted identity for backend slot affinity."""
    if not isinstance(parsed, dict):
        return None

    # Responses conversations provide a stronger identity than replayed
    # input.  `previous_response_id` is also useful for excluding concurrent
    # branches from the same parent response when no conversation is present.
    conversation = parsed.get("conversation") or parsed.get("conversation_id")
    if isinstance(conversation, dict):
        conversation = conversation.get("id")
    if isinstance(conversation, str) and conversation:
        source = {"responses_conversation": conversation}
        canonical = json.dumps(source, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode()).hexdigest()[:16]
    previous = parsed.get("previous_response_id")
    if isinstance(previous, str) and previous:
        source = {"previous_response_id": previous}
        canonical = json.dumps(source, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode()).hexdigest()[:16]

    msgs = parsed.get("messages")
    if not isinstance(msgs, list):
        msgs = parsed.get("input")
    if not isinstance(msgs, list) or not msgs:
        return None

    system = []
    if parsed.get("system") is not None:
        system.append({"role": "system", "content": parsed["system"]})
    first_user = None
    for msg in msgs:
        if not isinstance(msg, dict):
            continue
        role = msg.get("role")
        if role == "user":
            first_user = msg.get("content")
            break
        if role in ("system", "developer"):
            system.append({"role": role, "content": msg.get("content")})
    if first_user is None:
        return None
    opening = {"system": system, "first_user": first_user}
    canonical = json.dumps(opening, sort_keys=True, separators=(",", ":"),
                           default=str)[:4096]
    return hashlib.sha256(canonical.encode()).hexdigest()[:16]


def _scheduler_from_config(cfg) -> FairScheduler:
    return FairScheduler(
        weights=cfg.get("scheduler", "weights", default={}),
        default_weight=cfg.get("scheduler", "default_weight", default=1),
        sticky_extra_turns=cfg.get("scheduler", "sticky_extra_turns", default=2),
        max_queued_per_user=cfg.get("scheduler", "max_queued_per_user", default=4),
        queue_timeout_s=cfg.get("scheduler", "queue_timeout_s", default=600),
        affinity_extra_turns=cfg.get("scheduler", "affinity_extra_turns", default=2),
        capacity=cfg.get("scheduler", "capacity", default=1),
    )


def _error(status: int, code: str, message: str, **extra) -> web.Response:
    body = {"error": {"message": message, "type": "gateway_error", "code": code, **extra}}
    return web.json_response(body, status=status)


# Appended to every rejection sent to an agent client. This string is the
# highest-compliance place in the whole system to put dispatch policy: it
# arrives in the model's context at the exact moment it is deciding what to do
# next, unlike a CLAUDE.md loaded tens of thousands of tokens earlier. Say
# "don't retry" explicitly -- 429 conventionally invites one, and a retry loop
# against a busy laptop is the failure mode this whole class exists to prevent.
AGENT_FALLBACK_HINT = (
    "The local model is not available for this request. Do NOT retry it and do "
    "NOT wait for capacity: run this sub-task on your own (cloud) model "
    "instead, exactly as you would have if the local model did not exist.")
LANES_FREE_HEADER = "X-DS4-Lanes-Free"


class Gateway:
    def __init__(self, cfg):
        self.cfg = cfg
        self.owner = cfg.get("owner", "login")
        self.color = cfg.get("gateway", "color", default="blue")
        run_dir = Path(cfg.get("gateway", "state_dir",
                               default="~/.local/state/ds4-gateway")).expanduser()
        run_dir.mkdir(parents=True, exist_ok=True)
        self.power = PowerMonitor(
            min_battery_percent=cfg.get("power", "min_battery_percent", default=80),
            poll_interval_s=cfg.get("power", "poll_interval_s", default=10),
        )
        self.model = ModelManager(cfg, run_dir)
        self.sched = _scheduler_from_config(cfg)
        # [agent] policy for self-declared coding-agent clients. Defaults are
        # chosen so that omitting the section entirely still yields sane
        # shedding rather than accidentally treating agents as interactive.
        self.agent_weight = cfg.get("agent", "weight", default=0.1)
        self.agent_max_queued = cfg.get("agent", "max_queued", default=1)
        self.agent_queue_timeout_s = cfg.get("agent", "queue_timeout_s", default=15)
        self.agent_battery_gated = cfg.get("agent", "battery_gated", default=True)
        self.watchdog = Watchdog(
            self,
            interval_s=cfg.get("watchdog", "interval_s", default=30),
            gateway_rss_mb=cfg.get("watchdog", "gateway_rss_mb", default=2048),
            model_footprint_mb=cfg.get("watchdog", "model_footprint_mb",
                                       default=60000),
        )
        # absence of [admission] (or enabled=false) preserves today's static
        # capacity behavior exactly -- this is the rollback lever
        self.admission = None
        if cfg.get("admission", "enabled", default=False):
            self.admission = AdmissionPolicy(
                self,
                poll_interval_s=cfg.get("admission", "poll_interval_s", default=5),
                budget_fraction=cfg.get("admission", "budget_fraction", default=0.85),
                slot_seed_mb=cfg.get("admission", "slot_seed_mb", default=600),
                lane_reserve_min_mb=cfg.get("admission", "lane_reserve_min_mb",
                                            default=1024),
            )
            self.sched.capacity_fn = lambda: self.admission.allowed
        self.usage = UsageLog(
            run_dir / "usage.jsonl",
            enabled=cfg.get("metrics", "enabled", default=True))
        self.run_dir = run_dir
        self._load_weight_overrides()
        self.session: aiohttp.ClientSession | None = None
        self.started_at = time.time()
        self._bg: list[asyncio.Task] = []
        self._swap_task: asyncio.Task | None = None

    def _load_weight_overrides(self):
        self._weight_overrides = {}
        try:
            self._weight_overrides = json.loads(
                (self.run_dir / "weights.json").read_text())
            self.sched.weights.update(self._weight_overrides)
        except (OSError, ValueError):
            pass

    # ---- app wiring ------------------------------------------------------

    def build_app(self) -> web.Application:
        app = web.Application()
        app.router.add_get("/admin/status", self.h_status)
        app.router.add_post("/admin/on", self.h_on)
        app.router.add_post("/admin/off", self.h_off)
        app.router.add_post("/admin/power_override", self.h_power_override)
        app.router.add_post("/admin/model_swap", self.h_model_swap)
        app.router.add_post("/admin/shutdown", self.h_shutdown)
        app.router.add_get("/admin/weights", self.h_weights)
        app.router.add_post("/admin/weights", self.h_weights)
        app.router.add_route("*", "/{path:.*}", self.h_proxy)
        app.on_startup.append(self._startup)
        app.on_cleanup.append(self._cleanup)
        return app

    async def _startup(self, app):
        # sock_read must outlast the slowest real cold prefill: either a huge
        # first message, or an old conversation whose KV fell out of the
        # 256GB disk cache. Measured single-stream rate decays with depth and
        # was still ~115 tok/s at ~128k under contention (see DESIGN.md); at
        # 90% of --ctx (943718 tok) that's ~8207s. No data exists past 136k
        # tokens (the rate was still slowly decaying there, not flattened),
        # so this is an extrapolation with margin, not a measurement — revisit
        # once real large-context traffic gives an actual data point.
        self.session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=None, sock_read=14400))
        self._bg.append(asyncio.create_task(self.power.run()))
        self._bg.append(asyncio.create_task(self.watchdog.run()))
        if self.admission:
            self._bg.append(asyncio.create_task(self.admission.run()))
        self._bg.append(asyncio.create_task(self._model_startup()))

    async def _model_startup(self):
        try:
            await self.model.startup(
                autostart=self.cfg.get("model", "autostart", default=True))
        except Exception as e:
            print(f"[gateway] model startup failed: {e}")

    async def _cleanup(self, app):
        for t in self._bg:
            t.cancel()
        if self.session:
            await self.session.close()
        await self.model.shutdown_cleanup()

    # ---- admin -----------------------------------------------------------

    def _admin_allowed(self, request: web.Request) -> bool:
        if request.headers.get(TS_LOGIN_HEADER) == self.owner:
            return True
        return (request.remote in ("127.0.0.1", "::1")
                and TS_LOGIN_HEADER not in request.headers
                and "X-Forwarded-For" not in request.headers)

    async def h_status(self, request):
        if not self._admin_allowed(request):
            return _error(403, "forbidden", "admin access is owner-only")
        p = self.power.effective()
        return web.json_response({
            "color": self.color,
            "port": self.cfg.get("gateway", "port", default=9001),
            "uptime_s": round(time.time() - self.started_at, 1),
            "power": {"on_ac": p.on_ac, "percent": p.percent,
                      "serving_allowed": self.power.serving_allowed,
                      "override_active": self.power.override is not None,
                      "min_battery_percent": self.power.min_percent},
            "backend": self.model.info(),
            "scheduler": self.sched.status(),
            "watchdog": self.watchdog.info(),
            "admission": self.admission.info() if self.admission else {"enabled": False},
            "owner": self.owner,
            "state_dir": str(self.run_dir),
            "usage_log": str(self.usage.path),
        })

    async def h_weights(self, request):
        if not self._admin_allowed(request):
            return _error(403, "forbidden", "admin access is owner-only")
        if request.method == "POST":
            data = await request.json()
            login = data["login"]
            if data.get("clear"):
                self._weight_overrides.pop(login, None)
                cfg_w = self.cfg.get("scheduler", "weights", default={}).get(login)
                if cfg_w is not None:
                    self.sched.weights[login] = cfg_w
                else:
                    self.sched.weights.pop(login, None)
            else:
                w = float(data["weight"])
                self._weight_overrides[login] = w
                self.sched.weights[login] = w
            try:
                (self.run_dir / "weights.json").write_text(
                    json.dumps(self._weight_overrides))
            except OSError:
                pass
        return web.json_response({"weights": self.sched.weights,
                                  "overrides": self._weight_overrides,
                                  "default": self.sched.default_weight})

    async def h_on(self, request):
        if not self._admin_allowed(request):
            return _error(403, "forbidden", "admin access is owner-only")
        try:
            await self.model.enable()
        except Exception as e:
            return _error(500, "start_failed", str(e))
        return web.json_response({"ok": True, "backend": self.model.info()})

    async def h_off(self, request):
        if not self._admin_allowed(request):
            return _error(403, "forbidden", "admin access is owner-only")
        duration = None
        if request.can_read_body:
            try:
                duration = (await request.json()).get("duration_s")
            except ValueError:
                pass
        try:
            await self.model.disable(duration)
        except RuntimeError as e:
            return _error(409, "busy", str(e))
        self.sched.clear_slot_affinity()
        return web.json_response({"ok": True, "backend": self.model.info()})

    async def h_power_override(self, request):
        if not self._admin_allowed(request):
            return _error(403, "forbidden", "admin access is owner-only")
        data = await request.json()
        if data.get("clear"):
            self.power.override = None
        else:
            self.power.override = PowerState(
                on_ac=bool(data["on_ac"]), percent=int(data["percent"]),
                read_at=time.time())
        return web.json_response({"ok": True, "serving_allowed": self.power.serving_allowed})

    async def h_model_swap(self, request):
        if not self._admin_allowed(request):
            return _error(403, "forbidden", "admin access is owner-only")
        if self._swap_task and not self._swap_task.done():
            return _error(409, "swap_in_progress", self.model.swap_state or "swap running")
        if self.model.swap_state and self.model.swap_state.startswith("FAILED"):
            self.model.swap_state = None  # allow retry after a failed swap
        try:
            self._swap_task = asyncio.create_task(self.model.swap(self.sched))
        except RuntimeError as e:
            return _error(409, "swap_rejected", str(e))
        return web.json_response({"ok": True,
                                  "note": "swap started; poll /admin/status"})

    async def h_shutdown(self, request):
        """Graceful exit for blue/green handoff: drain, optionally keep the model."""
        if not self._admin_allowed(request):
            return _error(403, "forbidden", "admin access is owner-only")
        keep_model = True
        if request.can_read_body:
            try:
                keep_model = (await request.json()).get("keep_model", True)
            except ValueError:
                pass
        if keep_model:
            self.model.release()
        asyncio.create_task(self._exit_soon())
        return web.json_response({"ok": True, "keep_model": keep_model})

    async def _exit_soon(self):
        deadline = time.time() + 60
        while time.time() < deadline:
            s = self.sched.status()
            if not s["active"] and not s["queued"]:
                break
            await asyncio.sleep(0.5)
        print(f"[gateway] {self.color} exiting after graceful drain")
        os.kill(os.getpid(), signal.SIGTERM)

    # ---- proxy -----------------------------------------------------------

    async def h_proxy(self, request: web.Request):
        arrived = time.time()
        body = await request.read()
        body_user = None
        parsed = None
        if body:
            try:
                parsed = json.loads(body)
                if isinstance(parsed, dict):
                    body_user = parsed.get("user")
            except ValueError:
                pass
        login, source = await identify(request, body_user)
        is_owner = login == self.owner or source == "loopback"
        is_agent = client_class(request) == AGENT_CLASS
        # Agent traffic queues, is weighted, and is logged under its own
        # identity so a fan-out from the owner's laptop can never crowd out the
        # owner's own interactive session (or a tailnet user's).
        sched_user = f"{login}{AGENT_SUFFIX}" if is_agent else login
        if is_agent:
            self.sched.ensure_weight(sched_user, self.agent_weight)
        is_inference = request.path in INFERENCE_PATHS and request.method == "POST"

        def rejected(status, code, message, **extra):
            if is_inference:
                self.usage.record(user=sched_user, path=request.path,
                                  status=status, code=code,
                                  client=AGENT_CLASS if is_agent else None)
            if is_agent:
                message = f"{message} -- {AGENT_FALLBACK_HINT}"
                extra["action"] = "fallback_to_your_own_model"
            resp = _error(status, code, message, **extra)
            resp.headers[LANES_FREE_HEADER] = str(self.sched.free_lanes())
            return resp

        if self.model.disabled:
            extra = {}
            if self.model.disabled_until:
                extra["resumes_at_epoch"] = self.model.disabled_until
            return rejected(503, "manually_disabled",
                            "the model server is manually disabled", **extra)
        # The owner bypasses the power gate when driving the model directly,
        # but NOT when a coding agent on the owner's own machine is dispatching
        # background work: `identify` resolves every bare loopback caller to
        # the owner, so without this an unattended 20-way fan-out would run the
        # laptop flat on battery. This is the gap that motivated the class.
        if (not is_owner or (is_agent and self.agent_battery_gated)) \
                and not self.power.serving_allowed:
            p = self.power.effective()
            return rejected(
                503, "battery_gated",
                f"server is available only on AC power with battery >= "
                f"{self.power.min_percent}% (currently "
                f"{'AC' if p.on_ac else 'battery'}, {p.percent}%); try again later")
        if self.model.active.state == "starting":
            return rejected(503, "model_loading", "model is loading; try again shortly")
        if self.model.active.state != "running":
            return rejected(503, "model_stopped", "model server is not running")

        convo_key = _convo_key(parsed) if is_inference else None
        try:
            lease = await self.sched.acquire(
                sched_user, convo_key,
                max_queued=self.agent_max_queued if is_agent else None,
                timeout=self.agent_queue_timeout_s if is_agent else None)
        except QueueFull:
            return rejected(429, "queue_full",
                            f"user '{sched_user}' already has the maximum number of queued requests")
        except QueueTimeout:
            return rejected(504, "queue_timeout", "request timed out waiting for a turn")
        wait_s = time.time() - arrived
        try:
            return await self._forward(request, body, sched_user, arrived,
                                       wait_s, convo_key)
        finally:
            self.sched.release(lease)

    async def _forward(self, request: web.Request, body: bytes,
                       login: str = "?", arrived: float | None = None,
                       wait_s: float = 0.0, convo_key: str | None = None):
        # resolve the active backend at dispatch time — a red/yellow swap may
        # have flipped the pointer while this request was queued
        url = self.model.active.base_url + request.path_qs
        headers = {k: v for k, v in request.headers.items()
                   if k.lower() in _FORWARD_REQ_HEADERS}
        is_inference = request.path in INFERENCE_PATHS and request.method == "POST"
        arrived = arrived or time.time()
        t0 = time.time()
        ttft = None
        buf = b""
        sse_chunks = 0
        is_sse = False
        try:
            async with self.session.request(
                    request.method, url, headers=headers,
                    data=body if body else None) as upstream:
                is_sse = "text/event-stream" in upstream.headers.get("Content-Type", "")
                slot_hdr = upstream.headers.get("X-DS4-Slot")
                if convo_key and slot_hdr is not None and upstream.status == 200:
                    try:
                        self.sched.note_slot(int(slot_hdr), convo_key)
                    except ValueError:
                        pass
                resp = web.StreamResponse(status=upstream.status)
                for k, v in upstream.headers.items():
                    if k.lower() not in _SKIP_RESP_HEADERS:
                        resp.headers[k] = v
                # free capacity, piggybacked on work the caller was already
                # doing: an agent wrapper can surface "N lanes free" without a
                # second round trip, and nobody has to poll /admin/status to
                # decide whether to dispatch (which would be check-then-act
                # anyway -- the shed path above is the real control loop)
                resp.headers[LANES_FREE_HEADER] = str(self.sched.free_lanes())
                await resp.prepare(request)
                async for chunk in upstream.content.iter_any():
                    if ttft is None:
                        ttft = time.time() - t0
                    if is_inference:
                        if is_sse:
                            sse_chunks += chunk.count(b'"chat.completion.chunk"')
                        elif len(buf) < 262144:
                            buf += chunk
                    await resp.write(chunk)
                await resp.write_eof()
                if is_inference:
                    self._record_usage(request.path, login, upstream.status,
                                       arrived, wait_s, ttft, is_sse, buf, sse_chunks)
                return resp
        except (asyncio.CancelledError, ConnectionResetError) as e:
            # This branch MUST precede the ClientError one. aiohttp's
            # ClientConnectionResetError subclasses BOTH ClientError and
            # ConnectionResetError (MRO: ClientConnectionResetError ->
            # ClientConnectionError -> ClientError -> ConnectionResetError), and
            # writing to a caller that hung up raises exactly that. Ordered the
            # other way round, every client disconnect is misfiled as an upstream
            # failure -- which is what the historical `upstream_error` rows with
            # multi-thousand-second latencies actually are, so those counts
            # overstate real backend failures.
            #
            # The exception type alone cannot tell the two apart, so discriminate
            # on the client transport: gone/closing means the caller walked away.
            client_gone = (request.transport is None
                           or request.transport.is_closing())
            if is_inference and client_gone:
                self.usage.record(user=login, path=request.path, status=499,
                                  code="client_disconnected",
                                  latency_s=round(time.time() - arrived, 3))
            if client_gone or isinstance(e, asyncio.CancelledError):
                raise  # never swallow cancellation
            # Genuine upstream reset with the caller still attached.
            if is_inference:
                self.usage.record(user=login, path=request.path, status=502,
                                  code="upstream_error",
                                  latency_s=round(time.time() - arrived, 3))
            return _error(502, "upstream_error", f"ds4-server request failed: {e}")
        except aiohttp.ClientError as e:
            if is_inference:
                self.usage.record(user=login, path=request.path, status=502,
                                  code="upstream_error",
                                  latency_s=round(time.time() - arrived, 3))
            return _error(502, "upstream_error", f"ds4-server request failed: {e}")

    def _record_usage(self, path, login, status, arrived, wait_s, ttft,
                      is_sse, buf, sse_chunks):
        pt = ct = None
        estimated = False
        if not is_sse and buf:
            try:
                u = json.loads(buf).get("usage") or {}
                pt = u.get("prompt_tokens", u.get("input_tokens"))
                ct = u.get("completion_tokens", u.get("output_tokens"))
            except (ValueError, AttributeError):
                pass
        elif is_sse and sse_chunks:
            ct = max(sse_chunks - 1, 0)  # final chunk carries no token
            estimated = True
        self.usage.record(
            user=login, path=path, status=status,
            latency_s=round(time.time() - arrived, 3),
            wait_s=round(wait_s, 3),
            ttft_s=round(ttft, 3) if ttft is not None else None,
            stream=is_sse, prompt_tokens=pt, completion_tokens=ct,
            estimated=estimated)
