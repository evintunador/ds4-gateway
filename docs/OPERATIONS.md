# Operations runbook

## Topology

| Component | Where | Notes |
|---|---|---|
| gateway | 127.0.0.1:9001 (blue) or :9002 (green) | one active at a time; find it with `ds4ctl status` or `tailscale serve status` |
| ds4-server | 127.0.0.1:8001 (red) or :8002 (yellow) | supervised/adopted by the gateway — never start by hand |
| tailscale serve | `https://<machine>.<tailnet>.ts.net` → active gateway | persists across reboots on its own |
| releases | `~/srv/ds4-gateway-deploy/releases/<ts>-<sha>/` | `live` = serving now, `current` = boots (promote-gated) |
| shared state | `~/.local/state/ds4-gateway/` | state.json, pidfiles, weights.json, usage.jsonl, kv-<port>/, benchmarks/ |
| logs | `<release>/logs/gateway.log`, `<release>/logs/ds4-server.log` | per-release |

**After a reboot** — if the LaunchDaemon is installed, nothing: it runs
`current/tools/boot.sh`, which starts the promoted release in the blue slot
(:9001) and re-points tailscale serve at it. Until the daemon is installed
(`ds4ctl install-daemon` prints the sudo commands; it is deliberately never
installed automatically), start manually:

```sh
~/srv/ds4-gateway-deploy/current/tools/boot.sh   # or from the repo checkout
```

Check with `bin/ds4ctl status`. Note the daemon restarts a crashed gateway at
most every 5 minutes (ThrottleInterval) and only on crash — a clean watchdog
exit or `launchctl bootout` stays down.

## Sleep settings

The API dies if the Mac sleeps. Required once: `sudo pmset -c sleep 0`
(never sleep on AC; battery behavior untouched). Lid closed still sleeps
without an external display — that requires `pmset disablesleep 1`
(sledgehammer; not recommended).

## Everyday controls

```sh
bin/ds4ctl status         # power / gate / backend / queues
bin/ds4ctl off            # stop model, free ~81GB (gaming mode)
bin/ds4ctl off --for 2h   # ...with auto-relaunch
bin/ds4ctl on             # reload now (takes a bit; first requests page weights in)
```

## Dynamic lane admission

With `[admission] enabled = true`, `ds4ctl status` grows a line like:

```
admission  3/4 lanes  budget 20400MB  footprint 6417MB  telemetry ok
```

The gateway polls the engine's `GET /v1/slots` telemetry and varies the
admitted concurrent lanes between 1 and `[scheduler] capacity` (now a
ceiling), budgeting against `budget_fraction x [watchdog]
model_footprint_mb`. Long conversations shrink admission automatically;
extra requests queue exactly as at static capacity. Retune by editing the
watchdog limit and redeploying — the policy re-reads it live.

Degraded states: `telemetry FAILING(n)` (transient poll failures; drops to
1 lane after 3 in a row) and `fallback: engine has no /v1/slots` (the
running engine build predates the endpoint; 1 lane deterministically —
swap the model to a fork build with `/v1/slots` before or right after
deploying an admission-enabled gateway). Rollback levers: `enabled =
false` restores static capacity; `capacity = 1` restores serial.

## Local model as a coding-agent subagent

Lets Claude Code / Codex hand small sub-tasks to this machine instead of
spending API quota. Register once, globally — no per-repo config:

```
claude mcp add --scope user ds4 -- python3 ~/repos/evintunador/ds4-gateway/tools/ds4_mcp.py
```

Two tools appear in every repo: `ds4_ask` (one-shot: summarize a log, extract
facts, classify a list) and `ds4_explore` (a read-only Codex agent loop over a
directory, answering "where is X defined"-type questions). Both send
`X-DS4-Client: agent`, so they are battery-gated, weighted below every human,
and shed rather than queued. See DESIGN.md "The agent client class".

Nothing on the client needs to know this machine's capacity: agents dispatch
blind, and whatever doesn't fit is rejected in milliseconds with instructions
to fall back to their own model. A 20-way fan-out self-limits to whatever
`[admission]` currently allows.

Knobs live in `[agent]` in `config.toml`. To let agents run on battery too, set
`battery_gated = false`. To stop agent dispatch entirely without touching
anything else, set `max_queued = 0` and `weight` very low, or drop their weight
live: `ds4ctl weights "<login>#agent" 0.01`.

Watch it: agent traffic is logged under `<login>#agent` in `usage.jsonl`, so
`ds4ctl usage` separates it from your own. Frequent `queue_full` for that
identity is the design working, not an incident.

Env overrides for the MCP server: `DS4_GATEWAY_URL` (default: probe 9001 then
9002), `DS4_MODEL`, `DS4_TIMEOUT_S`, `DS4_CONTEXT_WINDOW`.

`ds4_explore` needs the `codex` CLI on PATH. Codex >= 0.145 removed
`wire_api = "chat"`, so the provider is configured with
`wire_api = "responses"` against ds4-server's `/v1/responses`; if a future
Codex release changes that again, `ds4_explore` fails at config load with a
clear message and `ds4_ask` is unaffected.

## Onboarding a friend

1. Send a tailnet invite; they install Tailscale and join.
2. They point any OpenAI-compatible SDK at
   `https://<machine>.<tailnet>.ts.net/v1` — any non-empty API key string
   works (identity comes from Tailscale, not the key).
3. Optionally add a fairness weight under `[scheduler.weights]` in
   `config.toml` (key = their tailscale login, e.g. `"alice@github" = 2`)
   and restart the gateway.

## Sharing a chat UI on the local wifi

For people physically nearby who are NOT on the tailnet (a coworking space,
a hackathon table, guests at home):

```sh
bin/ds4ctl share                     # open to everyone on this wifi
bin/ds4ctl share --code sesame       # require an access code
bin/ds4ctl share --port 8080 --name ds4   # defaults shown
```

It prints the links to hand out: `http://ds4.local:8080` (Bonjour,
advertised while the tool runs and re-registered when the network/IP
changes), `http://<hostname>.local:8080`, and the raw `http://<ip>:8080`
(the one that always works on Android — mDNS in Android browsers is
unreliable). Guests get a self-contained streaming chat page; nothing is
installed on their device and no external assets are loaded. Ctrl-C stops
sharing instantly; the gateway itself is untouched.

How it holds the security model together (see DESIGN.md "Identity model"):
the gateway keeps binding 127.0.0.1 — `tools/wifi_share.py` is a separate
LAN-bound front door that proxies ONLY `POST /v1/chat/completions` and
`GET /v1/models` to the gateway over loopback. It builds proxy headers from
scratch (guest-supplied `Tailscale-User-Login` / `X-DS4-Client` /
`X-Forwarded-For` are dropped, so guests cannot impersonate the owner or
tailnet users) and stamps each guest `wifi:<their LAN IP>`: a normal
non-owner identity — default fairness weight 1, per-device queue caps, and
battery-gated like any other non-owner, so a room full of guests cannot
drain the battery. `/admin/*` and `/v1/slots` are not reachable through it.
`usage.jsonl` and `ds4ctl stats` show guests under `wifi:<ip>`.

Caveats: anyone on the wifi can chat unless you set `--code` (worth doing
on networks you don't control); guests share the same serial backend and
queue behind tailnet users of equal weight; AP/client isolation on some
guest networks blocks device-to-device traffic entirely — nothing to be
done about that from here.

## Deploys and swaps (stage 2)

```sh
bin/ds4ctl deploy          # blue/green: ship committed HEAD to the inactive color
bin/ds4ctl deploy --release ~/srv/ds4-gateway-deploy/releases/<dir>   # rollback
bin/ds4ctl swap-model      # red/yellow: two-phase model swap (edit config.toml first)
bin/ds4ctl promote         # make the live release the boot version (manual by design)
```

Release layout under `~/srv/ds4-gateway-deploy/`: `releases/<ts>-<sha>/`
(full checkouts with their own venvs), `live` -> what serves traffic now,
`current` -> what the LaunchDaemon will boot (moves ONLY on promote).
A deploy that fails health checks leaves the old gateway untouched.

## DSpark speculative decoding mode

`config.toml [model]` selects between two engine modes (see the comments
there for the mechanics and the revert path):

- **DSpark mode** (2026-08-04): upstream engine (`~/repos/evintunador/ds4-dspark`, branch
  `dspark-serve` of the ds4_custom repo at upstream b7e9f00) plus the
  DeepSeek-released DSpark drafter
  (`~/models/ds4-gguf-0731/DeepSeek-V4-Flash-DSpark-support.gguf`, 5.6GB).
  Single resident slot, no lane batching, no `/v1/slots` (admission
  deterministically allows 1 lane). Speculation engages only on
  `temperature<=0` requests; `tools/ds4_mcp.py` sends temperature 0.
  Measured (AC, power 100, ABBA, b=1): +12% short / +15% at 16k depth on
  nothink code-gen; +4%/+10% on default thinking traffic; 2.6x at --power 20.
  Under 4 concurrent streams DSpark serializes: aggregate is ~9% behind
  multi-lane batching at short ctx, ~8% AHEAD at 16k depth (MoE routing
  defeats batching's weight-read amortization there).
- **Multi-lane mode**: the `ds4_custom` multi-session fork -- 4 batched
  lanes, dynamic admission via `/v1/slots`, no speculation.

Switching modes = edit `config.toml` as commented, then
`bin/ds4ctl swap-model` (do it on AC: it holds two 81GB mmaps briefly).
Engine-side acceptance telemetry: run the backend with `DS4_DSPARK_STATS=1`
and read `DSpark stats ... accept_rate=` lines from the model log.

Engine branch `dspark-serve` extensions on top of upstream b7e9f00:
`GET /v1/slots` admission telemetry (classic-mode flavor: batching false,
lane_cap 1, per-slot depth + comp-KV bytes + live footprint — the gateway's
admission panel shows real numbers again instead of the 404 fallback), and
`--dspark-sampling` (exact speculative sampling for temperature>0 requests;
per-seed bitwise identical to plain sampling, validated over 150 seeds —
pure speedup). Kill switch for all speculation: env `DS4_MTP_SPEC_DISABLE`
on the backend, or remove the flags and swap.

## Usage, weights, benchmarks (stage 3.5)

```sh
bin/ds4ctl stats --days 7        # peak hours, tokens per user (content-free)
bin/ds4ctl weights               # show fairness weights
bin/ds4ctl weights alice@github 2    # set live, persists across restarts
bin/ds4ctl weights alice@github --clear
bin/ds4ctl bench                 # runtime benchmark; saves JSON under state_dir/benchmarks/
```

Runtime weight changes persist in `state_dir/weights.json` and shadow
`config.toml` values until cleared.

## Simulating conditions on a live gateway

```sh
# pretend to be on battery at 50% (remote users get 503s; owner unaffected)
curl -X POST 127.0.0.1:9001/admin/power_override \
  -d '{"on_ac": false, "percent": 50}'
curl -X POST 127.0.0.1:9001/admin/power_override -d '{"clear": true}'
```

## Load / stress testing

```sh
uv run python tools/simulate.py --duration 60 --users 3 --report-every 10
```

Simulated identities work by setting the `Tailscale-User-Login` header
directly, which the gateway trusts from loopback. This means the simulator
must run ON this machine against `127.0.0.1:9001` — pointed at the public
ts.net URL, tailscale serve overwrites the header and all traffic becomes
"you". Keep rates gentle against the real model (it is serial); the mock
backend (`tests/mock_backend.py`) is the right target for high-rate runs.

## KV disk cache

Enabled via `--kv-disk-dir` in `[model].args` (256GB budget, per-port dirs
under the state dir so swap-overlapping instances never share one). To purge
all conversation-derived state from disk:

```sh
bin/ds4ctl off && rm -rf ~/.local/state/ds4-gateway/kv-* && bin/ds4ctl on
```

## Emergency stops

```sh
bin/ds4ctl off                      # stop the model, keep gateway up (clean 503s)
tailscale serve reset               # unpublish from the tailnet entirely
pkill -f "python -m ds4gateway"     # kill gateway (also stops ds4-server via cleanup)
pkill -f ds4-server                 # last resort if a model process is orphaned
```
