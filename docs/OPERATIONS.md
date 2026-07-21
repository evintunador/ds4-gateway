# Operations runbook

## Topology

| Component | Where | Notes |
|---|---|---|
| gateway | 127.0.0.1:9001 (blue) or :9002 (green) | one active at a time; find it with `ds4ctl status` or `tailscale serve status` |
| ds4-server | 127.0.0.1:8001 (red) or :8002 (yellow) | supervised/adopted by the gateway — never start by hand |
| tailscale serve | `https://<machine>.<tailnet>.ts.net` → active gateway | persists across reboots on its own |
| releases | `~/dev/ds4-gateway-deploy/releases/<ts>-<sha>/` | `live` = serving now, `current` = boots (promote-gated) |
| shared state | `~/.local/state/ds4-gateway/` | state.json, pidfiles, weights.json, usage.jsonl, kv-<port>/, benchmarks/ |
| logs | `<release>/logs/gateway.log`, `<release>/logs/ds4-server.log` | per-release |

**After a reboot** — if the LaunchDaemon is installed, nothing: it runs
`current/tools/boot.sh`, which starts the promoted release in the blue slot
(:9001) and re-points tailscale serve at it. Until the daemon is installed
(`ds4ctl install-daemon` prints the sudo commands; it is deliberately never
installed automatically), start manually:

```sh
~/dev/ds4-gateway-deploy/current/tools/boot.sh   # or from the repo checkout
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

## Onboarding a friend

1. Send a tailnet invite; they install Tailscale and join.
2. They point any OpenAI-compatible SDK at
   `https://<machine>.<tailnet>.ts.net/v1` — any non-empty API key string
   works (identity comes from Tailscale, not the key).
3. Optionally add a fairness weight under `[scheduler.weights]` in
   `config.toml` (key = their tailscale login, e.g. `"alice@github" = 2`)
   and restart the gateway.

## Deploys and swaps (stage 2)

```sh
bin/ds4ctl deploy          # blue/green: ship committed HEAD to the inactive color
bin/ds4ctl deploy --release ~/dev/ds4-gateway-deploy/releases/<dir>   # rollback
bin/ds4ctl swap-model      # red/yellow: two-phase model swap (edit config.toml first)
bin/ds4ctl promote         # make the live release the boot version (manual by design)
```

Release layout under `~/dev/ds4-gateway-deploy/`: `releases/<ts>-<sha>/`
(full checkouts with their own venvs), `live` -> what serves traffic now,
`current` -> what the LaunchDaemon will boot (moves ONLY on promote).
A deploy that fails health checks leaves the old gateway untouched.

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
