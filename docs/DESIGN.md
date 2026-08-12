# Design rationale

Facts and decisions that shaped this codebase but are not visible in it.
Written for future maintainers (human or LLM) — read this before proposing
architectural changes.

## Hard constraints (verified 2026-07, machine: M5 Max, 128GB RAM)

1. **The model is 81GB; the machine has 128GB.** Two fully-resident copies
   cannot coexist. This kills naive blue/green at the model layer and is why
   the model swap plan ("red/yellow") uses ds4-server's `--ssd-streaming`
   mode: the incoming instance runs partially-resident during the switchover,
   then restarts fully resident after the old one exits (two-phase).
2. **ds4-server executes ONE request at a time.** Inference is serialized
   through a single graph worker (upstream README, "HTTP server" section);
   concurrent HTTP requests just queue internally. Therefore fairness lives
   in the gateway as weighted fair queuing (stride scheduling) — there is no
   point sending the backend more than one request at once, and the e2e suite
   asserts the gateway never does.
3. **ds4-server keeps ONE mutable KV prefix checkpoint.** Interleaving
   different users' conversations destroys prefix-cache reuse. That is what
   `sticky_extra_turns` is for: a user may take a couple of consecutive turns
   (only while others wait; bounded) before the scheduler rotates.
4. **ds4-server has no authentication.** It must only ever bind 127.0.0.1.
   All exposure goes through the gateway, which also binds 127.0.0.1 and is
   published tailnet-only via `tailscale serve`.
5. **ds4-server mmaps the GGUF**: it reports healthy within seconds but pages
   weights in lazily, so the first requests after a (re)start are slow.
   `--warm-weights` exists upstream if this matters.
6. **`cwd` must be the ds4 checkout** when spawning ds4-server (Metal shader
   files resolve relative to it). `backend.py` passes `cwd=ds4_dir` for this
   reason; do not "simplify" it away.
7. **ds4 has a global single-instance lock** (`/tmp/ds4.lock` by default;
   found the hard way during the first live swap). The gateway sets
   `DS4_LOCK_FILE` per port so the deliberate two-instance overlap of a
   red/yellow swap is allowed while accidental doubles stay blocked per port.

## Identity model

- `tailscale serve` injects `Tailscale-User-Login` on proxied requests. The
  header is trustworthy ONLY because the gateway binds loopback: the sole
  network path to it is through local tailscaled. If the bind address ever
  changes, this assumption breaks and the header becomes spoofable.
- One tailscale login covers all of a person's devices — that is the user
  identifier for fairness weights. The OpenAI `user` body field is
  self-reported and used only as a last-resort label (prefixed `claimed:`).
- Bare loopback connections with no forwarding headers are treated as the
  owner (that is how `ds4ctl` and local curl authenticate to `/admin/*`).

## Gate semantics (deliberate asymmetry)

| Condition | Non-owner | Owner (interactive) | Owner's coding agent | Model in RAM? |
|---|---|---|---|---|
| AC + battery >= 80% | served | served | served | yes |
| On battery / < 80% | 503 `battery_gated` | served | 503 `battery_gated` | **yes — never unloaded by the power gate** |
| `ds4ctl off` | 503 `manually_disabled` | 503 too | 503 too | **no — process stopped, ~81GB freed** |

The power gate exists to stop *other people* draining the owner's battery;
the owner still wants the model available off-charger, so it stays loaded.
Manual disable exists to reclaim RAM/GPU (gaming), so it fully stops the
process — for everyone. Disable state (including the `off --for 2h` resume
deadline) persists in `state.json` so a gateway restart mid-disable does not
surprise-reload the model.

### The agent client class (`X-DS4-Client: agent`)

Coding agents (Claude Code, Codex) dispatch sub-tasks here instead of spending
paid API quota. They declare themselves with `X-DS4-Client: agent` and are
scheduled as `<login>#agent` — a separate identity from the same human's
interactive traffic, with its own stride weight (0.1), queue depth (1), and
timeout (15s). See `[agent]` in `config.toml`.

Three decisions worth recording, because each has a tempting wrong answer:

**Agents are battery-gated even though they are the owner.** `identify()`
resolves every bare loopback caller to the owner, so an agent running on the
owner's own laptop inherited the owner's power-gate bypass. That made the
existing gate useless against exactly the traffic most likely to abuse it: a
20-way unattended fan-out at 3am on battery. The class splits "owner driving
the model" from "owner's machine running background work"; only the former
bypasses.

**Agents are shed, never told to check first.** The obvious design is an
endpoint agents poll before dispatching. It's wrong: check-then-act is racy,
costs a round trip per fan-out, and asks a language model to reason about lane
budgets it shouldn't know about. Instead agents fire blind and the gateway
rejects instantly when it can't serve, so a 20-way fan-out self-limits to
whatever `[admission]` currently allows and the rest fall back in
milliseconds — with no client-side knowledge of this machine. `max_queued = 0`
means "take a free lane or fail now" (the scheduler dispatches before applying
the depth limit, so a limit of 0 still serves an idle backend).

**The gateway never falls back to a paid API on the caller's behalf.** It would
put API credentials inside a service tailnet users can reach, turning every
future auth bug into a credit-theft bug; it would require translating between
Anthropic and OpenAI wire formats; and it would hide paid spend from the
agent's own transcript while conflating it with free local tokens in
`usage.jsonl`. The caller already has cloud access, so falling back on the
client side is free. The gateway's job is to say no clearly.

That "clearly" is load-bearing. Every rejection served to an agent has
`AGENT_FALLBACK_HINT` appended to the error message and
`action: "fallback_to_your_own_model"` in the body. A model-facing error string
is the highest-compliance place in the system to put dispatch policy: it lands
in the model's context at the moment of the decision, unlike a `CLAUDE.md` read
tens of thousands of tokens earlier. It says "do NOT retry" explicitly because
429 conventionally invites one.

Successful responses carry `X-DS4-Lanes-Free`, so a client can surface capacity
without a second request. It is a hint for humans reading logs, not a signal
anything is expected to gate on.

Note the header is unauthenticated on purpose: claiming it can only *downgrade*
your own service, so there is nothing to gain by lying, and a remote agent
honestly declaring itself is the behavior we want.

## Deployment policy (owner's explicit requirements)

- **The LaunchDaemon must not be loaded until the system is proven** (fear:
  a leaky/crashing build auto-starting at every boot).
- **Live switches never change what boots.** Blue/green (gateway) and
  red/yellow (model) flips affect only the running processes; the boot
  version changes only via an explicit manual promote step. A bad flip must
  not become the boot default.
- Blue/green applies to the gateway layer only (ports 9001/9002; the flip is
  re-pointing `tailscale serve`). The model layer is untouched during a
  gateway flip.

## How the switches work (stage 2)

- **Model survives gateway swaps.** ds4-server is spawned with
  `start_new_session=True` and a pidfile under the shared state dir
  (`[gateway].state_dir`, outside any release checkout). A starting gateway
  first tries to ADOPT a healthy running model (pidfile, then a `pgrep`
  fallback) before ever spawning one — that is the invariant that makes
  blue/green possible with an 81GB model. Old gateways exit via
  `/admin/shutdown {"keep_model": true}`, which drains the queue and skips
  the model-kill in cleanup.
- **The blue/green traffic flip is `tailscale serve --bg <port>`** — atomic
  at the front door. During the overlap window both gateways may briefly
  forward to the one serial backend (concurrency 2 instead of 1);
  ds4-server queues internally, so this is harmless.
- **Red/yellow flips take a scheduler-exclusive turn** (a `__swap__`
  pseudo-user acquires the serial slot), so no request ever straddles a
  backend switch — the lifecycle test asserts zero drops under load.
- **Swaps re-read config.toml at start**: edit the model file/args/binary
  first, then `ds4ctl swap-model`.
- `state.json` also records the live model port so an adopting gateway finds
  the model even when a past swap left it on the alt port.

## Boot and self-protection (stage 3)

- The LaunchDaemon executes `deploy-root/current/tools/boot.sh` — through
  the promote-gated symlink, so deploys/swaps NEVER change what boots.
  Boot is deterministic: blue slot :9001, serve re-pointed to match,
  whatever color was live pre-reboot.
- KeepAlive only on crash + 5-minute throttle: the owner's explicit fear is
  a bad build hot-looping an 81GB model load at startup.
- Watchdog (in-gateway): model dirty phys footprint over
  `[watchdog].model_footprint_mb` -> stop + persistent disable (recover with
  `ds4ctl on`); gateway RSS over its limit -> exit(70). Footprint, not ps
  rss: mmap'd weights are clean reclaimable pages (~130MB rss for an 81GB
  model), while KV/Metal buffers and real leaks are dirty footprint (~6GB
  healthy). The watchdog can fire while the model is still loading — that
  is intentional (runaway load) and the lifecycle test covers it.

## v2 roadmap notes (owner-confirmed facts)

- Decided 2026-07-17: the exo/MLX path is REJECTED — ds4's model-specific
  aggressive quant (81GB GGUF) is the only thing that fits Flash in 128GB
  (MLX 8-bit is 155GB; 2bit-DQ unvalidated). v2 is a ds4 fork at
  `~/repos/evintunador/ds4_custom` (`~/repos/antirez/ds4` stays pristine), two phases:
  - **Phase 1 (now): multiple in-RAM KV sessions**, serial decode kept.
    A pool of live `ds4_session` slots (each owns its own Metal graph/KV;
    engine already supports this) selected by prefix match; LRU slot spills
    to the existing disk kvstore. Interleaved users stop paying disk
    restore/re-prefill.
  - **Phase 2 (later): continuous batching.** batch>1 slows MoE per-request
    but does not meaningfully increase memory (MLA KV is small). Method:
    build inference test data from real Claude Code conversation points; one
    shared harness wraps every C kernel that lacks a batch dimension and
    asserts the B=1 kernel's outputs EXACTLY match the batched kernel for
    B=1..8 across data shuffles — numeric-tolerance parity only with the
    owner's explicit per-case approval.
  - **Phase 2 CPU groundwork SHIPPED 2026-07-18** on fork branch
    `continuous-batching` (worktree `~/repos/evintunador/ds4_custom-batching`; live
    service untouched, nothing merged or deployed). The harness above now
    exists: `ds4_batch_decode.inc` decomposes CPU decode into a 15-stage
    lane-batched driver mirroring the production layer code call-for-call;
    `tests/ds4_batch_parity.c` is the referee — determinism self-check,
    driver-equivalence vs the production B=1 path, per-stage bitwise
    lockstep for B=1..8 across lane shuffles, end-to-end logits equality —
    over 12 fixture lanes built from the owner's own Claude Code
    transcripts (gitignored; `tests/batch-fixtures/extract_fixtures.py`),
    with prefilled-KV state caching so a full run takes ~40s. Four batched
    kernel families landed, all bitwise-exact vs B=1 (B=8 vs the naive
    per-lane loop: q_proj 2.19x, kv_proj 5.2x, attn_out 1.81x, ffn_shared
    2.59x, logits 1.81x, moe_routed 1.13x — MoE's fused down-accumulator
    forces an order-preserving reduction, pinned with clang
    `fp reassociate(off)`, clang-only guarded). Aggregate CPU decode step:
    1.29x at B=8 (8.3 -> 10.6 tok/s), 1.33x at B=4, parity at B=1. The
    recipe that held everywhere: per-lane prequant into the lane's own
    scratch, walk weight rows once, per-lane dot through the exact *_one
    helper (same call shape — load-bearing under -ffast-math),
    ds4_parallel_for over output rows only. CPU numbers are semantic
    validation, not the production win.
  - **Phase 2 hardening (2026-07-18, second pass):** gap review of the
    groundwork found and fixed real referee weaknesses. (a) The harness
    claimed B=1..8 but only ran powers of two; it now tests EVERY batch
    size 1..bmax — odd lane counts are what continuous batching produces as
    lanes retire, and 6 is the production slot count. (b) New per-B runs:
    duplicate-fixture lanes (identical tokens -> maximal MoE expert
    collision) and rotating NULL-logits lanes (the batched logits kernel's
    skip/remap path had zero coverage). (c) Non-clang builds now #error on
    the MoE reduction instead of silently compiling without the fp pin.
    (d) `make batch-parity-check` + QA_BEFORE_RELEASES.md section 2b gate
    the per-binary bitwise claim, at two thread counts. (e) The remaining
    5 weight-streaming stages got batched kernels (HC pre both sides,
    compressors, indexer) via `ds4_batch_control.inc`; the 5 stages left
    naive (embed, attn_norm, rope_kv_push, attn_rows, ffn_post) have no
    cross-lane-shareable reads — naive IS the batched form, documented in
    ds4_batch_impls_best(). (f) CRITICAL find: the indexer top-k path is
    dead code below ~2048 tokens of context (n_comp <= top_k 512 -> trivial
    all-allowed mask), so ALL prior parity evidence for it was vacuous.
    `tests/run_batch_parity_regimes.sh` now runs short + ~4k regimes (32k
    opt-in via DS4_PARITY_32K=1); the 4k regime is what actually executes
    indexer scoring.
  - (g) Mid-flight lane join/retire is covered too: per-B "churn" runs
    stagger lane joins across driver steps and retire lanes early, holding
    the changing compacted active set to the same lockstep + solo-reference
    parity — the continuous-batching lane lifecycle, verified at the driver
    level before any server integration exists.
  - **Hardening results (2026-07-18 evening):** short
    regime 39/39 runs (B=1..8 incl. dup/skip/churn); 4k regime 34/34 at
    BOTH thread counts — first real execution of indexer scoring. The 32k
    tool-inclusive regime was stopped by owner request after 1/4 30k-token
    lanes (the completed lane took 6208.8s) so the machine could go onto
    battery; no parity failure occurred, but 32k parity remains UNPROVEN and
    deferred. The harness currently checkpoints only after all fixture lanes,
    so that partial prefill is not resumable; add per-lane state checkpoints
    before retrying another overnight run. New-kernel bench
    at B=8: attn_hc_pre 3.71x, ffn_hc_pre_norm 3.88x, compressors 3.11x;
    aggregate CPU decode step now 1.51x at B=8 (7.7 -> 11.7 tok/s), 1.44x
    at B=4, parity at B=1 (was 1.29x before this pass). Downstream
    three-way eval smoke test (tests/ds4_batch_eval.c, 10-question
    GPQA/SuperGPQA subset, prod vs batch-B=1 vs grouped-with-EOS-
    retirement): PASS, identical token streams; grouped decode wall 124s
    vs prod 170s. Note the bench's short-regime attn_rows column wobbles
    ~15% between impls despite running identical code — cache-state
    interaction with neighboring batched stages, not a regression; the
    TOTAL line is the honest number.
  - **Carry into the Metal phase:** the regimes discipline (any parity
    claim below ~2048 tokens of context says nothing about the indexer
    top-k path) and the churn runs (the Metal referee inherits this
    harness; keep both).
  - **Phase 2 Metal plan (sketched 2026-07-18):** the CPU naive impls are
    now a frozen bitwise reference; the Metal phase is a fresh effort, not a
    port. (1) Batched decode in the Metal graph: lane-batched tensors with
    per-lane KV bound from the `--sessions` slot pool; rework the
    weight-streaming matvec shaders in `metal/` around the same
    weights-read-once-across-lanes recipe the CPU kernels validated.
    (2) Referee discipline carries over: the stage decomposition, fixtures,
    and prefilled states are backend-agnostic; hold Metal batched outputs
    to the CPU reference in lockstep — bitwise where the Metal path already
    matches CPU, per-case owner-approved tolerances where it deliberately
    does not. (3) Server integration = continuous batching proper:
    ds4_server's worker loop admits/retires lanes mid-flight, session-pool
    slots become decode lanes, gateway scheduler keeps slot affinity.
    (4) Then the prefill de-prioritization TODO below (own Metal command
    queue) rides on the same lane machinery.
  - **Phase 2 Metal status (2026-07-18):** experimental work on branch
    `continuous-batching` now has per-lane fixture-prefill checkpoints and
    exact B=2..8 Metal weight-sharing projections, including fused shared
    gate/up/SwiGLU. Short and true-4k referees are bitwise-green for both
    full logits and serialized session state. The server can resume a
    six-lane decode batch, while the gateway has capacity leases,
    same-conversation exclusion, and exclusive drain semantics. Balanced
    ABAB/BABA measurements show 1.26x engine throughput at B=8 and improve
    the six-request gateway mean from 7.933s to 6.780s (~1.17x). The quality
    gate went red 2026-07-18 (README expected q1-q3 pass/q4 fail; got 2/4
    plus token drift, reproduced on clean `316b8e5`) and was RESOLVED GREEN
    2026-07-19 as a double harness artifact, not a model regression: argmax
    (`--temp 0`) loops forever on q1 (correct 81.6yr->B derived repeatedly,
    never committed, even at 8192 tokens), and the old token-count table was
    recorded upstream in May on other hardware ~68 engine commits before the
    fork base (GGUF artifact ruled out: HF file unchanged since May 11).
    The gate now runs seeded sampling (`--temp 1.0 --seed 1 --tokens 8192`),
    scores 4/4 including the historically-missed q4, and is verified
    deterministic; baseline is machine/build pinned in the fork README.
  - **Phase 2 SHIPPED (2026-07-19 late):** eval RNG moved to per-case
    streams (fork `59b2771`), making subsets/resumes/batched runs byte-exact
    vs B=1. All five downstream-quality tiers exist and are green (fork
    `QA_BEFORE_RELEASES.md`): bitwise referees; q1-q4 seeded gate 4/4
    (q1 B/1724, q2 C/439, q3 70/840, q4 C/6946); 92-question B=1 baseline
    67/92 in 4h14m (fork `tests/eval-ci/`, traces machine-local); batched
    `ds4-eval --batch 8` byte-identical per case across all 92 (fork
    `909cf93`), wall 3h17m = **1.29x real-workload aggregate**; McNemar
    protocol documented for future numerics changes.
  - **Phase 2 deploy attempt ROLLED BACK (2026-07-19 ~23:00):** ds4-server
    was swapped to the batch build (`edd59a6`) and the gateway deployed
    with `scheduler.capacity = 6`. The first live canary burst tripped the
    memory watchdog: model footprint 74752MB > 60000MB after only ~5
    session slots were touched by SMALL requests — the batch build dirties
    ~15GB per touched slot at the production `--ctx 1048576` (the
    pre-batch build dirtied ~5GB per ACTIVE slot at 100k-scale convos).
    Every Phase-2 memory measurement was taken at 4k-32k ctx; nothing was
    ever profiled at 1M ctx. Rolled back same night: server binary rebuilt
    from `b8ab1ea` (multi-session), gateway redeployed at capacity 1
    (release 20260719-225855-3bc31db), watchdog clean afterwards. Boot was
    never promoted throughout.
    BLOCKER RESOLVED + REDEPLOYED 2026-07-20: root cause was the compressed
    KV cache, provisioned for FULL ctx (comp_cap = ctx/ratio rows) and dirtied
    at session-create regardless of convo length — CPU F32 ~8.5GB/slot @1M +
    GPU F16/F32 Metal tensors ~6.5GB/slot @1M. Fixed with comp-KV lazy-grow
    (fork a06f232 CPU + b1c8fc1 GPU/Metal): seed DS4_KV_COMP_INITIAL_ROWS=4096,
    grow geometrically capped at comp_cap; the GPU grow (no Metal realloc) is
    alloc-new + copy-live-prefix + free-old at a GPU-synchronized boundary, so
    every comp writer pre-grows before its store batch. VALIDATED on-model:
    Metal session-batch referees bitwise-OK, q1-q4 gate 4/4 bitwise-exact, and
    grow-PARITY bitwise-identical (37k-token prompt crossing the grow twice, old
    full-ctx build vs lazy-grow build, identical --dump-logits). Deployed at
    512k/4 (gateway 538584d); `footprint` measured 17GB dirty with 4 slots
    touched by small requests (was ~74GB pre-fix), under the 24GB watchdog.
    TODO (post-Phase-2, priority order): (1) RESOLVED 2026-07-21 (fork
    1345d90, live same night): fixed floor at 512k/4 cut 17408MB -> 6156MB
    (boot 40MB; first slot touch 4634MB; each further slot +~508MB). The
    prefill scratch (the ~39 batch_* work tensors, ~4.15GB/graph at
    prefill_cap 4096, PLUS the comp_cap x prefill_cap bulk indexer scores)
    is now process-SHARED under the serial-prefill contract instead of
    per-session-graph. DIAGNOSIS CORRECTION: the old note blamed
    "indexer_scores/comp_mask dirty at alloc" — wrong mechanism. Metal makes
    buffers resident when a command batch BINDS them (at allocation size,
    regardless of writes); small requests never bind the bulk scores
    (indexer top-k is dead below ~2048 ctx tokens), so the floor was the
    batch_* family all along. Corollary: the pool is sized by prefill_cap,
    NOT ctx — the per-slot fixed cost no longer scales with context length,
    so ctx/sessions tuning (incl. TODO (8)'s dynamic policy) budgets only
    raw cache + comp seeds (~0.5GB/slot) + comp-KV depth. Validated: both
    Metal referees bitwise-OK, q1-q4 gate 4/4 bitwise-exact, 30,474-token
    grow-parity dump sha-identical to the pre-change build, throughput A/B
    non-regressed (benchmarks/batch-throughput-ab-20260721-004737.json);
    (2) MoE cross-lane expert grouping — CHARACTERIZED 2026-07-22
    (step-0 study, no code changes; fork at 42297e6): recommendation is
    CLOSE AS NOT WORTH BUILDING at the current shape, pending owner ack.
    What the Metal batched decode path does today (this was the open
    question): the lane-batched decode graph
    (metal_graph_eval_batch_to_output_norm, ds4.c ~20295) already batches
    every DENSE stage across lanes — q_a/kv/q_b/attn_out projections and
    the shared expert run as one decode-batch matmul per layer with the
    weight matrix read ONCE (that is where the 2-4x dense batching win
    comes from) — but the routed-MoE stage is encoded PER LANE through the
    singleton call (ds4_gpu_routed_moe_one_tensor, slots6 pair-swiglu +
    down-sum6 kernels, ~2 dispatches per lane per layer, expert weights
    bound per selected slot). No cross-lane weight-read sharing exists at
    decode; the truly batched MoE entry (ds4_gpu_routed_moe_batch_tensor,
    n_tokens>1) is reached only by token-batched PREFILL, where the >=32
    token mm_id path already does expert-major grouping via a work map.
    Why grouping decode can't win much (measured/derived, DS4 Flash =
    256 routed experts, 6 used/lane, all 43 layers MoE): per-expert weight
    bytes are gate/up IQ2_XXS 2.16MB each + down Q2_K 2.75MB = 7.08MB, so
    each lane streams 6*43*7.08MB = 1.83GB of routed weights per decode
    step — ~70-75% of all per-step weight traffic at B=4. Cross-lane
    grouping can only deduplicate reads where lanes SELECT THE SAME
    EXPERT in the same layer that step, and with 6-of-256 routing that
    overlap pool is tiny: expected duplicate fraction is 3.5% of routed
    reads at B=4 (live ceiling) and 7.8% at B=8 under near-uniform
    routing. Near-uniform is what the model actually does: the layer-0..2
    token-hash tables (blk.*.ffn_gate_tid2eid read straight out of the
    GGUF) are balanced to max expert share 0.44% (uniform = 0.39%) with
    measured 2-token expert-set overlap 0.142/6 — exactly the uniform
    prediction — and the CPU batch-MoE kernel, which ALREADY groups by
    expert and is bitwise-exact, measured only 1.18x@B=4 / 1.11x@B=8 on
    real fixtures (fork 68509cb), i.e. consistent with the uniform-overlap
    model and ruling out hidden cross-lane routing skew on real workloads.
    Bitwise ceiling is lower still: only the gate/up stage (61% of routed
    bytes) can be grouped with exact-stream equality (per-pair outputs are
    pure functions); expert-major down-projection inherently restructures
    the current kernels' fused per-token 6-slot accumulation, so it fails
    the bitwise bar and would need the owner-approved McNemar protocol
    (TODO 7 noise floor still unrun). Net end-to-end ceiling: ~1.5-2.5%
    at B=4, ~4-6% at B=8 — and that assumes the GPU cache currently
    captures zero duplicate reads. A cheap dispatch-merge variant (encode
    decode MoE once at n_tokens=B via the existing batch entry instead of
    per lane, saving ~260 dispatches/step at B=4) was considered and
    rejected: ~1% expected, and slots6-vs-id kernel bitwise equivalence
    is unproven by any referee. Not measured (needs an owner-coordinated
    off/on window, ~15min, second model process otherwise forbidden):
    Metal wall-clock stage shares via DS4_METAL_DECODE_STAGE_PROFILE=1
    (singleton path stages incl. routed_moe) and
    DS4_METAL_MOE_STAGE_PROFILE=1 (inside the batch entry) at B=2/4/8
    over tests/batch-fixtures/lanes/, plus a real router-layer overlap
    trace (--expert-profile exists but force-disables batching —
    singleton-only selection stats, fine for overlap collection). Those
    could only move the ceiling within ~2x of the numbers above, not
    change the verdict. Revisit trigger: lane ceiling raised to >=8 AND
    measured routed_moe wall-clock share >=60% AND measured cross-lane
    overlap >=2x uniform. (Artifact-path note: the throughput A/B JSONs
    cited here and in (1) live under ~/.local/state/ds4-gateway/
    benchmarks/, not a repo benchmarks/ dir.) (3) prefill
    interleaving / de-prioritization — STEP-0 STUDY 2026-07-22 (no code
    changes; fork at 42297e6): recommendation is BUILD option A
    (cooperative chunked interleave in the worker loop) and REJECT option
    B (second Metal command queue), pending owner sign-off. Traced shape
    of the hole: worker_main (ds4_server.c ~11560 at this HEAD, the sole
    engine thread) calls generation_lane_prepare (~10419) inline; prepare
    runs the cache-selection cascade + disk-KV restore + ONE
    ds4_session_sync call (ds4.c ~27820) whose internal chunk loop
    (metal_graph_prefill_chunked_range ~21976) runs ALL prefill_cap=4096
    chunks to completion — only escape is user-cancel, no yield — so
    every other lane's decode gather waits the full 10-240min. Why A is
    cheap (three traced properties): (i) a chunk boundary is already a
    clean resume point — the range entry takes an explicit start (=n_past)
    and is production-called with start>0 (checkpoint-extension branch
    ~27918; prepare's own two-call cold-store split uses the same seam),
    s->checkpoint is updated per chunk from inside the loop (~27793), and
    all durable state at a boundary lives in the session's own graph
    tensors — the shared batch_* pool is documented call-scoped, nothing
    survives a chunk; (ii) decode is tensor-disjoint from prefill scratch
    — lane-batched decode uses ds4_gpu_decode_batch_workspace + per-graph
    single-token tensors and binds neither the 39-tensor batch_* pool nor
    the bulk indexer scores (audited at HEAD; matches 1345d90's own
    note); the one exception is MTP N-token verify on the SINGLETON
    decode path (verify_suffix_tops / verify_decode2_exact bind the
    pool), safe for the same reason interleave is — single thread, every
    pool consumer self-contained upload->encode->commit+wait; (iii)
    parity argument — serialized session state (save_payload ~25325)
    contains only per-session tensors (raw ring, comp caches, compressor
    state, counts, checkpoint, logits), scratch is never serialized, and
    every chunk/decode step fully drains the ONE global queue before the
    next consumer touches shared scratch, so decode steps for OTHER
    sessions between chunks structurally cannot perturb the prefilling
    session's bytes (must still be PROVEN by referee, not assumed).
    Proposed shape: hoist the chunk loop into the worker — a new lane
    phase runs one chunk per outer iteration via the existing start>0
    entry, then the normal decode gather runs; ALSO allow a whole small
    prepare for another lane between chunks (decode-only interleave is
    not enough — a newly-arrived request still needs its own prefill
    before first token); serial-prefill contract holds because chunks and
    prepares alternate on one thread, never overlap; one huge prefill in
    flight at a time, a second huge one queues FIFO (chunk-round-robin
    between two huge prefills would double both wall times). Numbers
    (bases: 4096-token chunk at the measured ~115 tok/s @128k depth =
    ~36s, faster shallow; batched decode step at B=4 = ~0.11s, from
    28.3s/256 steps in the 20260721-004737 A/B, measured shallow): with R
    decode steps per chunk boundary, per-lane decode rate during a big
    prefill = R/(t_chunk + 0.11R) and prefill stretch = 1 + 0.11R/t_chunk
    — chunk size sets only jitter (worst decode stall = one chunk-eval),
    the ratio sets the rates: R~330 at 4096-chunks gives decode ~4.5
    tok/s/lane at 2.0x stretch; the same split at 1024-chunks (R~82)
    gives the same rates at ~9s jitter instead of ~36s. Interleave only
    engages when other lanes are pending — zero cost on an idle box.
    Ceiling math (fairness to the prefill): bounding R also bounds
    starvation (stretch<=2x means prefill keeps >=50% of the worker);
    worst live cold prefill (90% of 512k ~ 472k tok) ~ 4100s
    uninterrupted -> ~8200s at 2x, still under sock_read 14400s, BUT a
    future 1M reopen (943k ~ 8207s) at 2x -> ~16400s breaks it — so the
    gateway phase moves liveness from silence-based to progress-based:
    admission already polls /v1/slots (5s) and slots already export
    per-slot pos; kill on no-progress instead of no-bytes, and this
    naturally packages with TODO (8) follow-up (a) (estimate
    prefill/restore size from conversation token count pre-dispatch).
    Why B is rejected: EVERY quiesce-then-free/rebind pattern in the
    engine (prefill-pool ensure, bulk-scratch reserve, comp-KV lazy-grow
    at all its sites, streaming-expert-cache seqs, model-buffer/transient
    caches) synchronizes ONLY the single global g_queue (ds4_metal.m ~45;
    ds4_gpu_synchronize drains g_batch_cb/g_pending_cbs only) — a second
    queue is invisible to all of them: a comp-KV grow racing a second
    queue's in-flight reads is a torn live-prefix copy (silent
    corruption; use-after-free under DS4_METAL_UNRETAINED_COMMAND_BUFFERS
    since unretained command buffers don't pin the freed MTLBuffer); the
    un-mutexed g_batch_cb/g_batch_enc/g_pending_cbs funnel — every kernel
    call in the codebase — would need per-queue restructuring plus
    locking; the shared pool would need a second ~4.15GB pool (~20% of
    the 20.4GB admission budget) or prefill-vs-prefill exclusion anyway;
    and the payoff over A is small — one bandwidth-bound GPU yields
    little true overlap, and A already delivers the user-visible property
    (decode proceeds during a big prefill) with a tunable knob instead of
    a Metal-submission-layer rewrite. Revisit B only if chunk-granularity
    jitter proves unacceptable under real traffic. Open unknowns (not
    blockers): prefill throughput at chunk 1024 vs 4096 (mm_id /
    expert-major efficiency; DS4_METAL_PREFILL_CHUNK override already
    exists — ~15min owner-window measurement); prefill rate beyond 136k
    depth (extrapolated only); whether --mtp is ever live (MTP lanes
    decode singleton and their verify binds the pool — referee must cover
    that mix if so). Validation bar for the build (all of fork QA plus):
    new interleave referee — interleaved vs uninterrupted prefill bitwise
    on logits AND serialized session state with decode activity on other
    lanes between chunks (fault-injection-style env, precedent
    --metal-session-batch-fault); scratch-port live-server test (small
    request completes at normal latency and byte-identical while a big
    prefill is in flight; precedent tests/test_lane_recovery_server.py);
    q1-q4 seeded gate exact pinned counts; decode-throughput A/B
    non-regression; gateway e2e/lifecycle green.
    PHASE A BUILT 2026-07-23 (fork e7673cc, NOT deployed — owner approved
    "build option A phased" after the step-0 study above; this is phase A,
    cooperative chunked interleave on the one worker thread/queue). New
    ds4_session_yield_fn hook (ds4.h/ds4.c) fires once per completed chunk
    from inside metal_graph_prefill_chunked_range, always after that
    chunk's command batch is committed+waited, threaded through both
    chunked-prefill entry points (fresh-cold and checkpoint-resume)
    exactly like the existing cancel hook. Server: worker_main's
    decode-gather/eval/consume/finalize body is now worker_decode_round(),
    called both once per normal outer iteration and, in a budgeted loop,
    from a new worker_prefill_yield() armed around each lane's
    generation_lane_prepare() — decode for every other already-READY lane
    runs between chunks, budgeted to last_chunk_seconds x
    DS4_PREFILL_INTERLEAVE_ALPHA (default 1.0 ⇒ worst-case 2x prefill
    stretch, per the step-0 math above; 0 disables cleanly, no rebuild —
    the rollback lever). Load-bearing reentrancy fix: worker_decode_round
    never compacts lanes[] — a yield can be many stack frames deep inside
    another lane's generation_lane_prepare, and the existing
    swap-and-shrink compaction would relocate or zero that lane's struct
    out from under the paused caller; compaction stays solely in
    worker_main, strictly after the whole per-lane PREPARE loop (every
    nested yield included) for an outer iteration returns. nlanes is
    captured by value into the yield context — admission always completes
    before the PREPARE loop that arms yields and nothing re-admits
    mid-iteration, so it is stable for the yield's whole lifetime. Review
    fix same session: a lane that finished decoding during a yield-nested
    round used to sit at phase SIGNAL unretired (response bytes already
    written, but the job wasn't marked done nor its slot released until
    the WHOLE prefill call eventually returned, possibly hours later) —
    generation_lane_signal() touches only its own lane, never
    lanes[]/nlanes, so it's exactly as safe to call eagerly from inside
    worker_decode_round as from the old deferred sweep; the sweep now
    retires lanes already at DONE (signaled eagerly) alongside SIGNAL
    (prepare failed, still deferred — that path isn't nested). New
    referee ds4_test --metal-prefill-interleave forces
    DS4_METAL_PREFILL_CHUNK=64 so a modest fixture prompt crosses several
    chunk boundaries, arms the yield hook to run real
    ds4_session_eval_batch_status decode steps on other sessions between
    chunks, and asserts final logits and the full serialized
    session-state snapshot are bitwise-identical to an uninterrupted
    baseline. Validated so far (no model available this session): full
    Metal build clean, CPU compile-check clean (rm+rebuilt Metal after,
    per the make-cpu gotcha), git diff --check clean, an independent
    code-reviewer pass over the full diff (lane lifetime/reentrancy,
    nlanes stability, server_bind_slot/s->cur correctness, the bitwise-
    parity argument, referee fidelity) found no correctness defect beyond
    the deferred-signal issue fixed above. NOT yet run on-model: the new
    referee itself, the full session-batch/fault referee ladder, q1-q4
    seeded gate, the scratch-port live-server integration test, and the
    decode-throughput A/B from the validation bar above — all need an
    owner-coordinated window (a second model process next to the live one
    is forbidden; this fork checkout's binaries were rebuilt Metal but
    never run against real weights this session). Two LOW findings from
    review, not fixed (deliberately, pending owner input / low value):
    (a) SSD-streaming prefill (metal_graph_prefill_decode_streaming_range)
    was not given the yield parameter, so interleaving is a silent no-op
    under --ssd-streaming — fine for the resident production config, but
    worth knowing if streaming is ever turned on live; (b) the 2x
    worst-case stretch bound is soft — it bounds loop-entry, not a single
    worker_decode_round's own duration, so a large batch step or a
    finalize that itself triggers a mini re-prefill can overshoot it.
    Gateway phase (progress-based /v1/slots liveness replacing sock_read's
    silence timer) deliberately NOT built this session: the step-0 math
    showed today's live config (512k/4) keeps the worst case (~8200s at
    2x stretch) comfortably under the 14400s ceiling already — the
    silence timer only breaks if ctx is later widened toward 1M, an
    open owner decision that hasn't happened. Rushing a change to the
    live request-kill path with no way to test it against a real slow
    prefill this session was judged worse than deferring it with the
    trigger condition on record: build it before (or as part of) any
    future ctx-ceiling widening.
    ON-MODEL VALIDATION 2026-07-30 (fork e7673cc, Metal rebuilt clean this
    session, banner confirmed "Metal device Apple M5 Max, 128.00 GiB RAM" —
    real weights, ~80.7GB mapped): full referee ladder green — metal-kernels,
    metal-session-batch (12,669,440 logits), metal-session-batch-4k
    (5,688,320 logits), metal-session-batch-fault (culprit isolated at step
    2, 3 survivors bitwise), metal-session-batch-timing (1.33x batch
    speedup, unregressed), metal-shared-gate-up-batch-timing (1.01x fused
    speedup), --server, logprob-vectors, local-golden-vectors,
    self-test-extractors all OK. The new metal-prefill-interleave referee
    itself: 13 chunk yields, logits AND the full 34,781,648-byte serialized
    session state bitwise-identical to the uninterrupted baseline — the
    parity argument in the step-0 study above is now PROVEN, not assumed.
    q1-q4 seeded gate: 4/4 passed at exact pinned counts (q1 B/1724, q2
    C/439, q3 70/840, q4 C/6946), run at --power 50 for thermal management
    (laptop on battery). Decode-throughput A/B (idle box, no concurrent big
    prefill, ctx=32768/sessions=4, direct-to-server bypassing the gateway):
    alpha=1.0 gave 33.7->38.7 tok/s (1.15x); alpha=0 gave 34.1->37.5 tok/s
    (1.10x) — statistically the same, confirming zero idle-box cost from
    the interleave code path (JSONs saved to
    ~/.local/state/ds4-gateway/benchmarks/batch-throughput-ab-todo3-phaseA-
    alpha{0.0,1.0}.json). Gateway tests/test_e2e.py (32/32) and
    tests/test_lifecycle.py (33/33) stay green (mock/fake, no real model,
    unaffected by this engine-side change as expected).
    SCOPE GAP FOUND (new, not previously documented as a LOW finding): a new
    live-server integration test (tests/test_prefill_interleave_server.py in
    the fork, committed alongside this entry) sent a small request ~0.3s
    after a ~6000-token cold-prefill request to a fresh 2-session server
    with nothing else active. Server log showed the small request's session
    slot was not created until AFTER the big prefill's "prompt done" line —
    it was not serviced at all during the ~132s prefill (a 2.5x stretch over
    the 53s alpha=0 baseline, above the documented ~2x worst case), and its
    latency (135.4s) tracked the big prefill's completion almost exactly.
    Root cause, confirmed by reading worker_main/worker_prefill_yield
    (ds4_server.c ~11778-11840): the yield hook's decode budget loop only
    calls worker_decode_round over `ctx->lanes`/`ctx->nlanes`, a snapshot
    taken BEFORE the per-lane PREPARE loop starts and never grown mid-
    iteration (matches the function's own comment, "nothing re-admits
    mid-iteration"); new lanes are only admitted via dequeue_nowait at the
    TOP of worker_main's outer loop, which cannot run again until every
    currently-PREPARE-phase lane's entire generation_lane_prepare() call —
    i.e. the WHOLE big prefill — returns. So phase A as built only
    interleaves decode for lanes that are ALREADY in the array (already
    admitted, already past their own prepare) when a big prefill's PREPARE
    begins — exactly what the metal-prefill-interleave referee validates.
    It does NOT implement the step-0 study's "ALSO allow a whole small
    prepare for another lane between chunks (... a newly-arrived request
    still needs its own prefill before first token)" — that half of the
    original proposed shape was never built, and neither of the two LOW
    findings recorded at build time mentioned this narrower scope. Net
    effect: an existing already-active conversation's decode is protected
    from a big prefill that starts after it (proven bitwise-correct and
    non-regressed above) — but a brand-new request that arrives while a big
    prefill is already the only lane in flight still queues for the whole
    prefill, same as before phase A. Presented to the owner 2026-07-30;
    decision: already-active-lane protection is accepted as sufficient
    value on its own — admitting a new lane mid-prefill (phase A-2) is NOT
    being built this session. Revisit trigger: if real traffic shows brand-
    new arrivals during big prefills causing user-visible complaints despite
    this, worker_prefill_yield's admission snapshot is the place to extend
    (call generation_lane_admit + a bounded generation_lane_prepare for one
    newly-queued job inside the yield budget loop, then fold it into
    ctx->lanes for subsequent yields in the same prepare call — not
    attempted here). Not deployed; gateway progress-based liveness phase
    still deferred per the trigger condition above.
    (4) SSE streaming through batched lanes;
    (5) RESOLVED 2026-07-21 (fork 6dd3e84, NOT yet deployed — owner decides
    when to swap-model while TODO (8) bakes): lane-local failure recovery.
    Chosen semantics, from the failure taxonomy rather than generic rollback
    machinery: every failure BEFORE the shared Metal command batch is
    submitted (lane validation, batch workspace alloc, per-lane comp-KV
    lazy-grow — the grow is transactional alloc-new/copy/free, old buffers
    stay live on failure) mutates NOTHING, so the engine's new
    ds4_session_eval_batch_status() reports it as a lane-attributable
    pre-flight rejection (per-lane OK/UNTOUCHED/REJECTED/FAILED); only a
    post-submission command-buffer failure taints lanes, and it taints all
    of them (FAILED, sessions invalidated — unchanged from before). On
    failure the server errors ONLY FAILED lanes; every other lane is
    evaluated through the singleton path with its already-sampled pending
    token (RNG never re-advances; batch==singleton is bitwise by the parity
    contract), so a REJECTED culprit (e.g. real grow OOM) errors alone via
    its own singleton failure and survivors lose nothing: blast radius = 1
    lane, and no synchronized agent-retry storms from batch-wide errors.
    Verified by a new deterministic fault-injection referee (ds4_test
    --metal-session-batch-fault; DS4_TEST_DECODE_BATCH_FAIL env, modes
    grow/solo/inflight): injected failure on lane k errors only k,
    survivors' logits BITWISE identical to an uninjected run. Full ladder
    green on-model: both session-batch referees bitwise-OK, q1-q4 gate 4/4
    exact pinned counts, and a real-server scratch-port smoke (grow-reject
    transparent with byte-identical outputs; solo culprit errors alone,
    survivor byte-identical; inflight errors the batch). Gateway behavior
    unchanged (engine+ds4-server only); lifecycle/e2e suites pass
    untouched. REVIEW FIXES same day (fork 08bc9c5): (i) a
    persistently-REJECTED lane (the lane-local FFN path check can flip on
    mid-generation) used to re-poison every gather and silently serialize
    the whole batch — the server now batch-excludes a rejected lane for
    the rest of its request (survivors keep batching; the excluded lane
    decodes singleton alongside); (ii) recovery is now observable:
    rate-limited server log on pre-flight failures + /v1/slots exports
    batch_steps / batch_lane_rejects / batch_solo_fallbacks /
    batch_inflight_failures (gateway admission ignores unknown fields
    today; wiring them into policy is future work); (iii) committed
    live-server integration test (fork tests/test_lane_recovery_server.py)
    drives the REAL worker-loop branch over HTTP incl. a sticky-rejection
    regression (culprit excluded after exactly one reject, survivors kept
    batching, all outputs byte-identical to uninjected baseline);
    (iv) injection hygiene: step counter resets per setenv, markers
    disarmed on session free, ds4-server warns loudly at startup if the
    injection env is set. Full ladder re-run green on the fixed build
    (referees, integration, q1-q4 4/4 exact pinned counts).
    SECOND REVIEW ROUND (three reviewers, no blocking bugs; fixes landed
    same night): (v) exclusion is no longer permanent — an excluded lane
    re-probes one gather every 64 decode steps (deliberate policy:
    transient causes recover their batching win; persistent causes cost
    one failed gather per window, ~1.5% bound — verified live: sticky
    scenario shows rejects=2 for a 96-token run, one exclusion + one
    re-probe, vs one-per-token pre-fix); (vi) /v1/slots adds a live
    batch_excluded_now gauge (what the future admission-policy consumer
    actually wants) and all batch_* counters are now relaxed-atomic
    (__atomic builtins; they were a benign-in-practice data race, made
    well-defined before the gateway grows a consumer); (vii) sticky mode
    got a fast C-level referee section (persistence, absence when the
    session is unbatched, singleton unaffected, disarm on unset);
    (viii) a leftover injection env var can no longer silently corrupt
    results in ANY binary: the engine prints a loud stderr banner on
    first arm, and ds4-eval refuses to run outright (eval outputs feed
    pinned baselines). Known deliberate coverage gap recorded in the
    fork QA doc: no test drives a REAL grow-allocation failure through
    metal_graph_grow_comp's rollback (transactionality rests on
    three rounds of code review; instrumenting the GPU allocator was
    judged riskier than the coverage). (6) 32k parity regime (fixtures prefilled
    under tests/batch-fixtures/lanes-32k/); (7) eval noise floor via
    `SEEDS="2 3" tests/run_full92_ci.sh` on an idle night; (8) dynamic
    batch-vs-context policy (owner-elucidated 2026-07-20, first statement of
    this feature): instead of a static --ctx/--sessions point, dynamically
    adjust the admitted batch size based on live conversation lengths — more
    concurrent lanes while conversations are small, automatically shrinking
    admission as conversations deepen to conserve RAM. The policy must be
    watchdog-aware: it budgets against the configured model_footprint_mb
    allowance (an owner knob that may move up or down over time), not a
    hard-coded number. Supersedes "reopen 1M/6" in (1) as the end-state:
    1M/6 was an ungrounded initial guess, and the owner expects to tune the
    static point (e.g. 256k/8, 128k/16) from observed usage until this
    lands. Goal ordering: no watchdog outage > capacity.
    IMPLEMENTED 2026-07-21 (not yet deployed): split is engine-reports-facts
    / gateway-decides. Fork 69d2b96 adds read-only `GET /v1/slots` (per-slot
    pos + comp alloc/cap bytes from the lazy-grow counters, live
    phys_footprint via task_info, batching flag, lane cap); validated with
    the full engine QA bar (referees bitwise-OK, q1-q4 gate 4/4 pinned
    counts) and live-smoke-tested (boot 41MB, first-touch ~4.5GB — matches
    (1)'s floor numbers). Gateway side: `ds4gateway/admission.py` polls it
    (5s) and varies admitted lanes 1..capacity (capacity is now a CEILING);
    budget = budget_fraction (0.85) x live-read watchdog model_footprint_mb;
    allowed = most lanes whose worst-case per-slot reserves (next comp grow
    step, floored; seed cost for uncreated slots) fit in budget - measured
    footprint. Unknown footprint, endpoint 404 (old build), >3 poll
    failures, or batching=false all round DOWN to 1 lane — never 0 (comp
    allocations never shrink while the process lives, so 0 would be a
    silent permanent outage; the watchdog stays the independent backstop
    and is untouched). Queued-not-shed at the boundary; shrink never
    preempts active lanes. Deploy ordering: swap the model to a /v1/slots
    build before (or right after) deploying the admission-enabled gateway,
    else it serves 1-lane. DEPLOYED LIVE 2026-07-21 (engine 69d2b96 via
    swap-model, gateway release 20260721-154903-e6c5370): admission 4/4,
    telemetry ok, canary tracked footprint 40->4479MB. Battery-tier
    budget: owner deprioritized 2026-07-21 ("not worried about this
    one") — not planned; manual retuning of model_footprint_mb (read
    live by the policy) covers the on-battery case if it ever matters.
    Owner's stated post-deploy intent: let admission bake under real
    traffic before considering a wider operating point (the ceiling
    decision in (1)); boot promote remains a pending explicit owner
    decision. REVIEW FOLLOW-UPS (2026-07-21 code review, none blocking):
    (a) deep-restore reserve gap — per-lane reserves model gradual growth
    (next comp grow step for created slots, seed cost for untouched ones),
    but a disk-KV restore of a deep conversation into a fresh slot dirties
    that conversation's FULL compressed KV essentially at once (restore is
    the fast path), several GB against a ~1GB assumed reserve inside one
    5s poll window, and admitted lanes cannot be clawed back. The 15%
    budget margin (~3.6GB at the 24GB watchdog) absorbs one such restore,
    not several concurrent ones — which is exactly the multi-user
    deep-resume future this policy exists for. Fix direction: the gateway
    sees the request before dispatch and can estimate restore size from
    conversation token count (or the engine could report disk-cache entry
    sizes) and gate that specific admission; (b) the gateway's catch-all
    proxy route forwards GET /v1/slots to any tailnet user — no content,
    but per-slot pos/last_used reveals other users' conversation depth and
    recency; consider blocking at the proxy; (c) cosmetic: admission's
    model-not-running branch doesn't reset _telemetry_ok, so ds4ctl status
    can briefly say "telemetry ok" while the model is down. Note: batched
    eval traces are completion-ordered and not prefix-resumable
    (acceptable at 3h17m).
- Known issues (2026-07-17, found during long-context benchmarking):
  - ~~512k prompts get an unexplained 400~~ NOT REPRODUCED (2026-07-17):
    the planned 512k leg of that benchmark was never actually run (owner
    aborted it as too slow before sending); the earlier note describing an
    observed 400 was wrong — no such request appears in any ds4-server log,
    gateway usage.jsonl, or saved bench output from that session. Possibly a
    separate ad-hoc probe outside the benchmark, but unconfirmed. No action
    needed unless this recurs with an actual reproducible request.
  - The gateway proxy's `sock_read` (server.py) kills any request whose cold
    prefill stays silent too long. Cold prefill (nothing in RAM sessions or
    the 256GB disk cache to restore from) happens in two real scenarios: (1)
    a huge first message with no prior KV to restore, or (2) an old/rarely-
    touched conversation whose KV was evicted from the disk cache entirely.
    Measured: 128k prefill takes 10-19 min (~115 tok/s at that depth, still
    slowly decaying with no data past 136k tokens). Raised 2026-07-17 to
    14400s (4hr), a margin-padded extrapolation to 90% of --ctx at the
    worst measured rate — not a measurement, since actually running a
    944k-token prefill would monopolize the sole serial worker for that
    same 4ish hours. Revisit once real large-context traffic gives an
    actual data point.
  - TODO (post Phase A continuous batching): huge cold prefills currently
    monopolize the single serial worker for the full 14400s ceiling above,
    blocking every other request. Once Phase A lands, also add prefill
    de-prioritization — run a huge prefill on its own Metal command queue
    (the Metal equivalent of a CUDA stream) so it can proceed concurrently
    with normal-latency requests instead of blocking them. SUPERSEDED
    2026-07-22 by the TODO (3) step-0 study above: the own-queue sketch
    predates the shared prefill scratch pool and the engine's
    single-queue quiesce discipline (every free/rebind synchronizes only
    g_queue); recommended direction is cooperative chunked interleave on
    the one queue, with gateway liveness moving from silence-based
    (sock_read) to progress-based (/v1/slots pos).
- ~~Owner dashboard for activity history~~ shipped 2026-07-17: `ds4ctl stats`
  extended with per-user avg latency/TTFT, an `err` outcome bucket (502/other
  — previously invisible), and `--recent N` for a chronological event
  listing. Still read-only over `state_dir/usage.jsonl`; no content logging.
- ~~Disk-backed KV cache~~ shipped 2026-07-17 via upstream `--kv-disk-dir`
  (256GB): restoring beats re-prefill by ~165x on TTFT for a re-sent 1k
  prompt (0.02s vs 3.3s). What v2 still adds: multiple in-RAM KV sessions so
  interleaved users don't even pay the disk restore.

## Data retention (owner's explicit requirement)

Conversation content is never written to disk as text: the proxy never logs
bodies and ds4-server's `--trace` flag is never passed. One deliberate
exception (owner-approved 2026-07-17): `--kv-disk-dir` persists KV
checkpoints — conversation-DERIVED model state, not plaintext — to
`state_dir/kv-<port>/` (256GB budget) so evicted prefixes restore from SSD
instead of re-prefilling. Purge at any time by deleting those dirs. The usage log
(state_dir/usage.jsonl) records only user, timestamps, status, timings, and
token counts — the e2e suite asserts no content leaks into it. Streamed
responses omit `usage`, so their completion tokens are estimated from SSE
chunk counts and flagged `estimated`.

## Error codes clients may see

`503 battery_gated` (retry when host is charging), `503 manually_disabled`
(owner turned it off; `resumes_at_epoch` present if a timer is set),
`503 model_loading`, `503 model_stopped`, `429 queue_full` (per-user cap),
`504 queue_timeout`, `502 upstream_error`.

Clients sending `X-DS4-Client: agent` get the same codes, plus
`action: "fallback_to_your_own_model"` and an appended instruction to run the
sub-task on their own model rather than retrying. Agents see `queue_full` far
more often than humans do, by design — that is the shed path, not an incident.
