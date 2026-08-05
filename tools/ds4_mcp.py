#!/usr/bin/env python3
"""MCP server exposing the local model to Claude Code / Codex as a tool.

Why a tool and not a subagent: neither client can run a *subagent* on a
non-provider model. Claude Code's agent frontmatter takes Anthropic tiers only,
and custom providers are a session-wide setting, not per-subagent. So the unit
of delegation has to be "call this tool", and the tool is where the dispatch
policy lives.

That turns out to be the better place anyway. A line in a global CLAUDE.md is
read once, tens of thousands of tokens before the decision it is supposed to
influence. A tool description is read at the moment of choosing, and an error
string is read at the moment of being refused. Both of those are in this file,
and they are deliberately written to the model rather than to the operator.

The other deliberate choice: agents never check capacity before dispatching.
Check-then-act is racy, costs a round trip per fan-out, and asks the model to
reason about lane budgets it has no business knowing. Instead every call is
fired blind and the gateway sheds instantly when it can't serve -- so a 20-way
fan-out self-limits to whatever the laptop currently allows, and the rest fall
back within milliseconds. Registered once with `--scope user`, this is
available in every repo with no per-repo configuration.

Stdlib only, and 3.9-compatible: this runs under whatever interpreter the MCP
client happens to launch it with, outside the gateway's uv environment.

Register with:
  claude mcp add --scope user ds4 -- python3 /path/to/tools/ds4_mcp.py
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

PROTOCOL_VERSION = "2025-06-18"
SERVER_NAME = "ds4"
SERVER_VERSION = "1.0.0"

DEFAULT_MODEL = os.environ.get("DS4_MODEL", "deepseek-v4-flash")
DEFAULT_TIMEOUT_S = float(os.environ.get("DS4_TIMEOUT_S", "600"))
# Codex warns and degrades if it has no metadata for the model. Kept well
# under the engine's --ctx so a long exploration compacts rather than dying.
CONTEXT_WINDOW = int(os.environ.get("DS4_CONTEXT_WINDOW", "262144"))
# Same probe order ds4ctl and tools/bench.py use: blue then green.
CANDIDATE_PORTS = (9001, 9002)

_write_lock = threading.Lock()
_base_url_cache: list = []

# Sent when we can't even reach the gateway. The gateway supplies its own
# version of this for every rejection it serves (see server.AGENT_FALLBACK_HINT);
# this covers "gateway isn't running at all", which it obviously can't answer.
UNREACHABLE_HINT = (
    "The local model gateway is not reachable, so this sub-task cannot run "
    "locally. Do NOT retry and do NOT wait: run it on your own (cloud) model "
    "instead, exactly as you would have if the local model did not exist.")

ASK_DESCRIPTION = """\
Run a sub-task on the user's LOCAL DeepSeek model instead of spending paid API \
quota on it. Free (it runs on hardware the user already owns) but slower \
(~40 tok/s) and less capable than you.

USE THIS FOR delegable work where the input is large and the output is small, \
and reading matters more than judgment:
  - summarizing long logs, test output, diffs, or build failures
  - extracting specific facts or values out of a big pasted blob
  - classifying / labeling / deduplicating a list
  - drafting a regex, a shell one-liner, or a throwaway script
  - answering "which of these things mentions X"

DO NOT USE THIS FOR: work that needs your full reasoning, multi-step planning, \
writing production code, security-sensitive judgment, or anything where being \
subtly wrong is expensive. Do the task yourself in those cases.

You do NOT need to check whether the local model is free before calling this, \
and you should not ask the user for permission. Just call it. If the machine \
is busy, on battery, or unavailable you get an immediate error telling you to \
fall back -- when that happens, do the sub-task yourself and do NOT retry."""

EXPLORE_DESCRIPTION = """\
Delegate a read-only CODEBASE EXPLORATION question to the user's local \
DeepSeek model, which runs a real agent loop (shell + file reads, sandboxed \
read-only, no edits) in a directory and reports back. Free; slower than you.

USE THIS FOR the search-and-report work that normally burns the most context \
for the least judgment: "where is X defined and who calls it", "list every \
file that still references the old API", "summarize what this module does", \
"find the test that covers Y". The local model reads a lot and returns a \
little, which is exactly the trade that saves paid tokens.

DO NOT USE THIS FOR anything requiring edits (it cannot write), or for \
conclusions you will act on without checking -- treat its output as a lead to \
verify, not as ground truth.

Call it directly without checking capacity first. On failure, fall back to \
your own search tools and do NOT retry."""


def _base_url() -> str:
    """Find the live gateway, preferring whichever color is currently serving."""
    if _base_url_cache:
        return _base_url_cache[0]
    override = os.environ.get("DS4_GATEWAY_URL")
    candidates = [override] if override else [
        "http://127.0.0.1:%d" % p for p in CANDIDATE_PORTS]
    for url in candidates:
        try:
            urllib.request.urlopen(url + "/admin/status", timeout=3).read()
            _base_url_cache.append(url)
            return url
        except Exception:
            continue
    # Nothing answered. Return the first candidate anyway so the caller gets a
    # single clear "unreachable" message instead of a discovery-specific one.
    _base_url_cache.append(candidates[0])
    return candidates[0]


def _post_chat(messages, max_tokens, timeout_s):
    """POST to the gateway. Returns (text, error_message)."""
    payload = {"model": DEFAULT_MODEL, "messages": messages, "stream": False,
               # greedy on purpose: DSpark speculative decoding only engages
               # for temperature<=0 requests, and deterministic output is the
               # right default for repo-exploration/summarization sub-tasks
               "temperature": 0}
    if max_tokens:
        payload["max_tokens"] = int(max_tokens)
    req = urllib.request.Request(
        _base_url() + "/v1/chat/completions",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json",
                 # the whole point: identify as a background agent so the
                 # gateway battery-gates and sheds us rather than queueing
                 "X-DS4-Client": "agent"},
        method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as r:
            body = json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        try:
            err = json.loads(e.read().decode())["error"]["message"]
        except Exception:
            err = "gateway returned HTTP %s" % e.code
        return None, err
    except Exception as e:
        return None, "%s (%s)" % (UNREACHABLE_HINT, e)
    try:
        choice = body["choices"][0]
        message = choice["message"]
    except (KeyError, IndexError, TypeError):
        return None, "unexpected response shape from the local model"

    # This is a reasoning model: ds4-server splits chain-of-thought into
    # `reasoning_content` and leaves `content` as the actual answer. Return
    # only the answer -- the reasoning is noise in the caller's context, which
    # is the token budget this whole tool exists to protect.
    text = (message.get("content") or "").strip()
    truncated = choice.get("finish_reason") == "length"
    if not text:
        # Ran out of budget before the model finished thinking. Say so plainly
        # rather than handing back a severed chain of thought as if it were an
        # answer -- an agent that can't tell the difference will act on it.
        reasoning = (message.get("reasoning_content") or "").strip()
        if truncated or reasoning:
            return None, ("the local model hit its token limit while still "
                          "reasoning and produced no answer; retry this call "
                          "ONCE with a larger max_tokens, or do the sub-task "
                          "yourself")
        return None, "the local model returned an empty response"
    if truncated:
        text += "\n\n[truncated: hit max_tokens -- rerun with a larger limit "
        text += "if you need the rest]"
    return text, None


def tool_ds4_ask(args):
    prompt = args.get("prompt")
    if not prompt:
        return "missing required argument: prompt", True
    messages = []
    system = args.get("system")
    if system:
        messages.append({"role": "system", "content": system})
    messages.append({"role": "user", "content": prompt})
    text, err = _post_chat(messages, args.get("max_tokens"),
                           float(args.get("timeout_s") or DEFAULT_TIMEOUT_S))
    if err:
        return err, True
    return text, False


def tool_ds4_explore(args):
    task = args.get("task")
    if not task:
        return "missing required argument: task", True
    cwd = args.get("cwd") or os.getcwd()
    if not os.path.isdir(cwd):
        return "cwd does not exist: %s" % cwd, True

    base = _base_url()
    # The provider is defined inline rather than relied upon from
    # ~/.codex/config.toml, so this works even on a machine where that file was
    # never edited (and can't drift from it).
    #
    # wire_api MUST be "responses": codex >= 0.145 removed "chat" support
    # outright (it errors at config load). ds4-server implements /v1/responses
    # and already handles Codex-shaped input items, so this is the supported
    # path, not a workaround.
    out_fd, out_path = tempfile.mkstemp(prefix="ds4-explore-", suffix=".txt")
    os.close(out_fd)
    cmd = [
        "codex", "exec",
        "--sandbox", "read-only",
        "--skip-git-repo-check",
        "--ephemeral",
        "--color", "never",
        "-C", cwd,
        "-o", out_path,
        "-c", "model_provider=ds4",
        "-c", "model=%s" % DEFAULT_MODEL,
        "-c", "model_context_window=%d" % CONTEXT_WINDOW,
        "-c", 'model_providers.ds4.name="DS4 local"',
        "-c", 'model_providers.ds4.base_url="%s/v1"' % base,
        "-c", 'model_providers.ds4.wire_api="responses"',
        # Do not retry a shed request. The gateway sheds deliberately and tells
        # us to fall back; a retry loop against a busy laptop is precisely the
        # behavior this whole design exists to prevent.
        "-c", "model_providers.ds4.request_max_retries=0",
        "-c", "model_providers.ds4.stream_max_retries=0",
        "-c", 'model_providers.ds4.http_headers.X-DS4-Client="agent"',
        task,
    ]
    try:
        proc = subprocess.run(
            cmd, capture_output=True, text=True,
            timeout=float(args.get("timeout_s") or DEFAULT_TIMEOUT_S))
    except FileNotFoundError:
        return ("codex CLI not found on PATH, so local exploration is "
                "unavailable. " + UNREACHABLE_HINT), True
    except subprocess.TimeoutExpired:
        return ("local exploration timed out. " + UNREACHABLE_HINT), True
    finally:
        pass
    try:
        with open(out_path) as f:
            last = f.read().strip()
    except OSError:
        last = ""
    try:
        os.unlink(out_path)
    except OSError:
        pass
    if last:
        return last, False
    tail = (proc.stderr or proc.stdout or "").strip()[-2000:]
    return ("local exploration produced no result (exit %s). %s\n%s"
            % (proc.returncode, UNREACHABLE_HINT, tail)), True


TOOLS = [
    {
        "name": "ds4_ask",
        "description": ASK_DESCRIPTION,
        "inputSchema": {
            "type": "object",
            "properties": {
                "prompt": {"type": "string",
                           "description": "The full sub-task, including any "
                                          "text to be summarized or analyzed."},
                "system": {"type": "string",
                           "description": "Optional system instruction."},
                "max_tokens": {"type": "integer",
                               "description": "Cap the reply length."},
                "timeout_s": {"type": "number",
                              "description": "Give up after this many seconds."},
            },
            "required": ["prompt"],
        },
        "handler": tool_ds4_ask,
    },
    {
        "name": "ds4_explore",
        "description": EXPLORE_DESCRIPTION,
        "inputSchema": {
            "type": "object",
            "properties": {
                "task": {"type": "string",
                         "description": "The exploration question, phrased as "
                                        "an instruction to an agent that can "
                                        "read files and run read-only shell "
                                        "commands."},
                "cwd": {"type": "string",
                        "description": "Directory to explore. Defaults to the "
                                       "current working directory."},
                "timeout_s": {"type": "number",
                              "description": "Give up after this many seconds."},
            },
            "required": ["task"],
        },
        "handler": tool_ds4_explore,
    },
]

_HANDLERS = {t["name"]: t["handler"] for t in TOOLS}
_PUBLIC_TOOLS = [{k: v for k, v in t.items() if k != "handler"} for t in TOOLS]


def _send(msg):
    with _write_lock:
        sys.stdout.write(json.dumps(msg) + "\n")
        sys.stdout.flush()


def _result(req_id, result):
    _send({"jsonrpc": "2.0", "id": req_id, "result": result})


def _handle(req):
    method = req.get("method")
    req_id = req.get("id")
    params = req.get("params") or {}

    if method == "initialize":
        # Echo the client's protocol version when it offers one; clients are
        # stricter about mismatches than about anything else in the handshake.
        version = params.get("protocolVersion") or PROTOCOL_VERSION
        _result(req_id, {
            "protocolVersion": version,
            "capabilities": {"tools": {}},
            "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
        })
    elif method == "tools/list":
        _result(req_id, {"tools": _PUBLIC_TOOLS})
    elif method == "tools/call":
        name = params.get("name")
        handler = _HANDLERS.get(name)
        if handler is None:
            _result(req_id, {"content": [{"type": "text",
                                          "text": "unknown tool: %s" % name}],
                             "isError": True})
            return
        try:
            text, is_error = handler(params.get("arguments") or {})
        except Exception as e:  # never take the server down over one call
            text, is_error = "local dispatch failed: %s. %s" % (e, UNREACHABLE_HINT), True
        _result(req_id, {"content": [{"type": "text", "text": text or ""}],
                         "isError": bool(is_error)})
    elif method in ("notifications/initialized", "notifications/cancelled"):
        pass  # notifications carry no id and take no response
    elif req_id is not None:
        _send({"jsonrpc": "2.0", "id": req_id,
               "error": {"code": -32601, "message": "method not found: %s" % method}})


def main():
    workers = []
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except ValueError:
            continue
        # Each call runs on its own thread: fan-out is the entire point, and a
        # serial loop would quietly convert a parallel dispatch into a queue.
        t = threading.Thread(target=_handle, args=(req,), daemon=True)
        t.start()
        workers = [w for w in workers if w.is_alive()]
        workers.append(t)
    # stdin closed. Let in-flight calls finish and answer rather than dropping
    # their replies on the floor -- daemon threads would die with the process.
    deadline = time.time() + DEFAULT_TIMEOUT_S
    for w in workers:
        w.join(timeout=max(0.0, deadline - time.time()))


if __name__ == "__main__":
    main()
