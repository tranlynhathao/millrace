"""Gives the jobs of tasks.py to a real agent, once with only millrace's tools
and once with a shell, and counts what it got right and what it took.

The agent is Claude Code run headless, with none of this machine's settings or
instructions. With a millrace service running:

    python3 test/agents/run.py mcp --millctl millctl --server http://localhost:58080 --key millrace-dev-key
    python3 test/agents/run.py shell

`mcp` reaches the service through `millctl mcp -root <folder>`, so its files are
on the agent's side and every tool runs in the service. Each run is a paid or
quota-bound call of the model named.
"""

import argparse
import json
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import tasks

SYSTEM = (
    "You do small jobs on the files of the current folder, using the tools you have. "
    "Work until the job is done; do not ask questions."
)


def command(arm: str, folder: Path, a: argparse.Namespace) -> list[str]:
    argv = [
        "claude", "-p", "--model", a.model, "--input-format", "stream-json", "--output-format", "stream-json", "--verbose",
        "--setting-sources", "", "--system-prompt", SYSTEM, "--strict-mcp-config", "--no-session-persistence",
    ]  # fmt: skip
    if arm == "shell":
        sandbox = {"sandbox": {"enabled": True, "autoAllowBashIfSandboxed": True, "allowUnsandboxedCommands": False}}
        tools = "Bash,Read,Write,Edit"
        return argv + ["--tools", tools, "--allowedTools", tools, "--settings", json.dumps(sandbox)]
    server = {
        "command": a.millctl, "args": ["mcp", "-root", str(folder)],
        "env": {"MILLRACE_SERVER": a.server, "MILLRACE_KEY": a.key, "NO_PROXY": "*"},
    }  # fmt: skip
    return argv + ["--tools", "", "--allowedTools", "mcp__millrace", "--mcp-config",
                   json.dumps({"mcpServers": {"millrace": server}})]  # fmt: skip


def attempt(arm: str, task: dict, folder: Path, a: argparse.Namespace, log: Path) -> dict:
    for name, body in task["files"].items():
        (folder / name).write_bytes(body)
    listed = ", ".join(task["files"]) or "none"
    turns = [f"The current folder is {folder}. Files in it: {listed}.\n\n{task['turns'][0]}", *task["turns"][1:]]
    started = time.time()
    agent = subprocess.Popen(command(arm, folder, a), cwd=folder, text=True,
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    killer = subprocess.Popen(["sh", "-c", f"sleep {a.timeout}; kill {agent.pid} 2>/dev/null"])
    calls, errors, replies, cost, tokens, steps = [], [], [], 0.0, 0, 0
    with log.open("w") as kept:
        try:
            for turn in turns:
                agent.stdin.write(json.dumps({"type": "user", "message": {"role": "user", "content": turn}}) + "\n")
                agent.stdin.flush()
                for line in agent.stdout:
                    kept.write(line)
                    try:
                        event = json.loads(line)
                    except ValueError:
                        continue
                    content = event.get("message", {}).get("content")
                    for block in content if isinstance(content, list) else []:
                        if block.get("type") == "tool_use":
                            calls.append(block["name"].removeprefix("mcp__millrace__"))
                        if block.get("type") == "tool_result" and block.get("is_error"):
                            said = block.get("content")
                            said = said if isinstance(said, str) else " ".join(c.get("text", "") for c in said)
                            errors.append(said[:300])
                    if event.get("type") == "result":
                        replies.append(event.get("result") or "")
                        steps += event.get("num_turns", 0)
                        cost = event.get("total_cost_usd", cost)  # of the session so far
                        u = event.get("usage", {})
                        tokens += sum(u.get(k, 0) for k in (
                            "input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens", "output_tokens"))
                        break
                else:
                    break  # the agent ended, or was
            agent.stdin.close()
            agent.wait(30)
        except (BrokenPipeError, subprocess.TimeoutExpired):
            agent.kill()
        finally:
            killer.kill()
    reply = replies[-1] if replies else ""
    try:
        right = len(replies) == len(turns) and bool(task["check"](folder, reply))
    except Exception as e:  # a file that cannot even be read is a wrong answer
        right, errors = False, [*errors, f"check: {e}"]
    return {
        "task": task["name"], "right": right, "turns": steps, "calls": calls, "errors": errors,
        "seconds": round(time.time() - started, 1), "tokens": tokens, "usd": round(cost, 4),
        "reply": reply[-300:],
    }  # fmt: skip


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("arm", choices=["mcp", "shell"])
    parser.add_argument("--model", default="claude-haiku-5-5")
    parser.add_argument("--server", default="http://localhost:58080")
    parser.add_argument("--key", default="millrace-dev-key")
    parser.add_argument("--millctl", default="millctl")
    parser.add_argument("--timeout", type=int, default=240, help="seconds for one task")
    parser.add_argument("--only", nargs="*", help="run these tasks only")
    parser.add_argument("--out", type=Path, help="a JSON file for the counts")
    parser.add_argument("--logs", type=Path, help="a folder for what the agent did, a file a task")
    a = parser.parse_args()
    logs = a.logs or Path(tempfile.mkdtemp(prefix="agent-logs-"))
    logs.mkdir(parents=True, exist_ok=True)
    results = []
    for task in tasks.tasks():
        if a.only and task["name"] not in a.only:
            continue
        with tempfile.TemporaryDirectory(prefix="agent-") as folder:
            got = attempt(a.arm, task, Path(folder).resolve(), a, logs / f"{a.arm}-{task['name']}.jsonl")
        results.append(got)
        print(f"{got['task']:15} {'right' if got['right'] else 'WRONG':5} {len(got['calls']):3} calls "
              f"{len(got['errors']):2} errors {got['seconds']:6} s", flush=True)
    summary = {
        "arm": a.arm, "model": a.model, "when": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "right": sum(r["right"] for r in results), "of": len(results),
        "calls": sum(len(r["calls"]) for r in results), "errors": sum(len(r["errors"]) for r in results),
        "seconds": round(sum(r["seconds"] for r in results)), "tokens": sum(r["tokens"] for r in results),
        "usd_at_list_price": round(sum(r["usd"] for r in results), 3),
    }  # fmt: skip
    print(json.dumps(summary))
    if a.out:
        a.out.parent.mkdir(parents=True, exist_ok=True)
        kept = json.dumps(summary | {"tasks": results}, indent=1) + "\n"
        a.out.write_text(kept.replace(str(Path.home()), "~"))  # tracebacks name the machine's folders


if __name__ == "__main__":
    main()
