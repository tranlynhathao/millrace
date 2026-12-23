"""Turns a Python function into a Millrace tool whose model stays loaded.

    import millrace

    model = load()

    def run(params, inputs, out):
        picture = open_picture(inputs[0])          # raise millrace.Refused if it cannot be used
        model(picture, params["size"]).save(out / "result.png")
        return {"seconds": 0.2}                    # small facts; files go into `out`

    millrace.serve(run)

The worker sends one JSON line for each job and reads one back. This file needs
nothing but Python, so a tool's image can simply copy it.
"""

from __future__ import annotations

import json
import os
import sys
import traceback
from collections.abc import Callable
from pathlib import Path
from typing import Any

Function = Callable[[dict[str, Any], list[Path], Path], dict[str, Any] | None]


class Refused(Exception):
    """The job itself is at fault, so it must not be tried again.

    `kind` is a word for programs, `message` is shown to the client.
    """

    def __init__(self, kind: str, message: str):
        super().__init__(message)
        self.kind = kind


def serve(function: Function) -> None:
    """Says that the tool is ready, then answers jobs until the worker stops."""
    # Libraries print. Only answers may reach the worker, so everything else goes to the log.
    answers = os.fdopen(os.dup(sys.stdout.fileno()), "w", encoding="utf-8")
    os.dup2(sys.stderr.fileno(), sys.stdout.fileno())

    def answer(line: dict[str, Any]) -> None:
        answers.write(json.dumps(line, allow_nan=False) + "\n")
        answers.flush()

    answer({"ready": True})
    for line in sys.stdin:
        job = json.loads(line)
        try:
            result = function(job["params"], [Path(p) for p in job["inputs"]], Path(job["out"]))
            reply = {"result": result or {}}
            json.dumps(reply, allow_nan=False)
        except Refused as e:
            reply = {"error": {"kind": e.kind, "message": str(e), "final": True}}
        except Exception as e:  # the next attempt or another machine may do better
            traceback.print_exc()
            reply = {"error": {"kind": "tool_error", "message": repr(e), "final": False}}
        answer(reply)
