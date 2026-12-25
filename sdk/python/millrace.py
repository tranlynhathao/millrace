"""Turns a Python function into a Millrace tool whose model stays loaded.

    import millrace

    model = load()

    def run(params, inputs, out):
        picture = open_picture(inputs[0])          # raise millrace.Refused if it cannot be used
        print("picture read")                      # what is printed is the job's log
        millrace.progress(10)                      # percent
        model(picture, params["size"]).save(out / "result.png")
        return {"seconds": 0.2}                    # small facts; files go into `out`

    millrace.serve(run)

The worker sends one JSON line for each job and reads one back. This file needs
nothing but Python, so a tool's image can simply copy it.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import sys
import threading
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


_answer: Callable[[dict[str, Any]], None] | None = None  # set while a tool is served


def progress(percent: float) -> None:
    """Says how far the current job is, in percent."""
    if _answer is not None:
        _answer({"progress": percent})


class _Log(io.TextIOBase):
    """What the function prints, sent line by line as the job's log."""

    def __init__(self) -> None:
        self.rest = ""

    def writable(self) -> bool:
        return True

    def write(self, text: str) -> int:
        *lines, self.rest = (self.rest + text).replace("\r", "\n").split("\n")
        for line in lines:
            if line and _answer is not None:
                _answer({"log": line[:2000]})
        return len(text)


def serve(function: Function) -> None:
    """Says that the tool is ready, then answers jobs until the worker stops."""
    # Libraries print. Only answers may reach the worker, so everything else goes to the log.
    answers = os.fdopen(os.dup(sys.stdout.fileno()), "w", encoding="utf-8")
    os.dup2(sys.stderr.fileno(), sys.stdout.fileno())

    global _answer
    lock = threading.Lock()  # a tool may print from several threads

    def answer(line: dict[str, Any]) -> None:
        with lock:
            answers.write(json.dumps(line, allow_nan=False) + "\n")
            answers.flush()

    _answer = answer

    answer({"ready": True})
    for line in sys.stdin:
        job = json.loads(line)
        log = _Log()
        try:
            try:
                with contextlib.redirect_stdout(log), contextlib.redirect_stderr(log):
                    result = function(job["params"], [Path(p) for p in job["inputs"]], Path(job["out"]))
            finally:
                log.write("\n")  # a line not ended yet
            reply = {"result": result or {}}
            json.dumps(reply, allow_nan=False)
        except Refused as e:
            reply = {"error": {"kind": e.kind, "message": str(e), "final": True}}
        except Exception as e:  # the next attempt or another machine may do better
            traceback.print_exc()
            reply = {"error": {"kind": "tool_error", "message": repr(e), "final": False}}
        answer(reply)
