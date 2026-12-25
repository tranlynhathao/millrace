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

A model that does eight things in little more than the time of one says
`batch: {max: 8}` under `run` in its tool.yaml, and takes a list:

    def run(jobs):                                 # each has params, inputs, out, log() and progress()
        vectors = model([job.inputs[0].read_text() for job in jobs])
        for job, vector in zip(jobs, vectors):
            (job.out / "vector.json").write_text(json.dumps(vector))
        return [{"size": len(v)} for v in vectors] # for each job a result, or the Refused that ends it

    millrace.serve_batch(run)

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
_job: int | None = None  # the place of the job serve() is running, when it has a batch
_several = False  # a batch of several is running: what is said without a job is nobody's


class Job:
    """One job of a batch. What is printed during a batch of several goes to the
    worker's log only, since nobody can say which job it is about, and the jobs
    may be of different projects: a line for a job's own log is `log`."""

    def __init__(self, place: int, request: dict[str, Any]):
        self.place = place
        self.params: dict[str, Any] = request["params"]
        self.inputs = [Path(p) for p in request["inputs"]]
        self.out = Path(request["out"])

    def log(self, line: str) -> None:
        if _answer is not None:
            _answer({"job": self.place, "log": line[:2000]})

    def progress(self, percent: float) -> None:
        if _answer is not None:
            _answer({"job": self.place, "progress": percent})


def progress(percent: float) -> None:
    """Says how far the current job is, in percent. With a batch of several there
    is no current job, and this says nothing: use the job's own progress."""
    if _answer is not None and not _several:
        _answer(_about({"progress": percent}))


def _about(line: dict[str, Any]) -> dict[str, Any]:
    return line if _job is None else {"job": _job, **line}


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
                _answer(_about({"log": line[:2000]}))
        return len(text)


def _failure(e: BaseException) -> dict[str, Any]:
    if isinstance(e, Refused):
        return {"error": {"kind": e.kind, "message": str(e), "final": True}}
    # The next attempt or another machine may do better.
    traceback.print_exception(e)
    return {"error": {"kind": "tool_error", "message": repr(e), "final": False}}


def _success(result: dict[str, Any] | None) -> dict[str, Any]:
    reply = {"result": result or {}}
    json.dumps(reply, allow_nan=False)
    return reply


@contextlib.contextmanager
def _logged(place: int | None):
    """Sends what is printed to the log of the job at this place."""
    global _job
    before, _job = _job, place
    log = _Log()
    try:
        with contextlib.redirect_stdout(log), contextlib.redirect_stderr(log):
            yield
    finally:
        log.write("\n")  # a line not ended yet
        _job = before


def serve(function: Function) -> None:
    """Says that the tool is ready, then answers jobs until the worker stops."""

    def one(place: int | None, job: dict[str, Any]) -> dict[str, Any]:
        try:
            with _logged(place):
                result = function(job["params"], [Path(p) for p in job["inputs"]], Path(job["out"]))
            return _success(result)
        except Exception as e:
            return _failure(e)

    def answer(line: dict[str, Any]) -> dict[str, Any]:
        if "batch" in line:  # a tool that declares batch but takes one at a time
            return {"results": [one(place, job) for place, job in enumerate(line["batch"])]}
        return one(None, line)

    _serve(answer)


def serve_batch(function: Callable[[list[Job]], list[Any]]) -> None:
    """Like serve, for a function that takes several jobs at once and returns, for
    each, a result or the exception that is that job's alone. When it raises
    instead, the jobs are tried one by one, so that one bad input fails only its
    own job."""

    def run(jobs: list[Job]) -> list[dict[str, Any]]:
        results = function(jobs)
        if len(results) != len(jobs):
            raise ValueError(f"{len(results)} results for {len(jobs)} jobs")
        return [_failure(r) if isinstance(r, BaseException) else _success(r) for r in results]

    def alone(job: Job) -> dict[str, Any]:
        try:
            with _logged(job.place):
                return run([job])[0]
        except Exception as e:
            return _failure(e)

    def answer(line: dict[str, Any]) -> dict[str, Any]:
        if "batch" not in line:  # a manifest without batch: one job a line
            return alone(Job(0, line))
        jobs = [Job(place, request) for place, request in enumerate(line["batch"])]
        global _several
        if len(jobs) > 1:
            _several = True
            try:
                return {"results": run(jobs)}
            except Exception:
                traceback.print_exc()
            finally:
                _several = False
        return {"results": [alone(job) for job in jobs]}

    _serve(answer)


def _serve(handle: Callable[[dict[str, Any]], dict[str, Any]]) -> None:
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
        answer(handle(json.loads(line)))
