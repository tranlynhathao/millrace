"""A client for the Millrace API, with nothing but the standard library.

    import millrace_client

    mill = millrace_client.Client("http://localhost:58080", key)
    job = mill.run("pdf-text", ["paper.pdf"])
    mill.download(job["outputs"][0], "paper.txt")
"""

from __future__ import annotations

import hashlib
import hmac
import json
import shutil
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from typing import Any


class Error(Exception):
    """A problem the API reported."""

    def __init__(self, status: int, title: str, detail: str = ""):
        super().__init__(f"{status} {title}: {detail}".rstrip(": "))
        self.status, self.title, self.detail = status, title, detail


class Client:
    def __init__(self, server: str, key: str, timeout: float = 30):
        self.server, self.key, self.timeout = server.rstrip("/"), key, timeout

    def _call(self, method: str, path: str, body: Any = None, headers: dict[str, str] | None = None) -> Any:
        request = urllib.request.Request(self.server + path, method=method,
                                         data=None if body is None else json.dumps(body).encode())
        request.add_header("Authorization", "Bearer " + self.key)
        for name, value in (headers or {}).items():
            request.add_header(name, value)
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                return json.load(response)
        except urllib.error.HTTPError as e:
            try:
                problem = json.load(e)
            except ValueError:
                problem = {}
            raise Error(e.code, problem.get("title", e.reason), problem.get("detail", "")) from None

    def tools(self) -> list[dict[str, Any]]:
        return self._call("GET", "/v1/tools")["tools"]

    def upload(self, paths: list[str | Path]) -> list[str]:
        """Sends files straight to the object store and returns their keys."""
        if not paths:
            return []
        places = self._call("POST", "/v1/uploads", {"count": len(paths)})["uploads"]
        for place, path in zip(places, paths, strict=True):
            with open(path, "rb") as f:
                request = urllib.request.Request(place["url"], data=f, method=place["method"])
                request.add_header("Content-Length", str(Path(path).stat().st_size))
                urllib.request.urlopen(request, timeout=self.timeout).close()
        return [place["key"] for place in places]

    def submit(self, tool: str, inputs: list[str], params: dict[str, Any] | None = None,
               idempotency_key: str | None = None, cache: bool = False,
               workspace: str | None = None) -> dict[str, Any]:
        body = {"tool": tool, "inputs": inputs, "params": params or {}, "cache": cache}
        if workspace:  # a folder the job starts with and leaves for the next
            body["workspace"] = workspace
        return self._call("POST", "/v1/jobs", body, {"Idempotency-Key": idempotency_key or str(uuid.uuid4())})

    def job(self, job_id: str) -> dict[str, Any]:
        return self._call("GET", "/v1/jobs/" + urllib.parse.quote(job_id, safe=""))

    def log(self, job_id: str, after: int = 0) -> dict[str, Any]:
        """The lines a job wrote after the line with that id, and its progress."""
        return self._call("GET", f"/v1/jobs/{urllib.parse.quote(job_id, safe='')}/log?after={after}")

    def submit_run(self, pipeline: str, inputs: list[str], params: dict[str, Any] | None = None,
                   idempotency_key: str | None = None) -> dict[str, Any]:
        body = {"pipeline": pipeline, "inputs": inputs, "params": params or {}}
        return self._call("POST", "/v1/runs", body, {"Idempotency-Key": idempotency_key or str(uuid.uuid4())})

    def cancel_run(self, run_id: str) -> dict[str, Any]:
        """Stops a running run: what runs is ended and nothing more starts."""
        return self._call("POST", f"/v1/runs/{urllib.parse.quote(run_id, safe='')}/cancel")

    def get_run(self, run_id: str) -> dict[str, Any]:
        return self._call("GET", "/v1/runs/" + urllib.parse.quote(run_id, safe=""))

    def _wait(self, get, done, timeout: float) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while True:
            try:
                got = get()
                if done(got):
                    return got
            except Error as e:  # a busy or restarting server is waited out
                if e.status != 429 and e.status < 500:
                    raise
            if time.monotonic() > deadline:
                raise TimeoutError("not done in time; the work goes on")
            time.sleep(0.3)

    def wait(self, job_id: str, timeout: float = 600) -> dict[str, Any]:
        return self._wait(lambda: self.job(job_id), lambda j: j["state"] in ("succeeded", "failed", "dead"), timeout)

    def wait_run(self, run_id: str, timeout: float = 1800) -> dict[str, Any]:
        return self._wait(lambda: self.get_run(run_id), lambda r: r["state"] != "running", timeout)

    def run(self, tool: str, paths: list[str | Path], params: dict[str, Any] | None = None,
            workspace: str | None = None) -> dict[str, Any]:
        """Uploads files, submits a job and waits for it."""
        return self.wait(self.submit(tool, self.upload(paths), params, workspace=workspace)["id"])

    def download(self, output: dict[str, Any], path: str | Path) -> None:
        with urllib.request.urlopen(output["url"], timeout=self.timeout) as response, open(path, "wb") as f:
            shutil.copyfileobj(response, f)


def verify_webhook(secret: str, header: str, body: bytes, tolerance: float = 300) -> None:
    """Raises ValueError unless the request was signed with the secret recently.

    Within the tolerance, and across retries, the Millrace-Delivery header names
    the event: act on each id once.
    """
    parts = dict(p.partition("=")[::2] for p in header.split(","))
    t = parts.get("t", "")
    signature = hmac.new(secret.encode(), t.encode() + b"." + body, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(signature, parts.get("v1", "")):
        raise ValueError("the signature does not match")
    if not t.isdigit() or abs(time.time() - int(t)) > tolerance:
        raise ValueError("the request is too old, or from the future")
