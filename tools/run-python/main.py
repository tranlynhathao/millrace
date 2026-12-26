"""Runs a piece of Python as one job and keeps what it wrote.

The worker's sandbox is what holds the code; nothing here tries to.
Usage: main.py <folder for the results> <code> [files...]

With MILLRACE_WORKSPACE set, the code runs in that folder, which the worker
keeps for the next job; only what this job made or changed comes back.
"""

import contextlib
import hashlib
import io
import json
import os
import sys
import tempfile
import traceback
import zipfile
from pathlib import Path

KEPT = 1 << 20  # of what the code prints
RESULT = 1 << 16  # of result.json, which becomes the job's result


class Tee(io.TextIOBase):
    """Passes what is printed to the job's log and keeps the start of it."""

    def __init__(self):
        self.kept = io.StringIO()

    def write(self, text):
        sys.__stderr__.write(text)
        self.kept.write(text[: max(0, KEPT - self.kept.tell())])
        return len(text)

    def flush(self):
        sys.__stderr__.flush()


def contents(folder: Path) -> dict[str, bytes]:
    """The files of the folder, each by the digest of what it holds."""
    found = {}
    for path in sorted(folder.rglob("*")):
        if path.is_file() and not path.is_symlink():
            with path.open("rb") as f:
                found[path.relative_to(folder).as_posix()] = hashlib.file_digest(f, "sha256").digest()
    return found


def result(path: Path) -> dict:
    """The object the code wrote to be the job's result."""
    if path.stat().st_size > RESULT:
        raise ValueError(f"is over {RESULT} bytes")
    found = json.loads(path.read_bytes())
    if not isinstance(found, dict):
        raise ValueError("must hold a JSON object")
    return found


def main(out: Path, code: str, files: list[str]) -> int:
    kept = os.environ.get("MILLRACE_WORKSPACE")
    folder = Path(kept) if kept else Path(tempfile.mkdtemp(prefix="code-"))
    before = contents(folder)
    os.chdir(folder)
    sys.argv = ["code", *files]
    said, failure = Tee(), None
    with contextlib.redirect_stdout(said), contextlib.redirect_stderr(said):
        try:
            exec(compile(code, "code.py", "exec"), {"__name__": "__main__"})
        except SystemExit as e:
            if e.code not in (None, 0):
                failure = f"the code ended with {e.code!r}"
        except BaseException as e:  # whatever it raised is the job's answer
            traceback.print_exc()
            failure = f"{type(e).__name__}: {e}"
    if failure:
        sys.stderr.flush()
        print(json.dumps({"error": "code_failed", "message": failure[:2000]}))
        return 2
    written = [name for name, digest in contents(folder).items() if before.get(name) != digest]
    answer = {}
    if "result.json" in written:
        try:
            answer = result(folder / "result.json")
        except ValueError as e:
            print(json.dumps({"error": "code_failed", "message": f"result.json: {e}"}))
            return 2
    with zipfile.ZipFile(out / "result.zip", "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("output.txt", said.kept.getvalue())
        for name in written:
            if name != "output.txt":
                archive.write(folder / name, name)
    print(json.dumps(answer | {"files": len(written)}))
    return 0


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1]), sys.argv[2], sys.argv[3:]))
