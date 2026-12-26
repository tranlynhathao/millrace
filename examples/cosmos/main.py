"""The steps of examples/cosmos/pipeline.yaml: worldgauge checks the videos that
NVIDIA's Cosmos generated for one stretch of road against its labels.

Usage: main.py sample <out> <seed> <parts>
       main.py detect <out> <part> <sample>
       main.py judge  <out> <sample> <found>...

worldgauge (https://github.com/tranlynhathao/worldgauge, Apache-2.0) does the
work; what it downloads goes to the job's temporary folder. The last line of
output is the job's result.
"""

import contextlib
import gzip
import json
import os
import shutil
import subprocess
import sys
import tempfile
from collections import defaultdict
from pathlib import Path

from worldgauge import archive, check, cosmos, detect, judge

HERE = Path(__file__).resolve().parent
ATTRIBUTION = (
    "Videos and labels: NVIDIA PhysicalAI-Autonomous-Vehicle-Cosmos-Drive-Dreams, CC BY 4.0. Built on NVIDIA Cosmos."
)


def worldgauge(*args: object) -> None:
    # Its own lines are the job's log, not its result.
    subprocess.run(["worldgauge", *map(str, args)], check=True, stdout=sys.stderr)


def sample(out: Path, data: Path, seed: str, parts: str) -> dict:
    """One stretch of road with people near it: its videos in seven kinds of weather."""
    kept = out / "sample.csv.gz"
    worldgauge(
        "sample", "--index", HERE / "index" / "videos.csv.gz", "--survey", HERE / "survey.jsonl",
        "--stretches", 1, "--seed", seed, "--data", data, "--out", kept,
    )  # fmt: skip
    videos = [cosmos.Video.named(e.name) for e in archive.load_index(kept)]
    n = max(1, min(int(parts), len(videos)))
    return {
        "parts": [f"{i}/{n}" for i in range(1, n + 1)],
        "videos": len(videos),
        "stretch": f"{videos[0].clip} {videos[0].chunk}",
    }


def find(out: Path, data: Path, part: str, sampled: str) -> dict:
    """The road users of this part's videos."""
    kept = data / "sample.csv.gz"
    shutil.copy(sampled, kept)
    found = out / "found.jsonl"
    worldgauge("detect", "--sample", kept, "--model", HERE / "model.onnx", "--data", data, "--part", part, "--out", found)
    with found.open() as lines:
        return {"frames": sum(1 for _ in lines)}


def missed(out: Path, data: Path, sampled: Path, rows: list[dict]) -> None:
    """A crop of one frame with the person the labels have and the video does not."""
    from PIL import Image, ImageDraw

    gone = [
        (r, frame)
        for r in rows
        if r.get("kind") in check.PEOPLE
        for frame, found in r["looks"]
        if not found
    ]
    store = cosmos.Store(data)
    best = None
    # The nearest of those missed most often is the one easiest to see by eye.
    for r, frame in sorted(gone, key=lambda g: (g[0]["drawn"], g[0]["metres"]))[:20]:
        scene = store.scene(r["clip"], r["chunk"])
        sights = dict(judge.asked(scene, range(5, 121, 10)).get(r["object"], []))
        if frame in sights:
            height = sights[frame].outline[3] - sights[frame].outline[1]
            if best is None or height > best[0]:
                best = height, r, frame, sights[frame].outline
    if best is None:  # everyone was drawn
        Image.new("RGB", (640, 360), "white").save(out / "missed.jpg", quality=85)
        return
    _, r, frame, outline = best
    name = cosmos.Video(r["clip"], r["chunk"], r["weather"])
    entry = next(e for e in archive.load_index(sampled) if cosmos.Video.named(e.name) == name)
    path = store.videos([entry])[name]
    _, pixels = next(detect.frames(path, [frame]))
    picture = Image.fromarray(pixels)
    left, top, right, bottom = (float(v) for v in outline)
    ImageDraw.Draw(picture).rectangle((left, top, right, bottom), outline=(220, 30, 30), width=3)
    x, y = (left + right) / 2, (top + bottom) / 2
    wide, high = 640, 360
    x0 = int(min(max(0, x - wide / 2), picture.width - wide))
    y0 = int(min(max(0, y - high / 2), picture.height - high))
    picture.crop((x0, y0, x0 + wide, y0 + high)).save(out / "missed.jpg", quality=85)


def judged(out: Path, data: Path, sampled: str, found: list[str]) -> dict:
    """Each object of the scene against what was found, and how much was drawn."""
    kept = data / "sample.csv.gz"
    shutil.copy(sampled, kept)
    folder = data / "found"
    folder.mkdir()
    for i, path in enumerate(found):
        shutil.copy(path, folder / f"{i}.jsonl")
    findings = out / "findings.jsonl"
    worldgauge("judge", "--found", folder, "--data", data, "--out", findings)
    rows = [json.loads(line) for line in findings.read_text().splitlines()]
    objects = [r for r in rows if "object" in r]
    count: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    for r in objects:
        kind = "people" if r["kind"] in check.PEOPLE else "vehicles"
        for _, was in r["looks"]:
            count[kind][0] += 1
            count[kind][1] += bool(was)
    missed(out, data, kept, objects)
    return {
        "videos": len({(r["clip"], r["chunk"], r["weather"]) for r in rows}),
        "objects": len(objects),
        **{kind: {"looks": looks, "found": was} for kind, (looks, was) in sorted(count.items())},
        "attribution": ATTRIBUTION,
    }


def main(step: str, out: Path, *args: str) -> None:
    with tempfile.TemporaryDirectory() as temporary, contextlib.redirect_stdout(sys.stderr):
        data = Path(temporary)
        if step == "sample":
            result = sample(out, data, *args)
        elif step == "detect":
            result = find(out, data, *args)
        else:
            result = judged(out, data, args[0], list(args[1:]))
    print(json.dumps(result))


if __name__ == "__main__":
    os.environ.setdefault("PYTHONUNBUFFERED", "1")
    # ONNX Runtime's Linux builds report to Microsoft unless told not to; these tools have the network.
    os.environ["ORT_DISABLE_TELEMETRY"] = "1"
    main(sys.argv[1], Path(sys.argv[2]), *sys.argv[3:])
