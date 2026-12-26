"""Rebuilds what a few photos show as coloured points in 3D, with Depth Anything 3 Small.

The model gives each photo's depth and, from all the photos together, where each camera stood.
Every pixel then has a place in one shared space.
"""

from __future__ import annotations

import json
import os
import struct
import sys
import warnings
from pathlib import Path

# ONNX Runtime's Linux builds report to Microsoft unless told not to, before it is imported.
os.environ["ORT_DISABLE_TELEMETRY"] = "1"

import millrace
import numpy as np
import onnxruntime as ort
from PIL import Image, ImageOps

LONG_SIDE, PATCH = 504, 14  # the size the model was trained at; sides are multiples of a patch
MEAN = np.array([0.485, 0.456, 0.406], np.float32)
SPREAD = np.array([0.229, 0.224, 0.225], np.float32)
MOST_PIXELS = 50_000_000

warnings.simplefilter("error", Image.DecompressionBombWarning)
Image.MAX_IMAGE_PIXELS = MOST_PIXELS


def load(paths: list[Path]) -> np.ndarray:
    """The photos as one (n, height, width, 3) array of bytes, all cut to the first one's shape."""
    photos, size = [], None
    for i, path in enumerate(paths, 1):
        try:
            photo = ImageOps.exif_transpose(Image.open(path)).convert("RGB")
        except (Image.DecompressionBombWarning, Image.DecompressionBombError):
            raise millrace.Refused("image_too_large", f"photo {i} has over {MOST_PIXELS} pixels")
        except (OSError, SyntaxError, ValueError):
            raise millrace.Refused("unreadable_image", f"photo {i} cannot be read")
        if size is None:
            scale = LONG_SIDE / max(photo.size)
            size = tuple(max(1, round(side * scale / PATCH)) * PATCH for side in photo.size)
        photos.append(np.asarray(ImageOps.fit(photo, size, Image.Resampling.BICUBIC)))
    return np.stack(photos)


def place(
    depth: np.ndarray, to_camera: np.ndarray, lens: np.ndarray
) -> tuple[np.ndarray, np.ndarray]:
    """Where every pixel's point is, and each camera's (position, rotation), in shared space."""
    n, height, width = depth.shape
    v, u = np.mgrid[:height, :width].astype(np.float32)
    rays = np.stack([u, v, np.ones_like(u)], -1) @ np.linalg.inv(lens)[:, None].mT
    turn, shift = to_camera[:, :, :3], to_camera[:, :, 3]
    poses = np.concatenate([turn.mT, -(turn.mT @ shift[:, :, None])], 2)
    points = (rays * depth[..., None]).reshape(n, -1, 3) @ poses[:, :, :3].mT
    return (points + poses[:, None, :, 3]).reshape(n, height, width, 3), poses


def solid(depth: np.ndarray) -> np.ndarray:
    """Pixels that are not smeared between something near and something far."""
    jump = np.zeros_like(depth)
    for axis in (1, 2):
        step = np.abs(np.diff(depth, axis=axis))
        first, last = [slice(None)] * 3, [slice(None)] * 3
        first[axis], last[axis] = slice(None, -1), slice(1, None)
        for side in (tuple(first), tuple(last)):
            jump[side] = np.maximum(jump[side], step)
    return jump < 0.03 * depth


def glb(points: np.ndarray, colours: np.ndarray) -> bytes:
    """A binary glTF file with one cloud of points. glTF keeps colours linear, unlike photos."""
    share = colours.astype(np.float32) / 255
    linear = np.where(share <= 0.04045, share / 12.92, ((share + 0.055) / 1.055) ** 2.4)
    paint = np.full((len(points), 4), 65535, np.uint16)
    paint[:, :3] = np.round(linear * 65535)
    data = points.astype("<f4").tobytes() + paint.astype("<u2").tobytes()
    split, count = points.size * 4, len(points)
    head = {
        "asset": {"version": "2.0"},
        "scene": 0,
        "scenes": [{"nodes": [0]}],
        "nodes": [{"mesh": 0}],
        "meshes": [{"primitives": [{"attributes": {"POSITION": 0, "COLOR_0": 1}, "mode": 0}]}],
        "buffers": [{"byteLength": len(data)}],
        "bufferViews": [
            {"buffer": 0, "byteLength": split},
            {"buffer": 0, "byteOffset": split, "byteLength": len(data) - split},
        ],
        "accessors": [
            {
                "bufferView": 0,
                "componentType": 5126,
                "count": count,
                "type": "VEC3",
                "min": points.min(0).tolist(),
                "max": points.max(0).tolist(),
            },
            {
                "bufferView": 1,
                "componentType": 5123,
                "normalized": True,
                "count": count,
                "type": "VEC4",
            },
        ],
    }
    text = json.dumps(head, separators=(",", ":")).encode()
    text += b" " * (-len(text) % 4)
    size = 12 + 8 + len(text) + 8 + len(data)
    return b"".join(
        [
            struct.pack("<4sII", b"glTF", 2, size),
            struct.pack("<I4s", len(text), b"JSON"),
            text,
            struct.pack("<I4s", len(data), b"BIN\0"),
            data,
        ]
    )


class Model:
    def __init__(self, path: Path):
        # A GPU when the onnxruntime installed can use one; the released image has the one for the CPU only.
        providers = [p for p in ("CUDAExecutionProvider", "CPUExecutionProvider") if p in ort.get_available_providers()]
        self.session = ort.InferenceSession(str(path), providers=providers)
        print("running on", self.session.get_providers()[0], file=sys.stderr)
        self.see(np.zeros((1, 280, LONG_SIDE, 3), np.uint8))  # the first run is slow; have it now

    def see(self, photos: np.ndarray) -> list[np.ndarray]:
        pixels = ((photos.astype(np.float32) / 255 - MEAN) / SPREAD).transpose(0, 3, 1, 2)[None]
        names = ["predicted_depth", "extrinsics", "intrinsics"]
        return [a[0] for a in self.session.run(names, {"pixel_values": pixels})]


def run(model: Model, params: dict, inputs: list[Path], out: Path) -> dict:
    photos = load(inputs)
    print(f"{len(photos)} photos of {photos.shape[2]}x{photos.shape[1]} pixels")
    millrace.progress(10)
    depth, to_camera, lens = model.see(photos)
    print("depths and camera positions found")
    millrace.progress(70)
    points, poses = place(depth, to_camera, lens)
    keep = np.flatnonzero(solid(depth))
    if len(keep) == 0:
        raise millrace.Refused("nothing_solid", "no part of the photos has a depth to trust")
    if len(keep) > params["points"]:
        keep = np.random.default_rng(0).choice(keep, params["points"], replace=False)
    # Cameras look along +z with y down; glTF has y up and looks along -z.
    flip = np.array([1, -1, -1])
    cloud = (points.reshape(-1, 3)[keep] * flip).astype(np.float32)
    (out / "scene.glb").write_bytes(glb(cloud, photos.reshape(-1, 3)[keep]))
    width = photos.shape[2]
    return {
        "points": len(keep),
        "cameras": [
            {
                "position": (pose[:, 3] * flip).round(4).tolist(),
                "looks_along": (pose[:, 2] * flip).round(4).tolist(),
                "field_of_view": round(float(np.degrees(2 * np.arctan(width / 2 / k[0, 0]))), 1),
            }
            for pose, k in zip(poses, lens, strict=True)
        ],
    }


if __name__ == "__main__":
    model = Model(Path(__file__).with_name("model.onnx"))
    millrace.serve(lambda params, inputs, out: run(model, params, inputs, out))
