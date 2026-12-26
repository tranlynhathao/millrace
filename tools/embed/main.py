"""Sentence embeddings with all-MiniLM-L6-v2, several texts at once."""

import json
import os
import sys

# ONNX Runtime's Linux builds report to Microsoft unless told not to, before it is imported.
os.environ["ORT_DISABLE_TELEMETRY"] = "1"

import numpy as np
import onnxruntime
from tokenizers import Padding, Tokenizer, Truncation

import millrace

editable = Tokenizer.from_file("/model/tokenizer.json")
editable.truncation = Truncation(max_length=256)
editable.padding = Padding()  # to the longest text of the batch
tokenizer = editable.compile()
# A GPU when the onnxruntime installed can use one; the released image has the one for the CPU only.
providers = [p for p in ("CUDAExecutionProvider", "CPUExecutionProvider") if p in onnxruntime.get_available_providers()]
model = onnxruntime.InferenceSession("/model/model.onnx", providers=providers)
print("running on", model.get_providers()[0], file=sys.stderr)


def embed(texts):
    encoded = tokenizer.encode_batch(texts)
    ids = np.array([e.ids for e in encoded], dtype=np.int64)
    mask = np.array([e.attention_mask for e in encoded], dtype=np.int64)
    pieces = model.run(None, {"input_ids": ids, "attention_mask": mask, "token_type_ids": np.zeros_like(ids)})[0]
    # A text's vector is the mean of its pieces', the padding left out.
    mean = (pieces * mask[:, :, None]).sum(axis=1) / mask.sum(axis=1, keepdims=True)
    return mean / np.linalg.norm(mean, axis=1, keepdims=True), mask.sum(axis=1)


def read(job):
    try:
        text = job.inputs[0].read_text(encoding="utf-8").strip()
    except UnicodeDecodeError:
        return millrace.Refused("not_text", "the file is not UTF-8 text")
    return text or millrace.Refused("empty", "the file has no text")


def run(jobs):
    results = [read(job) for job in jobs]
    good = [i for i, text in enumerate(results) if isinstance(text, str)]
    if good:
        vectors, pieces = embed([results[i] for i in good])
        for i, vector, n in zip(good, vectors, pieces):
            path = jobs[i].out / "embedding.json"
            path.write_text(json.dumps({"dimensions": len(vector), "vector": [round(float(x), 6) for x in vector]}))
            results[i] = {"pieces": int(n)}
    return results


millrace.serve_batch(run)
