"""Do the versions deploy/gpu locks run embed's and scene's models on a GPU, and
does ORT_DISABLE_TELEMETRY keep ONNX Runtime off the network?

For a Colab runtime with a GPU:

    colab new -s s62 --gpu T4 && colab exec -s s62 -f test/load/gpu/recipe.py --timeout 900

It leaves /content/recipe.json and prints it.
"""

import json
import os
import subprocess
import sys
import sysconfig
import urllib.request

SOURCE = "1a99a48"  # the commit requirements.txt is read from
RAW = f"https://raw.githubusercontent.com/tranlynhathao/millrace/{SOURCE}"
HF = "https://huggingface.co"
MODELS = {
    "embed.onnx": f"{HF}/sentence-transformers/all-MiniLM-L6-v2/resolve/1110a243fdf4706b3f48f1d95db1a4f5529b4d41/onnx/model.onnx",
    "model.onnx": f"{HF}/onnx-community/depth-anything-v3-small/resolve/0b6a7f3bf5595f9950b91389e0da3a0de130324c/onnx/model.onnx",
    "model.onnx_data": f"{HF}/onnx-community/depth-anything-v3-small/resolve/0b6a7f3bf5595f9950b91389e0da3a0de130324c/onnx/model.onnx_data",
}
RUN = """
import sys, numpy as np, onnxruntime as o
def open_model(path):
    return o.InferenceSession(path, providers=["CUDAExecutionProvider", "CPUExecutionProvider"])
embed = open_model("embed.onnx")
ids = np.ones((8, 32), np.int64)
embed.run(None, {i.name: ids for i in embed.get_inputs()})
scene = open_model("model.onnx")
shape = [d if isinstance(d, int) else n for d, n in zip(scene.get_inputs()[0].shape, (1, 2, 3, 280, 504))]
kind = np.uint8 if "uint8" in scene.get_inputs()[0].type else np.float32
scene.run(None, {scene.get_inputs()[0].name: np.zeros(shape, kind)})
print(o.__version__, embed.get_providers()[0], scene.get_providers()[0])
"""
WAIT = "import time, onnxruntime as o; o.InferenceSession('embed.onnx', providers=['CPUExecutionProvider']); time.sleep(20)"


def sh(command, **kw):
    done = subprocess.run(command, shell=True, text=True, capture_output=True, **kw)
    if done.returncode:
        raise SystemExit(f"{command}: {done.stdout[-2000:]} {done.stderr[-2000:]}")
    return done.stdout


def connects(env):
    """How many connections over the internet a program that loads a model tries to make."""
    sh(f'strace -f -e trace=connect -o connects.log {sys.executable} -c "{WAIT}"', env={**os.environ, **env})
    with open("connects.log") as log:
        return sum("_port=htons(443)" in line for line in log)


def main():
    os.chdir("/content")
    urllib.request.urlretrieve(f"{RAW}/deploy/gpu/requirements.txt", "requirements.txt")
    for name, url in MODELS.items():
        urllib.request.urlretrieve(url, name)
    sh("apt-get install -y -qq strace >/dev/null")
    sh(f"{sys.executable} -m pip uninstall -y -q onnxruntime onnxruntime-gpu")
    sh(f"{sys.executable} -m pip install -q --no-deps --require-hashes -r requirements.txt")
    libs = f"{sysconfig.get_paths()['purelib']}/nvidia"
    path = sh(f"find {libs} -name lib -type d | paste -sd:").strip()
    # The driver's own library stays where the runtime already looks for it.
    env = {**os.environ, "LD_LIBRARY_PATH": f"{path}:{os.environ.get('LD_LIBRARY_PATH', '')}"}
    result = {
        "source": SOURCE,
        "gpu": sh("nvidia-smi --query-gpu=name,driver_version --format=csv,noheader").strip(),
        "python": sys.version.split()[0],
        "installed": sh(f"{sys.executable} -m pip list 2>/dev/null | grep -Ei '^(onnxruntime|nvidia-c|nvidia-nv)'").split("\n")[:-1],
        "ran": sh(f'{sys.executable} -c "$RUN"', env={**env, "RUN": RUN}).strip(),
        "connects_by_default": connects({"ORT_DISABLE_TELEMETRY": "0"}),
        "connects_when_disabled": connects({"ORT_DISABLE_TELEMETRY": "1"}),
    }
    text = json.dumps(result, indent=1)
    with open("recipe.json", "w") as f:
        f.write(text)
    print(text)


main()
