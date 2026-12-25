"""Measures embed and scene by size of batch, on a CPU and on a GPU, through the whole service on one machine.

For a Colab runtime with a GPU (Ubuntu, root): Postgres, NATS, SeaweedFS and the released API and worker programs
run beside the two tools, whose program and manifest come from the commit given. Upload this file and run it:

    colab new -s s61 --gpu T4 && colab exec -s s61 -f test/load/gpu/run.py --timeout 900

It leaves /content/gpu.json and prints it.
"""

import glob
import io
import json
import os
import shutil
import subprocess
import sys
import sysconfig
import tarfile
import time
import urllib.error
import urllib.request

RELEASE = "0.4.0"
SOURCE = "1bc881b6863714ac5b51377066e205d221b680a8"  # the commit the tools' programs and manifests are read from
REPOSITORY = "tranlynhathao/millrace"
ROOT = "/content/mr"
EMBED_JOBS, SCENE_JOBS = 1000, 6


def sh(command, **kw):
    done = subprocess.run(command, shell=True, text=True, capture_output=True, **kw)
    if done.returncode:
        raise SystemExit(f"{command}: {done.stdout[-2000:]} {done.stderr[-2000:]}")
    return done.stdout


def get(url, headers=None):
    """Downloads, trying again: hosts shared by many users are often told to wait."""
    for attempt in range(6):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers or {}), timeout=300) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            if e.code not in (429, 500, 502, 503, 504) or attempt == 5:
                raise
            time.sleep(5 * 2**attempt)


def image(name, wanted, into):
    """Takes the files under `wanted` out of a released image, without Docker."""
    base = f"https://ghcr.io/v2/{REPOSITORY}/{name}"
    token = json.loads(get(f"https://ghcr.io/token?scope=repository:{REPOSITORY}/{name}:pull"))["token"]
    headers = {"Authorization": "Bearer " + token, "Accept": ", ".join([
        "application/vnd.oci.image.index.v1+json", "application/vnd.oci.image.manifest.v1+json"])}
    index = json.loads(get(f"{base}/manifests/{RELEASE}", headers))
    digest = next(m["digest"] for m in index["manifests"]
                  if m["platform"]["architecture"] == "amd64" and m["platform"]["os"] == "linux")
    for layer in json.loads(get(f"{base}/manifests/{digest}", headers))["layers"]:
        with tarfile.open(fileobj=io.BytesIO(get(f"{base}/blobs/{layer['digest']}", headers)), mode="r:*") as tar:
            tar.extractall(into, members=[m for m in tar if m.name.startswith(wanted) and m.isfile()], filter="tar")
    return digest


def source(path):
    return get(f"https://raw.githubusercontent.com/{REPOSITORY}/{SOURCE}/{path}")


def setup():
    os.makedirs(ROOT, exist_ok=True)
    os.chdir(ROOT)
    sh("apt-get update -qq && apt-get install -y -qq postgresql >/dev/null")
    sh("curl -sSfL https://github.com/nats-io/nats-server/releases/download/v2.15.4/nats-server-v2.15.4-linux-amd64.tar.gz"
       " | tar xz --strip-components=1")
    sh("curl -sSfL https://github.com/seaweedfs/seaweedfs/releases/download/4.59/linux_amd64.tar.gz | tar xz")
    sh(f"{sys.executable} -m pip uninstall -y -q onnxruntime onnxruntime-gpu")
    sh(f"{sys.executable} -m pip install -q 'onnxruntime-gpu[cuda,cudnn]==1.32.0' numpy==2.5.5 pillow==13.0.0"
       " tokenizers==1.0.1 flatbuffers protobuf")
    digests = {"api": image("api", ("api",), "api-image"), "embed": image("embed", ("model/", "usr/local/bin/worker", "tool/"), "embed-image"),
               "scene": image("scene", ("tool/", "usr/local/bin/worker"), "scene-image")}
    os.makedirs("/model", exist_ok=True)
    shutil.copytree("embed-image/model", "/model", dirs_exist_ok=True)
    sh("chmod +x api-image/api embed-image/usr/local/bin/worker")
    for tool in ("embed", "scene"):
        for f in ("main.py", "tool.yaml"):
            with open(f"{tool}-image/tool/{f}", "wb") as out:
                out.write(source(f"tools/{tool}/{f}"))
        with open(f"{tool}-image/tool/millrace.py", "wb") as out:
            out.write(source("sdk/python/millrace.py"))
    with open("millrace_client.py", "wb") as out:
        out.write(source("sdk/python/millrace_client.py"))
    with open("s3.json", "wb") as out:
        out.write(source("deploy/compose/s3.json"))
    return digests


def start(name, command, env=None):
    return subprocess.Popen(command, env={**os.environ, **(env or {})}, stdout=open(f"{ROOT}/{name}.log", "w"),
                            stderr=subprocess.STDOUT)


def wait_for(url, log):
    for _ in range(200):
        try:
            urllib.request.urlopen(url, timeout=5).close()
            return
        except urllib.error.HTTPError:
            return
        except OSError:
            time.sleep(0.3)
    with open(f"{ROOT}/{log}.log") as f:
        raise SystemExit(f"nothing answers at {url}:\n{f.read()[-3000:]}")


def sql(query):
    return sh(f"su postgres -c \"psql -d millrace -Atc \\\"{query}\\\"\"").strip()


def services():
    for folder in ("s3", "nats", "work"):
        os.makedirs(f"{ROOT}/{folder}", exist_ok=True)
    sh("service postgresql start")
    sh("su postgres -c \"psql -c \\\"CREATE USER millrace PASSWORD 'millrace'\\\" -c 'CREATE DATABASE millrace OWNER millrace'\"")
    start("nats", ["./nats-server", "-js", "-sd", f"{ROOT}/nats"])
    start("s3", ["./weed", "server", f"-dir={ROOT}/s3", "-s3", "-s3.port=8933", "-master.port=9933", "-volume.port=8934", "-filer.port=8935", f"-s3.config={ROOT}/s3.json", "-master.volumeSizeLimitMB=256"])
    wait_for("http://127.0.0.1:8933/", "s3")
    time.sleep(8)  # the object store's volume servers register after the gateway listens


ENV = {"DATABASE_URL": "postgres://millrace:millrace@127.0.0.1:5432/millrace", "NATS_URL": "nats://127.0.0.1:4222",
       "S3_ENDPOINT": "127.0.0.1:8933", "S3_ACCESS_KEY": "millrace-dev", "S3_SECRET_KEY": "millrace-dev-secret"}
# CUDA's libraries as pip installs them, where onnxruntime in a tool will find them.
ENV["LD_LIBRARY_PATH"] = ":".join(glob.glob(sysconfig.get_paths()["purelib"] + "/nvidia/*/lib") + [os.environ.get("LD_LIBRARY_PATH", "")])
PROVIDER = ("import onnxruntime as o; print(o.InferenceSession('/model/model.onnx', "
            "providers=['CUDAExecutionProvider', 'CPUExecutionProvider']).get_providers()[0])")


def gpu_memory():
    """MiB held on the GPU by the programs using it."""
    out = sh("nvidia-smi --query-compute-apps=used_memory --format=csv,noheader,nounits").split()
    return sum(int(x) for x in out if x.isdigit())


def manifest(tool, revision, batch):
    """A copy of the tool's manifest with this size of batch; a change needs a new revision."""
    import yaml
    with open(f"{tool}-image/tool/tool.yaml") as f:
        m = yaml.safe_load(f)
    m["revision"], m["cache"] = revision, False
    m.pop("sandbox", None)  # the released worker does not know it
    if batch is not None:
        m["run"].pop("batch", None)
        if batch > 1:
            m["run"]["batch"] = {"max": batch, "wait": "20ms"}
    path = f"{ROOT}/{tool}-image/tool/measure.yaml"
    with open(path, "w") as f:
        yaml.safe_dump(m, f)
    return path


def measure(client, tool, device, revision, batch, inputs, jobs):
    env = {**ENV, "TOOL": manifest(tool, revision, batch), "WORK_DIR": f"{ROOT}/work", "METRICS_ADDR": "127.0.0.1:8938"}
    if device == "cpu":
        env["CUDA_VISIBLE_DEVICES"] = ""
    worker = f"{ROOT}/{tool}-image/usr/local/bin/worker"
    sh(f"{worker} -register", env={**os.environ, **env})
    ids = [client.submit(tool, inputs)["id"] for _ in range(jobs)]
    name = f"{tool}-{device}-{revision}"
    process, held = start(name, [worker], env), 0
    listed = ",".join(f"'{i}'" for i in ids)
    try:
        for _ in range(600):
            held = max(held, gpu_memory())
            left = sql(f"SELECT count(*) FROM jobs WHERE id IN ({listed}) AND state IN ('queued','running')")
            if left == "0":
                break
            if process.poll() is not None:
                raise SystemExit(open(f"{ROOT}/{name}.log").read()[-3000:])
            time.sleep(1)
    finally:
        process.terminate()
        process.wait(60)
    took, ok = sql(f"SELECT extract(epoch FROM max(finished_at) - min(started_at)), "
                   f"count(*) FILTER (WHERE state = 'succeeded') FROM jobs WHERE id IN ({listed})").split("|")
    return {"tool": tool, "device": device, "jobs": jobs, "succeeded": int(ok), "seconds": round(float(took), 2),
            "jobs_per_second": round(int(ok) / float(took), 2), "gpu_mib": held}


def main():
    started = time.time()
    digests = setup()
    services()
    api = start("api", [f"{ROOT}/api-image/api"], {**ENV, "BOOTSTRAP_API_KEY": "measure-key", "RATE_PER_SECOND": "100000",
                                                   "S3_PUBLIC_ENDPOINT": "127.0.0.1:8933",
                                                   "HTTP_ADDR": "127.0.0.1:8936", "METRICS_ADDR": "127.0.0.1:8937"})
    wait_for("http://127.0.0.1:8936/healthz", "api")
    sys.path.insert(0, ROOT)
    from millrace_client import Client

    client = Client("http://127.0.0.1:8936", "measure-key")
    text = f"{ROOT}/mill.txt"
    with open(text, "wb") as f:
        f.write(source("test/data/mill.txt"))
    from PIL import Image, ImageDraw
    photos = []
    for i in range(8):  # eight views of the same shapes, each shifted: what is in them does not change the work
        picture = Image.new("RGB", (640, 480), (90, 110, 130))
        draw = ImageDraw.Draw(picture)
        for k in range(12):
            x = 40 + k * 50 - i * 9
            draw.rectangle([x, 120 + (k % 4) * 50, x + 36, 200 + (k % 4) * 50], fill=(k * 20, 200 - k * 12, 60 + k * 9))
        picture.save(f"{ROOT}/view{i}.jpg", quality=90)
        photos.append(f"{ROOT}/view{i}.jpg")

    result = {"release": RELEASE, "tools_from": SOURCE, "images": digests,
              "gpu": sh("nvidia-smi --query-gpu=name,driver_version,memory.total --format=csv,noheader").strip(),
              "cpus": os.cpu_count(), "cpu": sh("lscpu | grep 'Model name' | cut -d: -f2").strip(), "runs": []}
    for device, hidden in (("gpu", {}), ("cpu", {"CUDA_VISIBLE_DEVICES": ""})):
        said = sh(f"{sys.executable} -c \"{PROVIDER}\"", env={**os.environ, **ENV, **hidden})
        result[device + "_provider"] = said.strip().splitlines()[-1]
    print(result["gpu_provider"], result["cpu_provider"], flush=True)
    text_key = client.upload([text])
    revision = {"embed": 100, "scene": 100}
    # The GPU first: if the time runs short, its numbers are the ones that cannot be had elsewhere.
    for device in ("gpu", "cpu"):
        for batch in (1, 8, 32):
            revision["embed"] += 1
            result["runs"].append({"batch": batch, **measure(client, "embed", device, revision["embed"], batch, text_key, EMBED_JOBS)})
            print(json.dumps(result["runs"][-1]), flush=True)
        for views in (1, 4, 8):
            revision["scene"] += 1
            keys = client.upload(photos[:views])
            result["runs"].append({"views": views, **measure(client, "scene", device, revision["scene"], None, keys, SCENE_JOBS)})
            print(json.dumps(result["runs"][-1]), flush=True)
    result["minutes"] = round((time.time() - started) / 60, 1)
    api.terminate()
    with open("/content/gpu.json", "w") as f:
        json.dump(result, f, indent=1)
    print(json.dumps(result))


main()
