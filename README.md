# Millrace

Millrace runs your programs and AI models as jobs behind one HTTP API: describe a program in a small file and it
gets a queue, retries, workers that scale, pipelines, a console and a place in the tool list of any AI agent. An
accepted job is not lost, and a worker that dies neither loses nor doubles its result.

**[See it](https://tranlynhathao.github.io/millrace/)**: recorded runs where a worker is killed, the queue stops and a
burst of jobs arrives, a pipeline that does nothing twice, and a room that one of the tools rebuilt in 3D.

<a href="https://tranlynhathao.github.io/millrace/#queue"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/outage.dark.svg">
  <img src="docs/outage.light.svg" width="880" alt="A recorded run, time from left to right. The queue stops for ten seconds. Jobs keep arriving and pile up in the database; when the queue is back they all move to it at once, and three workers finish every one of them.">
</picture></a>

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/service.dark.svg">
  <img src="docs/diagrams/service.light.svg" width="880" alt="A client, which can be an AI agent, uploads files to object storage and submits a job to the API. The API writes the job and its queue message to Postgres in one transaction, and a relay publishes the message to NATS JetStream, which has one queue for each tool. Workers, each running one tool, take jobs from their queue, hold a lease and record the result in Postgres, and read files from and write results to object storage, where the client downloads them.">
</picture>

- **An accepted job is not lost.** The job and its queue message are written in one Postgres transaction and
  relayed to NATS JetStream, so the API keeps accepting jobs while the queue is down.
- **A dead worker does not lose or double a result.** Workers hold a lease; when it runs out another worker takes
  the job over, and a fencing number keeps the first one from writing its result late.
- **A bad input fails once, a broken machine is retried.** What the tool refuses is a final answer. Crashes and
  timeouts are retried with backoff, then kept in a dead-letter stream.
- **A model is loaded once.** A tool can stay running between jobs, so only its start pays for loading. With KEDA it
  runs no worker at all while there is nothing to do.
- **A tool does not see the service's keys.** It gets its files and parameters, and an environment without the
  addresses and passwords that its worker holds.
- **One trace per job.** OpenTelemetry spans run from the request through the queue to each step of the worker.

## Start in five minutes

Needs Docker and Go 1.27. `make up` builds everything from source; on a 4-core GitHub Actions machine with nothing
cached it took 2 min 13 s.

```sh
git clone --recurse-submodules https://github.com/tranlynhathao/millrace && cd millrace
make up           # Postgres, NATS, object storage, the API and the four tools below
make e2e          # use the tools, refuse bad jobs, kill a worker, stop the queue
make monitoring   # dashboards on http://localhost:53000, traces on http://localhost:53001
```

```sh
go install ./cmd/millctl
export MILLRACE_KEY=millrace-dev-key
millctl tools
millctl run panorama -mode crop left.jpg right.jpg   # writes panorama.jpg
millctl run scene -points 500000 room1.jpg room2.jpg # writes scene.glb
millctl run transcribe speech.wav                    # writes transcript.txt and transcript.srt
millctl run pdf-text paper.pdf                       # writes text.txt
```

| Tool | What it does | How it runs |
|---|---|---|
| [`panorama`](tools/panorama) | stitches 2 to 8 photos with [Seam](https://github.com/tranlynhathao/seam), a C++ engine | a command for each job |
| [`scene`](tools/scene) | rebuilds a place in 3D with [Depth Anything 3 Small](https://huggingface.co/depth-anything/DA3-SMALL) | stays running, with its model in memory |
| [`transcribe`](tools/transcribe) | writes down what a recording says, as text and subtitles, with Whisper tiny | a command for each job |
| [`pdf-text`](tools/pdf-text) | takes the text out of a PDF, page by page; it does not read pictures of text | stays running |

`make kind` installs the Helm chart in a local cluster, where KEDA adds workers as the queue grows, and
`make kind-e2e` checks it. `make help` lists the rest.

## Install a release

[Releases](https://github.com/tranlynhathao/millrace/releases) have `millctl`, `api` and `worker` for Linux and macOS,
images for amd64 and arm64 with a software bill of materials, and the Helm chart. Postgres, NATS and an
S3-compatible store are yours to provide; [`deploy/chart/values.yaml`](deploy/chart/values.yaml) says what the chart
reads, and [`deploy/kind/values.yaml`](deploy/kind/values.yaml) is a filled-in example.

```sh
helm install millrace oci://ghcr.io/tranlynhathao/millrace/charts/millrace --version 0.2.0 -f values.yaml
```

Images, chart and checksums are signed with [cosign](https://docs.sigstore.dev) by the workflow that built them:

```sh
cosign verify ghcr.io/tranlynhathao/millrace/api:0.2.0 \
  --certificate-identity https://github.com/tranlynhathao/millrace/.github/workflows/release.yml@refs/tags/v0.2.0 \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

There is no image of `panorama`: its engine has no licence yet, so you build it yourself.

## Console

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/console.dark.png">
  <img src="docs/console.light.png" width="880" alt="The console showing a pipeline run: the steps left and right feed the step whole, all three succeeded in under half a second each, with their pictures below.">
</picture>

The API serves a page at `http://localhost:58080`; paste a key into it (`millrace-dev-key` after `make up`). It shows
jobs as they run, with their log, progress and result files, the tools, pipelines and their runs as graphs, and, to a
key with the scope admin, the keys and the audit log. It is three static files in the API binary and calls the same API
as every other client. The key stays in the browser tab.

A job's log is what its program writes: a command's error output, or, from a tool that stays running, what its function
prints (`millrace.progress(40)` moves the bar). Anyone with a key that reads the project's jobs can read it, so a tool
should not print what they must not see. `millctl logs <job>` prints it too.

## Pipelines

A `pipeline.yaml` names steps that are tools, where a file one step makes is another's input. Steps that do not need
each other run side by side. [`examples/skyline.yaml`](examples/skyline.yaml) stitches two halves of a wide view at the
same time, then the halves into one picture:

<img src="demo/runs/pipeline-crop.jpg" width="880" alt="Old Québec seen across the river in one wide picture, made by the pipeline from five photos.">

```sh
millctl pipeline apply examples/skyline.yaml
millctl pipeline run skyline photo1.jpg photo2.jpg photo3.jpg photo4.jpg photo5.jpg
millctl pipeline retry <run>   # after a failure: only the steps that failed, and what waits for them
```

- Each step is a job, so it has a job's guarantees. The next steps are created in the same transaction that records a
  step's result: there is no separate scheduler to die in between.
- A step can set `attempts`, a `timeout` and `after`. A run that fails keeps what succeeded.
- A step whose tool, revision, parameters and input bytes were seen before in the project takes the earlier result, and
  the run shows it as a cache hit. `cache: false` on a step, or in a tool's manifest, turns that off. A job submitted on
  its own uses the cache only when it asks to with `"cache": true`.

## Webhooks

```sh
millctl webhook create https://example.com/hooks -events job.failed,run.succeeded   # prints the signing secret once
```

A delivery is written in the transaction that ends the job or run and leaves through the same outbox as jobs. Each
request carries `Millrace-Signature: t=<unix>,v1=<HMAC-SHA256 of "t.body">` and `Millrace-Delivery`, the same id on
every retry. `client.VerifyWebhook` in Go checks the signature and refuses an old time; act on each delivery id once.
Anything but a 2xx is tried again after 10 s, 30 s, 2 min, 10 min, 30 min, 1 h and 3 h, then given up.

The server connects only to public addresses: it checks the address it is about to dial, after the name is resolved,
and does not follow redirects. `WEBHOOK_ALLOW` opens ranges of your own network. The signing secrets are stored as
they are, since signing needs them.

## Projects and keys

Every API key belongs to a project, and a project sees only its own jobs, files, keys and audit log. A key has the
scopes it needs (`submit`, `read`, `admin`; none includes another), an optional expiry and optional limits on requests
a second, jobs running at once and jobs a day. Only the hash of a key is stored. The audit log is appended to and
nothing else: a trigger in the database refuses to change or remove a line.

```sh
export MILLRACE_KEY=millrace-dev-operator-key   # creates projects and keys, reads nothing inside them
millctl project create vision -running 4 -daily 1000
millctl key create team-admin -project vision -scopes submit,read,admin
```

A tool whose manifest names `projects: [vision]` is seen and used by those projects only.

## Give it to an AI agent

The API itself speaks the [Model Context Protocol](https://modelcontextprotocol.io) over streamable HTTP at `/mcp`,
with the same keys. For an agent that can send a header, this is the whole setup:

```json
{
  "mcpServers": {
    "millrace": {
      "type": "http",
      "url": "http://localhost:58080/mcp",
      "headers": { "Authorization": "Bearer millrace-dev-key" }
    }
  }
}
```

- The tool list follows the key: `submit` shows the project's tools and `upload`, `read` shows `job` and `jobs`.
- A call reports progress while its job waits and runs. A call that is not done in time, or whose connection drops,
  loses nothing: the job goes on, and `job` or `jobs` finds it. An `idempotency_key` makes a repeated call the same job.
- Small files are written into the call as text or base64; larger ones go to the URLs that `upload` gives.
- The server keeps no session, so any replica can answer. It is built with the official
  [Go SDK](https://github.com/modelcontextprotocol/go-sdk) 1.9.1 and speaks its protocol revisions, the newest being
  `2026-07-28`. It does not offer the Tasks extension (`io.modelcontextprotocol/tasks`): the SDK does not have it yet.

For an agent that should work with files on its own machine, `millctl mcp` offers the same tools over standard input
and output, and reads and writes in one folder only:

```json
{
  "mcpServers": {
    "millrace": {
      "command": "millctl",
      "args": ["mcp", "-root", "/path/to/project"],
      "env": { "MILLRACE_SERVER": "http://localhost:58080", "MILLRACE_KEY": "millrace-dev-key" }
    }
  }
}
```

## Add a tool

A tool is a folder with a program and a `tool.yaml`. Nothing in the service changes: a worker that starts with the
file registers the tool, and the API checks every job against it.

```sh
millctl tool new word-count                 # -lang python (the default), go or shell
millctl tool test word-count                # runs it on sample.txt, without the service
millctl tool test word-count -param shout=true -to results notes.txt
```

`tool new` writes a small working tool: the manifest, the program, a sample file and a `Dockerfile`. `tool test` holds
it to the contract a worker holds it to: the parameters against their schema, each file against the kinds the tool
reads, a program that says it is ready, and every declared output written. A program that stays running is given the
job twice.

```yaml
name: thumbnail
revision: 1 # raise it with every change of this file
description: Makes a small copy of a picture.
inputs:
  description: The picture.
  min: 1
  max: 1
  types: [image/jpeg, image/png]
params:
  width: { type: integer, minimum: 16, maximum: 1024, default: 256, description: Width in pixels. }
outputs:
  - { name: small.jpg, type: image/jpeg, description: The small copy. }
run:
  serve: [python, main.py] # or command: [program, --width, "{width}", --out, "{out}/small.jpg", "{inputs}"]
```

```python
import millrace
from PIL import Image


def run(params, inputs, out):
    picture = Image.open(inputs[0]).convert("RGB")
    if picture.width < params["width"]:
        raise millrace.Refused("too_small", "the picture is already smaller")  # final, not retried
    picture.thumbnail((params["width"], picture.height))
    picture.save(out / "small.jpg")
    return {"height": picture.height}


millrace.serve(run)
```

Its image copies the worker, as [`tools/scene/Dockerfile`](tools/scene/Dockerfile) does. Then it needs an entry in
[`compose.yaml`](deploy/compose/compose.yaml) or in the chart's [`tools`](deploy/chart/values.yaml). A tool stays listed
after its workers are gone; to retire it, delete its rows from the table `tools`.

### What the two text tools are made of

Both run on a CPU. Each image pins what it downloads, by commit or digest.

| Tool | Built on | Licence of the code | Licence of the weights |
| --- | --- | --- | --- |
| [`transcribe`](tools/transcribe) | [whisper.cpp](https://github.com/ggml-org/whisper.cpp) 1.9.6 with Whisper tiny from [`ggerganov/whisper.cpp`](https://huggingface.co/ggerganov/whisper.cpp/tree/5359861c739e955e79d9a303bcbc70fb988958b1) | MIT | MIT |
| [`pdf-text`](tools/pdf-text) | [pypdfium2](https://github.com/pypdfium2-team/pypdfium2) 5.16.0 with PDFium | Apache 2.0 or BSD 3-Clause | no model |

The recording the tests transcribe, [`test/data/jfk.wav`](test/data/jfk.wav), is the public-domain sample from the
whisper.cpp repository.

### From Python

[`sdk/python/millrace.py`](sdk/python/millrace.py) is the side a tool is written with, and
[`millrace_client.py`](sdk/python/millrace_client.py) is the side that uses the service. Both need only the standard
library.

```python
import millrace_client

mill = millrace_client.Client("http://localhost:58080", "millrace-dev-key")
job = mill.run("pdf-text", ["paper.pdf"])          # uploads, submits, waits
mill.download(job["outputs"][0], "paper.txt")
```

The same client submits and follows pipeline runs, and `verify_webhook` checks a delivery's signature.

## Load

Three `panorama` workers, two small photos a job, one minute at each rate. Everything, the load generator included,
shares one GitHub Actions machine with 4 CPU cores. Times are from the job's creation to its end.

| Jobs offered | Accepted and finished | Median time | 95th percentile |
|---|---|---|---|
| 2 a second | 120 of 120 | 0.57 s | 0.59 s |
| 4 a second | 241 of 241 | 0.68 s | 0.76 s |
| 6 a second | 361 of 361 | 13.7 s | 25.7 s |
| 8 a second | 480 of 480 | 29.4 s | 54.8 s |

A stitch took 0.69 s (median), so three workers are full a little above 4 jobs a second. Beyond that the queue grows
and jobs finish later; none was lost. GitHub's machines differ: on another run the same code gave 0.54 s at 4 a second
and 9.8 s at 6.

The same machine also measured commit 4a01613, from before projects, pipelines, webhooks and job logs: 0.66 s at 4 a
second and 13.2 s at 6, so those features cost a few percent here. The raw results are in
[`test/load/results`](test/load/results); the [Record workflow](.github/workflows/record.yml), run with
`gh workflow run record.yml -f baseline=4a01613`, repeats both.

## Next to other tools

Temporal, Hatchet, Trigger.dev and Windmill are older, far more used and do much more. Pick one of them unless what you
have is a program or a model that you want to offer as it is.

| | Millrace | [Temporal](https://github.com/temporalio/temporal) | [Hatchet](https://github.com/hatchet-dev/hatchet) | [Trigger.dev](https://github.com/triggerdotdev/trigger.dev) | [Windmill](https://github.com/windmill-labs/windmill) |
|---|---|---|---|---|---|
| You write | a program and a `tool.yaml` | workflows with an SDK | tasks with an SDK | tasks in TypeScript | scripts and flows |
| Sleep or wait inside a job | no | yes | yes | yes | yes |
| Run on a schedule | no | yes | yes | yes | yes |
| Hosted service | no | yes | yes | yes | yes |
| Licence | Apache 2.0 | MIT | MIT | Apache 2.0 | AGPLv3 or commercial |

- **Temporal** runs long workflows written as ordinary code, with timers and signals, in many languages. A Millrace
  pipeline is a fixed graph.
- **Hatchet** needs only Postgres, and has priorities and limits per key. Millrace needs Postgres, NATS and object
  storage.
- **Trigger.dev** pauses a task for a person's approval and streams its progress and output to web apps.
- **Windmill** takes scripts in many languages, makes forms and apps for them, and starts them from many kinds of event.
  It also offers them to AI agents over MCP.

What Millrace keeps to: the program needs no SDK, it gets its files and parameters but none of the service's
credentials, and a new tool is one file and one image. The table was checked on 25 December 2026 against each
project's own README and documentation.

## Where things are

| Path | What |
|---|---|
| `internal/store`, `internal/relay`, `internal/worker` | jobs and outbox, the relay, leases and retries |
| `internal/console` | the page the API serves |
| `internal/tool`, `sdk/python` | `tool.yaml`, how a tool is run, the helper for tools in Python |
| `internal/api`, `internal/access`, `client`, `cmd/millctl` | the HTTP API and `/mcp`, keys and limits, a Go client, the command line |
| `tools` | the four tools |
| `deploy` | Compose, the Helm chart, a kind cluster, alerts and their tests |
| `test` | end-to-end tests and a load test |
| `demo` | the replay page, its recordings and the program that makes them |
| `examples`, `docs` | pipelines to copy; the pictures of this page |

## License

[Apache 2.0](LICENSE). Seam, the submodule in `tools/panorama/seam`, is a separate project that this licence does not cover;
[its credits](https://github.com/tranlynhathao/seam#credits) name its authors. The photos in `demo/runs` and
what was made from them come from Wikimedia Commons under CC BY-SA 3.0 or CC0; the replay page credits their authors.
