# Millrace

Millrace runs your programs and AI models as jobs behind one HTTP API: describe a program in a small file and it
gets a queue, retries, workers that scale, pipelines, schedules, a web form and a place in any AI agent's tools. An
accepted job is not lost, and a worker that dies neither loses nor doubles its result.

**[See it](https://tranlynhathao.github.io/millrace/)**: recorded runs where a worker is killed, the queue stops and a
burst of jobs arrives, one team's job passing another's queue of 200, a pipeline that does nothing twice, and a room
that one of the tools rebuilt in 3D.

<a href="https://tranlynhathao.github.io/millrace/#queue"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/outage.dark.svg">
  <img src="docs/outage.light.svg" width="880" alt="A recorded run, time from left to right. The queue stops for ten seconds. Jobs keep arriving and pile up in the database; when the queue is back they all move to it at once, and three workers finish every one of them.">
</picture></a>

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/service.dark.svg">
  <img src="docs/diagrams/service.light.svg" width="880" alt="A client, which can be an AI agent, uploads files to object storage and submits a job to the API. The API writes the job and its queue message to Postgres in one transaction, and a relay publishes the message to NATS JetStream, which has one queue for each tool. Workers, each running one tool, take jobs from their queue, hold a lease and record the result in Postgres, and read files from and write results to object storage, where the client downloads them.">
</picture>

- **An accepted job is not lost.** The job and its queue message are written in one Postgres transaction, so the API
  keeps accepting jobs while the queue is down.
- **A dead worker does not lose or double a result.** Its lease runs out, another takes the job, and a fencing number
  keeps the first from writing late. A refused input fails once; crashes and timeouts are retried, then set aside.
- **Projects take turns.** A queue message only says that some job waits. The worker that takes it picks the job in
  Postgres: the project with the fewest jobs running, then the one longest without a turn.
- **A tool stays loaded and sees no secrets.** A model is loaded once and serves many jobs; with KEDA no worker runs
  while there is nothing to do. A tool gets its files and parameters, not the worker's addresses or passwords.

## Start in five minutes

Needs Docker and Go 1.27. `make up` builds everything from source; on a 4-core GitHub Actions machine with nothing
cached it took about two and a half minutes (2 min 21 s and 2 min 36 s on two runs).

```sh
git clone --recurse-submodules https://github.com/tranlynhathao/millrace && cd millrace
make up           # Postgres, NATS, object storage, the API and the four tools below
open http://localhost:58080   # the console; its key is millrace-dev-key
make e2e          # use the tools, refuse bad jobs, kill a worker, stop the queue
```

```sh
go install ./cmd/millctl && export MILLRACE_KEY=millrace-dev-key
millctl run panorama -mode crop left.jpg right.jpg   # writes panorama.jpg
millctl run scene -points 500000 room1.jpg room2.jpg # writes scene.glb
millctl run transcribe speech.wav                    # writes transcript.txt and transcript.srt
millctl run pdf-text paper.pdf                       # writes text.txt
```

| Tool | What it does | How it runs |
|---|---|---|
| [`panorama`](tools/panorama) | stitches 2 to 8 photos with [Seam](https://github.com/tranlynhathao/seam), a C++ engine | a command for each job |
| [`scene`](tools/scene) | rebuilds a place in 3D with [Depth Anything 3 Small](https://huggingface.co/depth-anything/DA3-SMALL) | stays running, with its model in memory |
| [`transcribe`](tools/transcribe) | writes down what a recording says, with [whisper.cpp](https://github.com/ggml-org/whisper.cpp) and Whisper tiny (both MIT) | a command for each job |
| [`pdf-text`](tools/pdf-text) | takes the text out of a PDF with [pypdfium2](https://github.com/pypdfium2-team/pypdfium2) (Apache 2.0 or BSD); no text recognition | stays running |

`make monitoring` adds dashboards on port 53000 and traces on 53001. `make kind` installs the Helm chart in a local
cluster, where KEDA adds workers as the queue grows. `make help` lists the rest.

## Console

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/console.dark.png">
  <img src="docs/console.light.png" width="880" alt="The console showing a pipeline run: the steps left and right feed the step whole, all three succeeded in under half a second each, with their pictures below.">
</picture>

The API serves it at `/console/`. Drop files on a tool or pipeline, fill in the form its own description makes, follow
progress and log, take the result, run it again as it was or changed, or put it on a schedule. It is static files that
call the same API as every other client, and it works on a phone.

The browser sends files straight to the object store, so a bucket of your own has to allow `PUT` and `GET` from the
console's address (CORS). A job's log is what its program writes, and anyone whose key reads the project's jobs can
read it; `millctl logs <job>` prints it too.

## Schedules

```sh
millctl schedule create nightly -cron "0 6 * * 1-5" -tz Europe/London -tool pdf-text -skip-if-running report.pdf
millctl schedule list                  # also: show, pause, resume, delete
```

- A schedule starts a tool or a pipeline with the same files each time, by five cron fields in a time zone. A time that
  a clock change skips does not happen that day; one that comes twice happens once, unless the hour field is `*`.
- Every API replica watches the clock. The one that locks a schedule's row writes the moment down and creates the job
  in one transaction, so a moment starts once; a test runs two replicas against 60 due moments.
- After an outage, the moments that passed become one start, which says how many it stands for.
- Jobs run as the key that made the schedule, within its limits. A revoked or expired key starts nothing, and the
  schedule pauses and says why. Every change is in the audit log.

## Pipelines

A `pipeline.yaml` names steps that are tools, where a file one step makes is another's input.
[`examples/skyline.yaml`](examples/skyline.yaml) stitches two halves of a wide view side by side, then into one picture:

<img src="demo/runs/pipeline-crop.jpg" width="880" alt="Old Québec seen across the river in one wide picture, made by the pipeline from five photos.">

```sh
millctl pipeline apply examples/skyline.yaml
millctl pipeline run skyline photo1.jpg photo2.jpg photo3.jpg photo4.jpg photo5.jpg
millctl pipeline retry <run>   # after a failure: only the steps that failed, and what waits for them
```

A step is a job, and the steps after it are created in the transaction that records its result. A step whose tool,
revision, parameters and input bytes were seen before in the project takes the earlier result; `cache: false` turns
that off.

## Projects, keys and webhooks

A project sees only its own jobs, files, keys, schedules and audit log. A key has scopes (`submit`, `read`, `admin`;
none includes another), an optional expiry and optional limits on requests a second, jobs running at once and jobs a
day. Only the hash of a key is stored, and a database trigger keeps the audit log append-only.

```sh
export MILLRACE_KEY=millrace-dev-operator-key   # creates projects and keys, reads nothing inside them
millctl project create vision -running 4 -daily 1000
millctl key create team-admin -project vision -scopes submit,read,admin
millctl webhook create https://example.com/hooks -events job.failed,run.succeeded   # prints the signing secret once
```

A webhook delivery is written in the transaction that ends the job or run, signed with
`Millrace-Signature: t=<unix>,v1=<HMAC-SHA256 of "t.body">` (`client.VerifyWebhook` checks it), and retried for up to
five hours. The server dials only public addresses, after resolving the name; `WEBHOOK_ALLOW` opens your own ranges.

## Give it to an AI agent

The API speaks the [Model Context Protocol](https://modelcontextprotocol.io) over streamable HTTP at `/mcp`, with the
same keys:

```json
{ "mcpServers": { "millrace": { "type": "http", "url": "http://localhost:58080/mcp",
    "headers": { "Authorization": "Bearer millrace-dev-key" } } } }
```

The tool list follows the key's scopes and project. A call reports progress; one that times out or loses its connection
loses nothing, since the job goes on and an `idempotency_key` makes a repeated call the same job. It is built with the
official [Go SDK](https://github.com/modelcontextprotocol/go-sdk) 1.9.1 and does not offer the Tasks extension, which
the SDK lacks. For an agent working with files on its own machine, `millctl mcp -root <folder>` offers the same tools
over standard input and output.

## Add a tool

A tool is a folder with a program and a `tool.yaml`. Nothing in the service changes: a worker that starts with the
file registers the tool, and the API checks every job against it.

```sh
millctl tool new word-count                 # -lang python (the default), go or shell
millctl tool test word-count                # holds it to a worker's contract, without the service
```

`tool new` writes the manifest ([like this one](tools/pdf-text/tool.yaml)), the program, a sample file and a
`Dockerfile` that copies the worker into the image. The image then needs an entry in
[`compose.yaml`](deploy/compose/compose.yaml) or in the chart's [`tools`](deploy/chart/values.yaml). In Python,
[`millrace.py`](sdk/python/millrace.py) is the side a tool is written with and
[`millrace_client.py`](sdk/python/millrace_client.py) the side that uses the service.

## Install a release

[Releases](https://github.com/tranlynhathao/millrace/releases) have `millctl`, `api` and `worker` for Linux and macOS,
images for amd64 and arm64 with a software bill of materials, and the Helm chart. Postgres, NATS and an S3-compatible
store are yours to provide ([`values.yaml`](deploy/chart/values.yaml)). Images, chart and checksums are signed with
[cosign](https://docs.sigstore.dev) by the workflow that built them.

```sh
helm install millrace oci://ghcr.io/tranlynhathao/millrace/charts/millrace --version 0.3.0 -f values.yaml
cosign verify ghcr.io/tranlynhathao/millrace/api:0.3.0 \
  --certificate-identity https://github.com/tranlynhathao/millrace/.github/workflows/release.yml@refs/tags/v0.3.0 \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

There is no image of `panorama`: its engine has no licence yet, so you build it yourself.

## Measured

Three `panorama` workers, two small photos a job; the service and the load share one GitHub Actions machine with 4 CPU
cores. Every change was measured twice, on two machines, beside the code from before projects took turns.

**One job behind another team's 200.** Project A submits 200 jobs, then project B one. Six runs of each:

| | B's job was done after | A's last job was done after |
|---|---|---|
| In order of arrival (before) | 51.9 to 52.5 s | 51.6 to 52.4 s |
| In turns (now) | 0.9 to 1.2 s | 51.6 to 52.1 s |

**Steady load**, one minute at each rate, median time from a job's creation to its end, before → now:

| Jobs offered | First machine | Second, slower machine |
|---|---|---|
| 2 a second | 0.48 → 0.48 s | 0.61 → 0.61 s |
| 4 a second | 0.49 → 0.49 s | 2.0 → 2.0 s |
| 6 a second | 6.2 → 8.1 s | 18.1 → 18.3 s |
| 8 a second | 19.4 → 18.8 s | 32.2 → 32.5 s |

Every accepted job finished. A stitch took 0.54 s on the first machine and 0.78 s on the second; beyond what three
workers can do, the queue grows. At 6 a second the first machine was slower with the change; the second did not repeat
it. At 8 a second on the second machine the load generator could not start 10 of 480 jobs, with either version. The raw
results are in [`test/load/results`](test/load/results), and `gh workflow run record.yml -f baseline=969fb1d` repeats
both.

## Next to other tools

Temporal, Hatchet, Trigger.dev and Windmill are older, far more used and do much more. Pick one of them unless what you
have is a program or a model that you want to offer as it is.

| | Millrace | [Temporal](https://github.com/temporalio/temporal) | [Hatchet](https://github.com/hatchet-dev/hatchet) | [Trigger.dev](https://github.com/triggerdotdev/trigger.dev) | [Windmill](https://github.com/windmill-labs/windmill) |
|---|---|---|---|---|---|
| You write | a program and a `tool.yaml` | workflows with an SDK | tasks with an SDK | tasks in TypeScript | scripts and flows |
| Sleep or wait inside a job | no | yes | yes | yes | yes |
| Run on a schedule | yes | yes | yes | yes | yes |
| Hosted service | no | yes | yes | yes | yes |
| Licence | Apache 2.0 | MIT | MIT | Apache 2.0 | AGPLv3 or commercial |

Temporal runs long workflows written as code, with timers and signals. Hatchet needs only Postgres and has priorities.
Trigger.dev pauses a task for a person's approval. Windmill makes forms and apps for scripts and also offers them to AI
agents over MCP. What Millrace keeps to: the program needs no SDK and gets none of the service's credentials, and a new
tool is one file and one image. Checked on 25 December 2026 against each project's own README and documentation.

## License

[Apache 2.0](LICENSE). Seam, the submodule in `tools/panorama/seam`, is a separate project that this licence does not
cover; [its credits](https://github.com/tranlynhathao/seam#credits) name its authors. The photos in `demo/runs` and
what was made from them come from Wikimedia Commons under CC BY-SA 3.0 or CC0; the replay page credits their authors.
The recording in [`test/data/jfk.wav`](test/data/jfk.wav) is the public-domain sample of the whisper.cpp repository.
