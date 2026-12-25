# Millrace

Millrace runs your programs and AI models as jobs behind one HTTP API: describe a program in a small file and it
gets a queue, retries, workers that scale, pipelines that can wait for a person, schedules, a web form and a place in
any AI agent's tools. An accepted job is not lost, and a worker that dies neither loses nor doubles its result.

**[See it](https://tranlynhathao.github.io/millrace/)**: recorded runs where a worker is killed, the queue stops and a
burst of jobs arrives, one team's job passing another's queue of 200, an agent's run stopping for a person's yes, and a
room that one of the tools rebuilt in 3D.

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
make up           # Postgres, NATS, object storage, the API and the six tools below
open http://localhost:58080   # the console; its key is millrace-dev-key
make e2e          # use the tools, refuse bad jobs, kill a worker, stop the queue
go install ./cmd/millctl && export MILLRACE_KEY=millrace-dev-key
millctl run panorama -mode crop left.jpg right.jpg   # writes panorama.jpg; the other tools run the same way
```

| Tool | What it does | How it runs |
|---|---|---|
| [`panorama`](tools/panorama) | stitches 2 to 8 photos with [Seam](https://github.com/tranlynhathao/seam), a C++ engine | a command for each job |
| [`scene`](tools/scene) | rebuilds a place in 3D with [Depth Anything 3 Small](https://huggingface.co/depth-anything/DA3-SMALL) | stays running, with its model in memory |
| [`transcribe`](tools/transcribe) | writes down what a recording says, with [whisper.cpp](https://github.com/ggml-org/whisper.cpp) and Whisper tiny (both MIT) | a command for each job |
| [`pdf-text`](tools/pdf-text) | takes the text out of a PDF with [pypdfium2](https://github.com/pypdfium2-team/pypdfium2) (Apache 2.0 or BSD); no text recognition | stays running |
| [`embed`](tools/embed) | turns a short text into a vector with [all-MiniLM-L6-v2](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2) (Apache 2.0) on ONNX Runtime (MIT), CPU | stays running, up to 16 jobs a call |
| [`run-python`](tools/run-python) | runs a piece of Python an agent sends, over files it gives, and returns what it wrote | a command for each job |

`make monitoring` adds dashboards on port 53000 and traces on 53001. `make kind` installs the Helm chart in a local
cluster, where KEDA adds workers as the queue grows. `make help` lists the rest.

## Console

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/console.dark.png">
  <img src="docs/console.light.png" width="880" alt="The console showing a pipeline run: the steps left and right feed the step whole, all three succeeded in under half a second each, with their pictures below.">
</picture>

The API serves it at `/console/`: run a tool or pipeline from a form made of its own description, follow progress and
log, take the result, approve a waiting step. It calls the same API as every other client and works on a phone. A bucket
of your own has to allow `PUT` and `GET` from its address (CORS). A job's log is what its program writes, and anyone
whose key reads the project's jobs can read it.

## Schedules

`millctl schedule create nightly -cron "0 6 * * 1-5" -tz Europe/London -tool pdf-text report.pdf` starts a tool or a
pipeline with the same files each time; the console does it from a finished job. Any API replica may watch the clock and
a moment starts once; moments missed in an outage become one start; a revoked or expired key pauses its schedules.

## Pipelines

A `pipeline.yaml` names steps that are tools, where a file one step makes is another's input.
[`examples/skyline.yaml`](examples/skyline.yaml) stitches two halves of a wide view side by side, then into one picture:

```sh
millctl pipeline apply examples/skyline.yaml
millctl pipeline run skyline photo1.jpg photo2.jpg photo3.jpg photo4.jpg photo5.jpg
millctl pipeline retry <run>   # after a failure: only the steps that failed, and what waits for them
```

A step with `approve` in place of a tool waits for a person, as in [`examples/index.yaml`](examples/index.yaml):

```yaml
- { id: check, approve: { message: "Does this go into the index?", timeout: 24h }, after: [text] }
```

```sh
millctl approvals                                 # what waits, and until when
millctl approve <run> check "it reads well"       # or: reject; also buttons in the console
```

Deciding takes a key with the scope `approve`, which no other scope includes; a key made before 0.4.0 does not have it.
The first answer counts, also between two API replicas; no answer by the deadline fails the step, and a retry asks
again. Each decision is in the audit log, the webhook event `approval.waiting` says that somebody is needed, and an
agent's `pipeline_status` says whom the run waits for.

The steps after a job are created in the transaction that records its result. A step whose tool, revision, parameters
and input bytes were seen before in the project takes the earlier result; `cache: false` turns that off.

## Projects, keys and webhooks

A project sees only its own jobs, files, keys, schedules and audit log. A key has scopes (`submit`, `read`, `admin`,
`approve`; none includes another), an optional expiry and optional limits on requests a second, jobs running at once and jobs a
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

## What a tool may do

Every job runs in a sandbox of its own, strict unless the manifest asks for more: no network; nothing to read but the
system, the tool's folder and the job's files; 1 GiB of memory, 2 processors, 16 processes and 256 MiB written
(`sandbox: {network, memory, cpus, processes, disk, read}`). A program that goes past a limit is ended, with everything
it started, and the job fails with `out_of_memory`, `too_many_processes` or `disk_limit`. The worker does this with
Landlock, seccomp and rlimits, inside an unprivileged container, and **needs Linux 6.12 or newer**: elsewhere it refuses
to start unless `SANDBOX=off` says to run tools unprotected. [The tests](internal/tool/sandbox_linux_test.go) try to
read the worker's keys and other jobs' files, connect out, signal the worker, fork without end, fill memory and disk
and outlive the job. It shares the host's kernel, so it is not the wall a virtual machine is. A tool with a GPU can
also read `/proc` and `/sys` and is bounded in memory only by watching.

## Give it to an AI agent

The API speaks the [Model Context Protocol](https://modelcontextprotocol.io) over streamable HTTP at `/mcp`, with the
same keys:

```json
{ "mcpServers": { "millrace": { "type": "http", "url": "http://localhost:58080/mcp",
    "headers": { "Authorization": "Bearer millrace-dev-key" } } } }
```

The tool list follows the key's scopes and project. A call that times out or loses its connection loses nothing: the job
goes on, and an `idempotency_key` makes a repeated call the same job. It uses the official
[Go SDK](https://github.com/modelcontextprotocol/go-sdk) and does not offer the Tasks extension, which the SDK lacks.
`millctl mcp -root <folder>` offers the same tools over standard input and output, for files on the agent's machine.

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

**Batches.** A tool that stays running and says `run.batch: {max: 16, wait: 20ms}` gets the jobs that are waiting in one
call (`millrace.serve_batch(function)` takes and returns a list). Each job keeps its own lease, progress, result and
error: a bad input fails alone, jobs of a call that crashed are tried one by one, and a killed worker's jobs are all done
again.

**GPUs.** `gpu: {count: 1, memory: 8Gi}` in `tool.yaml` makes the chart ask for `nvidia.com/gpu`, tolerate the usual
taint and, with memory given, require a node label `nvidia.com/gpu.memory` (NVIDIA's feature discovery sets it); KEDA
takes the tool to no replicas when it has no work. The console and `GET /v1/jobs/<id>` say what a queued job waits for.
This is tested in kind with a GPU that is only announced to Kubernetes (`make kind-gpu`), **not on a real GPU**.

## Install a release

[Releases](https://github.com/tranlynhathao/millrace/releases) have `millctl`, `api` and `worker` for Linux and macOS,
images for amd64 and arm64 with a software bill of materials, and the Helm chart. Postgres, NATS and an S3-compatible
store are yours to provide ([`values.yaml`](deploy/chart/values.yaml)). Images, chart and checksums are signed with
[cosign](https://docs.sigstore.dev) by the workflow that built them.

```sh
helm install millrace oci://ghcr.io/tranlynhathao/millrace/charts/millrace --version 0.4.0 -f values.yaml
cosign verify ghcr.io/tranlynhathao/millrace/api:0.4.0 \
  --certificate-identity https://github.com/tranlynhathao/millrace/.github/workflows/release.yml@refs/tags/v0.4.0 \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

There is no image of `panorama`: its engine has no licence yet, so you build it yourself.

## Measured

On a GitHub Actions machine with 4 CPU cores that runs the service and the load together.

**What the service adds to a job**, with a tool that does nothing
([`test/load/overhead`](test/load/overhead)); median of six runs on three machines, before and after the two log writes
of a job were folded into writes it makes anyway:

| | Before | Now |
|---|---|---|
| Database transactions a job, at 100 jobs/s | 8.0 | 6.0 |
| Added time, median, at 20 / 100 / 200 jobs/s | 5.9 / 5.4 / 6.6 ms | 4.7 / 4.2 / 4.6 ms |

In every one of the six pairs the median was lower after. The 99th percentile (from 4 ms to over 100 ms) and the rate at
which a queue of 5000 such jobs was drained (170 to 690 jobs/s) swung too much between runs to show a change. Of the
6 ms now traced for a lone job, the largest parts are accepting the request (2.0) and the queue and claim (1.6).

**One job behind another team's 200** (`panorama`, three workers). Six runs of each: in order of arrival B's job was done
after 51.9 to 52.5 s, in turns after 0.9 to 1.2 s; A's last job was done at the same time either way.

**At 6 jobs a second**, near what three `panorama` workers can do, one machine had measured the code with turns slower
(8.1 s against 6.2 s). Fifteen more runs of each, alternated on three other machines, gave medians of 6.8 against 7.1 s,
0.51 against 0.53 s and 4.8 against 4.7 s (now against before turns): no direction, so that gap was noise.

**Batches.** `embed`, one worker on the CPU, a text of 89 words, by the most jobs a call takes. A lone job pays the
20 ms the worker waits for company; past 8 jobs a call nothing more was gained here.

| Jobs a call, at most | 1 | 2 | 4 | 8 | 16 | 32 |
|---|---|---|---|---|---|---|
| Jobs a second, 3000 waiting | 57, 58 | 71 | 88 | 90 | 90, 92 | 86 |
| A lone job, median | 20 ms | 41 ms | 38 ms | 40 ms | 40, 41 ms | 41 ms |

The raw results are in [`test/load/results`](test/load/results); `gh workflow run measure.yml -f baseline=<commit>`
repeats the measurements.

## Next to other tools

Temporal, Hatchet, Trigger.dev and Windmill are older, far more used and do much more. Pick one of them unless what you
have is a program or a model that you want to offer as it is.

| | Millrace | [Temporal](https://github.com/temporalio/temporal) | [Hatchet](https://github.com/hatchet-dev/hatchet) | [Trigger.dev](https://github.com/triggerdotdev/trigger.dev) | [Windmill](https://github.com/windmill-labs/windmill) |
|---|---|---|---|---|---|
| You write | a program and a `tool.yaml` | workflows with an SDK | tasks with an SDK | tasks in TypeScript | scripts and flows |
| Sleep or wait inside a job | no | yes | yes | yes | yes |
| Hosted service | no | yes | yes | yes | yes |
| Licence | Apache 2.0 | MIT | MIT | Apache 2.0 | AGPLv3 or commercial |

Millrace waits for a person between two steps of a pipeline, not inside a job; Trigger.dev can pause a task for one.
Temporal runs long workflows written as code, Hatchet needs only Postgres, Windmill makes forms and apps for scripts.
What Millrace keeps to: the program needs no SDK and gets none of the service's credentials, and a new tool is one file
and one image. Checked on 25 December 2026 against each project's own README and documentation.

## License

[Apache 2.0](LICENSE). Seam, the submodule in `tools/panorama/seam`, is a separate project that this licence does not
cover; [its credits](https://github.com/tranlynhathao/seam#credits) name its authors. The photos in `demo/runs` and
what was made from them come from Wikimedia Commons under CC BY-SA 3.0 or CC0; the replay page credits their authors.
The recording in [`test/data/jfk.wav`](test/data/jfk.wav) is the public-domain sample of the whisper.cpp repository.
