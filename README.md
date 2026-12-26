# Millrace

Millrace runs your programs and AI models as jobs behind one HTTP API: describe a program in a small file and it
gets a queue, retries, workers that scale, a sandbox, pipelines that can wait for a person, schedules, a web form and a
place in any AI agent's tools.

**[See it](https://tranlynhathao.github.io/millrace/)**: recorded runs where an agent's code is kept from the network,
a run stops for a person's yes, a worker is killed, the queue stops, and a room is rebuilt in 3D.

<a href="https://tranlynhathao.github.io/millrace/#queue"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/outage.dark.svg">
  <img src="docs/outage.light.svg" width="880" alt="A recorded run: the queue stops for ten seconds, jobs pile up in the database, then three workers finish every one.">
</picture></a>

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/service.dark.svg">
  <img src="docs/diagrams/service.light.svg" width="880" alt="A client or agent submits a job to the API, which writes it and its queue message to Postgres; a relay publishes to NATS JetStream; workers take jobs, record results in Postgres and keep files in object storage.">
</picture>

An accepted job is written with its queue message in one transaction, so it is kept while the queue is down. A dead
worker's job is taken by another, and a fencing number keeps the first from writing late. Projects take turns.

## Start in five minutes

Needs Docker, Go 1.27 and a Linux 6.12 or newer kernel under Docker. `make up` builds everything from source, about two
and a half minutes with nothing cached on a 4-core GitHub Actions machine.

```sh
git clone --recurse-submodules https://github.com/tranlynhathao/millrace && cd millrace
make up           # Postgres, NATS, object storage, the API and the six tools below
open http://localhost:58080   # the console; its key is millrace-dev-key
go install ./cmd/millctl && export MILLRACE_KEY=millrace-dev-key
millctl run pdf-text test/data/mill.pdf      # writes text.txt
```

| Tool | What it does |
|---|---|
| [`run-python`](tools/run-python) | runs a piece of Python an agent sends, over files it gives, and returns what it wrote |
| [`panorama`](tools/panorama) | stitches 2 to 8 photos with [Seam](https://github.com/tranlynhathao/seam), a C++ engine |
| [`scene`](tools/scene) | rebuilds a place in 3D with [Depth Anything 3 Small](https://huggingface.co/depth-anything/DA3-SMALL) |
| [`transcribe`](tools/transcribe) | writes down a recording with [whisper.cpp](https://github.com/ggml-org/whisper.cpp) and Whisper tiny (both MIT) |
| [`pdf-text`](tools/pdf-text) | takes the text out of a PDF with [pypdfium2](https://github.com/pypdfium2-team/pypdfium2) (Apache 2.0 or BSD) |
| [`embed`](tools/embed) | turns a text into a vector with [all-MiniLM-L6-v2](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2) (Apache 2.0) on ONNX Runtime (MIT) |

`make help` lists dashboards, traces, a local cluster and the rest.

## What a tool may do

Every job runs in a sandbox, strict unless its manifest asks for more: no network; nothing to read but the system, the
tool's folder and the job's files; 1 GiB of memory, 2 processors, 16 processes and 256 MiB written
(`sandbox: {network, memory, cpus, processes, disk, read}`). A program that goes past a limit is ended with everything it
started, and the job fails with `out_of_memory`, `too_many_processes` or `disk_limit`.

The worker does this with Landlock, seccomp and rlimits inside an unprivileged container. It **needs Linux 6.12 or
newer**; elsewhere it refuses to start unless `SANDBOX=off` says to run tools unprotected.
[The tests](internal/tool/sandbox_linux_test.go) try to read the worker's keys and other jobs' files, connect out, signal
the worker, fork without end, fill memory and disk and outlive the job. It shares the host's kernel, so it is not the
wall a virtual machine is, and a tool with a GPU can also read `/proc` and `/sys`.

## Give it to an AI agent

The API speaks the [Model Context Protocol](https://modelcontextprotocol.io) over streamable HTTP at `/mcp`:

```json
{ "mcpServers": { "millrace": { "type": "http", "url": "http://localhost:58080/mcp",
    "headers": { "Authorization": "Bearer millrace-dev-key" } } } }
```

The tool list follows the key's scopes and project. A lost connection loses nothing: an `idempotency_key` makes a
repeated call the same job. `millctl mcp -root <folder>` offers the same over standard input and output, for files on the
agent's machine: what a tool returns is written and unpacked there, replacing a file only when the call says so.

**Workspaces.** With `workspace: NAME`, `run-python` finds the files its last call of that name left, on any worker.
Calls of one name run one after another; a call that fails changes nothing. 64 MiB each, 1 GiB a project, dropped after
7 days unused. It is one `tar.gz` in the object store, chosen over [carryon](https://github.com/tranlynhathao/carryon)
for needing no second service: faster up to 16 MiB, slower at 60
([measured](test/load/results/2026-12-26/workspace/results.json)).

**Tried with an agent.** Claude Haiku 5.5 did [20 small jobs on files](test/agents/tasks.py): all 20 with a shell, 12
with only `millctl mcp`, and all 20 once that was mended (46 calls, from 83). It never saw what its code printed, got its
files back zipped, and a NUL in a result left the job to die. One run of each
([`test/agents`](test/agents/run.py), [results](test/agents/results/2026-12-26)).

## Using it

**Console** (`/console/`): run a tool or pipeline from a form, follow its log, take the result, approve a waiting step.
A bucket of your own has to allow `PUT` and `GET` from the console's address (CORS).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/console.dark.png">
  <img src="docs/console.light.png" width="880" alt="The console showing a pipeline run of three steps, all succeeded, with their pictures.">
</picture>

**Pipelines** name steps that are tools, where a file one step makes is another's input, and steps that wait for a
person ([`examples/index.yaml`](examples/index.yaml), [`examples/skyline.yaml`](examples/skyline.yaml)). A step with
`each` runs once for each element of a list an earlier step returned, `parallel` at a time; a part that fails runs again
alone, and the next step gets every part's files:

```sh
millctl pipeline apply examples/index.yaml && millctl pipeline run index test/data/mill.pdf
millctl approvals                             # what waits, and until when
millctl approve <run> check "it reads well"   # or: reject
millctl pipeline retry <run>                  # after a failure: only what failed, and what waits for it
millctl pipeline cancel <run>                 # stops every part that runs or waits
```

Deciding takes a key with the scope `approve`, which no other scope includes. The first answer counts; no answer by the
deadline fails the step.

**Schedules** start a tool or pipeline with the same files by the clock:
`millctl schedule create nightly -cron "0 6 * * 1-5" -tz Europe/London -tool pdf-text report.pdf`. Moments missed in an
outage become one start.

**Projects and keys.** A project sees only its own jobs, files, keys and audit log. A key has scopes (`submit`, `read`,
`admin`, `approve`), an optional expiry and limits on requests, running jobs and jobs a day. Webhooks are signed
(`client.VerifyWebhook` checks them), retried for up to five hours and sent only to public addresses unless
`WEBHOOK_ALLOW` says otherwise.

```sh
export MILLRACE_KEY=millrace-dev-operator-key   # creates projects and keys, reads nothing inside them
millctl project create vision -running 4 -daily 1000
millctl key create team-admin -project vision -scopes submit,read,admin
```

## Add a tool

A tool is a folder with a program and a `tool.yaml`; a worker that starts with the file registers it. `millctl tool new
word-count` writes one in Python, Go or shell and `millctl tool test word-count` holds it to a worker's contract. The
image then needs an entry in [`compose.yaml`](deploy/compose/compose.yaml) or in the chart's
[`tools`](deploy/chart/values.yaml).

- **Batches.** `run.batch: {max: 16, wait: 20ms}` gives a tool that stays running the waiting jobs in one call; each keeps
  its own lease, result and error.
- **GPUs.** `gpu: {count: 1, memory: 8Gi}` makes the chart ask for `nvidia.com/gpu`; in kind this is tested with a GPU
  that is only announced (`make kind-gpu`).

## Install and upgrade

[Releases](https://github.com/tranlynhathao/millrace/releases) have `millctl`, `api` and `worker`, images for amd64 and
arm64 with a bill of materials, and the Helm chart, all signed with [cosign](https://docs.sigstore.dev). Postgres, NATS
and an S3-compatible store are yours to provide. There is no image of `panorama`: its engine has no licence yet.

```sh
helm install millrace oci://ghcr.io/tranlynhathao/millrace/charts/millrace --version 0.5.0 -f values.yaml
cosign verify ghcr.io/tranlynhathao/millrace/api:0.5.0 \
  --certificate-identity https://github.com/tranlynhathao/millrace/.github/workflows/release.yml@refs/tags/v0.5.0 \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
helm upgrade millrace oci://ghcr.io/tranlynhathao/millrace/charts/millrace --version 0.5.0 -f values.yaml
```

An upgrade replaces the pods while they serve, and `helm rollback` puts the release before back. The rule that allows
it: **a migration only adds** ([a test](internal/store/migrations_test.go) refuses the rest), and a release reads tool
manifests a newer one registered. CI upgrades from v0.4.0 under load, rolls back and upgrades again
([`test/upgrade`](test/upgrade)). From v0.4.0, check the kernel of your nodes first: the new workers need 6.12. After going back from 0.6 to 0.5, pipelines
that use `each` cannot be read, and calls on a workspace wait for the upgrade, holding back that project's other
`run-python` jobs.

## How the promises are checked

- **A model.** TLA+ models of [leases, fencing and turns](test/model/Jobs.tla), [approvals](test/model/Approval.tla) and
  [a step run in parts](test/model/Parts.tla), checked by TLC in CI at small sizes. Taking out a safeguard makes TLC show
  the failure. It also found a real one: a worker late with its heartbeat could put a project over its limit of running
  jobs.
- **Random faults.** [`test/chaos`](test/chaos) kills the API, workers, NATS and Postgres and cuts the network between
  them under load, then asks the database and the webhook receiver: did every accepted job end exactly once, was any
  result changed afterwards, was every webhook heard, every approval counted once, every run in parts gathered once, and
  every successful call on a workspace written once, in order? A
  [30-minute run](test/chaos/results/2026-12-26-30min-parts.log) took 3,080 jobs and 186 pipeline runs through 185 kills
  and pauses and 62 network cuts, and the answer was yes to each. Three jobs died after five lost attempts and were
  reported failed.

## Measured

On a GitHub Actions machine with 4 CPU cores running the service and the load together, at v0.4.0. Raw results:
[`test/load/results`](test/load/results); `gh workflow run measure.yml -f baseline=<commit>` repeats them.

- **The service's own cost**, with a tool that does nothing: a median of 4.7 / 4.2 / 4.6 ms added at 20 / 100 / 200 jobs a
  second.
- **Turns:** one job behind another team's 200 was done after 0.9 to 1.2 s, against 51.9 to 52.5 s in order of arrival.
- **Batches:** `embed` did 57 jobs a second one at a time and 90 with up to 8 a call; a lone job takes 40 ms, not 20.

**On a real GPU** (a Colab T4, the 0.4.0 release, [result](test/load/results/2026-12-26/gpu/gpu.json), one run of each),
`embed` did 61 to 111 jobs a second against 46 to 82 on 2 CPU cores, and `scene` 0.9 to 2.8 against 0.06 to 0.66.
The released images are for the CPU. [`deploy/gpu`](deploy/gpu/Dockerfile) builds GPU ones from them; none is published,
since that would accept NVIDIA's terms for passing on CUDA. Its versions ran
[both models on a T4](test/load/results/2026-12-26/gpu/recipe.json).

## Next to other tools

[Temporal](https://github.com/temporalio/temporal), [Hatchet](https://github.com/hatchet-dev/hatchet),
[Trigger.dev](https://github.com/triggerdotdev/trigger.dev) and [Windmill](https://github.com/windmill-labs/windmill) do much more. Pick one of them unless what you have is a program or a model to offer as it is.

## License

[Apache 2.0](LICENSE). The Seam submodule is a separate project this licence does not cover. The photos in `demo/runs`
come from Wikimedia Commons under CC BY-SA 3.0 or CC0, credited on the replay page.
The recording [`test/data/jfk.wav`](test/data/jfk.wav) is the public-domain sample of whisper.cpp.
