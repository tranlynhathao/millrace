# Millrace

Panorama stitching as a service. Clients upload photos straight to object storage and submit a job; workers
run [Seam](https://github.com/tranlynhathao/seam)'s C++ engine and scale with the queue.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/service.dark.svg">
  <img src="docs/diagrams/service.light.svg" width="880" alt="A client uploads photos to object storage and submits a job to the API. The API writes the job and its queue message to Postgres in one transaction, and a relay publishes the message to NATS JetStream. Workers take jobs from the queue, hold a lease and record the result in Postgres, and read photos from and write panoramas to object storage, where the client downloads them.">
</picture>

- **An accepted job is not lost.** The job and its queue message are written in one Postgres transaction and
  relayed to NATS JetStream, so the API keeps accepting jobs while the queue is down.
- **A dead worker does not lose or double a result.** Workers hold a lease; when it runs out another worker takes
  the job over, and a fencing number keeps the first one from writing its result late.
- **Bad photos fail once, broken machines are retried.** Photos that do not overlap are a final answer. Crashes and
  timeouts are retried with backoff, then kept in a dead-letter stream.
- **One trace per job.** OpenTelemetry spans run from the request through the queue to each step of the worker.

## Run it

Needs Docker and Go.

```sh
git clone --recurse-submodules https://github.com/tranlynhathao/millrace && cd millrace
make up           # Postgres, NATS, object storage, the API and two workers
make e2e          # stitch, refuse, kill a worker, stop the queue
make monitoring   # dashboards on http://localhost:53000, traces on http://localhost:53001
```

```sh
export MILLRACE_KEY=millrace-dev-key MILLRACE_SERVER=http://localhost:58080
go run ./cmd/millctl -out panorama.jpg left.jpg right.jpg
```

`make kind` installs the Helm chart in a local cluster, where KEDA adds workers as the queue grows, and
`make kind-e2e` checks it. `make help` lists the rest.

## Where things are

| Path | What |
|---|---|
| `internal/store`, `internal/relay`, `internal/worker` | jobs and outbox, the relay, leases and retries |
| `internal/api`, `client`, `cmd/millctl` | the HTTP API, a Go client, a command line |
| `engine` | Seam as a command that reports JSON |
| `deploy` | Compose, the Helm chart, a kind cluster, alerts and their tests |
| `test` | end-to-end tests and a load test |

## License

[Apache 2.0](LICENSE). Seam, the submodule in `engine/seam`, is a separate project that this licence does not cover;
[its credits](https://github.com/tranlynhathao/seam#credits) name its authors.
