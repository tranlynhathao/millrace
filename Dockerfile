# The service's own images: `--target api` and `--target worker`.

FROM golang:1.27.5-bookworm AS go
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY client client
COPY cmd cmd
COPY internal internal
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X github.com/tranlynhathao/millrace/internal/version.Version=${VERSION}" \
    -o /out/ ./cmd/api ./cmd/worker

# What a tool's image copies: the worker, and the helper for tools in Python.
FROM scratch AS worker
COPY --from=go /out/worker /worker
COPY sdk/python/millrace.py /millrace.py

FROM gcr.io/distroless/static-debian12:nonroot AS api
COPY --from=go /out/api /api
EXPOSE 8080 9090
ENTRYPOINT ["/api"]
