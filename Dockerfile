# Two images from one file: `--target api` and `--target worker`.

FROM golang:1.27.5-bookworm AS go
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd cmd
COPY internal internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/api ./cmd/worker

# The engine: Seam's C++20 sources and the wrapper. std::format needs GCC 13
# or newer, which Debian 13 has.
FROM debian:trixie-slim AS engine
RUN apt-get update && apt-get install -y --no-install-recommends g++ cmake ninja-build && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY engine/CMakeLists.txt engine/seamd.cpp ./
COPY engine/seam/src seam/src
COPY engine/seam/tools/gen_brief_pattern.cpp seam/tools/
COPY engine/seam/vendor seam/vendor
RUN cmake -S . -B build -G Ninja && cmake --build build && cmake --install build --prefix /out

FROM gcr.io/distroless/static-debian12:nonroot AS api
COPY --from=go /out/api /api
EXPOSE 8080 9090
ENTRYPOINT ["/api"]

FROM debian:trixie-slim AS worker
RUN apt-get update && apt-get install -y --no-install-recommends libstdc++6 ca-certificates && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 65532 --no-create-home --shell /usr/sbin/nologin worker && mkdir /work && chown worker /work
COPY --from=engine /out/bin/seamd /usr/local/bin/seamd
COPY --from=go /out/worker /usr/local/bin/worker
USER 65532
ENV WORK_DIR=/work
EXPOSE 9090
ENTRYPOINT ["worker"]
