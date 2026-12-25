# The worker of the service, which runs the program for each job.
ARG WORKER=ghcr.io/tranlynhathao/millrace/worker:latest
FROM ${WORKER} AS worker

FROM golang:1.27-bookworm AS build
WORKDIR /src
COPY go.mod main.go ./
RUN CGO_ENABLED=0 go build -o /program .

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /tool
COPY --from=build /program ./
COPY tool.yaml ./
COPY --from=worker /worker /usr/local/bin/
USER 65532
ENV WORK_DIR=/tmp
EXPOSE 9090
ENTRYPOINT ["worker"]
