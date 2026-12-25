# The worker of the service, which runs the program for each job.
ARG WORKER=ghcr.io/tranlynhathao/millrace/worker:latest
FROM ${WORKER} AS worker

FROM python:3.13-slim-trixie
WORKDIR /tool
COPY --from=worker /millrace.py ./
COPY tool.yaml main.py ./
COPY --from=worker /worker /usr/local/bin/
USER 65532
ENV WORK_DIR=/tmp
EXPOSE 9090
ENTRYPOINT ["worker"]
