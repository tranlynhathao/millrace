FROM python:3.13-slim-trixie
RUN useradd --uid 65532 --no-create-home --shell /usr/sbin/nologin worker && mkdir /work && chown worker /work
COPY requirements.txt /tmp/
RUN pip install --no-cache-dir --require-hashes --only-binary :all: -r /tmp/requirements.txt
WORKDIR /tool
COPY --from=worker /worker /usr/local/bin/
COPY --from=worker /millrace.py ./
COPY tool.yaml main.py ./
USER 65532
ENV WORK_DIR=/work
EXPOSE 9090
ENTRYPOINT ["worker"]
