# The tools of examples/cosmos/pipeline.yaml: worldgauge built from its source,
# the D-FINE detector as ONNX (Apache-2.0) and the worker. One image for each
# tool.yaml: --target sample, detect or judge.
FROM rust:1.93-slim-trixie AS wheel
RUN apt-get update && apt-get install -y --no-install-recommends git python3 python3-pip python3-venv
ARG WORLDGAUGE=78004caacd5886af45a8429513feb5c1f1393548
RUN git clone --filter=blob:none https://github.com/tranlynhathao/worldgauge /src && git -C /src checkout -q $WORLDGAUGE
RUN python3 -m venv /build && /build/bin/pip install -q maturin==1.9.6 uv==0.9.18
WORKDIR /src
# The versions its lock file holds, with their digests.
RUN /build/bin/uv export --frozen --no-dev --no-emit-project -o /requirements.txt
RUN /build/bin/maturin build --release --out /wheels

FROM python:3.13-slim-trixie AS base
RUN useradd --uid 65532 --no-create-home --shell /usr/sbin/nologin worker && mkdir /work && chown worker /work
COPY --from=wheel /requirements.txt /wheels/ /tmp/
RUN pip install --no-cache-dir --require-hashes --only-binary :all: -r /tmp/requirements.txt \
    && pip install --no-cache-dir --no-deps /tmp/*.whl
WORKDIR /tool
# D-FINE-X trained on Objects365 and COCO, converted to ONNX.
ADD --chmod=644 --checksum=sha256:486ee1cba40b25f3ea8d6783f664eca88b7c12d01078984834d36834d9b2c802 \
    https://huggingface.co/onnx-community/dfine_x_obj2coco-ONNX/resolve/4d3a85a6c29f55a5346fabaf9728f5f3751f947a/onnx/model.onnx ./
# Made first: a folder that COPY makes would take the file's mode and could not be entered.
RUN mkdir index
COPY --from=wheel --chmod=644 /src/index/videos.csv.gz ./index/
COPY --from=wheel --chmod=644 /src/measurements/survey.jsonl ./
COPY --from=worker /worker /usr/local/bin/
COPY main.py ./
USER 65532
ENV WORK_DIR=/work
EXPOSE 9090
ENTRYPOINT ["worker"]

FROM base AS sample
COPY tools/sample.yaml tool.yaml

FROM base AS detect
COPY tools/detect.yaml tool.yaml

FROM base AS judge
COPY tools/judge.yaml tool.yaml
