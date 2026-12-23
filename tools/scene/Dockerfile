FROM python:3.13-slim-trixie
RUN useradd --uid 65532 --no-create-home --shell /usr/sbin/nologin worker && mkdir /work && chown worker /work
COPY requirements.txt /tmp/
RUN pip install --no-cache-dir --require-hashes --only-binary :all: -r /tmp/requirements.txt
WORKDIR /tool
# Depth Anything 3 Small (Apache 2.0) in ONNX form.
ARG MODEL=https://huggingface.co/onnx-community/depth-anything-v3-small/resolve/0b6a7f3bf5595f9950b91389e0da3a0de130324c/onnx
ADD --chmod=644 --checksum=sha256:396008798244a074297fd88e450433b1357fc687f534939375c804ded86e7b2a ${MODEL}/model.onnx ./
ADD --chmod=644 --checksum=sha256:802bb24741e67f5bb2b369fc64d40afe11439cc895d676d658d65cfb75c9860f ${MODEL}/model.onnx_data ./
COPY --from=worker /worker /usr/local/bin/
COPY --from=worker /millrace.py ./
COPY tool.yaml main.py ./
USER 65532
ENV WORK_DIR=/work
EXPOSE 9090
ENTRYPOINT ["worker"]
