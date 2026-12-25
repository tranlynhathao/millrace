# all-MiniLM-L6-v2 (Apache 2.0) from sentence-transformers, run by ONNX Runtime on the CPU.
FROM python:3.13-slim-trixie
# /model is made here: a folder that ADD makes would take the files' mode and
# could not be entered.
RUN useradd --uid 65532 --no-create-home --shell /usr/sbin/nologin worker && mkdir /work /model && chown worker /work
COPY requirements.txt /tmp/
RUN pip install --no-cache-dir --require-hashes --only-binary :all: -r /tmp/requirements.txt
ADD --chmod=644 --checksum=sha256:6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452 \
    https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/resolve/1110a243fdf4706b3f48f1d95db1a4f5529b4d41/onnx/model.onnx /model/
ADD --chmod=644 --checksum=sha256:be50c3628f2bf5bb5e3a7f17b1f74611b2561a3a27eeab05e5aa30f411572037 \
    https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/resolve/1110a243fdf4706b3f48f1d95db1a4f5529b4d41/tokenizer.json /model/
WORKDIR /tool
COPY --from=worker /worker /usr/local/bin/
COPY --from=worker /millrace.py ./
COPY tool.yaml main.py ./
USER 65532
ENV WORK_DIR=/work
EXPOSE 9090
ENTRYPOINT ["worker"]
