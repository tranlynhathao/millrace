# whisper.cpp 1.9.6 (MIT), built from its source, with OpenAI's Whisper tiny model (MIT).
FROM debian:trixie-slim AS whisper
RUN apt-get update && apt-get install -y --no-install-recommends g++ cmake ninja-build git ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /src
RUN git init -q && git fetch -q --depth 1 https://github.com/ggml-org/whisper.cpp 96ec4d9823e9d0211944172da35f9f29134af990 && git checkout -q FETCH_HEAD
# Not tuned to the machine that builds it, which is rarely the one that runs it.
RUN cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DBUILD_SHARED_LIBS=OFF -DGGML_NATIVE=OFF \
    -DWHISPER_BUILD_TESTS=OFF -DWHISPER_BUILD_SERVER=OFF && cmake --build build --target whisper-cli

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends libstdc++6 libgomp1 ca-certificates && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 65532 --no-create-home --shell /usr/sbin/nologin worker && mkdir /work && chown worker /work
COPY --from=whisper /src/build/bin/whisper-cli /usr/local/bin/
COPY --from=whisper /src/LICENSE /usr/local/share/licenses/whisper.cpp
WORKDIR /tool
ADD --chmod=644 --checksum=sha256:be07e048e1e599ad46341c8d2a135645097a538221678b7acdd1b1919c6e1b21 \
    https://huggingface.co/ggerganov/whisper.cpp/resolve/5359861c739e955e79d9a303bcbc70fb988958b1/ggml-tiny.bin ./
COPY --from=worker /worker /usr/local/bin/
COPY tool.yaml run.sh ./
USER 65532
ENV WORK_DIR=/work
EXPOSE 9090
ENTRYPOINT ["worker"]
