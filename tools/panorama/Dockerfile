# Seam's C++20 sources and the wrapper. std::format needs GCC 13 or newer, which Debian 13 has.
FROM debian:trixie-slim AS engine
RUN apt-get update && apt-get install -y --no-install-recommends g++ cmake ninja-build && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY CMakeLists.txt seamd.cpp ./
COPY seam/src seam/src
COPY seam/tools/gen_brief_pattern.cpp seam/tools/
COPY seam/vendor seam/vendor
RUN cmake -S . -B build -G Ninja && cmake --build build && cmake --install build --prefix /out

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends libstdc++6 ca-certificates && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 65532 --no-create-home --shell /usr/sbin/nologin worker && mkdir /work && chown worker /work
COPY --from=engine /out/bin/seamd /usr/local/bin/
COPY --from=worker /worker /usr/local/bin/
COPY tool.yaml /tool/
WORKDIR /tool
USER 65532
ENV WORK_DIR=/work
EXPOSE 9090
ENTRYPOINT ["worker"]
