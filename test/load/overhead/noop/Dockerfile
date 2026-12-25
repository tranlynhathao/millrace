FROM busybox:1.37
RUN mkdir /work /tool && chown 65532 /work
WORKDIR /tool
COPY --from=worker /worker /usr/local/bin/
COPY tool.yaml ./
USER 65532
ENV WORK_DIR=/work
EXPOSE 9090
ENTRYPOINT ["worker"]
