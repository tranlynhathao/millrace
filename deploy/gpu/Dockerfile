# embed or scene with ONNX Runtime's CUDA build, on top of the released image:
#   docker build --build-arg TOOL=scene -t scene:gpu deploy/gpu
#
# The build downloads NVIDIA's CUDA and cuDNN libraries from PyPI under NVIDIA's
# licences, which whoever builds accepts; millrace publishes no image that holds
# them.
ARG TOOL=embed
ARG VERSION=0.6.0
FROM ghcr.io/tranlynhathao/millrace/${TOOL}:${VERSION}
USER root
COPY requirements.txt /tmp/gpu.txt
RUN pip uninstall -q -y onnxruntime \
    && pip install -q --no-cache-dir --no-deps --require-hashes --only-binary :all: -r /tmp/gpu.txt \
    && find /usr/local/lib/python3.13/site-packages/nvidia -name lib -type d >/etc/ld.so.conf.d/nvidia-pip.conf \
    && ldconfig
# A worker of this image asks for a GPU. The changed manifest needs its own
# revision: 101 beside the CPU image's 1.
RUN sed -i 's/^revision: \(.*\)/revision: 10\1\ngpu: { count: 1 }/' tool.yaml
USER 65532
