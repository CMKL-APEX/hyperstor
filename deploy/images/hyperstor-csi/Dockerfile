# The Kubernetes CSI driver (spec/31-csi.md §34.7): the binary, built on
# the same Ubuntu as this base, and the tools it makes, mounts and grows
# filesystems with. The build context is a directory holding the binary:
#
#   docker build -f deploy/images/hyperstor-csi/Dockerfile target/release
FROM ubuntu:26.04
RUN apt-get update \
 && apt-get install -y --no-install-recommends e2fsprogs kmod mount util-linux xfsprogs \
 && rm -rf /var/lib/apt/lists/*
LABEL org.opencontainers.image.source=https://github.com/CMKL-APEX/hyperstor
LABEL org.opencontainers.image.description="Hyperstor CSI driver for Kubernetes"
LABEL org.opencontainers.image.licenses="MIT OR Apache-2.0"
COPY hyperstor-csi /usr/local/bin/hyperstor-csi
ENTRYPOINT ["/usr/local/bin/hyperstor-csi"]
