# The pod counterpart of the base VM: the same provision.sh, installed outside the
# home directory because each gajae's home lives on its own volume, mounted at /data.
# Build: docker build -t gajae packages/fleet
FROM ubuntu:24.04

# A release tag such as v0.7.2; the release workflow pins the one it publishes.
ARG GAJAEWAY_VERSION=latest

RUN apt-get update -o Acquire::Retries=5 -o APT::Update::Error-Mode=any \
	&& apt-get install -y -o Acquire::Retries=5 --no-install-recommends sudo tini && rm -rf /var/lib/apt/lists/* \
	&& useradd -u 1001 -d /data/home gajaeway
COPY src/provision.sh /tmp/provision.sh
COPY prebuilt /tmp/prebuilt
RUN mkdir -p /opt/gajae \
	&& if [ -x /tmp/prebuilt/gajaeway ]; then export GAJAEWAY_PREBUILT=/tmp/prebuilt; fi \
	&& HOME=/opt/gajae GAJAEWAY_VERSION="$GAJAEWAY_VERSION" sh /tmp/provision.sh \
	&& rm -rf /tmp/provision.sh /tmp/prebuilt /var/lib/apt/lists/* && chmod -R a+rX /opt/gajae
# gjc needs a machine identity. It lives on the volume, so each gajae keeps its own.
RUN ln -sf /data/home/.machine-id /etc/machine-id
COPY entrypoint.sh /usr/local/bin/gajae-entrypoint

USER 1001
ENV HOME=/data/home PATH=/opt/gajae/.local/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
# For agy; services.sh explains it. Set here so that kubectl exec sees it as well.
ENV SSH_CONNECTION="127.0.0.1 1 127.0.0.1 22"
ENTRYPOINT ["tini", "--", "sh", "/usr/local/bin/gajae-entrypoint"]
