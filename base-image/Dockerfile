# syntax=docker/dockerfile:1
FROM --platform=linux/amd64 debian:trixie-slim AS debian

# openssh-client comes from trixie-backports because OpenSSH 10.4 fixed
# CVE-2026-60002 in the ssh client, and Debian isn't putting out a security
# update with that fix for trixie.
RUN cat > /etc/apt/sources.list.d/trixie-backports.sources <<'EOF'
Types: deb
URIs: http://deb.debian.org/debian
Suites: trixie-backports
Components: main
Signed-By: /usr/share/keyrings/debian-archive-keyring.pgp
EOF

# Upgrade the packages that ship in debian:trixie-slim as well, so security
# fixes published after that image was cut are picked up on every rebuild.
# `apt-get install` alone leaves already-installed packages at the image's
# version.
#
# The backported openssh-client needs a tool that creates system users, and
# naming systemd-standalone-sysusers keeps apt from installing all of systemd
# to get one.
RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get upgrade -y \
 && apt-get install -y --no-install-recommends openssh-client/trixie-backports systemd-standalone-sysusers ca-certificates curl tzdata tzdata-legacy \
 && rm -rf /var/lib/apt/lists/*

# Create a non-privileged "nonroot" user.
RUN useradd nonroot --create-home --shell /usr/sbin/nologin
RUN chown nonroot /home/nonroot

USER nonroot:nonroot

RUN mkdir /home/nonroot/.ssh
RUN chmod 700 /home/nonroot/.ssh
RUN chmod 755 /home/nonroot

# Fallback Go GC memory limit, 90% of the default 1GiB container allocation,
# per the recommendations in https://go.dev/doc/gc-guide.
#
# Overridden dynamically via `common.ConfigureMemoryLimit()` which reads the
# actual cgroup `memory.max` and uses 90% of that instead.
ENV GOMEMLIMIT=900MiB

USER root
