# Build Stage
################################################################################
FROM golang:1.27-trixie AS builder

# Build a fully static binary, so the runtime image needs no C library. The
# connector's only cgo dependency is the zstd codec of Gazette's broker client,
# which a capture never uses; the nozstd tag compiles it out, as it does for
# the other connectors built with that tag.
ENV CGO_ENABLED=0

WORKDIR /builder

# Download & compile dependencies early. Doing this separately allows for layer
# caching opportunities when no dependencies are updated.
COPY go.* ./
RUN go mod download

COPY go         ./go
COPY filesource ./filesource
COPY source-boilerplate ./source-boilerplate
COPY source-google-drive ./source-google-drive

# Run the unit tests.
RUN go test -tags nozstd -v ./filesource/...
RUN go test -tags nozstd -v ./source-google-drive/...

# Build the connector.
RUN go build -tags nozstd -o ./connector -v ./source-google-drive/...

# Runtime Stage
################################################################################
# Distroless static instead of the shared base-image. It holds CA certificates,
# tzdata, /etc/passwd and /etc/group with a nonroot user, and /tmp and /var/tmp,
# and nothing else: no shell, no package manager, no openssh-client, none of
# which this connector uses. Both binaries below are statically linked.
# Pinned by digest, which Dependabot bumps (see .github/dependabot.yml).
FROM --platform=linux/amd64 gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5

WORKDIR /connector
ENV PATH="/connector:$PATH"

# Fallback Go GC memory limit, as base-image sets it: 90% of the default 1GiB
# container allocation. `common.ConfigureMemoryLimit()` overrides it from the
# container's actual cgroup `memory.max`.
ENV GOMEMLIMIT=900MiB

# Grab the statically-built parser cli.
COPY flow-bin/flow-parser ./

# Bring in the compiled connector artifact from the builder.
COPY --from=builder /builder/connector ./source-google-drive

# Avoid running the connector as root. In distroless, nonroot is uid/gid 65532.
USER nonroot:nonroot

ENTRYPOINT ["/connector/source-google-drive"]

LABEL FLOW_RUNTIME_PROTOCOL=capture
LABEL dev.estuary.usage-rate=0
