# The AnsibleForms RTE Runner : meets the controller and runs each job it hands over in a container
# of its own (RTE_IMAGE), on Docker, Podman or Kubernetes. One Go binary on Alpine, no python and
# no ansible : the jobs' image brings them. Its binary is also what each job's container runs.
#
#   docker run -d --name af-runner \
#     -e CONTROLLER_URL=https://forms.example.com -e RTE_TOKEN=<at least 16 characters> \
#     -e RTE_JOIN_TOKEN=afj_... -e RTE_NAME=runner-1 \
#     -v /var/run/docker.sock:/var/run/docker.sock --group-add <the socket's group> \
#     -v af-runner:/app/dist/persistent ghcr.io/ansibleforms/ansibleforms-rte-runner
#
# On Kubernetes it needs a Role on pods, pods/log, pods/attach and persistentvolumeclaims (the README lists it).

# the Runner, compiled once on the build host for each target architecture (no emulation)
FROM --platform=$BUILDPLATFORM golang:1.27-trixie@sha256:0265811751813d84b20ece57dc7af6c2f9832595c5e8dc3d138f05aca9f9bf28 AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
COPY internal ./internal
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags "-s -w" -o /out/ansibleforms-rte-runner .

FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf

ARG VERSION=
LABEL org.opencontainers.image.source="https://github.com/ansibleforms/runner" \
      org.opencontainers.image.url="https://ansibleforms.com" \
      org.opencontainers.image.title="AnsibleForms RTE Runner" \
      org.opencontainers.image.description="Runs the playbooks and workflows of an AnsibleForms controller, each job in a container of its own" \
      org.opencontainers.image.licenses="GPL-3.0" \
      org.opencontainers.image.version="${VERSION}"

# tini as PID 1 ; the user keeps the name node and the uid 1000 of the Node.js runner's images, so
# an existing volume at /app/dist/persistent still fits
RUN apk upgrade --no-cache \
 && apk add --no-cache tini ca-certificates \
 && addgroup -g 1000 node \
 && adduser -D -u 1000 -G node -s /bin/sh node \
 && mkdir -p /app/dist/persistent \
 && chown -R node:node /app

COPY --from=build /out/ansibleforms-rte-runner /usr/local/bin/ansibleforms-rte-runner

# its spool and its files cache : keep them on a volume
USER node
WORKDIR /app
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 CMD ["ansibleforms-rte-runner", "health"]
ENTRYPOINT ["/sbin/tini", "--", "ansibleforms-rte-runner"]
