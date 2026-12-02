# Contributing to the AnsibleForms RTE Runner

Thanks for helping out. This repository is the Runner that runs an AnsibleForms controller's playbooks and workflows.
The application itself lives in [ansibleforms/ansibleforms](https://github.com/ansibleforms/ansibleforms).

## Table of contents

- [What lives where](#what-lives-where)
- [Building and testing](#building-and-testing)
- [The socket contract](#the-socket-contract)
- [Pull requests](#pull-requests)
- [Releasing](#releasing)

---

## What lives where

The Runner is one small Go program; each package under `internal/` holds one part of it.

| Path | Holds |
|---|---|
| `main.go` | the start: its settings, its engine, its probes, its dial; the `job`, `control`, `health` and `version` commands |
| `internal/runner/` | the Runner's peer: the jobs the controller hands over, each one's container followed, its items |
| `internal/engine/` | the engines of the jobs' containers: `docker` (Docker and Podman) and `kubernetes` |
| `internal/jobstream/` | what goes between the Runner and a job's container: the job and its pauses on stdin, numbered lines out |
| `internal/agent/` | the `job` command, inside a job's container: reads the job, runs it, writes its lines |
| `internal/ansible/` | a playbook's run, as the controller's own Runner runs it: its arguments, environment, end |
| `internal/files/` | the cache of the playbooks and inventories the controller sends |
| `internal/mask/`, `internal/output/`, `internal/events/` | a job's secrets masked, its output batched, its events read |
| `internal/plugins/` | the callback and cache plugins every run loads |
| `internal/sshkey/` | a credential's SSH key, with its passphrase, for a run |
| `internal/settings/` | its environment variables |
| `internal/socket/` | the controller's socket, as the controller speaks it: protocol, session, spool, dial, listen |
| `internal/version/` | its version, which follows AnsibleForms' |

---

## Building and testing

The Runner needs the Go version `go.mod` names; the code is formatted with gofmt and checked with go vet.
Every source file with code has its own `_test.go`, and the tests cover every statement: CI fails below 100.0%.

```bash
gofmt -l .
go vet ./...
go test -race ./...
go test -coverpkg=./... -coverprofile=coverage.out ./... && go tool cover -func=coverage.out | tail -1
docker build -t ansibleforms-rte-runner:dev .
```

The `integration` tests run a real playbook in a real job's container, as CI does on Docker, Podman and a kind cluster.
On Docker, with a static binary: `CGO_ENABLED=0 go build -o /tmp/runner .`, then
`AF_RUNNER_BINARY=/tmp/runner RTE_IMAGE=ghcr.io/ansibleforms/ansibleforms-rte-core:7 go test -tags integration ./internal/engine/docker`.
On Kubernetes, see the Playbook (kubernetes) job of `.github/workflows/ci.yml`: it applies `deploy/kubernetes-rbac.yaml` and runs as that service account.

To try it against a controller, run the image as the README shows, with a join token made with the controller's API (`POST /api/v2/runner/jointoken`).

---

## The socket contract

The Runner speaks the controller's runner socket, at the contract `internal/socket/protocol.go` sets (`SocketContract`).
The package follows the controller's `server/src/rte/socket` files and changes only when its contract does.

When the controller raises its contract, release a Runner that speaks it: port what changed in those files, raise
`SocketContract`, and release. The weekly Contract workflow compares it with the controller's latest release and fails until then.

---

## Pull requests

Pull requests are squash-merged, and the PR title becomes the commit, so it is a Conventional Commit with a lower-case subject.
Branches are named `<type>/<description>`, and one pull request holds one change.

---

## Releasing

The Runner's version follows AnsibleForms'. When the app releases, Follow app release (dispatched by the app, or run by hand
with the version) opens a pull request that moves `internal/version/version.go` to that version and turns the changelog's Unreleased section into its entry.
Once it is merged and CI is green, the Release workflow publishes `ghcr.io/ansibleforms/ansibleforms-rte-runner` on amd64 and arm64,
and creates the release with the static binaries. Changes merged between two app releases are listed under Unreleased and go out with the next one.
