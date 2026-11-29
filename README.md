# AnsibleForms RTE Runner

[![CI](https://img.shields.io/github/actions/workflow/status/ansibleforms/runner/ci.yml?branch=main&label=CI)](https://github.com/ansibleforms/runner/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-GPL--3.0-blue)](LICENSE)
[![Docs](https://img.shields.io/badge/docs-ansibleforms.com-informational)](https://ansibleforms.com)

The Runner that runs the playbooks and workflows of an [AnsibleForms](https://github.com/ansibleforms/ansibleforms) controller, written in Go.
It joins the controller and runs each job it is handed in a container of its own, on Docker, Podman or Kubernetes.

The [AnsibleForms Installer](https://github.com/ansibleforms/installer) sets it up: run it on a Linux server and choose the Runner role.

```bash
curl -fsSL https://ansibleforms.com/install | sh
```

## Features

The controller decides what runs and where; the Runner runs it, each job apart, and keeps nothing it does not need.

- **Two ways to join:** dials the controller, or is dialed by it when it can be reached
- **Joins with a token:** a join token approves it at once, else an admin approves it
- **A container per job:** each job runs in a fresh container of `RTE_IMAGE`, removed once it ends
- **Docker, Podman or Kubernetes:** through their API, a pod per job on Kubernetes
- **Runs ansible-core:** every playbook, with its inventory, credentials, limit and extra vars
- **Live output:** every line reaches the controller's job as it runs, its secrets masked
- **Survives a restart:** a restarted Runner finds its jobs' containers and reads on where it stopped
- **Survives a drop:** what the controller did not store yet is sent again after a reconnect
- **One small binary:** no Node.js, no Python: the jobs' image brings ansible-core

## How it works

The controller hands each job to one of its Runners, with the playbook's files and the job's credentials sealed for it.
The Runner starts a container of its own for the job and writes the job on its stdin: its files, extra vars and secrets.

In that container the Runner's own binary runs the playbook with the image's ansible-core, and writes the job's output,
events and end as numbered lines, which the Runner reads as the container's logs and sends to the controller.
Nothing is shared on the network or on a disk between the Runner and its jobs, and an abort stops the container.

A Runner meets the controller in one of two modes (`RTE_MODE`, `outbound` by default):

| Mode | How it joins |
|---|---|
| `outbound` | It dials the controller and keeps one socket open: no port to open on the Runner's side |
| `inbound` | The controller dials it: for a Runner the controller can reach, but not the other way round |

Its jobs run on one engine (`RTE_ENGINE`), in the image `RTE_IMAGE` names (`ansibleforms-rte-core:7` by default):

| Engine | What the Runner needs |
|---|---|
| `docker` | The Docker socket mounted (`RTE_ENGINE_SOCKET` or `DOCKER_HOST` when it is elsewhere) |
| `podman` | The Podman socket mounted (`RTE_ENGINE_SOCKET` or `CONTAINER_HOST` when it is elsewhere) |
| `kubernetes` | A pod whose service account has the Role below: the default when it runs in a pod |

Any controller of the same socket contract works, whatever its release; [.env.example](.env.example) lists every setting and its default.

## Running it by hand

Without the installer, run its image with the engine's socket, a token of its own and a join token:

```bash
docker run -d --name af-runner \
  -e CONTROLLER_URL=https://forms.example.com -e RTE_TOKEN=<at least 16 characters> \
  -e RTE_JOIN_TOKEN=<a join token, made with the controller's API> \
  -v /var/run/docker.sock:/var/run/docker.sock --group-add <the socket's group id> \
  -v af-runner:/app/dist/persistent ghcr.io/ansibleforms/ansibleforms-rte-runner
```

## Host folders in the jobs

Like AWX's "Paths to expose to isolated jobs", `RTE_JOB_MOUNTS` gives every job's container host folders or files.
It is a comma separated list of `host:container[:ro|rw]`, read-only unless `rw`, for an `ansible.cfg`, roles, collections or python packages kept on the host:

```bash
RTE_JOB_MOUNTS=/app/dist/persistent/ansible/roles:/etc/ansible/roles,/app/dist/persistent/ssh:/home/node/.ssh
```

The first path is the Runner's own: in a container of the same engine it finds its own mounts and gives the job the host's folder behind them.
Run directly on a host, the Runner's paths are the host's.
`PYTHONPATH`, when set on the Runner, reaches the jobs too. On Kubernetes the same setting mounts the Runner pod's volumes, below.

## An image per job

A form may name the image its jobs run in (`executionEnvironment`); the controller sends it with the job and the Runner pulls it.
The controller offers only its allowed images: the published RTE images and the Designer's built ones.

| Setting | What it does |
|---|---|
| `RTE_IMAGE` | The image of a job that names none (the runner page's Default image wins over it) |
| `RTE_IMAGES_ALLOWED` | Patterns of the images a job may name, `*` for any text (`ghcr.io/myteam/*`); empty: any |

The Runner trusts the controller with the playbooks it runs, so it takes the image the controller sends by default.
`RTE_IMAGES_ALLOWED` adds a check on the Runner's side, for a controller that is shared or less trusted.
A private image is pulled with its registry's login, sent sealed with the job and never given to it.
On Kubernetes the pods pull with `RTE_IMAGE_PULL_SECRETS` instead.

## Kubernetes

On Kubernetes each job is a pod in the Runner's namespace (`RTE_NAMESPACE` for another one).
An init container copies the Runner's binary from its own image (`RTE_RUNNER_IMAGE`), and the job's container runs it.

The Runner's service account needs this Role, which [deploy/kubernetes-rbac.yaml](deploy/kubernetes-rbac.yaml) creates with its binding:

| Resource | Verbs | What for |
|---|---|---|
| `pods` | create, get, list, patch, delete | Make a job's pod, follow it, stop it (its deadline lowered), remove it |
| `pods/log` | get | Read the job's lines |
| `pods/attach` | create, get | Write the job on the pod's stdin |
| `persistentvolumeclaims` | get | Read a claim's access modes, for `RTE_JOB_MOUNTS` (its own pod is read with `pods` get) |

[deploy/kubernetes-rbac.yaml](deploy/kubernetes-rbac.yaml) makes the service account `af-runner`, that Role and its binding:

```bash
kubectl apply -n <namespace> -f deploy/kubernetes-rbac.yaml
```

Run the Runner's pod with `serviceAccountName: af-runner`. Private images take `RTE_IMAGE_PULL_SECRETS`.

### The Runner's volumes in the jobs

On Kubernetes, `RTE_JOB_MOUNTS` takes the same `runner:job[:ro|rw]` entries, the first path on one of the Runner pod's volumes.
Each job's pod mounts that volume at the second path, a subPath for a folder below the Runner's mount, read-only unless `rw`:

```yaml
env:
  - name: RTE_JOB_MOUNTS
    value: /app/dist/persistent/ssh:/home/node/.ssh,/app/dist/persistent/vars:/vars
  - name: POD_NAME
    valueFrom: { fieldRef: { fieldPath: metadata.name } }
```

The Runner reads its own pod (`POD_NAME`, else its host name) and the claims of its volumes, once, on the first job.
The volume may be a persistentVolumeClaim, a secret or a configMap, and the jobs' pods stay in the Runner's namespace:

| Volume | What the job's pod gets |
|---|---|
| A claim only `ReadWriteOnce` | The claim, the pod pinned to the Runner's node by a required node affinity |
| A claim `ReadWriteMany` or `ReadOnlyMany` | The claim, on any node |
| A secret or a configMap | The same secret or configMap, as the Runner's pod has it |

The Runner's `fsGroup` goes to the jobs' pods with them, so their files read as they do for the Runner.
A `ReadWriteOncePod` claim, an emptyDir or a hostPath cannot be shared, and the job fails, saying why.

## Contributing

Contributions are welcome. Start with these files:

- [CONTRIBUTING.md](CONTRIBUTING.md): how to build and test it, the socket contract, and how it is released
- [CHANGELOG.md](CHANGELOG.md): the changes in every release
- [SECURITY.md](SECURITY.md): how to report a security issue

## License

[GPL-3.0](LICENSE).
