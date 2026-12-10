# Changelog

Each release of the RTE Runner will have the version of the AnsibleForms release it follows, and be published with it.
The changes made to the Runner between two releases wait under Unreleased and go out with the next one.

## Unreleased

### Fixed

- **A job on a new node:** an attach the API answers 5xx is tried again (`RTE_JOB_ATTACH_RETRY_SECONDS`, `RTE_JOB_ATTACH_BACKOFF_SECONDS`), on Kubernetes
- **A job cancelled while it starts:** a cancel ends the start of a job's container at once, its pod or container removed

## 7.10.0

The RTE Runner of [AnsibleForms 7.10.0](https://github.com/ansibleforms/ansibleforms/releases/tag/7.10.0).

### Added

- **A repository's folder:** a repository's own checkout is read from the folder the controller names as its root
- **Pause and resume:** a playbook job pauses before its next task, and resumes there or from its checkpoints
- **Placing the jobs' pods:** `RTE_JOB_NODE_SELECTOR`, `RTE_JOB_TOLERATIONS`, `RTE_JOB_AFFINITY`, `RTE_JOB_PRIORITY_CLASS_NAME` and `RTE_JOB_RESOURCES` set where each job's pod runs and what its containers ask for, on Kubernetes; a ReadWriteOnce claim's pin is added to the affinity

## 7.9.0

The RTE Runner of [AnsibleForms 7.9.0](https://github.com/ansibleforms/ansibleforms/releases/tag/7.9.0).

### Added

- **Host folders in the jobs:** `RTE_JOB_MOUNTS` mounts host folders into every job's container, on Docker and Podman
- **An image per job:** a job runs in the image its form names, pulled with its registry's login; `RTE_IMAGES_ALLOWED` limits them
- **The Runner's volumes in the jobs:** `RTE_JOB_MOUNTS` on Kubernetes mounts the Runner pod's claims, secrets and configMaps

### Fixed

- **Outbound by default:** a Runner started without `RTE_MODE` dials the controller, as the README shows
- **Restricted namespaces:** the jobs' pods meet the restricted Pod Security Standard
- **No inventory:** a form without one no longer has ansible read every file of the playbook's folder as one

## 7.8.0

The RTE Runner of [AnsibleForms 7.8.0](https://github.com/ansibleforms/ansibleforms/releases/tag/7.8.0).

### Added

- **Written in Go:** the RTE Runner of AnsibleForms, with its outbound and inbound modes
- **A container per job:** each job runs in a fresh container of `RTE_IMAGE`, removed once it ends
- **Docker, Podman or Kubernetes:** `RTE_ENGINE` picks the engine; a pod per job on Kubernetes
- **Survives a restart:** a restarted Runner finds its jobs' containers and reads on where it stopped
- **Its image and binaries:** `ghcr.io/ansibleforms/ansibleforms-rte-runner`, and static binaries for Linux

