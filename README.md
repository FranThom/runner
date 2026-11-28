# AnsibleForms RTE Runner

[![CI](https://img.shields.io/github/actions/workflow/status/ansibleforms/runner/ci.yml?branch=main&label=CI)](https://github.com/ansibleforms/runner/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-GPL--3.0-blue)](LICENSE)
[![Docs](https://img.shields.io/badge/docs-ansibleforms.com-informational)](https://ansibleforms.com)

The Runner that runs the playbooks and workflows of an [AnsibleForms](https://github.com/ansibleforms/ansibleforms) controller, written in Go.
It joins the controller, runs each job it is handed with ansible-core, and sends the job's output back as it runs.

```bash
docker run -d --name af-runner \
  -e CONTROLLER_URL=https://forms.example.com -e RTE_TOKEN=<at least 16 characters> \
  -e RTE_JOIN_TOKEN=<a join token from Connections > Runners> \
  -v af-runner:/home/node/work ghcr.io/ansibleforms/ansibleforms-rte-runner
```

## Features

The controller decides what runs and where; the Runner runs it, and keeps nothing it does not need.

- **Three ways to join:** dials the controller, is dialed by it, or reads the controller's database
- **Joins with a token:** a join token approves it at once, else an admin approves it
- **Runs ansible-core:** every playbook, with its inventory, credentials, limit and extra vars
- **Live output:** every line reaches the controller's job as it runs, its secrets masked
- **Pause and resume:** a playbook holds before its next task, and goes on in the same process
- **Survives a restart:** a playbook resumes at its first unfinished task after the Runner restarts
- **Survives a drop:** what the controller did not store yet is sent again after a reconnect
- **One binary:** no Node.js, only the Runner, Python and the ansible-core of its image

## How it works

A job is launched in the controller; the controller hands it to one of its Runners with the playbook's files,
and with the job's credentials sealed for that Runner. The Runner runs the playbook and sends its output, its events,
its artifacts and its end back as the job's.

A Runner meets the controller in one of three modes (`RTE_MODE`):

| Mode | How it joins |
|---|---|
| `outbound` | It dials the controller and keeps one socket open: no port to open on the Runner's side |
| `inbound` | The controller dials it: for a Runner the controller can reach, but not the other way round |
| `database` | It reads its jobs from the controller's database and writes their output there (until 8.0) |

A Runner works with every controller that speaks the same contract, whatever their releases.

## Versions

This Runner is in development. Until it is released, the controller's own Runner (the `rte` images built from
the [AnsibleForms](https://github.com/ansibleforms/ansibleforms) repository) runs the playbooks; it stays until AnsibleForms 8.0.
Once released, each AnsibleForms release publishes `ansibleforms-rte-runner` at the same version, for amd64 and arm64,
and [CHANGELOG.md](CHANGELOG.md) lists its own changes.

## Contributing

Contributions are welcome. Start with these files:

- [CONTRIBUTING.md](CONTRIBUTING.md): how to build and test it, the socket contract, and how it is released
- [CHANGELOG.md](CHANGELOG.md): the changes in every release
- [SECURITY.md](SECURITY.md): how to report a security issue

## License

[GPL-3.0](LICENSE).
