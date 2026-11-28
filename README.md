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

- **Two ways to join:** dials the controller, or is dialed by it when it can be reached
- **Joins with a token:** a join token approves it at once, else an admin approves it
- **Runs ansible-core:** every playbook, with its inventory, credentials, limit and extra vars
- **Live output:** every line reaches the controller's job as it runs, its secrets masked
- **Pause and resume:** a playbook holds before its next task, and goes on in the same process
- **Survives a restart:** a playbook resumes at its first unfinished task after the Runner restarts
- **Survives a drop:** what the controller did not store yet is sent again after a reconnect
- **One binary:** no Node.js, only the Runner, Python and the ansible-core of its image

## How it works

The controller hands each job to one of its Runners, with the playbook's files and the job's credentials sealed for it.
The Runner runs the playbook and sends its output, events, artifacts and end back to the job.

A Runner meets the controller in one of two modes (`RTE_MODE`):

| Mode | How it joins |
|---|---|
| `outbound` | It dials the controller and keeps one socket open: no port to open on the Runner's side |
| `inbound` | The controller dials it: for a Runner the controller can reach, but not the other way round |

A Runner works with every controller that speaks the same contract, whatever their releases.

## Contributing

Contributions are welcome. Start with these files:

- [CONTRIBUTING.md](CONTRIBUTING.md): how to build and test it, the socket contract, and how it is released
- [CHANGELOG.md](CHANGELOG.md): the changes in every release
- [SECURITY.md](SECURITY.md): how to report a security issue

## License

[GPL-3.0](LICENSE).
