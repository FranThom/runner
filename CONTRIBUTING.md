# Contributing to the AnsibleForms RTE Runner

Thanks for helping out. This repository is the Runner that runs an AnsibleForms controller's playbooks.
The application itself lives in [ansibleforms/ansibleforms](https://github.com/ansibleforms/ansibleforms).

## Table of contents

- [Status](#status)
- [The socket contract](#the-socket-contract)
- [Pull requests](#pull-requests)

---

## Status

The Runner is being written. It follows the controller's own Runner (`server/src/rte` in the application),
which keeps running the playbooks until AnsibleForms 8.0; this one has to behave the same, mode for mode.

---

## The socket contract

The Runner and the controller meet at a version of the controller's socket contract.
The Runner speaks the contract as the controller does: a change here that the controller does not make breaks every Runner.

---

## Pull requests

One logical change per pull request, squash-merged, with a title `<type>: short summary` (feat, fix, refactor, docs,
test, build, chore). Every statement of the Go code is covered by a test: CI checks that the total is 100.0%.
