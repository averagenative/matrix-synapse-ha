# Contributing

Thank you for helping. This page tells you how to build, test and propose a
change.

## Build

You need the Go version in `go.mod` (1.27).

```sh
make build
```

The binary is `bin/synha`.

## Unit tests

```sh
make test
```

This runs `go test -race -short ./...`. `-short` skips the model checker's
searches in `internal/serve`, which do not finish under the race detector in
go test's 10 minutes; run them with `go test ./internal/serve/`, under a
memory cap.

The Patroni image's start guard (`deploy/images/postgres-patroni/synha-guard.py`)
has Python tests. `go test ./internal/patroni/` runs them when `python3` with
PyYAML is installed. Without them, those tests are skipped.

## Vet and lint

```sh
make vet
make lint
```

`make vet` also covers the files behind the `integration` and `e2e` build
tags. `make lint` runs vet and then `golangci-lint`, which you must install.
Format code with `make fmt` (gofmt).

## Integration tests

```sh
SYNHA_TEST_ENGINE=podman make integration
```

They need Podman or Docker. Set `SYNHA_TEST_ENGINE` to `podman` or `docker`.
Run one at a time. Each test removes its containers and volumes when it ends.
If a test is killed, remove what it left behind.

## End-to-end suites

```sh
make e2e
make e2e-auto
```

`e2e` starts two complete nodes. `e2e-auto` starts two data sites and a
witness. Both build the images first and take a long time.

On a development machine, always run them through the watchdog wrapper:

```sh
test/tools/guarded-run.sh /tmp/e2e-logs make e2e-auto
```

Read the header of `test/tools/guarded-run.sh` for the limits. It stops the
run and the test containers when memory or process counts reach them.

Do not use `pkill -f`. It can match your own shell and unrelated processes.
Clean up containers with their volumes (`podman rm -f -v ...`), not only the
containers.

## Images

```sh
make image image-sshd image-patroni
```

The images workflow publishes the Patroni image for Postgres 15 and 17 (the
majors `e2e-extended.yml` runs); `make` builds it locally. `image-patroni` uses `BASE_IMAGE` (default `postgres:17-alpine`). Use the
Postgres image and major version of your data directory.

## Dependency updates

The Renovate GitHub app opens update pull requests once a week, on Monday
morning (Eastern time). Its settings are in `renovate.json`. Nothing merges
by itself, and every pull request carries the `dependencies` label.

Renovate groups most updates:

- Go modules, together with the golangci-lint version in `ci.yml`.
- GitHub Actions.
- The go directive, the `golang` image and the `alpine` base image.

Synapse, etcd, Patroni and Postgres each get their own pull request, with the
extra label `needs-extended-suite`. These four decide whether a cluster
fails over safely, and the normal CI run does not exercise all of that. Before
you merge one of them, run the extended suite (the `e2e-extended` workflow)
against the pull request and wait for it to pass.

Renovate keeps etcd on the 3.5 line and Postgres on its current major (17
for the default pins, 15 for the 15 jobs). It never proposes a major jump
for them. Moving to etcd 3.6 or a new Postgres major is a separate, planned
change: edit the `allowedVersions` rules in `renovate.json` when you start
it.

Renovate also skips three pins on purpose, because they are test fixtures
and not versions the project ships: the etcd upgrade scenario's starting
version, `test/e2e/testdata/upgrade`, and `openspec/`. Change those by hand.

Image pins appear in several files (compose files, workflows, the Makefile,
Containerfiles and Go tests). The custom managers in `renovate.json` find
them, and Renovate updates all of them in one pull request, so keep every
copy of a pin identical when you edit one by hand.

## Canary and security scans

Two workflows run weekly, on Monday, apart from the pull request checks.

`canary.yml` runs the automatic-mode suite (`make e2e-auto`) against the
newest upstream releases instead of our pins. A `plan` job looks up the latest
stable Synapse tag, the latest etcd 3.5.x and 3.6.x, the latest Patroni 4.x
and the newest Patroni, and prints them in the run summary. The jobs are:

- "latest" on Podman and on Docker: every supported line at its newest
  release. These must pass.
- "next" jobs, each changing one thing from the Podman job: etcd 3.6,
  Postgres 18, and the newest Patroni when it is not 4.x. These are allowed
  to fail; they tell you what the next planned upgrade will meet.

When a "latest" job fails, the workflow opens an issue titled "Canary: e2e
failed against latest upstream" (or adds a comment to the open one) with the
resolved versions and a link to the run. To handle it:

1. Open the run and find the failed job and its uploaded logs.
2. Reproduce it with the versions in the issue: set `SYNHA_E2E_SYNAPSE_IMAGE`,
   `SYNHA_E2E_ETCD_IMAGE`, `PATRONI_VERSION` (a `make` variable) and
   `BASE_IMAGE` as the workflow does.
3. Fix the code, or pin the dependency below the breaking release (and say why
   in the pin's comment) until it is fixed. Close the issue when the next
   canary run is green.

`security.yml` runs `govulncheck` on the Go code and Trivy on the published
images (`agent` and `sync-sshd` at `main`, `postgres-patroni` at `17-main` and
`15-main`), for HIGH and CRITICAL findings that have a fix. It also runs on
a pull request that changes `go.mod`, `go.sum` or `deploy/images/**`. The
weekly run fails on a finding and uploads the results to code scanning. On a
pull request, `govulncheck` fails the check, but the image scan only prints
its table in the job summary: it scans the images already published from
`main`, not the ones the pull request would build.

## Specifications and changes

We use OpenSpec. Each change lives in `openspec/changes/<name>/`:

- `proposal.md`: why, and what changes.
- `design.md`: decisions and trade-offs.
- `tasks.md`: a checklist you tick as you build.
- `specs/`: requirements with scenarios.

Before you propose a change, run:

```sh
openspec validate <change> --strict
```

It must pass. When the change is done, archive it.

## Style

- Run gofmt. Write comments in plain ASCII.
- Write documentation in the Google developer documentation style: second
  person, active voice, present tense, short sentences. Use plain ASCII only:
  no em dashes, en dashes, curly quotes, arrows or emoji.

## Commits and pull requests

- Make small, focused commits. Explain why in the message.
- In the pull request, describe what you tested and how: which suites ran, on
  which engine.
- Keep secrets out of issues, logs, test fixtures and pull requests. Report a
  vulnerability as [SECURITY.md](SECURITY.md) says, not as an issue.
