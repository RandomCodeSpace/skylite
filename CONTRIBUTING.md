# Contributing to skylite

skylite is beta. Read the [README](README.md) for the current status and
roadmap before proposing larger changes; opening an issue first is the best way
to check that a change fits.

## Pull requests and the merge queue

- All changes go through pull requests. Nobody pushes directly to `main`.
- Pull requests are merged through the merge queue using squash merge, so
  `main` keeps a linear history.
- Pull request titles follow [Conventional Commits](https://www.conventionalcommits.org/),
  for example `feat(storage): add Azure Blob backend` or `fix(cli): exit 2 on unknown command`.
  The title becomes the squashed commit message.
- New CI jobs arrive in the same pull request as the thing they test.

### What has to pass

A ruleset on `main` enforces the following, with no bypass for anyone:

- Required status checks, on the pull request and again on the merge queue's
  combined commit: `build`, `vet`, `lint`, `test`, `govulncheck`, `actionlint`,
  `docs`, `integration`, `integration-s3`, `integration-gcs` and
  `java-acceptance`.
- CodeQL code scanning must report no new alert of severity error, or security
  severity high or above, before a pull request can enter the queue. Merge
  queue groups are not scanned again; GitHub does not apply this rule to them,
  and it also exempts Dependabot pull requests analysed by default setup.
- No approving review is required. The project has one maintainer, and a
  required approval would block their own pull requests.
- No force pushes to `main` and no deleting it.

To merge, use "Merge when ready" on the pull request, or `gh pr merge --squash`.
The queue runs the required checks again and then lands the squashed commit.

## Running the checks locally

You need Go on the 1.26 line, at or above the version in `go.mod`, and
[golangci-lint](https://golangci-lint.run/) v2. CI builds with the newest
1.26 release. Do not use a toolchain newer than 1.27.1: that is the newest
one this project is permitted to use, and CI stays on 1.26 because
`govulncheck` reports standard-library advisories against 1.27.1. The `make`
targets select Go 1.26.12 unless `GOTOOLCHAIN` is already set.

| Command                 | What it runs                                                                            |
|-------------------------|-----------------------------------------------------------------------------------------|
| `make build`            | `CGO_ENABLED=0` build of `bin/skylite`                                                  |
| `make test`             | `go test -race -count=1 ./...`                                                          |
| `make vet`              | `go vet ./...`                                                                          |
| `make lint`             | `golangci-lint run`                                                                     |
| `make vuln`             | `govulncheck ./...` at the pinned version                                               |
| `make check`            | all of the above                                                                        |
| `make integration`      | Azurite in Docker, then `go test -race -tags integration ./...`                         |
| `make integration-s3`   | RustFS in Docker, then the S3 backend's tests, its conformance suite and the server's tests against it |
| `make integration-gcs`  | fake-gcs-server in Docker, then the `gcs` backend's tests, its conformance suite and the server's tests against it |
| `make java-acceptance`  | JPA acceptance suite against sqlite-jdbc (needs a JDK and Maven)                        |
| `make java-fault-check` | checks that the acceptance suite catches injected driver faults (needs a JDK and Maven) |
| `make jdbc-driver`      | the JDBC driver's unit tests, then its integration test against `skylite serve` built with Go (needs a JDK, Maven and Go) |

Run `make check` before opening a pull request. `make integration` needs
Docker; it picks a free local port and removes its Azurite container when it
finishes. `make integration-gcs` does the same with fake-gcs-server and also
needs Python 3, which it uses to pick the port. The durability kill test runs 20 rounds by default; set
`SKYLITE_SPIKE_KILL_ROUNDS` for a longer soak and raise the 9-minute
`INTEGRATION_TIMEOUT` with it, for example
`SKYLITE_SPIKE_KILL_ROUNDS=300 INTEGRATION_TIMEOUT=60m make integration`. CI runs the same checks plus
`go mod tidy -diff` and workflow linting. CodeQL code scanning runs through
GitHub's default setup, which is managed at the organisation level, so there is
no CodeQL workflow in this repository.

`make perf` runs the load generator, `TestPerf` in `driver/acceptance`,
against a `skylite serve` built from this tree, through the Go driver with one
principal. It measures single inserts at 1 to 64 workers, 100 and 256 rows
in one statement, transactions of 100 individual inserts, an 8 MiB
transaction, point selects at 1 to 64 workers and a full scan. Each
`PERF` line shows ops/s, errors and latency percentiles. One write
operation is one transaction. Multiply by the rows per transaction to get
rows/s. The run takes about three minutes and fails on any operation error,
missing row, row count mismatch or incorrect total payload size.

`make perf-azurite` runs the same workload against a fresh Azurite blob
store in Docker on a free loopback port. It ignores live Azure settings and
removes the container on exit.

`make perf` uses a local store by default. To run on live Azure, set
`SKYLITE_PERF_PREFIX` to a dedicated prefix, `SKYLITE_PERF_CONTAINER`
to an existing container, `SKYLITE_TEST_AZURE_ACCOUNT_URL` to
`https://<account>.blob.core.windows.net/`, and a service principal with
Storage Blob Data Contributor on the container in `AZURE_TENANT_ID`,
`AZURE_CLIENT_ID` and `AZURE_CLIENT_SECRET`. Each run leaves its objects
under a random child prefix. Delete the run's objects afterwards.
Without `SKYLITE_PERF=1` the test skips, so `make test` and CI never run it.

Pure-Go builds are a project requirement: skylite must not depend on cgo, and
`CGO_ENABLED=0 go build ./...` must pass.

## Releases

A release is a signed, annotated tag `vX.Y.Z` on a commit of `main` whose
push runs of CI and Java acceptance passed. The release workflow publishes the
server binaries to GitHub and, through `.github/workflows/maven.yml`,
`skylite-jdbc` and `skylite-hibernate` at the same version to Maven Central.
Both artifacts are uploaded and validated before either is published; a
version on Maven Central can never be removed or replaced.

- Before a release that changes the Java build, run the Maven Central workflow
  by hand from the Actions tab. That test run uploads both artifacts at
  `0.0.0-dryrun.N`, waits until Maven Central validates them, and then drops
  them, so nothing is published.
- At most 3 releases a calendar month (UTC) are published to Maven Central;
  each publishes two components, and Maven Central allows the namespace 7
  releases, 1,000 files and 80 MB a month. The repository variable
  `MAVEN_MONTHLY_LIMIT` changes the cap. A release
  over the cap still publishes its binaries; its Maven Central job fails and
  publishes nothing.

## Documentation

- Docs live in this repository under `docs/`.
- Any pull request that changes behaviour, configuration, an API or the CLI
  updates the docs in the same pull request.
- Reference pages are generated from source. The CLI reference is generated
  from `skylite help` at build time and is not committed.

Docs site generator: Hugo — one static Go binary with no Node or Python dependency tree to audit, templates we fully control, and fast builds.

## Security

Do not report vulnerabilities in public issues or pull requests. See
[SECURITY.md](SECURITY.md).

## License

By contributing, you agree that your contributions are licensed under the
[Apache License 2.0](LICENSE).
