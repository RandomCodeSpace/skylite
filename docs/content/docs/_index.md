---
title: Documentation
linkTitle: Overview
description: What skylite is, when to use it, and where to start.
listChildren: false
---

skylite is a SQL database server whose only durable state is in object storage: Azure Blob Storage, Amazon S3, Google Cloud Storage, or a local directory for trials. It runs SQLite underneath, so the SQL dialect is SQLite's. Applications connect over HTTPS with a Go `database/sql` driver, a JDBC driver, or the HTTP API directly, and authenticate with OIDC JWT bearer tokens. A server keeps nothing on its own disk that it cannot lose, so it runs without a persistent volume.

## Start here

| If you want to | Read |
|---|---|
| Run a server on your machine and connect to it | [Quick start](/docs/getting-started/) |
| Understand writes, reads, transactions and failover | [How it works](/docs/how-it-works/) |
| Connect a Go service, with `database/sql` or GORM | [Go driver](/docs/go-driver/) |
| Connect a Java service, with JDBC, Hibernate or Spring Data JPA | [JDBC driver](/docs/jdbc-driver/) |
| Call skylite from another language or a script | [HTTP API](/docs/http-api/) |
| Store databases in Azure | [Azure Blob Storage](/docs/azure-blob/) |
| Plan memory, disk and limits | [Sizing](/docs/sizing/) |
| Run several servers, handle failover and errors | [Running in production](/docs/operations/) |
| Look up a configuration key | [Configuration reference](/docs/configuration/) |

## When to use it

skylite suits services that want a small relational database without running a stateful database tier, and that can accept its trade-offs:

- **Writes wait for object storage.** Every commit is uploaded and confirmed before it is acknowledged. Against a real Azure account that measured a median of about 17 ms per commit with one writer, and about 50 to 70 commits per second per database ([measurements](/docs/azure-blob/#performance)).
- **One writer per database.** Each database has one leader at a time; writes and transactions run on it, one after another. Other servers answer reads and take over when the leader stops.
- **SQLite's SQL**, behind a server-side [SQL policy](/docs/server/#sql-policy) that limits what statements may do.

## Release and support

skylite is beta: interfaces can still change between releases. The current release is v0.0.7.

- **Server:** signed `tar.gz` binaries for Linux and macOS on amd64 and arm64, with SBOMs and a Cosign signature. There is no container image or Helm chart.
- **Go driver:** the package `github.com/RandomCodeSpace/skylite/driver`, in the main module.
- **JDBC driver and Hibernate dialect:** `io.github.randomcodespace:skylite-jdbc` and `skylite-hibernate` on Maven Central, at the same version as the server.

Tested on every pull request: the server, the Go driver through a GORM suite, the JDBC driver and dialect through a Spring Data JPA suite, and each storage backend against an emulator. The Azure backend has also run against a real storage account, failover included. Not yet tested: Amazon S3 and Google Cloud Storage themselves, a Kubernetes cluster, a service mesh or ingress, and driver failover across several pods.

The design records, the architecture and the roadmap are under **Design and project** in the menu.
