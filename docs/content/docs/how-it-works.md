---
title: How skylite works
linkTitle: How it works
description: What happens to a write, a read and a transaction, how one pod leads each database and another takes over, what is kept in object storage, and how requests are authorised.
weight: 15
navgroup: guides
---

skylite is a SQL server built on SQLite. It keeps every byte it must not lose in object storage, so a pod can be deleted and replaced at any time without losing an acknowledged write. This page explains the model you program against. The [server reference](/docs/server/) has the exact rules and limits.

{{< diagram >}}

## The pieces

- **A database** is named in the URL, such as `orders`. Its SQL dialect is SQLite's.
- **Object storage** holds the database: Azure Blob Storage, Amazon S3, Google Cloud Storage, or a local directory for trials. The [storage backends page](/docs/storage-backends/) lists each backend.
- **skylite pods** serve the database. They have no persistent volume. Their local disk and memory hold a cache of pages, which can be lost at any time.
- **One pod leads** each database. It runs every write and every read-write transaction. The other pods are standbys: they can answer reads and take over when the leader stops.
- **Clients** connect over HTTPS, with the [Go driver](/docs/go-driver/), the [JDBC driver](/docs/jdbc-driver/), or the [HTTP API](/docs/http-api/) directly.

## A write

1. The client sends the statement to any pod. A pod that does not lead the database forwards it to the leader, one hop, over mutual TLS. Pods find the leader through a record in object storage, so they need no service discovery of their own.
2. The leader runs the statement in SQLite, then uploads the commit as one new object in storage. The upload is conditional: it creates the object only if no object of that name exists.
3. When storage confirms the upload, the leader answers the client. The answer carries the commit's transaction number, `txn`.

A write is therefore acknowledged only after it is durable in object storage. That costs a storage round trip per commit: about 17 ms median on Azure Blob Storage, and 50 to 70 commits per second per database ([measurements](/docs/azure-blob/#performance)). Group writes into transactions or batches to commit several rows at once.

Every write has one of three outcomes:

| Outcome | What it means | What to do |
|---|---|---|
| Committed | The write is durable. | Nothing. |
| Not committed | The write had no effect. | Fix it or send it again. |
| Unknown | The connection or the storage upload failed before the outcome was known. | Ask the leader with `resolve`, or check the data before you repeat it. |

The Go and JDBC drivers resend a request whose answer was lost under the same sequence number, so the server returns the recorded outcome instead of running it twice. When they cannot prove an outcome, they ask the leader with `resolve`, and report the outcome as unknown only when the leader cannot tell either. [Running in production](/docs/operations/#errors-to-handle) lists the errors to handle.

## Transactions and channels

A write runs on a **channel**: a session on the leader that the client opens once and then sends numbered requests on. The numbers let the server recognise a resent request and return its recorded answer. A driver connection holds one channel, so you never manage them yourself unless you use the HTTP API.

- Writes to one database run one at a time. A read-write transaction takes the database's write lock at its `begin` and holds it until it ends, even if it only reads. A writer that waits more than 5 seconds for the lock gets `busy`.
- A read-write transaction ends if it is idle for 30 seconds or open for 5 minutes; a read-only transaction if it is idle for 30 seconds or open for 2 minutes. Keep transactions short.
- A **read-only transaction** runs on a read-only channel, on the leader or on a standby. Every statement in it reads the same snapshot, and it does not take the write lock. `@Transactional(readOnly = true)` in Spring and `sql.TxOptions{ReadOnly: true}` in Go use one.
- `SAVEPOINT`, `RELEASE` and `ROLLBACK TO` work inside a transaction. `BEGIN`, `COMMIT` and `ROLLBACK` in SQL are refused: transactions are started and ended through the driver, or the channel's `begin`, `commit` and `rollback` requests.

## A read

A pure read, such as a `SELECT`, does not need a channel. The leader can answer it, and so can a standby with [`follower_reads`](/docs/server/#reading-on-a-follower) on, which is the default when pods are configured to forward to each other.

A standby follows the commit log in storage, polling about every 250 ms, and reads the database pages it needs from storage on demand, through a bounded local cache. It never downloads the whole database. Adding pods adds read capacity.

A standby can be a little behind the leader. To read your own writes, pass the highest `txn` you have seen as `min_txn`. The pod waits up to 500 ms to catch up, then answers `behind`, or forwards the read to the leader. The drivers remember the highest `txn` across a connection pool and send `min_txn` for you.

## Leadership and failover

The leader holds a **lease** object in storage for each database and renews it every 20 seconds; it expires after 60 seconds by default ([`lease_ttl`](/docs/configuration/#top-level)). Standbys watch the lease and take over when it is released or expires.

A new leader does not restore the database: it reads pages from storage as it needs them, and replays only the commits written since the last compaction. Measured against a real Azure storage account with three servers:

- After a clean shutdown, which releases the lease, the first write succeeded on the new leader 5.6 to 8.8 seconds later.
- After the leader was killed or paused, it took 48 to 52 seconds, bounded by the 60-second lease.

No acknowledged write was lost in either case. A leader that was paused and wakes up cannot commit: its next commit meets the new leader's commit at the same object name, and the conditional create refuses it. While there is no leader, writes fail with `503` and can be retried; reads keep working on standbys. [Running in production](/docs/operations/#failover) describes what clients see.

## What is kept in storage

Each database is four kinds of object, under a prefix of its own:

- **The commit log**: one object per transaction. Creating it is the commit.
- **The base**: the database's pages in fixed groups of 256 pages. A base object never changes once written.
- **The manifest**: one object naming the current base objects and how far the log is folded into them. It changes only by compare-and-swap.
- **The lease**, which records the current leader.

The leader folds the commit log into new base objects in the background, rewriting only the page groups that changed, then swaps the manifest. After five minutes it shrinks each folded commit to a 144-byte header. So storage holds about the size of the database, plus the last few minutes of commits in full, plus 144 bytes for every commit ever made. [Sizing](/docs/sizing/#object-storage) has the numbers.

## Security

- Every request carries an OIDC JWT as a bearer token. The server verifies it against the issuers in its [`auth` configuration](/docs/configuration/#auth), such as Kubernetes service account tokens or your identity provider.
- Rules grant a role per database, by subject or by claim: `read` for queries, `write` for writes and transactions, `admin` to create databases.
- Every statement runs under a [SQL policy](/docs/server/#sql-policy). It refuses `ATTACH`, `VACUUM`, virtual tables and all but a few pragmas, and there is no extension loading. Statements are limited to 30 seconds, results to 64 MiB, and requests to 16 MiB.
- The server authenticates to object storage with the cloud's own identity, such as Entra ID, the AWS SDK's credential chain or Application Default Credentials, so no storage keys need to reach the application.

## Limits to plan for

- One leader per database: writes do not scale with pods. Spread unrelated data across databases; one server can lead several.
- Each commit waits for object storage, so write latency is a storage round trip.
- A transaction must fit in one commit. `VACUUM` is refused, and large index builds on a large database may not fit.
- The SQL is SQLite's: types are dynamic, and there are no stored procedures or users inside the database.

[Sizing](/docs/sizing/) lists every fixed limit of one server.
