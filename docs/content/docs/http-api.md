---
title: HTTP API
description: Call skylite directly over HTTPS. Endpoints, authentication, the request and response format, values, channels for writes and transactions, and errors.
weight: 55
navgroup: reference
---

The Go and JDBC drivers speak this API for you. Use it directly from another language, from scripts, or to see what a driver sends. Every rule here is stated exactly, with every limit, in the [server reference](/docs/server/).

## Basics

- Every path is under `/v1/databases/{db}`. A database name is 1 to 63 characters from `a-z`, `0-9` and `-`, starting with a letter or a digit. Paths take no query string.
- Every request carries `Authorization: Bearer <token>`, an OIDC JWT from an issuer in the server's [`auth` configuration](/docs/configuration/#auth).
- Request bodies are one JSON object, sent with `Content-Type: application/json` and a `Content-Length`. Fields a request does not allow are refused.
- Every response is `application/x-ndjson`: one JSON value per line, called a frame, ending with exactly one terminal frame, `done` or `error`. A response without a terminal frame is incomplete, never a short result.
- Every response skylite produces carries the header `Skylite-Protocol: 1` and a `Skylite-Request-Id`. Log the request id: the server logs the same one.

## Endpoints

| Method and path | Role | What it does |
|---|---|---|
| `PUT /v1/databases/{db}` | `admin` | Creates the database. Body `{}`. |
| `GET /v1/databases/{db}` | `read` | Status from the leader: head `txn`, `epoch`, `sqlite_version`, `limits`. Never forwarded: other pods answer `503` `not_serving`. |
| `POST /v1/databases/{db}/query` | `read` | Runs one pure read, without a channel. |
| `POST /v1/databases/{db}/describe` | `read` | Returns a statement's columns and parameter names without running it. |
| `POST /v1/databases/{db}/channels` | `write`, or `read` for read-only | Opens a channel for writes and transactions. |
| `POST /v1/databases/{db}/channel` | `write`, or `read` on a read-only channel | Sends one numbered request on a channel. |
| `POST /v1/databases/{db}/channel/cancel` | `read` | Cancels a running request on a channel. |
| `POST /v1/databases/{db}/channel/close` | `read` | Closes a channel. |
| `POST /v1/databases/{db}/resolve` | `write` | Asks the leader for the outcome of a write whose channel was lost. |

Any pod accepts any request but `GET`, which only the leader answers. With a [peer listener](/docs/configuration/#peer) configured, a pod forwards what it cannot serve to the pod that can; without one, it answers `503` `not_serving`.

## Create a database

```sh
curl -s -X PUT -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  --data '{}' https://skylite.example.internal/v1/databases/orders
```

```json
{"done":{"txn":1,"epoch":1}}
```

A database that exists answers `409` `database_exists`. The server must list the database in its [`databases`](/docs/configuration/#top-level) setting to lead it, and takes office within about 20 seconds of its creation; until then, requests for it get `503` `not_serving`.

## Read with query

`query` runs one statement that only reads. A statement that writes gets `409` `needs_channel`.

```sh
curl -s -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  --data '{"sql":"SELECT id, name FROM items WHERE id >= ?","params":[1]}' \
  https://skylite.example.internal/v1/databases/orders/query
```

```text
{"columns":[{"name":"id","decltype":"INTEGER","database":"main","table":"items","origin":"id"},{"name":"name","decltype":"TEXT","database":"main","table":"items","origin":"name"}]}
[1,"first"]
[2,"second"]
{"done":{"txn":4,"read_only":true,"rows_affected":0,"last_insert_rowid":0}}
```

The answer is a `columns` frame, one array per row, then `done`. `txn` is the transaction number of the snapshot the read saw. The server sends the same number in the `Skylite-Snapshot-Txn` header before the first row. Remember that number for later `min_txn` requests even if you stop reading early. Check the terminal frame for the outcome of a complete query.

| Field | Required | Meaning |
|---|---|---|
| `sql` | yes | One statement. A single trailing `;` is allowed. |
| `params` | no | Positional values for `?` and `?NNN`. |
| `named` | no | An object of values for `:name`, `@name` and `$name`; the key is the name without its prefix. Use `params` or `named`, not both. |
| `min_txn` | no | The lowest transaction number the read may see. Send the highest `txn` you have been given to read your own writes. |
| `timeout_ms` | no | Lowers the statement time limit, 30 seconds by default. |

`describe` takes `sql` and optionally `min_txn`, and answers a `columns` frame, `params` frames listing each parameter's name, and `done` with `param_count`.

## Values

Values in `params`, `named` and rows keep SQLite's storage classes apart:

| Storage class | JSON | Example |
|---|---|---|
| NULL | `null` | `null` |
| INTEGER | A number without a fraction or exponent, read as an exact 64-bit integer | `-9223372036854775808` |
| REAL | A number with `.`, `e` or `E`. Written in the shortest form with an exponent | `1.5e0`, `1e-1` |
| TEXT | A string; text that is not valid UTF-8 as `{"text_bytes":"<base64>"}` | `"Dune"` |
| BLOB | `{"blob":"<base64>"}`, standard base64 with padding | `{"blob":"3q2+7w=="}` |

The server writes `100.0` as `1e2`, so a REAL never looks like an INTEGER. Infinities are `{"real":"Infinity"}` and `{"real":"-Infinity"}`. NaN and JSON booleans are refused. Read integers with a parser that keeps 64 bits; a JavaScript `number` does not.

## Write on a channel

Writes and transactions run on a channel, a session on the leader. Open one, then send requests numbered 1, 2, 3 and so on.

```sh
curl -s -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  --data '{"mode":"write"}' https://skylite.example.internal/v1/databases/orders/channels
```

```json
{"done":{"txn":4,"channel":{"token":"w1.…","id":"7c1d2e3f40a1b2c37c1d2e3f40a1b2c3","mode":"write","epoch":2,"limits":{…}}}}
```

Keep `token` secret: it is the channel's credential, and requests carry it in the body. An `execute` with no transaction open is an autocommit write:

```sh
curl -s -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  --data '{"channel":"'"$CHANNEL"'","seq":1,"op":"execute","sql":"INSERT INTO items (name) VALUES (?)","params":["third"]}' \
  https://skylite.example.internal/v1/databases/orders/channel
```

```json
{"done":{"seq":1,"txn_state":"none","txn":5,"read_only":false,"rows_affected":1,"last_insert_rowid":3}}
```

The answer comes after the commit is stored in object storage. `txn` is the commit's transaction number.

### Sequence numbers

Each request on a channel carries the next `seq`, starting at 1. If an answer is lost, send the identical body again with the same `seq`: the server returns the recorded answer and does not run the request twice. While the request is still running, the resend gets `409` `in_flight`; send it again later. A different body under a used `seq` gets `sequence_conflict`, and a `seq` that skips ahead gets `sequence_gap`. One request runs at a time on a channel; send the next only after the previous one has answered.

### Operations

| `op` | Fields | What it does |
|---|---|---|
| `execute` | `sql`, optionally `params` or `named`, `min_txn`, `timeout_ms` | Runs one statement: an autocommit write, or a step in an open transaction. |
| `batch` | `sql` with `param_sets`, or `statements`, each with `sql` and optionally `params` or `named` | Runs 1 to 10,000 statements that return no rows. Answers `results` frames, then `done` with `entries`. |
| `begin` | optionally `execute` with a first statement, `min_txn`, `timeout_ms` | Starts a transaction. |
| `commit` | optionally `timeout_ms` | Commits the transaction. `done` has `committed: true` and `txn`. |
| `rollback` | none | Rolls back the transaction. |
| `describe` | `sql` | Describes a statement on the channel. |
| `ping` | none | Checks the channel. |

A transaction:

```text
{"channel":"w1.…","seq":2,"op":"begin","execute":{"sql":"UPDATE items SET name = :n WHERE id = :id","named":{"n":"renamed","id":1}}}
{"channel":"w1.…","seq":3,"op":"execute","sql":"DELETE FROM items WHERE id = ?","params":[2]}
{"channel":"w1.…","seq":4,"op":"commit"}
```

Each line is one request body. Every answer's `done` carries `txn_state`: `open` while the transaction runs, `none` after it ends, and `aborted` after SQLite or a limit rolled it back, in which case every request but `rollback` is refused until a `rollback`.

A transaction takes the write lock at `begin`, and ends if idle for 30 seconds or open for 5 minutes. Writes to one database run one at a time; a request that waits more than 5 seconds for the write lock gets `busy` and can be sent again under a new `seq`.

### Read-only channels

Open with `{"mode":"read_only"}` and optionally `min_txn` for a transaction that reads one consistent snapshot without the write lock. It can be served by the leader or by a standby. Send `begin`, then `execute`, then `commit` or `rollback`; a write in it is refused. A read-only transaction ends if idle for 30 seconds or open for 2 minutes.

### Closing, cancelling and resolving

- **Close** with `{"channel":"w1.…"}` to `/channel/close`. The answer has `last_seq` and that request's recorded outcome. Close channels you no longer use: their number is limited.
- **Cancel** with `{"channel":"w1.…","seq":5}` to `/channel/cancel` stops a running request before its commit. The answer has the request's outcome.
- **Resolve** with `{"channel":"w1.…","seq":5}` to `/resolve` when a channel was lost, `410` `channel_lost`, while a write was running. The leader answers `resolution`: `committed` with its `txn`, `not_committed`, `pending` (ask again), or `unknown`.

## Errors

An error is one frame:

```json
{"error":{"code":"busy","not_executed":true,"final":true,"message":"the write lock was not granted within 5000 ms","request_id":"01JDZ3W4Q8M6","channel_id":"7c1d2e3f40a1b2c37c1d2e3f40a1b2c3","seq":4,"txn_state":"none"}}
```

- `code` is one of a closed list. [Running in production](/docs/operations/#errors-to-handle) explains each one and whether to retry.
- `not_executed: true` means the request had no effect, so it is safe to send again.
- `final: true` means this is the request's recorded outcome on its channel.
- An error from SQLite adds `sqlite_code` and `sqlite_extended_code`; a failed batch entry adds `batch_index`.

A request refused before it ran gets the HTTP status of its code, such as `401`, `403`, `429` or `503`. A request that started running gets `200`, with any error as its terminal frame, so decide from the frames, not from the status alone.

| Status | Typical codes | What to do |
|---|---|---|
| 400 | `invalid_request`, `sql_error` | Fix the request. |
| 401, 403 | `unauthenticated`, `forbidden`, `statement_forbidden` | Fix the token, the rules or the statement. |
| 409 | `needs_channel`, `in_flight`, `sequence_gap`, `database_exists` | See the code. |
| 410 | `channel_lost` | The write may have committed: `resolve` it. |
| 429 | `overloaded`, `too_many_channels` | Retry with backoff. |
| 503 | `no_leader`, `not_serving`, `behind`, `maintenance` | Retry with backoff; a failover is usually under way. |
