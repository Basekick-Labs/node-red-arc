# @basekick-labs/node-red-arc

Node-RED nodes for [Arc](https://github.com/Basekick-Labs/arc). Write rows from sensors, PLCs, MQTT or anything else in a flow to Arc as MessagePack, with batching, buffering and safe retries, and read them back with SQL.

```
npm install @basekick-labs/node-red-arc
```

Or search for `basekick` in **Menu → Manage palette → Install**. Requires Node-RED 4.0 or later. No runtime dependencies.

Full documentation: [Arc](https://docs.basekick.net/arc/integrations/node-red/) · [Arc Enterprise](https://docs.basekick.net/arc-enterprise/integrations/node-red/) (cluster endpoints, failover, RBAC tokens).

## Nodes

| Node | What it does |
|---|---|
| **arc-server** | Connection: URL, token, default database, optional TLS. Shared by the other nodes. |
| **arc write** | Buffers rows per measurement and sends them to `/api/v1/write/msgpack` in batches. |
| **arc query** | Runs SQL and returns the rows. |

**On Basekick:** the arc-server node's token is your Arc database's own token. It's shown when the database is created or its credentials rotated, and `basekick db get` names the file it was saved in (`credential.saved`). Your Basekick account token isn't it: Arc answers 401 to it. See [Which token?](https://basekick.ai/docs/databases#which-token).

## Writing

Every value is a column — there are no tags or fields.

```js
msg.measurement = "boiler";
msg.payload = { sensor: "a1", line: 3, temperature: 21.5, ok: true };
```

`msg.payload` can also be an array of rows, `{rows: [...]}`, `{columns: {name: [...]}}` or a single number (column `value`). Rows take their time from a `time` key or `msg.time`: a Date, an ISO 8601 string (UTC when it has no offset), a number in the node's time unit, or a BigInt / digit string for exact nanoseconds. Otherwise the time they arrived. Times more than 50 years from now are rejected as a likely unit mistake.

**A message is finished only when Arc has acknowledged it.** The node calls `done()` after Arc answers 204 for every row of the message, so a Complete node fires once Arc has accepted the data, typically one flush interval later. How durable an acknowledged row is depends on Arc: with its write-ahead log off (the default), Arc holds rows in memory for up to `ingest.max_buffer_age_ms` before writing Parquet. A message that could not be written goes to Catch nodes with its payload untouched and `msg.arc` added, saying why.

### Types

- Every number is written as a float (`DOUBLE`), even `21`, so a reading that is sometimes whole and sometimes not stays one column. Arc fixes a column's type from the first value it sees in a batch and would otherwise truncate later decimals.
- List integer columns in *Integer columns*, or send a `BigInt`, to get `BIGINT`. A fractional value for an integer column rejects the message rather than being truncated.
- Strings and booleans as they are; `null`, `undefined`, `NaN` and `Infinity` are an empty cell.
- The first value of a column fixes its type for the node. A later value of another type (say `"N/A"` in a numeric column) leaves that cell empty and keeps the rest of the row, or rejects the message if you choose so; the value is listed in `msg.arc.rejectedCells`. Each `arc-write` node remembers types in memory and forgets them on redeploy, so set *Integer columns* before the first write: changing it later leaves the same column stored as `DOUBLE` in some files and `BIGINT` in others.

### Names

Database and measurement names start with a letter and contain letters, digits, `_` and `-`. Column names must not start with `_`, and only the time column may be called `time` (in any case). Arc treats names that differ only in A–Z case as one column, so the first spelling the node sees for a measurement is kept and a message using another spelling is rejected. Invalid messages fail immediately and are never sent, so they cannot block other rows. *Replace invalid characters* turns `plant/line 3` into `plant_line_3`.

### Failures and retries

The node resends a batch only when Arc says nothing was stored:

| Arc answer | What the node does |
|---|---|
| 204 | done |
| 503 with `X-Arc-Ingest-Fenced` / `X-Arc-Ingest-Refused` (Arc 27.01.1 and later) | waits `Retry-After` and resends |
| connection refused, DNS failure | backs off (1 s to 30 s) and resends |
| 503 with `"reason": "hub_unavailable"` (Arc 27.01.1 and later: the permission check could not read its store) | backs off (1 s to 30 s) and resends for as long as Arc answers so; rows wait in the buffer meanwhile |
| connection reset or timeout before the request body was sent | resends |
| 401 | pauses the node; every 60 s it sends Arc an empty write and resumes when Arc lets it through |
| 403 `Permission denied: write required` (the token may not write: its own permissions, and on Arc 27.01.1 and later its RBAC teams) | pauses the node and checks every 60 s the same way |
| 403 `access denied` for one database and measurement (Arc RBAC) | reports that batch; other measurements keep writing |
| 413, or 400 from a compressed batch over Arc's `server.max_payload_size` once decompressed (Arc before 27.01.1; 27.01.1 answers 413) | splits the batch and resends the halves; a single row still over the limit is reported |
| 400 `partial write` (Arc 27.01.1 and later) | reports the batch; most of its rows *were* stored, `msg.arc.partial` is true and `msg.arc.dropped` says how many were not |
| anything else (400, 500, 502, 504, a reset or timeout after sending, any 503 from Arc before 27.01.1) | reports the batch to Catch nodes, never resends |

Arc checks the token before it reads a batch, so a batch refused with 401 or 403 `Permission denied` was not stored; it stays buffered and is sent after the pause, unless the buffer overflows or the flow stops first. Fix the token in Arc and the node resumes on its own; entering a new token in the server node redeploys the flow, and rows still held then fail to Catch like any rows buffered at a redeploy. The empty write stores nothing either. The node never resends a batch Arc may have stored, so it never duplicates rows; a flow that resends failed messages from a Catch node can, so use `msg.arc.written` to skip rows Arc already has. On Arc releases before 27.01.1 a server-side failure cannot be told apart from "stored", so it is reported instead of retried.

### Buffer

Rows wait in memory, per database and measurement, until *Batch size* rows are buffered or *Flush every* has passed. After Arc refuses a batch as too large and the node has split it, that measurement keeps the batch size Arc accepted; after every 8 to 64 full batches accepted at that size it tries one twice as large, up to *Batch size*, so smaller rows or a raised limit are picked up. The size is forgotten when a flush finds nothing buffered or being sent for that measurement, and when a single row is refused on its own. When the buffer is full the oldest message is dropped and fails (or new messages are rejected). A message larger than one batch can fail after some of its batches were stored; those are its first `msg.arc.written` rows, and none of its rows is sent after it fails, so a resend flow can skip them. `msg.arc.written` is a lower bound: Arc can hold more of the message when a batch failed with a reason saying Arc may have stored it (a timeout or reset after sending, an unmarked 503 — any server error before Arc 27.01.1 — or `wal_not_durable`); when the message was dropped from a full buffer, or failed at close, while one of its batches was already on its way; and on a `partial write`, where `msg.arc.dropped` counts the whole batch, which can hold rows of several messages. Size it as rows per second × the longest Arc outage you want to ride out. When a flow is stopped or redeployed, buffered rows are flushed within the node close timeout; whatever is left fails its messages.

## Querying

```sql
SELECT avg(temperature) FROM boiler WHERE sensor = {{sensor}} AND time > now() - INTERVAL '1 hour'
```

`{{name}}` takes `msg.params.name` and quotes it as an SQL literal (`{{#name}}` for an identifier). Arc has no query parameters, so do not build SQL by concatenating message values; `msg.sql` is off unless you enable it. Output modes: an array of row objects, one message per row, chunks of N rows, or `{columns, data}`. The `time` column is an ISO string with microseconds.

## Development

```
npm test                                  # unit and node tests
ARC_MAIN_BIN=/path/to/arc npm run e2e     # Node-RED 4 and 5 in Docker against Arc 26.09.4 (+ a native Arc build)
```

## License

MIT
