# Team T12 — Job Runner Protocol (v1)

Transport: TCP. Encoding: bytes. One message = **one line ending in `\n`** (a `\r` before `\n` is ignored).
The only raw (non-line) data is a job's output, always announced by a byte count in the line before it.
Words are separated by single spaces. Verbs are lowercase and case-sensitive. Replies are uppercase.
Every program uses `src/protocol.c` — nobody writes `read`/`write` on sockets by hand.

## Limits (defined in `protocol.h`)

| Item | Limit |
|---|---|
| Line length (without `\n`) | 4095 bytes. Longer line → close the connection |
| `<command>` | 1..2048 bytes, **must not contain CR or LF** |
| `<id>` | 1..31 visible characters, no spaces. Server makes it `T12-<n>` (`T12-7`) |
| `<timeout>` | 1..86400 seconds |
| `<priority>` | 0..9 (default 0; higher = more urgent) |
| `<slots>` (K) | 1..1024 |
| Job output (`<len>`) | 0..16 777 216 bytes. Worker truncates longer output to the first 16 MiB |

## 1. Client ⇄ Server

The first line on a new connection decides the role: `register` = worker, anything else = client.
A client sends a request, reads exactly one reply, and may then send the next request or close.

| Request (client → server) | Reply (server → client) |
|---|---|
| `submit "<command>" <timeout> [priority]` | `<id>` (one line, e.g. `T12-7`) or `ERR <reason>` |
| `status <id>` | one line: `QUEUED` · `RUNNING` · `DONE <exit_code>` · `KILLED TIMEOUT` · `KILLED SIGNAL <n>` · `CANCELLED` · `UNKNOWN` |
| `cancel <id>` | one line: `CANCELLED` · `ALREADY FINISHED` · `UNKNOWN` |
| `fetch <id>` | `OK <len>\n` + exactly `<len>` raw bytes (stdout+stderr, byte for byte) · or `NOT FINISHED` · or `UNKNOWN` |

Any request that cannot be parsed gets `ERR <reason>` (one line); the connection stays open.

**`submit` quoting.** The command is everything between the *first* `"` and the *last* `"` of the line.
Spaces and quotes inside need **no escaping**: `submit "sh -c \"echo hi\"" 10 3` → command is `sh -c \"echo hi\"`.
After the closing quote: one space, `<timeout>`, optionally one space and `<priority>`.
Commands with a line break are not supported (the client rejects them).

**`fetch` details.** Works for every finished job (`DONE`, `KILLED …`, `CANCELLED`) and returns whatever output was
captured (can be `OK 0\n`). `QUEUED`/`RUNNING` → `NOT FINISHED`. The reader must read exactly `<len>` bytes —
output may contain `\n`, NUL or any binary byte.

## 2. Worker ⇄ Server

The worker connects to the server and the following (no other) messages are used. Only `register` has a reply;
after that, messages flow in both directions at any time without replies.

| Message | Direction | Format | Meaning |
|---|---|---|---|
| register | worker → server | `register <slots>` | First line after connecting; `<slots>` = K parallel jobs. Reply: `OK` (or `ERR <reason>` and close) |
| run | server → worker | `run <id> <timeout> <command>` | Start the job. `<command>` = rest of the line, verbatim. Server never sends more than K unfinished jobs |
| kill | server → worker | `kill <id>` | Cancel: stop the job. Unknown/finished id → ignore |
| result | worker → server | `result <id> <kind> <value> <len>\n` + `<len>` raw bytes | Job ended; body = stdout+stderr |

`result` kinds (always 4 fields, so parsing is trivial):

| `<kind>` | `<value>` | Server stores status |
|---|---|---|
| `exit` | exit code 0..255 | `DONE <value>` |
| `timeout` | 0 | `KILLED TIMEOUT` |
| `signal` | signal number | `KILLED SIGNAL <value>` |
| `cancelled` | 0 | `CANCELLED` |

Rules for the server/worker authors:
* The **worker** enforces the timeout (kills the job, then sends `result … timeout 0 …` with the output so far).
* The **server** keeps the output of every result for `fetch`. If a job is already `CANCELLED` when its result arrives,
  keep status `CANCELLED` and store the output.
* If a worker connection drops, what happens to its jobs (requeue or mark killed) is the server's decision.

## 3. Library API (`src/protocol.h`) — what each program calls

| Function | Use |
|---|---|
| `proto_send_all`, `proto_recv_exact`, `proto_recv_line` | reliable loops over `send`/`recv` (partial I/O, EINTR, EOF, line overflow) |
| `proto_parse_message(line, &m)` | any request line → `message_t` (`m.type` tells which). Check that the type is allowed on this connection |
| `proto_send_message(fd, &m)` | send submit/status/cancel/fetch/register/run/kill/result line |
| `proto_sendf(fd, "DONE %d", code)` | send any reply line (adds `\n`) |
| `proto_send_ok_body(fd, data, len)` | server: `fetch` success reply |
| `proto_parse_ok_len(line, &len)` + `proto_recv_body(fd, len, &buf)` | client: handle `OK <len>` reply |
| `result` body | worker: `proto_send_message` (line) then `proto_send_all(fd, out, len)`; server: parse line, then `proto_recv_body(fd, m.body_len, &buf)` |

Return codes: `PROTO_OK`, `PROTO_EOF` (clean close), `PROTO_ERR_IO` (errno set), `PROTO_ERR_TRUNC` (closed mid-message),
`PROTO_ERR_TOOLONG`, `PROTO_ERR_PARSE`. Reads/writes are blocking: use one thread/process per connection,
or `poll()` and then read a whole line.
