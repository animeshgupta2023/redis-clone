# redis-clone

A Redis-compatible server written in modern C++23 using POSIX sockets and a single-threaded `poll()` event loop, with a zero-dependency Python integration test suite.

## Build

Requires CMake 3.16+ and a C++23 compiler (`g++ 13+` or `clang++`).

```bash
cmake -B build
cmake --build build
```

## Run the Server

```bash
./build/redis --port 6379
```

### CLI Options

| Flag | Default | Description |
| --- | --- | --- |
| `--port <port>` | `6379` | TCP port to listen on (`1`–`65535`) |
| `--replicaof "<host> <port>"` | — | Run as a replica and perform handshake with the given master |
| `--dir <path>` | `/app` | Directory used for RDB and AOF files |
| `--dbfilename <name>` | `""` | RDB snapshot file to load on startup (read-only; no `SAVE`/`BGSAVE`) |
| `--appendonly <yes\|no>` | `no` | Enable AOF persistence (`yes` to persist and replay `SET` commands) |
| `--appenddirname <name>` | `appendonlydir` | Subdirectory inside `--dir` for AOF files and manifest |
| `--appendfilename <name>` | `appendonly.aof` | Base filename for AOF manifest and incremental file |
| `--appendfsync <policy>` | `everysec` | Fsync policy (`always` calls `fsync()` after each append; others rely on OS buffering) |

### Persistence Behavior

* **By default**, data is stored **in memory only** (`kv_store`, `list_store`, `stream_store`) and is lost when the server exits.
* **With AOF enabled**, `SET` commands are appended as RESP arrays to `<dir>/<appenddirname>/<appendfilename>.1.incr.aof` (tracked by `<appendfilename>.manifest`) and replayed on restart:
  ```bash
  ./build/redis --port 6379 --dir ./data --appendonly yes --appendfsync always
  ```
* **RDB loading** runs once on startup when `--dbfilename` is set and the file exists. It supports plain strings, integer-encoded strings (`0xC0`, `0xC1`, `0xC2`), and millisecond/second expiries (`0xFC`, `0xFD`).

---

## Supported Commands

All command names (and subcommands/options) are case-insensitive.

### Connection & Strings

| Command | Syntax | Description |
| --- | --- | --- |
| `PING` | `PING [message]` | Returns `PONG` (or `["pong", ""]` in Pub/Sub subscribe mode). If `message` is given, echoes it back as a bulk string. |
| `ECHO` | `ECHO <message>` | Returns `<message>` as a bulk string. |
| `SET` | `SET <key> <value> [EX <sec> \| PX <ms>]` | Stores a string value, overwriting any existing string or list at `<key>`. Supports optional TTL via `EX` (seconds) or `PX` (milliseconds). Triggers `WATCH` invalidation, replica propagation, and AOF append. |
| `GET` | `GET <key>` | Returns the string value, or null (`$-1`) if missing or expired. Lazily deletes expired keys. Returns `WRONGTYPE` if `<key>` holds a list. |
| `INCR` | `INCR <key>` | Parses the key as an unsigned 64-bit integer and increments it by 1 (creates it with `"1"` if missing or expired). Errors on non-integers, `UINT64_MAX` overflow, or `WRONGTYPE` (list/stream). Propagates to replicas and invalidates `WATCH`. |

### Lists

| Command | Syntax | Description |
| --- | --- | --- |
| `RPUSH` | `RPUSH <key> <value> [value ...]` | Appends one or more values to the tail of a list (creating it if needed) and returns the new length. Wakes any `BLPOP` waiters, invalidates `WATCH`, and propagates to replicas. |
| `LPUSH` | `LPUSH <key> <value> [value ...]` | Prepends one or more values one by one to the head of a list (so `LPUSH l y z` yields `[z, y]`) and returns the new length. Wakes any `BLPOP` waiters, invalidates `WATCH`, and propagates to replicas. |
| `LLEN` | `LLEN <key>` | Returns the length of the list, or `0` if `<key>` does not exist. |
| `LPOP` | `LPOP <key> [count]` | Removes and returns the first element (or null if empty). With `count`, returns an array of up to `count` popped elements (empty array if missing or `count == 0`). Errors if `count < 0`. Removes empty lists and invalidates `WATCH`. |
| `LRANGE` | `LRANGE <key> <start> <stop>` | Returns elements in the inclusive `[start, stop]` range. Supports negative indices and clamps out-of-range bounds. Returns an empty array if missing or `start > stop`. |
| `BLPOP` | `BLPOP <key> [key ...] <timeout>` | Pops from the first non-empty key. If all are empty, blocks the client in FIFO order until an item is pushed or `timeout` seconds elapse (`0` blocks indefinitely). Returns `[key, value]` or null array (`*-1`) on timeout. |

### Streams

| Command | Syntax | Description |
| --- | --- | --- |
| `XADD` | `XADD <key> <id> <field> <value> [...]` | Appends an entry to a stream and returns its assigned ID. Supports explicit IDs (`ms-seq`), partial wildcards (`ms-*`), and full auto IDs (`*`). Rejects `0-0`, non-increasing IDs, invalid formats, and unbalanced field-value pairs. Wakes blocked `XREAD` clients, invalidates `WATCH`, and propagates to replicas. |
| `XRANGE` | `XRANGE <key> <start> <end>` | Returns entries in the inclusive `[start, end]` ID range. Supports `-`, `+`, and timestamp-only bounds (`ms`). Returns an empty array if the stream does not exist. |
| `XREAD` | `XREAD [BLOCK <ms>] STREAMS <key...> <id...>` | Reads entries strictly greater than each given ID across one or more streams. Supports `$` (latest ID at command time) and blocking via `BLOCK <ms>` (`0` blocks indefinitely). Returns null array (`*-1`) on miss or timeout. |

### Transactions

| Command | Syntax | Description |
| --- | --- | --- |
| `MULTI` | `MULTI` | Starts a transaction block for the connection. Rejects nested `MULTI` calls. Subsequent commands are queued and reply `+QUEUED`. |
| `EXEC` | `EXEC` | Executes all queued commands sequentially and returns an array of their replies. If any `WATCH`ed key was modified or expired before `EXEC`, aborts and returns null array (`*-1`). Clears the queue and watches afterward. |
| `DISCARD` | `DISCARD` | Aborts the current `MULTI` block, drops queued commands, and clears all watched keys. |
| `WATCH` | `WATCH <key> [key ...]` | Marks one or more keys to be watched for optimistic locking before `MULTI`. Disallowed inside `MULTI`. |
| `UNWATCH` | `UNWATCH` | Clears all watched keys and resets the transaction dirty flag for the connection. |

### Pub/Sub

| Command | Syntax | Description |
| --- | --- | --- |
| `SUBSCRIBE` | `SUBSCRIBE <channel>` | Enters subscribe mode for the connection, subscribes to `<channel>`, and returns `["subscribe", channel, count]`. In subscribe mode, only `(P|S)SUBSCRIBE`, `(P|S)UNSUBSCRIBE`, `PING`, and `QUIT` are permitted. |
| `PUBLISH` | `PUBLISH <channel> <message>` | Sends `["message", channel, message]` to all subscribers of `<channel>` and returns the recipient count. Currently returns an error (`-ERR channel does not exist`) if the channel has no active subscribers. |
| `UNSUBSCRIBE` | `UNSUBSCRIBE <channel>` | Removes the connection from `<channel>` and returns `["unsubscribe", channel, remaining]`. |

### Replication

| Command | Syntax | Description |
| --- | --- | --- |
| `INFO` | `INFO [section]` | Returns replication metadata (`role`, `master_replid`, `master_repl_offset`) as a bulk string. |
| `REPLCONF` | `REPLCONF <subcommand> <arg>` | Handles replication handshake options (`listening-port`, `capa`) returning `+OK`, `GETACK *` returning `["REPLCONF", "ACK", offset]`, and `ACK <offset>` updating replica acknowledgement state (unblocking `WAIT`). |
| `PSYNC` | `PSYNC <replid> <offset>` | Replies `+FULLRESYNC <replid> <offset>` followed by an empty RDB payload (`$<len>\r\n<bytes>` with no trailing CRLF), and registers the connection as a replica for write propagation. |
| `WAIT` | `WAIT <numreplicas> <timeout_ms>` | Requests ACKs via `REPLCONF GETACK *` and blocks until at least `numreplicas` replicas have acknowledged the current `master_repl_offset` or `timeout_ms` expires. Returns the number of up-to-date replicas. |

### Server & Inspection

| Command | Syntax | Description |
| --- | --- | --- |
| `TYPE` | `TYPE <key>` | Returns `string`, `list`, `stream`, or `none` (also lazily expiring strings). |
| `KEYS` | `KEYS <pattern>` | Lists string keys matching `*`, prefix wildcards (`prefix*`), or exact names. Automatically skips and deletes expired keys. |
| `CONFIG GET` | `CONFIG GET <param>` | Returns `[param, value]` for `dir`, `dbfilename`, `appendonly`, `appenddirname`, `appendfilename`, and `appendfsync`, or an empty array for unknown parameters/subcommands. |

---

## Testing

### Run the full suite

```bash
ctest --test-dir build --output-on-failure
```

Or run directly with Python (stdlib only, no `pip` packages required):

```bash
python3 -m unittest discover -s tests -t . -v
```

### Run a single command test

```bash
python3 -m unittest tests.test_core.TestCoreCommands.test_set_expiry_px_and_ex -v
python3 -m unittest tests.test_lists.TestListCommands -v
python3 -m unittest tests/test_streams.py -v
```

### Interactive testing from a second terminal

Terminal 1:

```bash
./build/redis --port 6379
```

Terminal 2:

```bash
python3 -m tests.cli --port 6379
```

Or send a single command:

```bash
python3 -m tests.cli --port 6379 SET hello world
python3 -m tests.cli --port 6379 GET hello
```

---

## Project Layout

```text
.
├── CMakeLists.txt
├── src/
│   ├── types.hpp           # Data structures and ServerState
│   ├── resp.hpp / .cpp     # RESP parsing, encoding, and socket readers
│   ├── state_helpers.*     # Expiry checks, blocking queues, stream IDs, cleanup
│   ├── replication.*       # Replica handshake, propagation, WAIT/ACK tracking
│   ├── persistence.*       # RDB loader and AOF init/append/replay
│   ├── commands.*          # Command handlers and transaction dispatch
│   └── main.cpp            # CLI parsing, socket setup, and poll() event loop
└── tests/
    ├── harness.py          # Server fixture + raw RESP client
    ├── cli.py              # Minimal interactive/one-shot CLI
    ├── test_core.py
    ├── test_lists.py
    ├── test_streams.py
    ├── test_tx.py
    ├── test_pubsub.py
    ├── test_persistence.py
    ├── test_replication.py
    └── test_auth.py        # Skipped tests ready for ACL/AUTH work
```
