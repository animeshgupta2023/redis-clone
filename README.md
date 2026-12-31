# redis-clone

A Redis-compatible server written in modern C++23 using POSIX sockets and a single-threaded `poll()` event loop.

## Features

- **Strings & Expiry:** `PING`, `ECHO`, `SET` (`EX` / `PX`), `GET`, `INCR`, `TYPE`, `KEYS`
- **Lists:** `RPUSH`, `LPUSH`, `LLEN`, `LRANGE`, `LPOP`, `BLPOP` (with timeout)
- **Streams:** `XADD` (explicit, partial `*`, auto `*`), `XRANGE`, `XREAD` (including `BLOCK` and `$`)
- **Transactions:** `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`
- **Pub/Sub:** `SUBSCRIBE`, `PUBLISH`, `UNSUBSCRIBE` (with subscribe-mode command checks)
- **Replication:** `--replicaof`, handshake (`PING`, `REPLCONF`, `PSYNC`), empty RDB transfer, command propagation, `WAIT`
- **Persistence:** RDB loading (`--dir`, `--dbfilename`) and AOF append/replay (`--appendonly`, `--appenddirname`, `--appendfilename`, `--appendfsync`)
- **Config:** `CONFIG GET`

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

Supported flags:

| Flag | Default | Description |
| --- | --- | --- |
| `--port` | `6379` | Listening port (`1`–`65535`) |
| `--replicaof "<host> <port>"` | — | Start as a replica of the given master |
| `--dir` | `/app` | Directory for RDB/AOF files |
| `--dbfilename` | `""` | RDB filename to load on startup |
| `--appendonly` | `no` | Enable AOF (`yes` / `no`) |
| `--appenddirname` | `appendonlydir` | Subdirectory for AOF files |
| `--appendfilename` | `appendonly.aof` | Base AOF filename |
| `--appendfsync` | `everysec` | AOF fsync policy (`always`, `everysec`, `no`) |

## Testing

### Automated integration tests

Zero external Python dependencies (uses stdlib `unittest` and raw RESP over TCP):

```bash
ctest --test-dir build --output-on-failure
```

Or run directly with Python:

```bash
python3 -m unittest discover -s tests -v
```

### Interactive testing from a second terminal

Start the server in terminal 1:

```bash
./build/redis --port 6379
```

Connect from terminal 2 using the included minimal RESP CLI:

```bash
python3 -m tests.cli --port 6379
```

Example session:

```text
127.0.0.1:6379> PING
"PONG"
127.0.0.1:6379> SET hello world
"OK"
127.0.0.1:6379> GET hello
"world"
```

## Project Layout

```text
.
├── CMakeLists.txt
├── src/
│   └── main.cpp
└── tests/
    ├── harness.py          # Server fixture + raw RESP client
    ├── cli.py              # Minimal interactive CLI
    ├── test_core.py
    ├── test_lists.py
    ├── test_streams.py
    ├── test_tx.py
    ├── test_pubsub.py
    ├── test_persistence.py
    ├── test_replication.py
    └── test_auth.py        # Skipped tests ready for ACL/AUTH work
```
