# mini-redis

A single-threaded, Redis-compatible in-memory key-value and data structure server written from scratch in **C++17** using Linux `epoll`, POSIX non-blocking sockets, and zero external dependencies.

Built to faithfully mirror Redis's core systems architecture: a single-threaded event loop, streaming RESP protocol parser (supporting pipelining, binary-safe bulk strings, and inline commands), $O(1)$ exact LRU cache eviction, dual lazy + active TTL expiration, and RESP-formatted Append-Only File (AOF) crash recovery.

---

## Architecture

```text
                       TCP Clients (redis-cli / nc / benchmark)
                                         │
                                         ▼
┌───────────────────────────────────────────────────────────────────────────────┐
│                   Single-Threaded Linux epoll Event Loop                      │
│                          (include/server.hpp, src/server.cpp)                 │
│                                                                               │
│   • Non-blocking sockets (O_NONBLOCK), SO_REUSEADDR, TCP_NODELAY, SIGPIPE=IGN │
│   • Per-client read_buf & write_buf with dynamic EPOLLIN / EPOLLOUT toggling  │
│   • 100 ms epoll_wait tick for active TTL sweep & periodic 1 s AOF fsync      │
└───────────────────────────────┬───────────────────────────────┬───────────────┘
                                │                               │
                                ▼                               │
┌───────────────────────────────────────────────┐               │
│          Streaming RESP Parser & Encoder      │               │
│          (include/resp.hpp, src/resp.cpp)     │               │
│                                               │               │
│  • Binary-safe RESP Arrays (*N / $len)        │               │
│  • Pipelining & fragmented >4KB frames        │               │
│  • Inline plain-text commands (nc / telnet)   │               │
└───────────────────────────────┬───────────────┘               │
                                │                               │
                                ▼                               │
┌───────────────────────────────────────────────┐               │
│        In-Memory Store, TTL & O(1) LRU        │               │
│        (include/store.hpp, src/store.cpp)     │               │
│                                               │               │
│  • Strings & Lists (std::deque<std::string>)  │               │
│  • O(1) LRU: unordered_map + list::splice     │               │
│  • Lazy expiration on access + active sweep   │               │
└───────────────────────────────┬───────────────┘               │
                                │ (mutating commands)           │
                                ▼                               ▼
┌───────────────────────────────────────────────┐     ┌─────────────────────────┐
│             AOF Persistence Layer             │     │   Client Write Buffer   │
│            (include/aof.hpp, src/aof.cpp)     │     │    (EPOLLOUT flush)     │
│                                               │     └─────────────────────────┘
│  • RESP-encoded appendonly.aof                │
│  • Startup replay via RESP parser             │
│  • POSIX ::write() + 1 s ::fsync()            │
└───────────────────────────────────────────────┘
```

---

## Feature Matrix

| Category | Capabilities |
| :--- | :--- |
| **Networking** | Single-threaded `epoll` event loop, `O_NONBLOCK`, `SO_REUSEADDR`, `TCP_NODELAY`, `SIGPIPE` ignored, dynamic `EPOLLOUT` backpressure |
| **Protocol** | Full RESP2 (`+`, `-`, `:`, `$`, `*`, `$-1`), pipelined batches, >4 KB fragmented frames, inline plain-text (`nc` / `telnet`) |
| **Data Types** | Binary-safe Strings (`std::string`), doubly-linked/chunked Lists (`std::deque<std::string>`), `WRONGTYPE` enforcement |
| **Eviction** | Exact $O(1)$ LRU (`std::unordered_map` + `std::list::splice`), configurable via `--max-keys` or `CONFIG SET maxkeys <N>` |
| **Expiration** | `EX` option on `SET`, `EXPIRE`, `TTL`, lazy purge on access + bounded active periodic sweep on 100 ms event loop tick |
| **Persistence** | Lossless RESP-formatted AOF (`appendonly.aof`), automatic startup replay before socket bind, 1-second periodic `fsync` |

---

## Supported Commands

| Command | Syntax | Description |
| :--- | :--- | :--- |
| `PING` | `PING [message]` | Returns `PONG` or echoes `message` |
| `ECHO` | `ECHO <message>` | Returns `message` as a bulk string |
| `SET` | `SET <key> <value> [EX <seconds>]` | Sets string value with optional TTL in seconds |
| `GET` | `GET <key>` | Gets string value or `$-1` if missing/expired |
| `DEL` | `DEL <key> [key ...]` | Deletes one or more keys; returns count removed |
| `EXISTS` | `EXISTS <key> [key ...]` | Counts existing non-expired keys |
| `DBSIZE` | `DBSIZE` | Returns number of keys in the database |
| `FLUSHALL` | `FLUSHALL` | Removes all keys and resets expiry/LRU state |
| `CONFIG` | `CONFIG SET\|GET maxkeys [N]` | Dynamically updates or inspects `max_keys` capacity |
| `EXPIRE` | `EXPIRE <key> <seconds>` | Sets TTL on an existing key (`1` set, `0` missing) |
| `TTL` | `TTL <key>` | Remaining seconds (`-2` missing, `-1` no expiry) |
| `LPUSH` | `LPUSH <key> <val> [val ...]` | Prepends elements to list; returns new length |
| `RPUSH` | `RPUSH <key> <val> [val ...]` | Appends elements to list; returns new length |
| `LPOP` | `LPOP <key>` | Pops and returns head element (deletes empty list) |
| `RPOP` | `RPOP <key>` | Pops and returns tail element (deletes empty list) |
| `LLEN` | `LLEN <key>` | Returns list length (`0` if missing) |
| `LRANGE` | `LRANGE <key> <start> <stop>` | Returns slice supporting negative indices (`0 -1`) |
| `QUIT` | `QUIT` | Replies `+OK` and closes connection after write flush |

---

## Engineering Design Decisions

1. **Single-Threaded `epoll` Event Loop vs. Multithreading + Mutexes**
   In-memory operations (`unordered_map` lookups, `list::splice`, `deque` push/pop) complete in nanoseconds, where mutex acquisition and context switching would dominate latency. A single-threaded `epoll` loop eliminates lock contention, guarantees atomic command execution, and keeps CPU caches hot while multiplexing thousands of concurrent connections via per-client `read_buf`/`write_buf` state machines.

2. **Exact $O(1)$ LRU vs. Redis's Sampled LRU**
   Real Redis approximates LRU by sampling 5 random keys to save pointer memory per key. `mini-redis` implements exact $O(1)$ LRU using `std::unordered_map<std::string, Entry>` paired with `std::list<std::string>` (`std::list::splice` moves touched keys to the MRU head in constant time without iterator invalidation). This guarantees 100% deterministic eviction under tight `--max-keys` bounds at the cost of one list node per key.

3. **RESP-Formatted AOF vs. Plain-Text Logging**
   Mutating commands (`SET`, `DEL`, `EXPIRE`, `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `FLUSHALL`) are serialized as binary-safe RESP arrays before appending to `appendonly.aof`. Values containing spaces, `\r\n`, or `\0` bytes replay losslessly on startup using the exact same streaming `resp::parse_command` parser used by the network layer, paired with a 1-second `fsync()` cadence (`appendfsync everysec` semantics).

---

## Build, Run & Test

### Build
Requires `g++` (C++17) on Linux / WSL2:
```bash
make
```
*(Or compile directly without `make`: `g++ -std=c++17 -O2 -Wall -Wextra -Iinclude src/*.cpp -o mini-redis`)*

### Run
```bash
./mini-redis --port 6379 --max-keys 100000 --aof-file appendonly.aof
```
CLI options:
- `--port <port>`: TCP port to listen on (default: `6379`)
- `--max-keys <count>`: Maximum keys before $O(1)$ LRU eviction (default: `100000`)
- `--aof`: Enable AOF persistence (default)
- `--aof-file <path>`: Custom AOF file path (default: `appendonly.aof`)
- `--no-aof`: Disable AOF persistence for pure in-memory mode

### Interact with `redis-cli` or `nc`
```bash
redis-cli -p 6379 PING
redis-cli -p 6379 SET user:1 "alice" EX 60
redis-cli -p 6379 LPUSH jobs "task1" "task2"
redis-cli -p 6379 LRANGE jobs 0 -1
```

### Run End-to-End Test Suite
```bash
make test
# or: python3 tests/test_suite.py
```
Covers basic commands, inline plain-text parsing, >5 KB fragmented TCP payloads, pipelining, `EPOLLOUT` backpressure, TTL/active expiration, list semantics & `WRONGTYPE`, exact $O(1)$ LRU eviction, `SIGKILL` AOF crash recovery, and 50 parallel clients with abrupt disconnect (`SIGPIPE`) resilience.

---

## Benchmarks

Measured on Linux (WSL2 x86_64) over loopback TCP using official **`redis-benchmark 8.0.5`** (`-t ping,set,get,lpush,rpop -n 100000 -c 50`, 3-byte payload, 50 concurrent clients):

```bash
redis-benchmark -p 6379 -t ping,set,get,lpush,rpop -n 100000 -c 50 -q
```

### In-Memory Mode (`--no-aof`)

| Command | Non-Pipelined (`-q`) | `p50` Latency | Full Latency Run (`avg` / `p95` / `p99`) | Pipelined (`-P 16 -q`) |
| :--- | ---: | ---: | ---: | ---: |
| `PING_INLINE` | **87,719 req/s** | 0.255 ms | 0.396 / 0.959 / 1.975 ms | **1,111,111 req/s** |
| `PING_MBULK` | **134,048 req/s** | 0.199 ms | 0.413 / 0.967 / 2.359 ms | **793,651 req/s** |
| `SET` | **101,937 req/s** | 0.223 ms | 0.294 / 0.727 / 1.135 ms | **714,286 req/s** |
| `GET` | **89,606 req/s** | 0.255 ms | 0.330 / 0.807 / 1.263 ms | **1,176,471 req/s** |
| `LPUSH` | **85,324 req/s** | 0.271 ms | 0.378 / 0.887 / 1.231 ms | **847,458 req/s** |
| `RPOP` | **128,700 req/s** | 0.191 ms | 0.380 / 0.919 / 1.335 ms | **877,193 req/s** |

### AOF Persistence Enabled (`appendonly.aof`)

| Command | Non-Pipelined (`-q`) | `p50` Latency | Pipelined (`-P 16 -q`) | `P=16 p50` Latency |
| :--- | ---: | ---: | ---: | ---: |
| `PING_INLINE` | **88,968 req/s** | 0.279 ms | **1,694,915 req/s** | 0.231 ms |
| `PING_MBULK` | **84,034 req/s** | 0.279 ms | **1,538,462 req/s** | 0.287 ms |
| `SET` | **71,531 req/s** | 0.343 ms | **847,458 req/s** | 0.759 ms |
| `GET` | **74,794 req/s** | 0.327 ms | **763,359 req/s** | 0.391 ms |
| `LPUSH` | **73,421 req/s** | 0.303 ms | **709,220 req/s** | 0.839 ms |
| `RPOP` | **72,150 req/s** | 0.343 ms | **704,225 req/s** | 1.135 ms |

