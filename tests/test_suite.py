#!/usr/bin/env python3
"""Automated end-to-end test suite for mini-redis."""

import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, List, Optional, Tuple


BINARY_PATH = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "mini-redis")
)


def encode_resp(*args: Any) -> bytes:
    parts = [f"*{len(args)}\r\n".encode()]
    for arg in args:
        b = arg if isinstance(arg, bytes) else str(arg).encode()
        parts.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
    return b"".join(parts)


class RespReader:
    """Buffered RESP protocol decoder over a TCP socket."""

    def __init__(self, sock: socket.socket) -> None:
        self.sock = sock
        self.buf = bytearray()

    def _read_more(self) -> None:
        chunk = self.sock.recv(65536)
        if not chunk:
            raise ConnectionError("Server closed connection unexpectedly")
        self.buf.extend(chunk)

    def _read_line(self) -> bytes:
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                line = bytes(self.buf[:idx])
                del self.buf[: idx + 2]
                return line
            self._read_more()

    def _read_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            self._read_more()
        data = bytes(self.buf[:n])
        del self.buf[:n]
        return data

    def read_reply(self) -> Any:
        while not self.buf:
            self._read_more()
        prefix = chr(self.buf[0])
        del self.buf[0]
        if prefix == "+":
            return ("simple", self._read_line().decode())
        if prefix == "-":
            return ("error", self._read_line().decode())
        if prefix == ":":
            return ("int", int(self._read_line().decode()))
        if prefix == "$":
            length = int(self._read_line().decode())
            if length == -1:
                return None
            data = self._read_exact(length)
            crlf = self._read_exact(2)
            assert crlf == b"\r\n", f"Expected CRLF, got {crlf!r}"
            return data
        if prefix == "*":
            count = int(self._read_line().decode())
            if count == -1:
                return None
            return [self.read_reply() for _ in range(count)]
        raise ValueError(f"Unknown RESP prefix: {prefix!r}")


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class MiniRedisProcess:
    def __init__(self, port: int, extra_args: Optional[List[str]] = None) -> None:
        self.port = port
        self.extra_args = extra_args or []
        self.proc: Optional[subprocess.Popen] = None

    def start(self) -> None:
        cmd = [BINARY_PATH, "--port", str(self.port)] + self.extra_args
        self.proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                out, err = self.proc.communicate()
                raise RuntimeError(
                    f"Server exited early ({self.proc.returncode}): {err.decode()}"
                )
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=0.2):
                    return
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("Timed out waiting for mini-redis to start")

    def stop(self, kill: bool = False) -> None:
        if self.proc is None:
            return
        if self.proc.poll() is None:
            if kill:
                self.proc.kill()
            else:
                self.proc.terminate()
            self.proc.wait(timeout=5)
        if self.proc.stdout:
            self.proc.stdout.close()
        if self.proc.stderr:
            self.proc.stderr.close()
        self.proc = None


def connect(port: int) -> Tuple[socket.socket, RespReader]:
    sock = socket.create_connection(("127.0.0.1", port), timeout=5.0)
    return sock, RespReader(sock)


def cmd(sock: socket.socket, reader: RespReader, *args: Any) -> Any:
    sock.sendall(encode_resp(*args))
    return reader.read_reply()


def test_basic_commands(port: int) -> None:
    sock, r = connect(port)
    try:
        assert cmd(sock, r, "PING") == ("simple", "PONG")
        assert cmd(sock, r, "PING", "hello") == b"hello"
        assert cmd(sock, r, "ECHO", "mini-redis") == b"mini-redis"
        assert cmd(sock, r, "SET", "k1", "v1") == ("simple", "OK")
        assert cmd(sock, r, "GET", "k1") == b"v1"
        assert cmd(sock, r, "GET", "missing") is None
        assert cmd(sock, r, "EXISTS", "k1", "missing", "k1") == ("int", 2)
        assert cmd(sock, r, "SET", "k2", "v2") == ("simple", "OK")
        assert cmd(sock, r, "DBSIZE") == ("int", 2)
        assert cmd(sock, r, "DEL", "k1", "k2", "missing") == ("int", 2)
        assert cmd(sock, r, "GET", "k1") is None
        assert cmd(sock, r, "DBSIZE") == ("int", 0)

        # Inline plain-text command support
        sock.sendall(b'SET inline_key "hello world"\r\nGET inline_key\n')
        assert r.read_reply() == ("simple", "OK")
        assert r.read_reply() == b"hello world"

        # QUIT closes connection cleanly after +OK
        assert cmd(sock, r, "QUIT") == ("simple", "OK")
        assert sock.recv(1024) == b""
    finally:
        sock.close()


def test_fragmentation_and_pipelining(port: int) -> None:
    sock, r = connect(port)
    try:
        # > 5KB binary-safe payload fragmented across multiple small TCP writes
        payload = b"A\x00B\r\nC" * 1200  # 7200 bytes
        frame = encode_resp("SET", "bigkey", payload)
        assert len(frame) > 7000
        chunk_size = 512
        for i in range(0, len(frame), chunk_size):
            sock.sendall(frame[i : i + chunk_size])
            time.sleep(0.005)
        assert r.read_reply() == ("simple", "OK")
        assert cmd(sock, r, "GET", "bigkey") == payload

        # Pipelined commands sent in a single TCP write
        pipe = b"".join(
            [
                encode_resp("SET", "p1", "one"),
                encode_resp("SET", "p2", "two"),
                encode_resp("GET", "p1"),
                encode_resp("GET", "p2"),
                encode_resp("DEL", "p1", "p2", "bigkey"),
            ]
        )
        sock.sendall(pipe)
        assert r.read_reply() == ("simple", "OK")
        assert r.read_reply() == ("simple", "OK")
        assert r.read_reply() == b"one"
        assert r.read_reply() == b"two"
        assert r.read_reply() == ("int", 3)

        # Trigger EPOLLOUT backpressure: pipeline 200 GETs of a 32KB value (~6.4MB reply)
        large_val = b"Z" * 32768
        assert cmd(sock, r, "SET", "huge", large_val) == ("simple", "OK")
        get_frame = encode_resp("GET", "huge")
        sock.sendall(get_frame * 200)
        for _ in range(200):
            assert r.read_reply() == large_val
        assert cmd(sock, r, "DEL", "huge") == ("int", 1)
    finally:
        sock.close()


def test_ttl_and_expiration(port: int) -> None:
    sock, r = connect(port)
    try:
        assert cmd(sock, r, "TTL", "no_such_key") == ("int", -2)
        assert cmd(sock, r, "SET", "perm", "val") == ("simple", "OK")
        assert cmd(sock, r, "TTL", "perm") == ("int", -1)

        assert cmd(sock, r, "SET", "temp", "val", "EX", "2") == ("simple", "OK")
        ttl = cmd(sock, r, "TTL", "temp")
        assert ttl[0] == "int" and 1 <= ttl[1] <= 2, f"Unexpected TTL: {ttl}"

        assert cmd(sock, r, "EXPIRE", "perm", "1") == ("int", 1)
        assert cmd(sock, r, "EXPIRE", "missing", "5") == ("int", 0)

        # Wait past expiration; active sweep + lazy expiration should purge both
        time.sleep(2.3)
        assert cmd(sock, r, "GET", "perm") is None
        assert cmd(sock, r, "GET", "temp") is None
        assert cmd(sock, r, "TTL", "perm") == ("int", -2)
        assert cmd(sock, r, "TTL", "temp") == ("int", -2)
    finally:
        sock.close()


def test_lists(port: int) -> None:
    sock, r = connect(port)
    try:
        assert cmd(sock, r, "LPUSH", "mylist", "a", "b", "c") == ("int", 3)
        # LPUSH a b c => [c, b, a]
        assert cmd(sock, r, "LRANGE", "mylist", "0", "-1") == [b"c", b"b", b"a"]
        assert cmd(sock, r, "RPUSH", "mylist", "d", "e") == ("int", 5)
        assert cmd(sock, r, "LLEN", "mylist") == ("int", 5)
        assert cmd(sock, r, "LRANGE", "mylist", "-2", "-1") == [b"d", b"e"]
        assert cmd(sock, r, "LRANGE", "mylist", "-100", "1") == [b"c", b"b"]
        assert cmd(sock, r, "LRANGE", "mylist", "0", "-100") == []

        assert cmd(sock, r, "LPOP", "mylist") == b"c"
        assert cmd(sock, r, "RPOP", "mylist") == b"e"
        assert cmd(sock, r, "LRANGE", "mylist", "0", "-1") == [b"b", b"a", b"d"]

        # Pop remaining elements and verify key is removed when empty
        assert cmd(sock, r, "LPOP", "mylist") == b"b"
        assert cmd(sock, r, "LPOP", "mylist") == b"a"
        assert cmd(sock, r, "LPOP", "mylist") == b"d"
        assert cmd(sock, r, "LPOP", "mylist") is None
        assert cmd(sock, r, "EXISTS", "mylist") == ("int", 0)

        # WRONGTYPE check
        assert cmd(sock, r, "SET", "strkey", "hello") == ("simple", "OK")
        err = cmd(sock, r, "LPUSH", "strkey", "x")
        assert err[0] == "error" and "WRONGTYPE" in err[1]
        assert cmd(sock, r, "DEL", "strkey") == ("int", 1)
    finally:
        sock.close()


def test_lru_eviction() -> None:
    port = find_free_port()
    srv = MiniRedisProcess(port, ["--max-keys", "3", "--no-aof"])
    srv.start()
    try:
        sock, r = connect(port)
        try:
            assert cmd(sock, r, "SET", "k1", "1") == ("simple", "OK")
            assert cmd(sock, r, "SET", "k2", "2") == ("simple", "OK")
            assert cmd(sock, r, "SET", "k3", "3") == ("simple", "OK")

            # Touch k1 so k2 becomes the least-recently-used key
            assert cmd(sock, r, "GET", "k1") == b"1"

            # Insert k4 -> should evict k2
            assert cmd(sock, r, "SET", "k4", "4") == ("simple", "OK")
            assert cmd(sock, r, "GET", "k2") is None
            assert cmd(sock, r, "GET", "k1") == b"1"
            assert cmd(sock, r, "GET", "k3") == b"3"
            assert cmd(sock, r, "GET", "k4") == b"4"

            # Dynamically shrink maxkeys via CONFIG SET: order MRU->LRU is k4, k3, k1
            assert cmd(sock, r, "CONFIG", "SET", "maxkeys", "2") == ("simple", "OK")
            assert cmd(sock, r, "GET", "k1") is None
            assert cmd(sock, r, "GET", "k3") == b"3"
            assert cmd(sock, r, "GET", "k4") == b"4"
        finally:
            sock.close()
    finally:
        srv.stop()


def test_aof_recovery() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        aof_path = os.path.join(tmpdir, "test.aof")
        port1 = find_free_port()
        srv1 = MiniRedisProcess(port1, ["--aof-file", aof_path])
        srv1.start()
        try:
            sock, r = connect(port1)
            try:
                assert cmd(sock, r, "SET", "greeting", "hello world\nline2") == ("simple", "OK")
                assert cmd(sock, r, "SET", "to_delete", "bye") == ("simple", "OK")
                assert cmd(sock, r, "DEL", "to_delete") == ("int", 1)
                assert cmd(sock, r, "RPUSH", "queue", "job1", "job2", "job3") == ("int", 3)
                assert cmd(sock, r, "LPOP", "queue") == b"job1"
                assert cmd(sock, r, "SET", "expkey", "val", "EX", "30") == ("simple", "OK")
            finally:
                sock.close()
            # Simulate hard crash (SIGKILL)
            srv1.stop(kill=True)
        except Exception:
            srv1.stop(kill=True)
            raise

        port2 = find_free_port()
        srv2 = MiniRedisProcess(port2, ["--aof-file", aof_path])
        srv2.start()
        try:
            sock, r = connect(port2)
            try:
                assert cmd(sock, r, "GET", "greeting") == b"hello world\nline2"
                assert cmd(sock, r, "GET", "to_delete") is None
                assert cmd(sock, r, "LRANGE", "queue", "0", "-1") == [b"job2", b"job3"]
                assert cmd(sock, r, "GET", "expkey") == b"val"
            finally:
                sock.close()
        finally:
            srv2.stop()


def test_concurrency_and_sigpipe(port: int) -> None:
    # Abrupt disconnect mid-command to verify SIGPIPE immunity
    bad_sock = socket.create_connection(("127.0.0.1", port), timeout=2.0)
    bad_sock.sendall(b"*3\r\n$3\r\nSET\r\n$3\r\nabc")
    bad_sock.close()

    num_clients = 50
    ops_per_client = 20
    errors: List[str] = []
    lock = threading.Lock()

    def worker(cid: int) -> None:
        try:
            sock, r = connect(port)
            try:
                for j in range(ops_per_client):
                    k = f"c{cid}_k{j}"
                    v = f"val_{cid}_{j}"
                    assert cmd(sock, r, "SET", k, v) == ("simple", "OK")
                    assert cmd(sock, r, "GET", k) == v.encode()
            finally:
                sock.close()
        except Exception as exc:
            with lock:
                errors.append(f"Client {cid}: {exc}")

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_clients)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors, f"Concurrency errors: {errors[:5]}"

    sock, r = connect(port)
    try:
        assert cmd(sock, r, "PING") == ("simple", "PONG")
        assert cmd(sock, r, "FLUSHALL") == ("simple", "OK")
        assert cmd(sock, r, "DBSIZE") == ("int", 0)
    finally:
        sock.close()


def main() -> int:
    if not os.path.exists(BINARY_PATH):
        print(f"Error: binary not found at {BINARY_PATH}", file=sys.stderr)
        return 1

    port = find_free_port()
    srv = MiniRedisProcess(port, ["--no-aof"])
    srv.start()

    tests = [
        ("Basic commands & inline RESP", lambda: test_basic_commands(port)),
        ("Fragmentation (>5KB) & pipelining", lambda: test_fragmentation_and_pipelining(port)),
        ("TTL & active/lazy expiration", lambda: test_ttl_and_expiration(port)),
        ("List commands & WRONGTYPE", lambda: test_lists(port)),
        ("O(1) LRU eviction & CONFIG SET", test_lru_eviction),
        ("AOF crash recovery (SIGKILL)", test_aof_recovery),
        ("50 concurrent clients & SIGPIPE", lambda: test_concurrency_and_sigpipe(port)),
    ]

    passed = 0
    try:
        for name, fn in tests:
            t0 = time.monotonic()
            fn()
            dt = (time.monotonic() - t0) * 1000.0
            print(f"[PASS] {name} ({dt:.1f} ms)")
            passed += 1
    finally:
        srv.stop()

    print(f"\nAll {passed}/{len(tests)} end-to-end tests passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
