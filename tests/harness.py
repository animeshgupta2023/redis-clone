"""Reusable test harness and raw RESP client for redis-clone."""

from __future__ import annotations

import os
import socket
import subprocess
import time
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_BIN = ROOT_DIR / "build" / "redis"


def resolve_binary() -> Path:
    env_bin = os.environ.get("REDIS_BIN")
    return Path(env_bin) if env_bin else DEFAULT_BIN


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def encode_cmd(*parts: str) -> bytes:
    out = [f"*{len(parts)}\r\n".encode("utf-8")]
    for part in parts:
        data = part.encode("utf-8")
        out.append(f"${len(data)}\r\n".encode("utf-8") + data + b"\r\n")
    return b"".join(out)


class RespError(Exception):
    """Raised when the server replies with a RESP error ('-...')."""


class RespClient:
    def __init__(self, port: int, host: str = "127.0.0.1", timeout: float = 2.0):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.rfile = self.sock.makefile("rb")

    def cmd(self, *args: str):
        self.sock.sendall(encode_cmd(*args))
        return self.read_reply()

    def read_reply(self):
        line = self.rfile.readline()
        if not line:
            raise EOFError("Server closed connection")
        if not line.endswith(b"\r\n"):
            raise ValueError(f"Malformed RESP line (missing CRLF): {line!r}")
        prefix = line[:1]
        body = line[1:-2]

        if prefix == b"+":
            return body.decode("utf-8")
        if prefix == b"-":
            raise RespError(body.decode("utf-8"))
        if prefix == b":":
            return int(body)
        if prefix == b"$":
            length = int(body)
            if length == -1:
                return None
            data = self.rfile.read(length)
            crlf = self.rfile.read(2)
            if len(data) != length or crlf != b"\r\n":
                raise ValueError(f"Truncated bulk string: {data!r} {crlf!r}")
            return data.decode("utf-8")
        if prefix == b"*":
            count = int(body)
            if count == -1:
                return None
            return [self.read_reply() for _ in range(count)]
        raise ValueError(f"Unknown RESP prefix: {line!r}")

    def close(self):
        try:
            self.rfile.close()
        finally:
            self.sock.close()

    def __enter__(self) -> "RespClient":
        return self

    def __exit__(self, *_):
        self.close()


class RedisServer:
    def __init__(self, extra_args: tuple[str, ...] | list[str] = ()):
        self.port = find_free_port()
        self.extra_args = list(extra_args)
        self.proc: subprocess.Popen[str] | None = None

    def __enter__(self) -> "RedisServer":
        binary = resolve_binary()
        if not binary.exists():
            raise FileNotFoundError(
                f"Server binary not found at {binary}. Build first with: cmake -B build && cmake --build build"
            )
        self.proc = subprocess.Popen(
            [str(binary), "--port", str(self.port), *self.extra_args],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                err = self.proc.stderr.read() if self.proc.stderr else ""
                raise RuntimeError(f"Server exited early (code {self.proc.returncode}):\n{err}")
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=0.1):
                    return self
            except OSError:
                time.sleep(0.02)
        self.__exit__(None, None, None)
        raise RuntimeError(f"Server did not start listening on port {self.port} in time")

    def client(self, timeout: float = 2.0) -> RespClient:
        return RespClient(self.port, timeout=timeout)

    def __exit__(self, *_):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        if self.proc:
            if self.proc.stdout:
                self.proc.stdout.close()
            if self.proc.stderr:
                self.proc.stderr.close()
