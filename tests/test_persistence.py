import struct
import tempfile
import time
import unittest
from pathlib import Path

from tests.harness import RedisServer


def rdb_str(text: str) -> bytes:
    data = text.encode("utf-8")
    assert len(data) < 64
    return bytes([len(data)]) + data


def build_rdb_fixture(now_ms: int) -> bytes:
    buf = bytearray(b"REDIS0011")
    # Metadata section
    buf += b"\xfa" + rdb_str("redis-ver") + rdb_str("7.2.0")
    # DB 0 + hash table sizes
    buf += b"\xfe\x00\xfb\x05\x03"
    # Plain string
    buf += b"\x00" + rdb_str("plain") + rdb_str("hello")
    # Integer-encoded strings (0xC0, 0xC1, 0xC2)
    buf += b"\x00" + rdb_str("i8") + b"\xc0" + struct.pack("<b", -7)
    buf += b"\x00" + rdb_str("i16") + b"\xc1" + struct.pack("<h", 1234)
    buf += b"\x00" + rdb_str("i32") + b"\xc2" + struct.pack("<i", 100000)
    # Future ms expiry (0xFC)
    buf += b"\xfc" + struct.pack("<Q", now_ms + 10_000) + b"\x00" + rdb_str("future_ms") + rdb_str("alive")
    # Past ms expiry (0xFC)
    buf += b"\xfc" + struct.pack("<Q", now_ms - 10_000) + b"\x00" + rdb_str("past_ms") + rdb_str("dead")
    # Future sec expiry (0xFD)
    buf += b"\xfd" + struct.pack("<I", int(now_ms // 1000) + 10) + b"\x00" + rdb_str("future_s") + rdb_str("alive_s")
    # EOF + dummy checksum
    buf += b"\xff" + b"\x00" * 8
    return bytes(buf)


class TestPersistence(unittest.TestCase):
    def test_rdb_load_strings_ints_and_expiries(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            rdb_path = Path(tmpdir) / "dump.rdb"
            rdb_path.write_bytes(build_rdb_fixture(int(time.time() * 1000)))
            with RedisServer(["--dir", tmpdir, "--dbfilename", "dump.rdb"]) as srv, srv.client() as c:
                self.assertEqual(c.cmd("GET", "plain"), "hello")
                self.assertEqual(c.cmd("GET", "i8"), "-7")
                self.assertEqual(c.cmd("GET", "i16"), "1234")
                self.assertEqual(c.cmd("GET", "i32"), "100000")
                self.assertEqual(c.cmd("GET", "future_ms"), "alive")
                self.assertEqual(c.cmd("GET", "future_s"), "alive_s")
                self.assertIsNone(c.cmd("GET", "past_ms"))

    def test_aof_append_manifest_and_replay_across_restart(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            args = [
                "--dir", tmpdir,
                "--appendonly", "yes",
                "--appenddirname", "customaof",
                "--appendfilename", "mydb.aof",
                "--appendfsync", "always",
            ]
            with RedisServer(args) as srv, srv.client() as c:
                self.assertEqual(c.cmd("SET", "persisted", "value"), "OK")
                self.assertEqual(c.cmd("SET", "count", "42"), "OK")

            aof_dir = Path(tmpdir) / "customaof"
            self.assertTrue((aof_dir / "mydb.aof.manifest").exists())
            self.assertTrue((aof_dir / "mydb.aof.1.incr.aof").exists())

            with RedisServer(args) as srv, srv.client() as c:
                self.assertEqual(c.cmd("GET", "persisted"), "value")
                self.assertEqual(c.cmd("GET", "count"), "42")
