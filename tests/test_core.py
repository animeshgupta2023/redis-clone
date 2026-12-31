import time
import unittest

from tests.harness import RedisServer, RespError, encode_cmd


class TestCoreCommands(unittest.TestCase):
    def test_ping(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertEqual(c.cmd("PING"), "PONG")
            self.assertEqual(c.cmd("ping"), "PONG")
            self.assertEqual(c.cmd("PING", "hello"), "hello")
            self.assertEqual(c.cmd("ping", ""), "")

    def test_echo(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertEqual(c.cmd("ECHO", "world"), "world")
            self.assertEqual(c.cmd("echo", ""), "")
            self.assertEqual(c.cmd("ECHO", "line1\r\nline2"), "line1\r\nline2")
            with self.assertRaises(RespError):
                c.cmd("ECHO")

    def test_set_and_get(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertIsNone(c.cmd("GET", "missing"))
            self.assertEqual(c.cmd("SET", "k", "v"), "OK")
            self.assertEqual(c.cmd("GET", "k"), "v")
            # Overwrite existing value
            self.assertEqual(c.cmd("SET", "k", "v2"), "OK")
            self.assertEqual(c.cmd("GET", "k"), "v2")
            # Overwrite a list key with a string
            c.cmd("RPUSH", "lst", "a")
            self.assertEqual(c.cmd("SET", "lst", "now-string"), "OK")
            self.assertEqual(c.cmd("GET", "lst"), "now-string")
            self.assertEqual(c.cmd("TYPE", "lst"), "string")

    def test_set_expiry_px_and_ex(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertEqual(c.cmd("SET", "px_key", "123", "px", "120"), "OK")
            self.assertEqual(c.cmd("GET", "px_key"), "123")
            time.sleep(0.18)
            self.assertIsNone(c.cmd("GET", "px_key"))

            self.assertEqual(c.cmd("SET", "ex_key", "456", "EX", "1"), "OK")
            self.assertEqual(c.cmd("GET", "ex_key"), "456")
            time.sleep(1.08)
            self.assertIsNone(c.cmd("GET", "ex_key"))

    def test_set_and_get_errors(self):
        with RedisServer() as srv, srv.client() as c:
            with self.assertRaises(RespError):
                c.cmd("SET", "only_key")
            with self.assertRaises(RespError):
                c.cmd("SET", "k", "v", "BADOPT")
            with self.assertRaises(RespError):
                c.cmd("SET", "k", "v", "PX")
            with self.assertRaises(RespError):
                c.cmd("GET")
            c.cmd("RPUSH", "mylist", "a")
            with self.assertRaises(RespError) as ctx:
                c.cmd("GET", "mylist")
            self.assertIn("WRONGTYPE", str(ctx.exception))

    def test_incr(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertEqual(c.cmd("INCR", "counter"), 1)
            self.assertEqual(c.cmd("INCR", "counter"), 2)
            c.cmd("SET", "num", "41")
            self.assertEqual(c.cmd("INCR", "num"), 42)
            self.assertEqual(c.cmd("GET", "num"), "42")

            # Expired key resets to 1
            c.cmd("SET", "exp", "99", "PX", "80")
            time.sleep(0.12)
            self.assertEqual(c.cmd("INCR", "exp"), 1)

            # Overflow UINT64_MAX
            c.cmd("SET", "big", str(2**64 - 1))
            with self.assertRaises(RespError):
                c.cmd("INCR", "big")

            # Non-integer
            c.cmd("SET", "word", "abc")
            with self.assertRaises(RespError):
                c.cmd("INCR", "word")

            # Wrong arity & wrong types
            with self.assertRaises(RespError):
                c.cmd("INCR")
            c.cmd("RPUSH", "l", "1")
            with self.assertRaises(RespError) as ctx:
                c.cmd("INCR", "l")
            self.assertIn("WRONGTYPE", str(ctx.exception))
            c.cmd("XADD", "s", "1-0", "f", "v")
            with self.assertRaises(RespError) as ctx:
                c.cmd("INCR", "s")
            self.assertIn("WRONGTYPE", str(ctx.exception))

    def test_type(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertEqual(c.cmd("TYPE", "nope"), "none")
            c.cmd("SET", "str", "v")
            c.cmd("RPUSH", "lst", "a")
            c.cmd("XADD", "stm", "1-0", "k", "v")
            self.assertEqual(c.cmd("TYPE", "str"), "string")
            self.assertEqual(c.cmd("TYPE", "lst"), "list")
            self.assertEqual(c.cmd("TYPE", "stm"), "stream")

            c.cmd("SET", "gone", "v", "PX", "80")
            time.sleep(0.12)
            self.assertEqual(c.cmd("TYPE", "gone"), "none")

            with self.assertRaises(RespError):
                c.cmd("TYPE")

    def test_keys(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertEqual(c.cmd("KEYS", "*"), [])
            c.cmd("SET", "user:1", "a")
            c.cmd("SET", "user:2", "b")
            c.cmd("SET", "other", "c")
            c.cmd("SET", "user:expired", "x", "PX", "80")
            time.sleep(0.12)

            self.assertEqual(sorted(c.cmd("KEYS", "*")), ["other", "user:1", "user:2"])
            self.assertEqual(sorted(c.cmd("KEYS", "user:*")), ["user:1", "user:2"])
            self.assertEqual(c.cmd("KEYS", "other"), ["other"])
            self.assertEqual(c.cmd("KEYS", "missing"), [])

            with self.assertRaises(RespError):
                c.cmd("KEYS")

    def test_config_get_all_params(self):
        args = [
            "--dir", "/tmp/redis-cfg",
            "--dbfilename", "custom.rdb",
            "--appendonly", "no",
            "--appenddirname", "aofdir",
            "--appendfilename", "custom.aof",
            "--appendfsync", "always",
        ]
        with RedisServer(args) as srv, srv.client() as c:
            self.assertEqual(c.cmd("CONFIG", "GET", "dir"), ["dir", "/tmp/redis-cfg"])
            self.assertEqual(c.cmd("CONFIG", "GET", "dbfilename"), ["dbfilename", "custom.rdb"])
            self.assertEqual(c.cmd("CONFIG", "GET", "appendonly"), ["appendonly", "no"])
            self.assertEqual(c.cmd("CONFIG", "GET", "appenddirname"), ["appenddirname", "aofdir"])
            self.assertEqual(c.cmd("CONFIG", "GET", "appendfilename"), ["appendfilename", "custom.aof"])
            self.assertEqual(c.cmd("CONFIG", "GET", "appendfsync"), ["appendfsync", "always"])
            self.assertEqual(c.cmd("CONFIG", "GET", "unknownparam"), [])
            self.assertEqual(c.cmd("CONFIG", "BADSUB", "dir"), [])
            with self.assertRaises(RespError):
                c.cmd("CONFIG", "GET")

    def test_unknown_command_and_resp_framing(self):
        with RedisServer() as srv, srv.client() as c:
            with self.assertRaises(RespError) as ctx:
                c.cmd("NO_SUCH_CMD")
            self.assertIn("unknown command", str(ctx.exception))

            # Pipelined commands in a single send
            c.sock.sendall(encode_cmd("SET", "p", "1") + encode_cmd("GET", "p") + encode_cmd("PING"))
            self.assertEqual(c.read_reply(), "OK")
            self.assertEqual(c.read_reply(), "1")
            self.assertEqual(c.read_reply(), "PONG")

            # Command split across multiple TCP writes
            raw = encode_cmd("ECHO", "fragmented")
            mid = len(raw) // 2
            c.sock.sendall(raw[:mid])
            time.sleep(0.02)
            c.sock.sendall(raw[mid:])
            self.assertEqual(c.read_reply(), "fragmented")
