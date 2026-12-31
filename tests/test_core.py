import time
import unittest

from tests.harness import RedisServer, RespError


class TestCoreCommands(unittest.TestCase):
    def test_ping_and_echo(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertEqual(c.cmd("PING"), "PONG")
            self.assertEqual(c.cmd("ping", "hello"), "hello")
            self.assertEqual(c.cmd("ECHO", "world"), "world")

    def test_set_get_and_expiry(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertIsNone(c.cmd("GET", "missing"))
            self.assertEqual(c.cmd("SET", "k", "v"), "OK")
            self.assertEqual(c.cmd("GET", "k"), "v")

            self.assertEqual(c.cmd("SET", "temp", "123", "PX", "120"), "OK")
            self.assertEqual(c.cmd("GET", "temp"), "123")
            time.sleep(0.18)
            self.assertIsNone(c.cmd("GET", "temp"))

    def test_incr_and_type(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertEqual(c.cmd("TYPE", "nope"), "none")
            self.assertEqual(c.cmd("INCR", "counter"), 1)
            self.assertEqual(c.cmd("INCR", "counter"), 2)
            self.assertEqual(c.cmd("TYPE", "counter"), "string")

            c.cmd("SET", "word", "abc")
            with self.assertRaises(RespError):
                c.cmd("INCR", "word")

    def test_keys_and_config(self):
        with RedisServer(["--dir", "/tmp", "--dbfilename", "test.rdb"]) as srv, srv.client() as c:
            c.cmd("SET", "user:1", "a")
            c.cmd("SET", "user:2", "b")
            c.cmd("SET", "other", "c")
            self.assertEqual(sorted(c.cmd("KEYS", "user:*")), ["user:1", "user:2"])
            self.assertEqual(c.cmd("CONFIG", "GET", "dir"), ["dir", "/tmp"])
            self.assertEqual(c.cmd("CONFIG", "GET", "dbfilename"), ["dbfilename", "test.rdb"])

    def test_config_wrong_arity_returns_error(self):
        with RedisServer() as srv, srv.client() as c:
            with self.assertRaises(RespError):
                c.cmd("CONFIG", "GET")
