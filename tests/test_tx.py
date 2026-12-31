import time
import unittest

from tests.harness import RedisServer, RespError


class TestTransactions(unittest.TestCase):
    def test_multi_exec_empty_and_queued_errors(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertEqual(c.cmd("MULTI"), "OK")
            self.assertEqual(c.cmd("EXEC"), [])

            self.assertEqual(c.cmd("MULTI"), "OK")
            self.assertEqual(c.cmd("SET", "a", "not-a-num"), "QUEUED")
            self.assertEqual(c.cmd("INCR", "a"), "QUEUED")
            self.assertEqual(c.cmd("GET", "a"), "QUEUED")
            # EXEC stops parsing replies at the first RespError in our client, so check raw framing
            c.sock.sendall(b"*1\r\n$4\r\nEXEC\r\n")
            self.assertEqual(c.rfile.readline(), b"*3\r\n")
            self.assertEqual(c.read_reply(), "OK")
            with self.assertRaises(RespError):
                c.read_reply()
            self.assertEqual(c.read_reply(), "not-a-num")

    def test_multi_exec_discard_and_errors(self):
        with RedisServer() as srv, srv.client() as c:
            with self.assertRaises(RespError):
                c.cmd("EXEC")
            with self.assertRaises(RespError):
                c.cmd("DISCARD")

            self.assertEqual(c.cmd("MULTI"), "OK")
            with self.assertRaises(RespError):
                c.cmd("MULTI")
            with self.assertRaises(RespError):
                c.cmd("WATCH", "a")
            self.assertEqual(c.cmd("SET", "a", "1"), "QUEUED")
            self.assertEqual(c.cmd("DISCARD"), "OK")
            self.assertIsNone(c.cmd("GET", "a"))

            with self.assertRaises(RespError):
                c.cmd("WATCH")

    def test_watch_aborts_on_modification_or_expiry(self):
        with RedisServer() as srv, srv.client() as c1, srv.client() as c2:
            # Modified by another client via SET
            c1.cmd("SET", "bal", "10")
            self.assertEqual(c1.cmd("WATCH", "bal"), "OK")
            c2.cmd("SET", "bal", "20")
            c1.cmd("MULTI")
            c1.cmd("SET", "bal", "30")
            self.assertIsNone(c1.cmd("EXEC"))
            self.assertEqual(c1.cmd("GET", "bal"), "20")

            # Modified by list/stream mutation
            c1.cmd("WATCH", "mylist")
            c2.cmd("RPUSH", "mylist", "x")
            c1.cmd("MULTI")
            c1.cmd("SET", "flag", "should-not-run")
            self.assertIsNone(c1.cmd("EXEC"))
            self.assertIsNone(c1.cmd("GET", "flag"))

            # Watched key expires before EXEC
            c1.cmd("SET", "ttl", "1", "PX", "80")
            c1.cmd("WATCH", "ttl")
            time.sleep(0.12)
            c1.cmd("MULTI")
            c1.cmd("SET", "after", "no")
            self.assertIsNone(c1.cmd("EXEC"))
            self.assertIsNone(c1.cmd("GET", "after"))

    def test_unwatch_allows_exec(self):
        with RedisServer() as srv, srv.client() as c1, srv.client() as c2:
            c1.cmd("SET", "k", "1")
            c1.cmd("WATCH", "k")
            c2.cmd("SET", "k", "2")
            self.assertEqual(c1.cmd("UNWATCH"), "OK")
            c1.cmd("MULTI")
            c1.cmd("SET", "k", "3")
            self.assertEqual(c1.cmd("EXEC"), ["OK"])
            self.assertEqual(c1.cmd("GET", "k"), "3")
