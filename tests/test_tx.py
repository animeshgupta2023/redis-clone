import unittest

from tests.harness import RedisServer, RespError


class TestTransactions(unittest.TestCase):
    def test_multi_exec_and_discard(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertEqual(c.cmd("MULTI"), "OK")
            self.assertEqual(c.cmd("SET", "a", "1"), "QUEUED")
            self.assertEqual(c.cmd("INCR", "a"), "QUEUED")
            self.assertEqual(c.cmd("EXEC"), ["OK", 2])

            self.assertEqual(c.cmd("MULTI"), "OK")
            self.assertEqual(c.cmd("SET", "a", "99"), "QUEUED")
            self.assertEqual(c.cmd("DISCARD"), "OK")
            self.assertEqual(c.cmd("GET", "a"), "2")

            with self.assertRaises(RespError):
                c.cmd("EXEC")

    def test_watch_aborts_on_concurrent_modification(self):
        with RedisServer() as srv, srv.client() as c1, srv.client() as c2:
            c1.cmd("SET", "bal", "10")
            self.assertEqual(c1.cmd("WATCH", "bal"), "OK")
            c2.cmd("SET", "bal", "20")

            self.assertEqual(c1.cmd("MULTI"), "OK")
            self.assertEqual(c1.cmd("SET", "bal", "30"), "QUEUED")
            self.assertIsNone(c1.cmd("EXEC"))
            self.assertEqual(c1.cmd("GET", "bal"), "20")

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
