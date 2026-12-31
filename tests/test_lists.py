import threading
import time
import unittest

from tests.harness import RedisServer, RespError


class TestListCommands(unittest.TestCase):
    def test_rpush_and_lpush_order(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertEqual(c.cmd("RPUSH", "lst", "a", "b"), 2)
            self.assertEqual(c.cmd("LPUSH", "lst", "y", "z"), 4)
            # LPUSH pushes arguments one by one to the head: [z, y, a, b]
            self.assertEqual(c.cmd("LRANGE", "lst", "0", "-1"), ["z", "y", "a", "b"])
            self.assertEqual(c.cmd("LLEN", "lst"), 4)
            self.assertEqual(c.cmd("LLEN", "missing"), 0)

    def test_lrange_edges(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertEqual(c.cmd("LRANGE", "missing", "0", "10"), [])
            c.cmd("RPUSH", "l", "a", "b", "c", "d")
            self.assertEqual(c.cmd("LRANGE", "l", "1", "2"), ["b", "c"])
            self.assertEqual(c.cmd("LRANGE", "l", "-2", "-1"), ["c", "d"])
            self.assertEqual(c.cmd("LRANGE", "l", "-100", "100"), ["a", "b", "c", "d"])
            self.assertEqual(c.cmd("LRANGE", "l", "3", "1"), [])
            self.assertEqual(c.cmd("LRANGE", "l", "10", "20"), [])

    def test_lpop_variants(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertIsNone(c.cmd("LPOP", "empty"))
            self.assertEqual(c.cmd("LPOP", "empty", "2"), [])

            c.cmd("RPUSH", "l", "a", "b", "c")
            self.assertEqual(c.cmd("LPOP", "l"), "a")
            self.assertEqual(c.cmd("LPOP", "l", "0"), [])
            self.assertEqual(c.cmd("LPOP", "l", "5"), ["b", "c"])
            self.assertEqual(c.cmd("LLEN", "l"), 0)
            self.assertIsNone(c.cmd("LPOP", "l"))

            c.cmd("RPUSH", "l", "x")
            with self.assertRaises(RespError):
                c.cmd("LPOP", "l", "-1")

    def test_list_errors_and_wrongtype(self):
        with RedisServer() as srv, srv.client() as c:
            c.cmd("SET", "str", "hello")
            for cmd in (
                ("RPUSH", "str", "a"),
                ("LPUSH", "str", "a"),
                ("LLEN", "str"),
                ("LPOP", "str"),
                ("LRANGE", "str", "0", "1"),
                ("BLPOP", "str", "0"),
            ):
                with self.assertRaises(RespError) as ctx:
                    c.cmd(*cmd)
                self.assertIn("WRONGTYPE", str(ctx.exception))

            for bad in (
                ("RPUSH", "l"),
                ("LPUSH", "l"),
                ("LLEN",),
                ("LPOP",),
                ("LPOP", "l", "1", "extra"),
                ("LRANGE", "l", "0"),
                ("BLPOP", "l"),
            ):
                with self.assertRaises(RespError):
                    c.cmd(*bad)

    def test_blpop_immediate_and_multi_key(self):
        with RedisServer() as srv, srv.client() as c:
            c.cmd("RPUSH", "k2", "val2")
            self.assertEqual(c.cmd("BLPOP", "k1", "k2", "0"), ["k2", "val2"])

    def test_blpop_blocks_fifo_and_times_out(self):
        with RedisServer() as srv, srv.client() as w1, srv.client() as w2, srv.client() as pusher:
            r1, r2 = {}, {}
            t1 = threading.Thread(target=lambda: r1.setdefault("val", w1.cmd("BLPOP", "q", "2")))
            t2 = threading.Thread(target=lambda: r2.setdefault("val", w2.cmd("BLPOP", "q", "2")))
            t1.start()
            time.sleep(0.05)
            t2.start()
            time.sleep(0.05)

            pusher.cmd("LPUSH", "q", "first")
            t1.join(timeout=2.0)
            self.assertEqual(r1.get("val"), ["q", "first"])

            pusher.cmd("RPUSH", "q", "second")
            t2.join(timeout=2.0)
            self.assertEqual(r2.get("val"), ["q", "second"])

            self.assertIsNone(pusher.cmd("BLPOP", "never", "0.1"))
            with self.assertRaises(RespError):
                pusher.cmd("BLPOP", "never", "-1")

    def test_blpop_client_disconnect_cleanup(self):
        with RedisServer() as srv, srv.client() as waiter, srv.client() as live:
            waiter.sock.sendall(b"*3\r\n$5\r\nBLPOP\r\n$4\r\ngone\r\n$1\r\n0\r\n")
            time.sleep(0.05)
            waiter.close()
            time.sleep(0.05)
            # Server remains healthy and stores the pushed item
            self.assertEqual(live.cmd("RPUSH", "gone", "kept"), 1)
            self.assertEqual(live.cmd("LPOP", "gone"), "kept")
