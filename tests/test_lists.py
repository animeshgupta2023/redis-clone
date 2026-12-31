import threading
import time
import unittest

from tests.harness import RedisServer


class TestListCommands(unittest.TestCase):
    def test_push_len_range_pop(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertEqual(c.cmd("RPUSH", "lst", "a", "b"), 2)
            self.assertEqual(c.cmd("LPUSH", "lst", "z"), 3)
            self.assertEqual(c.cmd("LLEN", "lst"), 3)
            self.assertEqual(c.cmd("LRANGE", "lst", "0", "-1"), ["z", "a", "b"])
            self.assertEqual(c.cmd("LPOP", "lst"), "z")
            self.assertEqual(c.cmd("LPOP", "lst", "2"), ["a", "b"])
            self.assertIsNone(c.cmd("LPOP", "lst"))

    def test_blpop_wakes_on_push(self):
        with RedisServer() as srv, srv.client() as waiter, srv.client() as pusher:
            result = {}

            def wait_for_item():
                result["reply"] = waiter.cmd("BLPOP", "q", "2")

            t = threading.Thread(target=wait_for_item)
            t.start()
            time.sleep(0.05)
            pusher.cmd("RPUSH", "q", "item")
            t.join(timeout=2.0)

            self.assertEqual(result.get("reply"), ["q", "item"])

    def test_blpop_timeout(self):
        with RedisServer() as srv, srv.client(timeout=2.0) as c:
            self.assertIsNone(c.cmd("BLPOP", "empty", "0.1"))
