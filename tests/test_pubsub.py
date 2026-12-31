import unittest

from tests.harness import RedisServer, RespError


class TestPubSub(unittest.TestCase):
    def test_subscribe_publish_unsubscribe(self):
        with RedisServer() as srv, srv.client() as sub, srv.client() as pub:
            self.assertEqual(sub.cmd("SUBSCRIBE", "news"), ["subscribe", "news", 1])
            self.assertEqual(sub.cmd("PING"), ["pong", ""])

            with self.assertRaises(RespError):
                sub.cmd("GET", "foo")

            self.assertEqual(pub.cmd("PUBLISH", "news", "hello"), 1)
            self.assertEqual(sub.read_reply(), ["message", "news", "hello"])
            self.assertEqual(sub.cmd("UNSUBSCRIBE", "news"), ["unsubscribe", "news", 0])

    def test_publish_nonexistent_channel_returns_well_formed_error(self):
        with RedisServer() as srv, srv.client() as pub:
            with self.assertRaises(RespError):
                pub.cmd("PUBLISH", "nobody", "hello")
