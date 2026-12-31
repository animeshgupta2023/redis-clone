import unittest

from tests.harness import RedisServer, RespError


class TestPubSub(unittest.TestCase):
    def test_subscribe_multiple_and_duplicate(self):
        with RedisServer() as srv, srv.client() as sub:
            self.assertEqual(sub.cmd("SUBSCRIBE", "c1"), ["subscribe", "c1", 1])
            self.assertEqual(sub.cmd("SUBSCRIBE", "c1"), ["subscribe", "c1", 1])
            self.assertEqual(sub.cmd("SUBSCRIBE", "c2"), ["subscribe", "c2", 2])

    def test_sub_mode_restrictions_and_ping(self):
        with RedisServer() as srv, srv.client() as sub:
            sub.cmd("SUBSCRIBE", "chan")
            self.assertEqual(sub.cmd("PING"), ["pong", ""])
            self.assertEqual(sub.cmd("PING", "hi"), "hi")
            for disallowed in (("GET", "k"), ("SET", "k", "v"), ("MULTI",)):
                with self.assertRaises(RespError):
                    sub.cmd(*disallowed)

    def test_publish_to_multiple_subscribers_and_unsubscribe(self):
        with RedisServer() as srv, srv.client() as s1, srv.client() as s2, srv.client() as pub:
            s1.cmd("SUBSCRIBE", "news")
            s2.cmd("SUBSCRIBE", "news")

            self.assertEqual(pub.cmd("PUBLISH", "news", "breaking"), 2)
            self.assertEqual(s1.read_reply(), ["message", "news", "breaking"])
            self.assertEqual(s2.read_reply(), ["message", "news", "breaking"])

            self.assertEqual(s1.cmd("UNSUBSCRIBE", "news"), ["unsubscribe", "news", 0])
            self.assertEqual(pub.cmd("PUBLISH", "news", "update"), 1)
            self.assertEqual(s2.read_reply(), ["message", "news", "update"])

    def test_pubsub_errors(self):
        with RedisServer() as srv, srv.client() as c:
            with self.assertRaises(RespError):
                c.cmd("SUBSCRIBE")
            with self.assertRaises(RespError):
                c.cmd("PUBLISH", "only_channel")
            with self.assertRaises(RespError):
                c.cmd("PUBLISH", "nonexistent", "hello")
            with self.assertRaises(RespError):
                c.cmd("UNSUBSCRIBE")
