import threading
import time
import unittest

from tests.harness import RedisServer, RespError


class TestStreamCommands(unittest.TestCase):
    def test_xadd_ids_and_validation(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertEqual(c.cmd("XADD", "s", "0-*", "a", "1"), "0-1")
            self.assertEqual(c.cmd("XADD", "s", "1-0", "a", "2", "b", "3"), "1-0")
            self.assertEqual(c.cmd("XADD", "s", "1-*", "a", "4"), "1-1")
            auto_id = c.cmd("XADD", "s", "*", "auto", "yes")
            self.assertRegex(auto_id, r"^\d+-\d+$")
            self.assertEqual(c.cmd("TYPE", "s"), "stream")

            for bad_id in ("0-0", "1-0", "0-5", "bad"):
                with self.assertRaises(RespError):
                    c.cmd("XADD", "s", bad_id, "k", "v")
            # Partial wildcard smaller than last ms
            with self.assertRaises(RespError):
                c.cmd("XADD", "s", "0-*", "k", "v")
            # Wrong arity / unbalanced field-value pairs
            with self.assertRaises(RespError):
                c.cmd("XADD", "s", "9999999999999-0", "only_field")
            with self.assertRaises(RespError):
                c.cmd("XADD", "s", "9999999999999-0")

    def test_xrange_variants(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertEqual(c.cmd("XRANGE", "missing", "-", "+"), [])
            c.cmd("XADD", "s", "1-0", "k", "v1")
            c.cmd("XADD", "s", "1-2", "k", "v2")
            c.cmd("XADD", "s", "2-0", "k", "v3")

            self.assertEqual(
                c.cmd("XRANGE", "s", "-", "+"),
                [["1-0", ["k", "v1"]], ["1-2", ["k", "v2"]], ["2-0", ["k", "v3"]]],
            )
            # Timestamp-only bounds
            self.assertEqual(
                c.cmd("XRANGE", "s", "1", "1"),
                [["1-0", ["k", "v1"]], ["1-2", ["k", "v2"]]],
            )
            self.assertEqual(
                c.cmd("XRANGE", "s", "1-2", "2-0"),
                [["1-2", ["k", "v2"]], ["2-0", ["k", "v3"]]],
            )
            with self.assertRaises(RespError):
                c.cmd("XRANGE", "s", "bad", "+")
            with self.assertRaises(RespError):
                c.cmd("XRANGE", "s", "-")

    def test_xread_single_multiple_and_errors(self):
        with RedisServer() as srv, srv.client() as c:
            c.cmd("XADD", "s1", "1-0", "a", "1")
            c.cmd("XADD", "s1", "2-0", "a", "2")
            c.cmd("XADD", "s2", "5-0", "b", "5")

            self.assertEqual(
                c.cmd("XREAD", "STREAMS", "s1", "1-0"),
                [["s1", [["2-0", ["a", "2"]]]]],
            )
            self.assertEqual(
                c.cmd("XREAD", "STREAMS", "s1", "s2", "1-0", "0-0"),
                [
                    ["s1", [["2-0", ["a", "2"]]]],
                    ["s2", [["5-0", ["b", "5"]]]],
                ],
            )
            self.assertIsNone(c.cmd("XREAD", "STREAMS", "s1", "2-0"))

            with self.assertRaises(RespError):
                c.cmd("XREAD", "NOSTREAMS", "s1", "0-0")
            with self.assertRaises(RespError):
                c.cmd("XREAD", "STREAMS", "s1", "s2", "0-0")
            with self.assertRaises(RespError):
                c.cmd("XREAD", "BLOCK", "-5", "STREAMS", "s1", "0-0")
            with self.assertRaises(RespError):
                c.cmd("XREAD", "STREAMS", "s1", "bad")

    def test_xread_block_dollar_and_timeout(self):
        with RedisServer() as srv, srv.client() as reader, srv.client() as writer:
            writer.cmd("XADD", "s", "1-0", "msg", "old")
            result = {}

            t = threading.Thread(
                target=lambda: result.setdefault(
                    "reply", reader.cmd("XREAD", "BLOCK", "2000", "STREAMS", "s", "$")
                )
            )
            t.start()
            time.sleep(0.05)
            writer.cmd("XADD", "s", "2-0", "msg", "new")
            t.join(timeout=2.0)

            self.assertEqual(result.get("reply"), [["s", [["2-0", ["msg", "new"]]]]])
            self.assertIsNone(writer.cmd("XREAD", "BLOCK", "100", "STREAMS", "s", "$"))

    def test_stream_wrongtype(self):
        with RedisServer() as srv, srv.client() as c:
            c.cmd("SET", "str", "v")
            c.cmd("RPUSH", "lst", "a")
            for key in ("str", "lst"):
                for cmd in (
                    ("XADD", key, "1-0", "f", "v"),
                    ("XRANGE", key, "-", "+"),
                    ("XREAD", "STREAMS", key, "0-0"),
                ):
                    with self.assertRaises(RespError) as ctx:
                        c.cmd(*cmd)
                    self.assertIn("WRONGTYPE", str(ctx.exception))
