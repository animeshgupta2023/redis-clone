import threading
import time
import unittest

from tests.harness import RedisServer, RespError


class TestStreamCommands(unittest.TestCase):
    def test_xadd_xrange_xread(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertEqual(c.cmd("XADD", "s", "1-0", "temp", "20"), "1-0")
            self.assertEqual(c.cmd("XADD", "s", "1-*", "temp", "21"), "1-1")
            self.assertEqual(c.cmd("TYPE", "s"), "stream")

            with self.assertRaises(RespError):
                c.cmd("XADD", "s", "0-0", "k", "v")
            with self.assertRaises(RespError):
                c.cmd("XADD", "s", "1-0", "k", "v")

            entries = c.cmd("XRANGE", "s", "-", "+")
            self.assertEqual(
                entries,
                [
                    ["1-0", ["temp", "20"]],
                    ["1-1", ["temp", "21"]],
                ],
            )

            read = c.cmd("XREAD", "STREAMS", "s", "1-0")
            self.assertEqual(read, [["s", [["1-1", ["temp", "21"]]]]])

    def test_xread_block_dollar(self):
        with RedisServer() as srv, srv.client() as reader, srv.client() as writer:
            result = {}

            def wait_for_entry():
                result["reply"] = reader.cmd("XREAD", "BLOCK", "2000", "STREAMS", "s", "$")

            t = threading.Thread(target=wait_for_entry)
            t.start()
            time.sleep(0.05)
            writer.cmd("XADD", "s", "1-0", "msg", "hi")
            t.join(timeout=2.0)

            self.assertEqual(result.get("reply"), [["s", [["1-0", ["msg", "hi"]]]]])
