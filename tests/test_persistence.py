import tempfile
import unittest

from tests.harness import RedisServer


class TestPersistence(unittest.TestCase):
    def test_aof_append_and_replay_across_restart(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            args = ["--dir", tmpdir, "--appendonly", "yes", "--appendfsync", "always"]
            with RedisServer(args) as srv, srv.client() as c:
                self.assertEqual(c.cmd("SET", "persisted", "value"), "OK")

            with RedisServer(args) as srv, srv.client() as c:
                self.assertEqual(c.cmd("GET", "persisted"), "value")
