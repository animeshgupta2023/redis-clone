import time
import unittest

from tests.harness import RedisServer


class TestReplication(unittest.TestCase):
    def test_master_info_and_replica_propagation(self):
        with RedisServer() as master:
            with master.client() as mc:
                info = mc.cmd("INFO", "replication")
                self.assertIn("role:master", info)

            with RedisServer(["--replicaof", f"127.0.0.1 {master.port}"]) as replica:
                with replica.client() as rc:
                    info = rc.cmd("INFO", "replication")
                    self.assertIn("role:slave", info)

                with master.client() as mc:
                    self.assertEqual(mc.cmd("SET", "replicated", "yes"), "OK")
                    self.assertEqual(mc.cmd("WAIT", "1", "1000"), 1)

                deadline = time.monotonic() + 1.0
                with replica.client() as rc:
                    while time.monotonic() < deadline:
                        if rc.cmd("GET", "replicated") == "yes":
                            break
                        time.sleep(0.02)
                    self.assertEqual(rc.cmd("GET", "replicated"), "yes")
