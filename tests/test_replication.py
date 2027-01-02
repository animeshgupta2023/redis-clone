import time
import unittest

from tests.harness import RedisServer, RespError, encode_cmd


class TestReplication(unittest.TestCase):
    def test_info_replconf_psync_and_wait_standalone(self):
        with RedisServer() as srv, srv.client() as c:
            info = c.cmd("INFO", "replication")
            self.assertIn("role:master", info)
            self.assertIn("master_replid:", info)
            self.assertIn("master_repl_offset:0", info)

            self.assertEqual(c.cmd("REPLCONF", "listening-port", "6380"), "OK")
            self.assertEqual(c.cmd("REPLCONF", "capa", "psync2"), "OK")
            self.assertEqual(c.cmd("REPLCONF", "GETACK", "*"), ["REPLCONF", "ACK", "0"])
            with self.assertRaises(RespError):
                c.cmd("REPLCONF", "only_one")

            self.assertEqual(c.cmd("WAIT", "0", "100"), 0)
            self.assertEqual(c.cmd("WAIT", "1", "100"), 0)
            with self.assertRaises(RespError):
                c.cmd("WAIT", "1")

            with self.assertRaises(RespError):
                c.cmd("PSYNC", "?")

            # PSYNC returns +FULLRESYNC line followed by $<len>\r\n<raw-rdb-bytes> (no trailing CRLF)
            c.sock.sendall(encode_cmd("PSYNC", "?", "-1"))
            fullresync = c.rfile.readline().decode("utf-8")
            self.assertTrue(fullresync.startswith("+FULLRESYNC "))
            self.assertTrue(fullresync.endswith(" 0\r\n"))

            rdb_header = c.rfile.readline().decode("utf-8")
            self.assertTrue(rdb_header.startswith("$"))
            rdb_len = int(rdb_header[1:-2])
            rdb_bytes = c.rfile.read(rdb_len)
            self.assertEqual(len(rdb_bytes), rdb_len)
            self.assertTrue(rdb_bytes.startswith(b"REDIS"))

    def test_replica_handshake_propagation_and_wait(self):
        with RedisServer() as master:
            with RedisServer(["--replicaof", f"127.0.0.1 {master.port}"]) as replica:
                with replica.client() as rc:
                    self.assertIn("role:slave", rc.cmd("INFO", "replication"))

                with master.client() as mc:
                    self.assertEqual(mc.cmd("SET", "replicated", "yes"), "OK")
                    self.assertEqual(mc.cmd("WAIT", "1", "1000"), 1)
                    # Calling WAIT again with no new writes returns immediately
                    self.assertEqual(mc.cmd("WAIT", "1", "100"), 1)

                deadline = time.monotonic() + 1.0
                with replica.client() as rc:
                    while time.monotonic() < deadline:
                        if rc.cmd("GET", "replicated") == "yes":
                            break
                        time.sleep(0.02)
                    self.assertEqual(rc.cmd("GET", "replicated"), "yes")

    def test_replica_propagates_incr_new_key_and_lpop(self):
        with RedisServer() as master:
            with RedisServer(["--replicaof", f"127.0.0.1 {master.port}"]) as replica:
                # Confirm PSYNC handshake completed so master has registered the replica
                with replica.client() as rc:
                    self.assertIn("role:slave", rc.cmd("INFO", "replication"))

                with master.client() as mc:
                    self.assertEqual(mc.cmd("INCR", "counter"), 1)
                    self.assertEqual(mc.cmd("INCR", "counter"), 2)
                    self.assertEqual(mc.cmd("RPUSH", "jobs", "job1", "job2"), 2)
                    self.assertEqual(mc.cmd("LPOP", "jobs"), "job1")
                    self.assertEqual(mc.cmd("WAIT", "1", "1000"), 1)

                deadline = time.monotonic() + 1.0
                with replica.client() as rc:
                    while time.monotonic() < deadline:
                        if (
                            rc.cmd("GET", "counter") == "2"
                            and rc.cmd("LRANGE", "jobs", "0", "-1") == ["job2"]
                        ):
                            break
                        time.sleep(0.02)
                    self.assertEqual(rc.cmd("GET", "counter"), "2")
                    self.assertEqual(rc.cmd("LRANGE", "jobs", "0", "-1"), ["job2"])
