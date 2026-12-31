import hashlib
import unittest

from tests.harness import RedisServer, RespError


def sha256_hex(password: str) -> str:
    return hashlib.sha256(password.encode("utf-8")).hexdigest()


@unittest.skip("Enable each test as you implement the Authentication commands in src/main.cpp")
class TestAuthentication(unittest.TestCase):
    def test_acl_whoami_defaults_to_default(self):
        with RedisServer() as srv, srv.client() as c:
            self.assertEqual(c.cmd("ACL", "WHOAMI"), "default")

    def test_acl_getuser_default_initial(self):
        with RedisServer() as srv, srv.client() as c:
            res = c.cmd("ACL", "GETUSER", "default")
            self.assertEqual(res[0], "flags")
            self.assertIn("on", res[1])
            self.assertIn("nopass", res[1])
            self.assertEqual(res[2], "passwords")
            self.assertEqual(res[3], [])

    def test_acl_setuser_hashes_password(self):
        pw = "my-secret"
        with RedisServer() as srv, srv.client() as c:
            self.assertEqual(c.cmd("ACL", "SETUSER", "default", f">{pw}"), "OK")
            res = c.cmd("ACL", "GETUSER", "default")
            self.assertNotIn("nopass", res[1])
            self.assertEqual(res[3], [sha256_hex(pw)])

    def test_auth_and_noauth_isolation(self):
        pw = "hunter2"
        with RedisServer() as srv, srv.client() as c1, srv.client() as c2:
            c1.cmd("ACL", "SETUSER", "default", f">{pw}")

            with self.assertRaises(RespError) as ctx:
                c2.cmd("AUTH", "default", "wrong")
            self.assertIn("WRONGPASS", str(ctx.exception))

            with self.assertRaises(RespError) as ctx:
                c2.cmd("GET", "foo")
            self.assertIn("NOAUTH", str(ctx.exception))

            self.assertEqual(c2.cmd("AUTH", "default", pw), "OK")
            self.assertEqual(c2.cmd("SET", "foo", "bar"), "OK")
            self.assertEqual(c2.cmd("GET", "foo"), "bar")
