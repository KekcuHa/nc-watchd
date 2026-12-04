import os
import sqlite3
import sys
import tempfile
import textwrap
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import nc_watchd as w  # noqa: E402


def write(d, name, text):
    p = os.path.join(d, name)
    with open(p, "w", encoding="utf-8") as f:
        f.write(textwrap.dedent(text))
    if name == "netrc":
        os.chmod(p, 0o600)
    return p


class ConfigTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.d = self.tmp.name
        self.netrc = write(self.d, "netrc", "machine cloud.example.com login alice password s3cret\n")

    def tearDown(self):
        self.tmp.cleanup()

    def cfg(self, text):
        return w.Config(write(self.d, "config.toml", text), netrc_file=self.netrc)

    def test_defaults_and_paths(self):
        c = self.cfg("""
            [accounts.home]
            url = "https://cloud.example.com/"
            local_base = "/data/cloud"
            [[roots]]
            account = "home"
            remote = "/Docs/"
            [[roots]]
            account = "home"
            remote = "/Docs/Keys"
            local = "/secure/keys"
        """)
        a = c.accounts["home"]
        self.assertEqual((a.url, a.user, a.password), ("https://cloud.example.com", "alice", "s3cret"))
        self.assertEqual([r.local for r in c.roots], ["/data/cloud/Docs", "/secure/keys"])
        self.assertEqual(c.daemon["workers"], 3)
        self.assertEqual(a.dav_url("/Docs/A B"),
                         "https://cloud.example.com/remote.php/dav/files/alice/Docs/A%20B")

    def test_errors(self):
        bad = {
            "unknown account": '[accounts.a]\nurl="https://cloud.example.com"\n[[roots]]\naccount="b"\nremote="/x"\n',
            "no netrc entry": '[accounts.a]\nurl="https://other.example.com"\n',
            "user mismatch": '[accounts.a]\nurl="https://cloud.example.com"\nuser="bob"\n',
            "unknown key": '[accounts.a]\nurl="https://cloud.example.com"\n[[roots]]\naccount="a"\nremote="/x"\nspeed=1\n',
            "duplicate": '[accounts.a]\nurl="https://cloud.example.com"\n[[roots]]\naccount="a"\nremote="/x"\n[[roots]]\naccount="a"\nremote="/x/"\n',
            "relative remote": '[accounts.a]\nurl="https://cloud.example.com"\n[[roots]]\naccount="a"\nremote="x"\n',
            "bad daemon key": '[daemon]\nworker=1\n[accounts.a]\nurl="https://cloud.example.com"\n',
        }
        for name, text in bad.items():
            with self.subTest(name), self.assertRaises(w.ConfigError):
                self.cfg(text)

    def test_unsynced_merge(self):
        lst = write(self.d, "u.list", "# comment\nSSL\nBig/\n\n")
        c = self.cfg(f"""
            [accounts.a]
            url = "https://cloud.example.com"
            [[roots]]
            account = "a"
            remote = "/IT"
            unsynced = ["Big", "Tmp/"]
            unsynced_file = "{lst}"
        """)
        self.assertEqual(c.roots[0].unsynced(), ["Big/", "SSL/", "Tmp/"])

    def test_nextcloudcmd_args(self):
        c = self.cfg("""
            [accounts.a]
            url = "https://cloud.example.com"
            local_base = "/m"
            [[roots]]
            account = "a"
            remote = "/Shared/Sec I"
            down = 1024
            parallel = 1
            retries = 1
            pause = 660
            check = 600
        """)
        argv, env = w.nextcloudcmd_args(c.roots[0], "nextcloudcmd", "/tmp/u")
        self.assertEqual(argv, ["nextcloudcmd", "--non-interactive", "--silent", "-n",
                                "--unsyncedfolders", "/tmp/u", "--downlimit", "1024",
                                "--max-sync-retries", "1", "--path", "/Shared/Sec I",
                                "/m/Shared/Sec I", "https://cloud.example.com"])
        self.assertEqual(env, {"OWNCLOUD_MAX_PARALLEL": "1"})

    def test_convert_mirror_list(self):
        ml = write(self.d, "mirror.list", """\
            # comment
            home|/Docs|~/.config/nc-sync/Docs.unsynced
            work|/Shared/Договоры/Секция I||down=1024,parallel=1,retries=1,pause=660,check=600
        """)
        text = w.convert_mirror_list(ml)
        self.assertIn("[accounts.home]", text)
        self.assertIn('remote = "/Shared/Договоры/Секция I"', text)
        self.assertIn("check = 600", text)
        text = text.replace("https://FILL-ME", "https://cloud.example.com")
        c = self.cfg(text)
        self.assertEqual(len(c.roots), 2)
        self.assertEqual(c.roots[1].opts["pause"], 660)


class SelectiveSyncTest(unittest.TestCase):
    def test_apply(self):
        with tempfile.TemporaryDirectory() as d:
            db = os.path.join(d, ".sync_abc.db")
            c = sqlite3.connect(db)
            c.execute("CREATE TABLE selectivesync (path VARCHAR(4096), type INTEGER)")
            c.execute("INSERT INTO selectivesync VALUES ('Keep/', 2)")
            c.commit()
            c.close()
            self.assertEqual(w.journal_of(d), db)
            self.assertTrue(w.apply_selective_sync(db, ["A/", "B/"]))
            self.assertFalse(w.apply_selective_sync(db, ["B/", "A/"]))
            rows = sorted(sqlite3.connect(db).execute("SELECT path, type FROM selectivesync"))
            self.assertEqual(rows, [("A/", 1), ("B/", 1), ("Keep/", 2)])


class RootOfTest(unittest.TestCase):
    def test_deepest_root_wins(self):
        with tempfile.TemporaryDirectory() as d:
            netrc = write(d, "netrc", "machine cloud.example.com login a password b\n")
            p = write(d, "c.toml", """
                [accounts.a]
                url = "https://cloud.example.com"
                local_base = "/m"
                [[roots]]
                account = "a"
                remote = "/IT"
                [[roots]]
                account = "a"
                remote = "/IT/SSL/KeePass"
                [[roots]]
                account = "a"
                remote = "/IT2"
            """)
            cfg = w.Config(p, netrc_file=netrc)
            dm = w.Daemon.__new__(w.Daemon)
            dm.by_depth = sorted(cfg.roots, key=lambda r: len(r.local), reverse=True)
            self.assertEqual(str(dm.root_of("/m/IT/SSL/KeePass/x.kdbx")), "a:/IT/SSL/KeePass")
            self.assertEqual(str(dm.root_of("/m/IT/SSL/cert.pem")), "a:/IT")
            self.assertEqual(str(dm.root_of("/m/IT2/f")), "a:/IT2")
            self.assertIsNone(dm.root_of("/m/ITX/f"))


class ResolveTest(unittest.TestCase):
    def test_parse_link(self):
        for link in ("https://cloud.example.com/f/1771854",
                     "https://cloud.example.com/index.php/f/1771854",
                     "https://cloud.example.com/apps/files/?dir=/A&fileid=1771854",
                     "https://cloud.example.com/apps/files/files/1771854?dir=/A&openfile=true"):
            self.assertEqual(w.parse_link(link), ("cloud.example.com", 1771854), link)
        self.assertIsNone(w.parse_link("https://cloud.example.com/s/AbCdEf"))

    def test_local_path(self):
        with tempfile.TemporaryDirectory() as d:
            netrc = write(d, "netrc", "machine cloud.example.com login alice password s3cret\n")
            c = w.Config(write(d, "config.toml", """
                [accounts.home]
                url = "https://cloud.example.com"
                local_base = "/m"
                [[roots]]
                account = "home"
                remote = "/IT"
                unsynced = ["SSL"]
                [[roots]]
                account = "home"
                remote = "/IT/Sub"
                local = "/elsewhere"
                """), netrc_file=netrc)
            a = c.accounts["home"]
            self.assertEqual(w.local_path(c, a, "/IT/x/y.pdf")[1], "/m/IT/x/y.pdf")
            self.assertEqual(w.local_path(c, a, "/IT/Sub/z.txt")[1], "/elsewhere/z.txt")
            self.assertEqual(w.local_path(c, a, "/IT")[1], "/m/IT")
            root, local = w.local_path(c, a, "/IT/SSL/key.pem")
            self.assertEqual((str(root), local), ("home:/IT", None))
            self.assertEqual(w.local_path(c, a, "/ITX/f"), (None, None))


if __name__ == "__main__":
    unittest.main()
