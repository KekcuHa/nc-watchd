#!/usr/bin/env python3
"""nc-watchd — event-driven Nextcloud sync for headless Linux: notify_push + inotify -> nextcloudcmd.

nextcloudcmd (the official command-line client) syncs once and exits. nc-watchd keeps it
running only when needed: it listens to the server's notify_push websocket for remote
changes and to inotify for local ones, debounces them and runs nextcloudcmd for the
affected sync root only. The sync engine itself is unchanged — nc-watchd decides WHEN
and WHICH root to sync.

Remote changes: on every notify_file of an account, PROPFIND Depth:0 on each root of that
account; roots whose folder etag changed are synced. Without notify_push on the server,
nc-watchd falls back to local events plus periodic full passes.
Local changes: inotify on every directory of every root; an event belongs to the deepest
root containing the path (nested roots have separate journals).
Safety net: a full pass of all roots at start and every `full_interval` seconds.

Different roots sync in parallel (up to `workers`), the same root never twice at a time.

Deferral: before a sync, PROPFIND on the root (Depth 0, then 1). An empty etag on the root
or on a subfolder, a 5xx or a timeout means an unavailable external storage: nextcloudcmd
would only fail with "Server reported no ETag" and retry. Such a root is DEFERRED and
re-checked after `defer` seconds with a single request.

Credentials: ~/.netrc only (the same file nextcloudcmd -n reads); never logged.
Config: TOML (see config.example.toml), re-read on write and on SIGHUP.
`--once` runs every root one time and exits (for cron); it takes the lock exclusively, the
daemon takes it shared per sync, so a cron pass and the daemon never meet on one journal.
`--resolve LINK` turns a file link (https://host/f/<fileid>) into its path on the server and
in the local mirror; `--fetch DIR` downloads a file that is not mirrored.
"""
import argparse
import asyncio
import base64
import ctypes
import ctypes.util
import fcntl
import fnmatch
import json
import netrc
import os
import re
import signal
import sqlite3
import struct
import subprocess
import sys
import tempfile
import time
import tomllib
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

VERSION = "0.1.1"

HOME = os.path.expanduser("~")
DEFAULT_CONFIG = os.path.join(os.environ.get("XDG_CONFIG_HOME", f"{HOME}/.config"),
                              "nc-watchd", "config.toml")

# Engine journals and temporary files: changes to them never trigger a sync.
DEFAULT_IGNORE = [".sync_*.db*", "._sync_*.db*", ".nextcloudsync.log", ".owncloudsync.log",
                  "*.~*", ".~lock.*", "*.swp", "*.swx", "*~", ".directory"]

DAEMON_DEFAULTS = {
    "debounce": 5.0,         # quiet time after the last event, s
    "max_delay": 60.0,       # never wait longer than this after the first event, s
    "remote_settle": 2.0,    # pause after a push before PROPFIND (pushes come in bursts), s
    "full_interval": 3600.0, # full pass of all roots every N s (0 = off; first one at start)
    "workers": 3,            # roots synced at the same time
    "defer": 1800.0,         # re-check a deferred root after N s
    "timeout": 25.0,         # PROPFIND timeout, s
    "ignore": [],            # extra file name globs to ignore
    "ignore_re": [],         # path regexes to ignore (e.g. '/\\.git(/|$)')
    "nextcloudcmd": "nextcloudcmd",
    "lock_file": f"{HOME}/.cache/nc-watchd.lock",
    "fix_exec": True,        # restore +x from the git index (nextcloudcmd drops it)
}
ROOT_NUM_OPTS = ("down", "up", "parallel", "retries", "pause", "check")

# ---------------------------------------------------------------- inotify (ctypes)
IN_MODIFY, IN_ATTRIB, IN_CLOSE_WRITE = 0x2, 0x4, 0x8
IN_MOVED_FROM, IN_MOVED_TO, IN_CREATE, IN_DELETE = 0x40, 0x80, 0x100, 0x200
IN_DELETE_SELF, IN_MOVE_SELF = 0x400, 0x800
IN_Q_OVERFLOW, IN_IGNORED, IN_ISDIR = 0x4000, 0x8000, 0x40000000
IN_ONLYDIR, IN_NONBLOCK, IN_CLOEXEC = 0x01000000, 0o4000, 0o2000000
WATCH_MASK = (IN_CLOSE_WRITE | IN_CREATE | IN_DELETE | IN_MOVED_FROM | IN_MOVED_TO
              | IN_DELETE_SELF | IN_MOVE_SELF | IN_ONLYDIR)


def log(*a):
    print(time.strftime("%F %T"), *a, flush=True)


class Inotify:
    def __init__(self):
        self._libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
        self.fd = self._libc.inotify_init1(IN_NONBLOCK | IN_CLOEXEC)
        if self.fd < 0:
            raise OSError(ctypes.get_errno(), "inotify_init1")
        self.wd2path = {}
        self.full = False  # hit fs.inotify.max_user_watches

    def add(self, path):
        wd = self._libc.inotify_add_watch(self.fd, os.fsencode(path), WATCH_MASK)
        if wd < 0:
            err = ctypes.get_errno()
            if err == 28 and not self.full:  # ENOSPC
                self.full = True
                log("WARNING inotify: fs.inotify.max_user_watches exhausted — some directories"
                    " are not watched, only full passes will pick them up")
            return
        self.wd2path[wd] = path

    def rm(self, wd):
        self._libc.inotify_rm_watch(self.fd, wd)  # IN_IGNORED removes wd from wd2path

    def add_tree(self, root, skip):
        for d, dirs, _ in os.walk(root):
            dirs[:] = [x for x in dirs if not skip(os.path.join(d, x))]
            self.add(d)

    def read(self):
        try:
            buf = os.read(self.fd, 1 << 16)
        except BlockingIOError:
            return
        i = 0
        while i < len(buf):
            wd, mask, _cookie, ln = struct.unpack_from("iIII", buf, i)
            name = buf[i + 16:i + 16 + ln].rstrip(b"\0")
            i += 16 + ln
            if mask & IN_Q_OVERFLOW:
                yield None, mask
                continue
            base = self.wd2path.get(wd)
            if mask & IN_IGNORED:
                self.wd2path.pop(wd, None)
                continue
            if base is None:
                continue
            yield (os.path.join(base, os.fsdecode(name)) if name else base), mask


# ---------------------------------------------------------------- config
class ConfigError(Exception):
    pass


def expand(p):
    return os.path.expanduser(p) if p else p


class Account:
    def __init__(self, name, d):
        if "url" not in d:
            raise ConfigError(f"account {name}: 'url' is required")
        self.name = name
        self.url = d["url"].rstrip("/")
        self.host = urllib.parse.urlsplit(self.url).hostname
        self.local_base = expand(d.get("local_base", f"~/{self.host}"))
        self.user_cfg = d.get("user")
        self.user = self.password = None
        self.user_id = None  # may differ from the login (e-mail, LDAP alias); used in DAV paths

    def load_credentials(self, netrc_file=None):
        """Login and password from ~/.netrc for the account host (as nextcloudcmd -n does)."""
        try:
            auth = netrc.netrc(netrc_file).authenticators(self.host)
        except (FileNotFoundError, netrc.NetrcParseError) as e:
            raise ConfigError(f"account {self.name}: ~/.netrc: {e}") from e
        if not auth:
            raise ConfigError(f"account {self.name}: no 'machine {self.host}' in ~/.netrc")
        login, _, password = auth
        if self.user_cfg and self.user_cfg != login:
            raise ConfigError(f"account {self.name}: user {self.user_cfg!r} differs from"
                              f" ~/.netrc login for {self.host} — nextcloudcmd -n would use the latter")
        self.user, self.password = login, password

    def key(self):
        return (self.url, self.local_base, self.user_cfg)

    def basic_auth(self):
        return "Basic " + base64.b64encode(f"{self.user}:{self.password}".encode()).decode()

    def resolve_user_id(self, timeout):
        """The DAV path needs the user id, which may differ from the login."""
        if self.user_id is None:
            req = urllib.request.Request(f"{self.url}/ocs/v2.php/cloud/user?format=json",
                                         headers={"OCS-APIRequest": "true",
                                                  "Authorization": self.basic_auth()})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                self.user_id = json.load(resp)["ocs"]["data"]["id"]
        return self.user_id

    def dav_url(self, remote):
        return (f"{self.url}/remote.php/dav/files/{urllib.parse.quote(self.user_id or self.user)}"
                f"{urllib.parse.quote(remote)}")


class Root:
    def __init__(self, account, d):
        remote = d.get("remote")
        if not remote or not remote.startswith("/"):
            raise ConfigError(f"root {d!r}: 'remote' must start with '/'")
        self.account = account
        self.remote = remote.rstrip("/") or "/"
        self.local = expand(d.get("local")) or account.local_base + (
            "" if self.remote == "/" else self.remote)
        self.local = self.local.rstrip("/")
        unsynced = list(d.get("unsynced", []))
        self.unsynced_file = expand(d.get("unsynced_file", ""))
        self.unsynced_list = unsynced
        self.opts = {}
        for k in ROOT_NUM_OPTS:
            if k in d:
                v = d[k]
                if not isinstance(v, (int, float)) or v < 0:
                    raise ConfigError(f"root {self.remote}: {k} must be a non-negative number")
                self.opts[k] = v
        unknown = set(d) - {"account", "remote", "local", "unsynced", "unsynced_file", *ROOT_NUM_OPTS}
        if unknown:
            raise ConfigError(f"root {self.remote}: unknown keys {sorted(unknown)}")
        # runtime state
        self.defer_until = 0.0   # deferred (storage without etag) until this moment
        self.last_check = 0.0    # last push-triggered etag check (for `check`)
        self.check_scheduled = False
        self.etag = None
        self.dirty = None        # reason, if a sync is due
        self.first_event = 0.0
        self.last_event = 0.0
        self.running = False
        self.events_during_run = 0
        self.echo_reruns = 0
        self.watched = False     # inotify tree set (the folder may not exist before 1st sync)

    def opt(self, key):
        return float(self.opts.get(key, 0))

    def unsynced(self):
        """Selective sync blacklist: folders relative to the root, each ending with '/'."""
        paths = list(self.unsynced_list)
        if self.unsynced_file:
            with open(self.unsynced_file, encoding="utf-8") as f:
                paths += [ln.strip() for ln in f if ln.strip() and not ln.startswith("#")]
        return sorted({p if p.endswith("/") else p + "/" for p in paths})

    def same_settings(self, other):
        return (self.local, self.unsynced_file, self.unsynced_list, self.opts) == (
            other.local, other.unsynced_file, other.unsynced_list, other.opts)

    def ident(self):
        return (self.account.name, self.remote)

    def __str__(self):
        return f"{self.account.name}:{self.remote}"


class Config:
    def __init__(self, path, netrc_file=None, need_credentials=True):
        self.path = os.path.abspath(path)
        try:
            with open(self.path, "rb") as f:
                d = tomllib.load(f)
        except tomllib.TOMLDecodeError as e:
            raise ConfigError(f"{self.path}: {e}") from e
        daemon = d.get("daemon", {})
        unknown = set(daemon) - set(DAEMON_DEFAULTS)
        if unknown:
            raise ConfigError(f"[daemon]: unknown keys {sorted(unknown)}")
        self.daemon = {**DAEMON_DEFAULTS, **daemon}
        self.daemon["lock_file"] = expand(self.daemon["lock_file"])
        self.accounts = {n: Account(n, a) for n, a in d.get("accounts", {}).items()}
        if not self.accounts:
            raise ConfigError("no [accounts.<name>] sections")
        if need_credentials:
            for a in self.accounts.values():
                a.load_credentials(netrc_file)
        self.roots, seen = [], set()
        for rd in d.get("roots", []):
            an = rd.get("account")
            if an not in self.accounts:
                raise ConfigError(f"root {rd.get('remote')}: unknown account {an!r}")
            r = Root(self.accounts[an], rd)
            if r.ident() in seen:
                raise ConfigError(f"root {r}: listed twice")
            seen.add(r.ident())
            self.roots.append(r)


def convert_mirror_list(path):
    """Old mirror.list (cloud|remote|unsynced-file|k=v,...) -> TOML roots section."""
    keys = {"down": "down", "up": "up", "parallel": "parallel", "retries": "retries",
            "pause": "pause", "check": "check"}
    out, accounts = [], []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.rstrip("\n")
            if not line.strip() or line.lstrip().startswith("#"):
                continue
            cloud, remote, unsynced, opts = (line.split("|") + ["", "", ""])[:4]
            if cloud not in accounts:
                accounts.append(cloud)
            out.append("[[roots]]")
            out.append(f"account = {json.dumps(cloud)}")
            out.append(f"remote = {json.dumps(remote, ensure_ascii=False)}")
            if unsynced:
                out.append(f"unsynced_file = {json.dumps(unsynced, ensure_ascii=False)}")
            for kv in filter(None, opts.strip().split(",")):
                k, _, v = kv.partition("=")
                if k not in keys:
                    raise ConfigError(f"unknown option {kv!r} in line {line!r}")
                out.append(f"{keys[k]} = {int(v) if v.isdigit() else float(v)}")
            out.append("")
    head = []
    for c in accounts:
        head += [f"[accounts.{c}]", 'url = "https://FILL-ME"', 'local_base = "~/FILL-ME"', ""]
    return "\n".join(head + out)


# ---------------------------------------------------------------- sync engine
def nextcloudcmd_args(root, cmd="nextcloudcmd", unsynced_file=None):
    """argv and extra env for one nextcloudcmd run of a root."""
    argv = [cmd, "--non-interactive", "--silent", "-n"]
    env = {}
    if unsynced_file:
        argv += ["--unsyncedfolders", unsynced_file]
    o = root.opts
    if o.get("down"):
        argv += ["--downlimit", str(int(o["down"]))]
    if o.get("up"):
        argv += ["--uplimit", str(int(o["up"]))]
    if "retries" in o:
        argv += ["--max-sync-retries", str(int(o["retries"]))]
    if o.get("parallel"):
        env["OWNCLOUD_MAX_PARALLEL"] = str(int(o["parallel"]))
    argv += ["--path", root.remote, root.local, root.account.url]
    return argv, env


def journal_of(local):
    try:
        return next((os.path.join(local, n) for n in sorted(os.listdir(local))
                     if n.startswith(".sync_") and n.endswith(".db")), None)
    except FileNotFoundError:
        return None


def apply_selective_sync(db, paths):
    """nextcloudcmd 3.11 bug: with an EXISTING journal, --unsyncedfolders fails on
    "database is locked" and the sync runs "NOT Using Selective Sync" — with no exclusions.
    So the option is used only on the first run; later the blacklist (type 1) is written
    straight into the journal. Returns True if the table changed."""
    c = sqlite3.connect(db, timeout=30)
    try:
        cur = sorted(r[0] for r in c.execute("SELECT path FROM selectivesync WHERE type=1"))
        if cur == sorted(paths):
            return False
        c.execute("DELETE FROM selectivesync WHERE type=1")
        c.executemany("INSERT INTO selectivesync VALUES (?, 1)", [(p,) for p in paths])
        c.commit()
        return True
    finally:
        c.close()


def run_nextcloudcmd(root, cfg, dry_run=False):
    """One sync of a root. Returns (rc, output tail)."""
    unsynced = root.unsynced()
    tmp = None
    if not dry_run:
        os.makedirs(root.local, exist_ok=True)
    db = journal_of(root.local)
    if unsynced and db is None:
        tmp = tempfile.NamedTemporaryFile("w", prefix="nc-watchd-unsynced.", delete=False)
        tmp.write("\n".join(unsynced) + "\n")
        tmp.close()
    argv, env = nextcloudcmd_args(root, cfg.daemon["nextcloudcmd"], tmp.name if tmp else None)
    try:
        if dry_run:
            log(f"[dry-run] {' '.join(argv)}" + (f" env {env}" if env else "")
                + (f" selective-sync {unsynced}" if unsynced else ""))
            return 0, ""
        if unsynced and db is not None and apply_selective_sync(db, unsynced):
            log(f"{root}: selective sync updated: {unsynced}")
        p = subprocess.run(argv, env={**os.environ, **env}, stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, text=True)
        return p.returncode, " | ".join(p.stdout.strip().splitlines()[-3:])
    finally:
        if tmp:
            os.unlink(tmp.name)


def fix_exec(local):
    """nextcloudcmd does not carry the executable bit: restore it from the git index."""
    for d, dirs, files in os.walk(local):
        if d.count("/") - local.count("/") >= 3:
            dirs[:] = []
        # ".git (conflicted copy …)": a history folder left by nextcloudcmd when .git became a file
        dirs[:] = [x for x in dirs if not x.startswith(".git (")]
        if ".git" in dirs:
            dirs.remove(".git")
        elif ".git" not in files:  # a .git file ("gitdir: …") also marks a work tree
            continue
        out = subprocess.run(["git", "-C", d, "ls-files", "-s", "-z"], capture_output=True).stdout
        for ent in out.split(b"\0"):
            if ent.startswith(b"100755"):
                f = os.path.join(d, os.fsdecode(ent.split(b"\t", 1)[1]))
                if os.path.isfile(f) and not os.access(f, os.X_OK):
                    os.chmod(f, os.stat(f).st_mode | 0o111)


def propfind(account, remote, depth, props, timeout):
    body = ('<?xml version="1.0"?><d:propfind xmlns:d="DAV:"><d:prop>' + props
            + '</d:prop></d:propfind>').encode()
    account.resolve_user_id(timeout)
    req = urllib.request.Request(account.dav_url(remote), data=body, method="PROPFIND", headers={
        "Depth": depth, "Content-Type": "application/xml", "Authorization": account.basic_auth()})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return ET.fromstring(resp.read())


def get_etag(root, timeout):
    el = propfind(root.account, root.remote, "0", "<d:getetag/>", timeout).find(".//{DAV:}getetag")
    return el.text if el is not None else None


def probe(root, timeout):
    """None if the root is healthy; otherwise the reason to defer (empty etag / 5xx / timeout)."""
    for depth in ("0", "1"):
        try:
            tree = propfind(root.account, root.remote, depth, "<d:getetag/><d:resourcetype/>", timeout)
        except urllib.error.HTTPError as e:
            if e.code >= 500:
                return f"HTTP {e.code} (Depth {depth})"
            raise
        except TimeoutError:  # an SMB backend hangs — defer at once, no retries
            return f"timeout {timeout:.0f} s (Depth {depth})"
        bad = []
        for rsp in tree.findall("{DAV:}response"):
            et = rsp.find(".//{DAV:}getetag")
            isdir = rsp.find(".//{DAV:}collection") is not None
            if isdir and (et is None or not (et.text or "").strip('"')):
                h = urllib.parse.unquote(rsp.find("{DAV:}href").text).rstrip("/")
                bad.append(h.rsplit("/", 1)[-1])
        if bad:
            return "empty etag: " + ", ".join(bad[:5])
    return None


def push_endpoint(account, timeout):
    """notify_push websocket URL from the server capabilities; None if the app is absent."""
    req = urllib.request.Request(f"{account.url}/ocs/v2.php/cloud/capabilities?format=json",
                                 headers={"OCS-APIRequest": "true",
                                          "Authorization": account.basic_auth()})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        caps = json.load(resp)["ocs"]["data"]["capabilities"]
    return (caps.get("notify_push") or {}).get("endpoints", {}).get("websocket")


# ---------------------------------------------------------------- file links
LINK_ID_RES = (re.compile(r"/f/(\d+)(?:[/?#]|$)"),         # https://host/f/123, /index.php/f/123
               re.compile(r"[?&](?:fileid|openfile)=(\d+)"),  # apps/files/?fileid=123
               re.compile(r"/apps/files/files/(\d+)"))       # apps/files/files/123?dir=...


def parse_link(link):
    """(host, fileid) of a Nextcloud file link; None if the link carries no file id."""
    u = urllib.parse.urlsplit(link.strip())
    rest = u.path + ("?" + u.query if u.query else "")
    for rx in LINK_ID_RES:
        m = rx.search(rest)
        if m:
            return u.hostname, int(m.group(1))
    return None


def find_by_fileid(account, fileid, timeout):
    """(remote path, is_dir) of a file id via WebDAV SEARCH; None if the user cannot see it."""
    uid = account.resolve_user_id(timeout)
    body = ('<?xml version="1.0"?><d:searchrequest xmlns:d="DAV:" xmlns:oc="http://owncloud.org/ns">'
            '<d:basicsearch><d:select><d:prop><d:resourcetype/></d:prop></d:select>'
            f'<d:from><d:scope><d:href>/files/{uid}</d:href><d:depth>infinity</d:depth></d:scope></d:from>'
            f'<d:where><d:eq><d:prop><oc:fileid/></d:prop><d:literal>{fileid}</d:literal></d:eq></d:where>'
            '</d:basicsearch></d:searchrequest>').encode()
    req = urllib.request.Request(f"{account.url}/remote.php/dav/", data=body, method="SEARCH",
                                 headers={"Content-Type": "text/xml",
                                          "Authorization": account.basic_auth()})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        tree = ET.fromstring(resp.read())
    prefix = urllib.parse.urlsplit(account.dav_url("/")).path.rstrip("/")
    for rsp in tree.findall("{DAV:}response"):
        href = urllib.parse.urlsplit(rsp.find("{DAV:}href").text).path
        if not href.startswith(prefix):
            continue
        remote = urllib.parse.unquote(href[len(prefix):]).rstrip("/") or "/"
        return remote, rsp.find(".//{DAV:}collection") is not None
    return None


def local_path(cfg, account, remote):
    """(root, local path) of a remote path in the mirror; (None, None) if not mirrored.
    The deepest root wins; a path inside an unsynced folder of that root is not mirrored."""
    best = None
    for r in cfg.roots:
        if r.account is not account:
            continue
        if r.remote == "/" or remote == r.remote or remote.startswith(r.remote + "/"):
            if best is None or len(r.remote) > len(best.remote):
                best = r
    if best is None:
        return None, None
    rel = remote[len(best.remote):].lstrip("/") if best.remote != "/" else remote.lstrip("/")
    try:
        unsynced = best.unsynced()
    except OSError:
        unsynced = []
    if any((rel + "/").startswith(u) for u in unsynced):
        return best, None
    return best, os.path.join(best.local, rel) if rel else best.local


def fetch(account, remote, dest_dir, timeout):
    """Download one file into dest_dir (atomically); returns the local path."""
    os.makedirs(dest_dir, exist_ok=True)
    dest = os.path.join(dest_dir, os.path.basename(remote))
    req = urllib.request.Request(account.dav_url(remote),
                                 headers={"Authorization": account.basic_auth()})
    fd, tmp = tempfile.mkstemp(dir=dest_dir, prefix=".nc-watchd-fetch.")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp, os.fdopen(fd, "wb") as f:
            while chunk := resp.read(1 << 20):
                f.write(chunk)
        umask = os.umask(0)
        os.umask(umask)
        os.chmod(tmp, 0o666 & ~umask)  # mkstemp creates 0600
        os.replace(tmp, dest)
    except BaseException:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise
    return dest


def resolve(cfg, link, fetch_dir=None, out=sys.stdout):
    """Print what a file link points to. rc: 0 found locally (or fetched), 3 not mirrored,
    4 mirrored but not on disk yet, 1 not found / no account for the host, 2 bad link."""
    parsed = parse_link(link)
    if not parsed:
        print(f"nc-watchd: no file id in {link!r}", file=sys.stderr)
        return 2
    host, fileid = parsed
    accounts = [a for a in cfg.accounts.values() if a.host == host]
    if not accounts:
        print(f"nc-watchd: no account for {host}", file=sys.stderr)
        return 1
    timeout = cfg.daemon["timeout"]
    for account in accounts:
        found = find_by_fileid(account, fileid, timeout)
        if found:
            break
    else:
        print(f"nc-watchd: file id {fileid} not found on {host}"
              " (deleted, or not shared with this user)", file=sys.stderr)
        return 1
    remote, is_dir = found
    root, local = local_path(cfg, account, remote)
    print(f"remote: {account.name}:{remote}{'/' if is_dir and remote != '/' else ''}", file=out)
    print(f"url: {account.dav_url(remote)}", file=out)
    if root is not None and local is None:
        print(f"local: - (excluded by unsynced in root {root})", file=out)
    elif local is not None:
        exists = os.path.exists(local)
        print(f"local: {local}" + ("" if exists else " (not synced yet)"), file=out)
        if exists:
            return 0
    else:
        print("local: - (not mirrored)", file=out)
    if fetch_dir and not is_dir:
        print(f"fetched: {fetch(account, remote, expand(fetch_dir), max(timeout, 300))}", file=out)
        return 0
    if fetch_dir:
        print("nc-watchd: --fetch downloads files only, this is a folder", file=sys.stderr)
    return 4 if local is not None else 3


def sync_once(root, cfg, dry_run=False, shared_lock=True):
    """Lock + nextcloudcmd + +x fix. Returns rc."""
    lock = cfg.daemon["lock_file"]
    os.makedirs(os.path.dirname(lock), exist_ok=True)
    with open(lock, "a") as lk:
        if shared_lock and not dry_run:
            fcntl.flock(lk, fcntl.LOCK_SH)  # wait for a --once pass (EX) to finish
        t = time.monotonic()
        rc, tail = run_nextcloudcmd(root, cfg, dry_run)
        if not dry_run:
            log(f"sync {root}: rc={rc} in {time.monotonic() - t:.1f} s" + (f" — {tail}" if rc else ""))
            if cfg.daemon["fix_exec"]:
                fix_exec(root.local)
    return rc


# ---------------------------------------------------------------- daemon
class Daemon:
    def __init__(self, cfg, dry_run=False):
        self.cfg = cfg
        self.dry_run = dry_run
        self.d = cfg.daemon
        self.accounts = dict(cfg.accounts)
        self.roots = cfg.roots
        self.by_depth = sorted(self.roots, key=lambda r: len(r.local), reverse=True)
        self.reload_due = None
        self.set_ignores()
        self.wake = asyncio.Event()
        self.active = set()  # sync worker tasks
        self.remote_pending = {}
        self.tasks = []
        self.ino = Inotify()

    def set_ignores(self):
        self.ignore_names = DEFAULT_IGNORE + list(self.d["ignore"])
        self.ignore_re = [re.compile(x) for x in self.d["ignore_re"]]

    # --- filters
    def skip(self, path):
        name = os.path.basename(path)
        if any(fnmatch.fnmatch(name, p) for p in self.ignore_names):
            return True
        return any(r.search(path) for r in self.ignore_re)

    def root_of(self, path):
        for r in self.by_depth:
            if path == r.local or path.startswith(r.local + "/"):
                return r
        return None

    def mark(self, root, why):
        now = time.monotonic()
        if root.running:
            root.events_during_run += 1
            return
        if root.dirty is None:
            root.dirty, root.first_event = why, now
        root.last_event = now
        self.wake.set()

    # --- config reload
    def request_reload(self, why):
        if self.reload_due is None:
            log(f"config: {why} — reloading")
        self.reload_due = time.monotonic() + 1  # collapse an editor's burst of writes
        self.wake.set()

    def reload_config(self):
        try:
            new = Config(self.cfg.path)
        except Exception as e:  # noqa: BLE001 — broken/missing file: keep running as is
            log(f"WARNING config not loaded ({e}) — keeping the previous one")
            return
        for name, a in new.accounts.items():
            old = self.accounts.get(name)
            if old is None:
                self.accounts[name] = a
                self.start_account(a)
                log(f"+ account {name}")
            elif old.key() != a.key():
                log(f"WARNING account {name} changed — restart nc-watchd to apply")
        for name in set(self.accounts) - set(new.accounts):
            log(f"WARNING account {name} removed — restart nc-watchd to apply")
        if (new.daemon["ignore"], new.daemon["ignore_re"]) != (self.d["ignore"], self.d["ignore_re"]):
            self.d["ignore"], self.d["ignore_re"] = new.daemon["ignore"], new.daemon["ignore_re"]
            self.set_ignores()
            log("config: ignore lists updated")
        if new.daemon != self.d:
            log("WARNING config: other [daemon] changes are applied on restart")
        old = {r.ident(): r for r in self.roots}
        roots, added, changed = [], [], False
        for n in new.roots:
            if n.account.name not in self.accounts:
                continue
            n.account = self.accounts[n.account.name]
            o = old.pop(n.ident(), None)
            if o is None or o.local != n.local:
                if o is not None:
                    old[n.ident()] = o  # local folder changed: drop the old one, add anew
                roots.append(n)
                added.append(n)
            else:
                if not o.same_settings(n):
                    log(f"~ {o}: settings changed")
                    o.unsynced_file, o.unsynced_list, o.opts = n.unsynced_file, n.unsynced_list, n.opts
                    changed = True
                    self.mark(o, "settings changed")
                roots.append(o)
        removed = list(old.values())
        if not (added or removed or changed):
            log("config: roots unchanged")
            return
        self.roots = roots
        self.by_depth = sorted(roots, key=lambda r: len(r.local), reverse=True)
        for r in removed:
            r.dirty = None
            for wd, path in list(self.ino.wd2path.items()):
                if (path == r.local or path.startswith(r.local + "/")) and self.root_of(path) is None:
                    self.ino.rm(wd)
            log(f"- root {r}")
        for r in added:
            if os.path.isdir(r.local):
                self.ino.add_tree(r.local, self.skip)
                r.watched = True
            log(f"+ root {r}")
            self.mark(r, "new root")
        log(f"config: {len(self.roots)} roots, inotify {len(self.ino.wd2path)} directories")

    # --- local events
    def on_inotify(self):
        for path, mask in self.ino.read():
            if path is None:
                log("inotify: queue overflow — syncing all roots")
                for r in self.roots:
                    self.mark(r, "inotify overflow")
                continue
            if path == self.cfg.path:
                self.request_reload("config written")
                continue
            if self.skip(path):
                continue
            r = self.root_of(path)
            if r is None:
                continue
            if mask & IN_ISDIR and mask & (IN_CREATE | IN_MOVED_TO):
                self.ino.add_tree(path, self.skip)
            self.mark(r, f"local {os.path.relpath(path, r.local)}")

    # --- remote events
    def defer(self, r, reason, why):
        """Defer a root with an unavailable storage: one retry after `defer`, no requests before."""
        r.defer_until = time.monotonic() + self.d["defer"]
        if not r.running:
            r.dirty, r.first_event, r.last_event = f"retry after deferral ({why})", 0.0, 0.0
        log(f"DEFERRED {r}: {reason} — storage unavailable, next check in"
            f" {self.d['defer'] / 60:.0f} min")
        self.wake.set()

    async def check_etags(self, account, why):
        for r in list(self.roots):
            now = time.monotonic()
            if r.account is not account or r.defer_until > now or r.running:
                continue
            if r.opt("check") and now - r.last_check < r.opt("check"):
                if not r.check_scheduled:  # do not lose the event: one etag check when due
                    r.check_scheduled = True
                    asyncio.get_running_loop().call_later(
                        r.last_check + r.opt("check") - now + 1, self.remote_pending[account.name].set)
                continue
            r.last_check, r.check_scheduled = now, False
            try:
                et = await asyncio.to_thread(get_etag, r, self.d["timeout"])
            except (urllib.error.HTTPError, TimeoutError) as e:
                if isinstance(e, TimeoutError) or e.code >= 500:  # storage down — do not hammer
                    self.defer(r, f"PROPFIND {e!r}", f"remote {why}")
                    continue
                log(f"PROPFIND {r}: {e!r} — syncing blind")
                self.mark(r, f"remote ({why}, etag unavailable)")
                continue
            except Exception as e:  # noqa: BLE001 — network: sync just in case
                log(f"PROPFIND {r}: {e!r} — syncing blind")
                self.mark(r, f"remote ({why}, etag unavailable)")
                continue
            if et != r.etag:
                if r.etag is not None:
                    self.mark(r, f"remote {why}")
                r.etag = et

    async def remote_checker(self, account):
        """Collapse a stream of notify_file (desktop clients send bursts) into rare PROPFINDs."""
        ev = self.remote_pending[account.name]
        while True:
            await ev.wait()
            await asyncio.sleep(self.d["remote_settle"])
            ev.clear()
            await self.check_etags(account, "notify_file")

    async def push_listener(self, account):
        import websockets  # optional at import time: --once and tests do not need it
        backoff, ws_url = 5, None
        while True:
            try:
                if ws_url is None:
                    ws_url = await asyncio.to_thread(push_endpoint, account, self.d["timeout"])
                    if ws_url is None:
                        log(f"push {account.name}: no notify_push on the server — local events"
                            " and full passes only")
                        return
                async with websockets.connect(ws_url, ping_interval=60) as ws:
                    await ws.send(account.user)
                    await ws.send(account.password)
                    ans = await ws.recv()
                    if ans != "authenticated":
                        raise RuntimeError(f"notify_push: {ans[:80]}")
                    log(f"push {account.name}: connected")
                    backoff = 5
                    await self.check_etags(account, "reconnect")  # missed while disconnected
                    async for msg in ws:
                        if msg.startswith("notify_file"):
                            self.remote_pending[account.name].set()
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                log(f"push {account.name}: {e!r}; reconnecting in {backoff} s")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 300)

    def start_account(self, account):
        self.remote_pending[account.name] = asyncio.Event()
        for coro in (self.push_listener(account), self.remote_checker(account),
                     self.check_etags(account, "start")):
            self.tasks.append(asyncio.create_task(coro))

    # --- sync
    async def run_one(self, r, why):
        if not self.dry_run:
            try:
                bad = await asyncio.to_thread(probe, r, self.d["timeout"])
            except Exception as e:  # noqa: BLE001 — network/4xx: let the engine decide
                bad = None
                log(f"probe {r}: {e!r}")
            was_deferred = r.defer_until > 0
            if bad:
                r.running = False
                self.defer(r, bad, why)
                return
            if was_deferred:
                r.defer_until = 0.0
                log(f"OK {r}: storage responds again — syncing")
        r.running = True
        log(f"-> {r}: {why}")
        try:
            rc = await asyncio.to_thread(sync_once, r, self.cfg, self.dry_run)
            if rc and r.opt("pause"):
                r.defer_until = time.monotonic() + r.opt("pause")
                log(f"WARNING {r}: rc={rc} — next run not before {r.opt('pause') / 60:.0f} min")
            if not self.dry_run:
                try:
                    r.etag = await asyncio.to_thread(get_etag, r, self.d["timeout"])  # own echo
                except Exception:  # noqa: BLE001
                    pass
        finally:
            r.running = False
        if not r.watched and os.path.isdir(r.local):  # folder created by the first sync
            self.ino.add_tree(r.local, self.skip)
            r.watched = True
            log(f"inotify: watching {r} after its first sync")
        # Events during a run are either the engine itself (downloads) or a writer that was
        # quick. Re-run: an empty run produces no events, so the chain converges; capped.
        if r.events_during_run:
            if r.echo_reruns < 3:
                r.echo_reruns += 1
                self.mark(r, f"{r.events_during_run} events during the run")
            else:
                log(f"WARNING {r}: events during 3 runs in a row — waiting for the next event")
                r.echo_reruns = 0
        else:
            r.echo_reruns = 0

    async def worker(self, r, why):
        try:
            await self.run_one(r, why)
        except Exception as e:  # noqa: BLE001 — one root must not bring the daemon down
            log(f"WARNING {r}: handler failed {e!r}")
        finally:
            r.running = False
            self.active.discard(asyncio.current_task())
            self.wake.set()

    async def scheduler(self):
        while True:
            self.wake.clear()
            now = time.monotonic()
            nearest = None
            if self.reload_due is not None:
                if self.reload_due <= now:
                    self.reload_due = None
                    self.reload_config()
                else:
                    nearest = self.reload_due
            for r in self.by_depth:
                if r.dirty is None or r.running:
                    continue
                due = min(r.last_event + self.d["debounce"], r.first_event + self.d["max_delay"])
                due = max(due, r.defer_until)
                if due <= now:
                    if len(self.active) >= self.d["workers"]:
                        continue  # a finishing worker wakes us
                    why, r.dirty = r.dirty, None
                    r.running, r.events_during_run = True, 0
                    self.active.add(asyncio.create_task(self.worker(r, why)))
                else:
                    nearest = due if nearest is None else min(nearest, due)
            timeout = None if nearest is None else max(0.1, nearest - time.monotonic())
            try:
                await asyncio.wait_for(self.wake.wait(), timeout)
            except asyncio.TimeoutError:
                pass

    async def full_pass_timer(self):
        while True:
            for r in self.roots:
                self.mark(r, "scheduled full pass")
            await asyncio.sleep(self.d["full_interval"])

    async def main(self):
        log(f"nc-watchd {VERSION}: {len(self.roots)} roots{' [dry-run]' if self.dry_run else ''}")
        t = time.monotonic()
        for r in self.roots:
            if os.path.isdir(r.local):
                self.ino.add_tree(r.local, self.skip)
                r.watched = True
            else:
                log(f"WARNING no folder {r.local} — push and full passes only")
        log(f"inotify: {len(self.ino.wd2path)} directories in {time.monotonic() - t:.1f} s")
        self.ino.add(os.path.dirname(self.cfg.path))  # catch rewrites of the config
        loop = asyncio.get_running_loop()
        loop.add_reader(self.ino.fd, self.on_inotify)
        loop.add_signal_handler(signal.SIGHUP, self.request_reload, "SIGHUP")
        for a in self.accounts.values():
            self.remote_pending[a.name] = asyncio.Event()
            await self.check_etags(a, "start")  # baseline etags
        self.tasks.append(asyncio.create_task(self.scheduler()))
        for a in self.accounts.values():
            self.tasks += [asyncio.create_task(self.push_listener(a)),
                           asyncio.create_task(self.remote_checker(a))]
        if self.d["full_interval"] > 0:
            self.tasks.append(asyncio.create_task(self.full_pass_timer()))
        while True:  # push listeners may end (no notify_push) — that is fine
            done, _ = await asyncio.wait(self.tasks, return_when=asyncio.FIRST_EXCEPTION)
            for t in done:
                self.tasks.remove(t)
                if t.exception():
                    raise t.exception()


def run_once(cfg, dry_run=False):
    """Every root one time, sequentially, under an exclusive lock (for cron)."""
    lock = cfg.daemon["lock_file"]
    os.makedirs(os.path.dirname(lock), exist_ok=True)
    with open(lock, "a") as lk:
        try:
            if not dry_run:
                fcntl.flock(lk, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            log("--once: a sync is running (daemon or another pass) — skipped")
            return 0
        rc = 0
        for r in cfg.roots:
            if not dry_run:
                try:
                    bad = probe(r, cfg.daemon["timeout"])
                except Exception as e:  # noqa: BLE001
                    bad = None
                    log(f"probe {r}: {e!r}")
                if bad:
                    log(f"DEFERRED {r}: {bad}")
                    rc = 1
                    continue
            if sync_once(r, cfg, dry_run, shared_lock=False):
                rc = 1
        return rc


def main(argv=None):
    ap = argparse.ArgumentParser(prog="nc-watchd", description=__doc__.split("\n")[0])
    ap.add_argument("-c", "--config", default=DEFAULT_CONFIG, help=f"default: {DEFAULT_CONFIG}")
    ap.add_argument("--dry-run", action="store_true",
                    help="do not sync, log decisions and the nextcloudcmd command lines")
    ap.add_argument("--once", action="store_true", help="sync every root once and exit (for cron)")
    ap.add_argument("--check", action="store_true", help="validate the config and ~/.netrc, then exit")
    ap.add_argument("--convert-mirror-list", metavar="FILE",
                    help="print a config skeleton converted from an old mirror.list")
    ap.add_argument("--resolve", metavar="LINK",
                    help="show the server path and the local copy of a file link (https://host/f/<id>)")
    ap.add_argument("--fetch", metavar="DIR",
                    help="with --resolve: download the file into DIR if there is no local copy")
    ap.add_argument("--version", action="version", version=VERSION)
    a = ap.parse_args(argv)
    if a.fetch and not a.resolve:
        ap.error("--fetch needs --resolve")
    if a.convert_mirror_list:
        print(convert_mirror_list(a.convert_mirror_list))
        return 0
    try:
        cfg = Config(a.config)
    except (ConfigError, FileNotFoundError) as e:
        print(f"nc-watchd: {e}", file=sys.stderr)
        return 2
    if a.check:
        for r in cfg.roots:
            argv_, env = nextcloudcmd_args(r, cfg.daemon["nextcloudcmd"])
            print(f"{r} -> {r.local}  unsynced={r.unsynced()}  {' '.join(argv_[4:-4])}"
                  + (f" {env}" if env else ""))
        print(f"ok: {len(cfg.accounts)} accounts, {len(cfg.roots)} roots")
        return 0
    if a.resolve:
        try:
            return resolve(cfg, a.resolve, a.fetch)
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            print(f"nc-watchd: {e}", file=sys.stderr)
            return 1
    if a.once:
        return run_once(cfg, a.dry_run)
    try:
        asyncio.run(Daemon(cfg, a.dry_run).main())
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
