# nc-watchd

Event-driven Nextcloud sync for headless Linux machines (servers, VMs, containers).

`nextcloudcmd`, the official command-line client, syncs once and exits, so on a machine
without a desktop it usually runs from cron, so changes show up minutes late, and every run walks every
folder. nc-watchd keeps `nextcloudcmd` as the sync engine, and decides **when** to run it and
**for which folder**:

- **remote changes** come from the server's [notify_push](https://github.com/nextcloud/notify_push)
  websocket. On a push, nc-watchd checks the etag of each configured folder and syncs only the
  ones that changed;
- **local changes** come from inotify;
- events are debounced (5 s of quiet, at most 60 s after the first one);
- different folders sync in parallel, and the same folder never runs twice at once;
- a full pass runs at start and every hour as a safety net.

Changes usually arrive within seconds, and idle folders cost nothing.

## Features from production use

- **Unavailable external storage.** If a folder lives on an SMB/external storage that went down,
  Nextcloud returns an empty etag or a 5xx error. `nextcloudcmd` would fail with
  `Server reported no ETag` and retry three times. nc-watchd checks the folder first, skips it
  (`DEFERRED` in the log) and checks it again later with a single request.
- **Gentle mode for fragile backends.** Per folder: bandwidth limits, number of parallel
  transfers, number of retries, a pause after a failed run, and a limit on how often a push
  triggers an etag check.
- **Selective sync that works.** In nextcloudcmd 3.11, `--unsyncedfolders` on an existing journal
  fails with "database is locked" and silently syncs **everything**. nc-watchd passes the option
  only on the first run, and after that writes the list straight into the journal.
- **Executable bits.** `nextcloudcmd` does not carry `+x`. After each sync, nc-watchd restores
  it from the git index of repositories inside the synced folder.
- **Live config.** Adding, changing or removing a folder takes effect when the config file is
  saved, with no restart.
- **No push, no problem.** Without notify_push on the server, nc-watchd runs on inotify and
  periodic full passes.

## Requirements

- Linux (inotify), Python ≥ 3.11, `nextcloudcmd` (package `nextcloud-desktop-cmd` on
  Debian/Ubuntu, `nextcloud-client` on Arch);
- `python3-websockets` (or `pip install websockets`) for push;
- notify_push on the server (optional, but it is what makes the sync instant).

## Setup

```sh
# credentials: ~/.netrc, shared with nextcloudcmd -n; use an app password
printf 'machine cloud.example.com login alice password APP-PASSWORD\n' >> ~/.netrc
chmod 600 ~/.netrc

install -Dm755 nc_watchd.py ~/.local/bin/nc-watchd      # or: pipx install .
mkdir -p ~/.config/nc-watchd
cp config.example.toml ~/.config/nc-watchd/config.toml  # edit accounts and roots
nc-watchd --check                                      # validate config and ~/.netrc
nc-watchd --once --dry-run                             # show nextcloudcmd command lines

cp nc-watchd.service ~/.config/systemd/user/
systemctl --user daemon-reload && systemctl --user enable --now nc-watchd
loginctl enable-linger "$USER"
journalctl --user -u nc-watchd -f
```

`nc-watchd --once` syncs every folder one time and exits, which is useful from cron as a
second safety net. It takes the lock exclusively and the daemon takes it shared, so the two
never sync the same journal at the same time.

## File links

A link like `https://cloud.example.com/f/1771854` carries only a file id. `--resolve` finds
the file on the server (WebDAV `SEARCH` by `oc:fileid`) and its copy in the local mirror:

```sh
nc-watchd --resolve https://cloud.example.com/f/1771854
# remote: home:/Docs/2026/report.pdf
# url: https://cloud.example.com/remote.php/dav/files/alice/Docs/2026/report.pdf
# local: /home/alice/cloud.example.com/Docs/2026/report.pdf
nc-watchd --resolve LINK --fetch /tmp/in   # download it if there is no local copy
```

Exit codes: 0 local copy found (or fetched), 3 not mirrored, 4 mirrored but not synced yet,
1 not found or no account for the host, 2 no file id in the link. `/f/<id>`,
`?fileid=<id>` and `/apps/files/files/<id>` links are understood.

## Configuration

See [`config.example.toml`](config.example.toml). An account is a server URL plus a local
base folder. A root (a synced folder) is a remote path plus optional settings: local folder,
selective-sync list, `down`/`up` limits in KB/s, `parallel`, `retries`, `pause`, `check`.

## Notes

- Sync is two-way, and deletions propagate both ways, as with any Nextcloud client.
- A large tree needs many inotify watches. When `fs.inotify.max_user_watches` runs out,
  nc-watchd logs a warning, and the folders left unwatched sync only on full passes.
- Two writers on one file, for example this machine and a desktop client, produce conflicted
  copies, just as with the desktop client.
- Tests: `python3 -m unittest discover tests`.

## License

MIT
