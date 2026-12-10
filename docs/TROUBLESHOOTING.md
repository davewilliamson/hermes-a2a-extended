# Troubleshooting

`a2a-async` loads inside the gateway, where Hermes injects the `truststore` package and caches
loaded plugin modules for the process lifetime. Most hard-to-diagnose failures trace back to one
of those two facts.

## Empty `✗ a2a-async error:` line in the logs

**Cause.** The gateway injects `truststore`, which replaces `ssl.SSLContext`; its
`get_ca_certs()` raises `NotImplementedError()` with an **empty** message. Any call to
`get_ca_certs()` in gateway-loaded code fails this way — and the empty message produces an empty
error line.

**Rule.** Never call `SSLContext.get_ca_certs()` in this plugin (or any gateway-loaded code).
Never evaluate side-effectful calls (e.g. `ctx.get_ca_certs()`) as *log-format arguments* — those
run at connect/init time even when the same call works in an isolated repro.

## Server handshake dies; every inbound client sees `ConnectionResetError`

**Cause.** `truststore` also breaks the *server-side* mTLS handshake: its `SSLContext` subclass
verifies peer certs against the OS trust store, which cannot validate the plugin's private CA.
The handshake fails (`SSLError`); a valid cert + token still gets a reset.

**Fix.** `wire.tls()` must instantiate from the pre-injection class
(`truststore._ssl_constants._original_SSLContext`) and set `verify_mode`/`minimum_version`/`options`
through the C descriptor, not the Python property (the injected subclass's setters recurse
infinitely → `RecursionError`). This works both with and without injection.

## `ConnectionResetError` instead of a clean 401/404/413 — but only on Linux

**Cause.** Rejecting a request without consuming its body leaves unread bytes in the socket; the
kernel turns the close into a TCP **RST**, which on Linux races the error response. macOS's
SSL-close timing masks it, so the macOS suite passes while ubuntu CI fails exactly those
mTLS-rejection tests.

**Fix.** Every rejection path must drain a bounded prefix of the body
(`min(Content-Length, 4 * MAX_BODY)`) before responding — the cap is deliberate, so oversized or
abusive bodies still reset.

## "Plugins never hot-reload" — my edit didn't take effect

A loaded plugin module is cached for the gateway's lifetime. Restart the gateway from a
**separate shell** (`launchctl kickstart -k gui/$(id -u)/ai.hermes.gateway` on macOS;
`systemctl --user restart hermes-gateway.service` on Linux) — the gateway cannot restart itself
from inside its own session.

## `ssl.SSLCertVerificationError: ... Missing Authority Key Identifier`

**Cause.** Strict OpenSSL 3 verification on Linux rejects certificates with missing X.509v3
extensions, even if the same certificates pass on macOS. This error points to a missing leaf AKI;
also check SKI and basic constraints on the CA and leaves.

**Fix.** Regenerate the certificate chain with the extensions in [Installation §2b](INSTALL.md#2b-v2--generate-certificates-and-configure-the-listener).
`scripts/gen_certs.py` emits them for loopback test certificates.

## Plugin copied but its tool never appears

**Cause.** User plugins are opt-in. The gateway skips unlisted plugins and logs
`not enabled in config`.

**Fix.** Add the plugin to `plugins.enabled` in the owning profile's `config.yaml` and restart
that profile's gateway.

## `PermissionError [Errno 13]` or `PID file race lost to another gateway instance. Exiting.`

**Cause.** On a headless systemd host, `HERMES_HOME` (normally `~/.hermes`) may be owned by the
wrong user, or stale `gateway.sock`, `gateway.pid`, or `gateway.lock` files may remain.

**Fix.** Stop the gateway service and confirm no instance is using that profile. Use `chown` to
correct ownership of the profile's `HERMES_HOME` and any affected files to the gateway service
user. Remove only confirmed stale single-instance files, then restart the service.

## Connect timeline (is it even reaching the server?)

- `Adapter.connect()` → `gate()` → `load_config_readonly()` → `Server.__init__` (TLS context +
  peer validation) → bind → `socket.getfqdn()`.
- A **~4 ms** reconnect failure means it died before `Server.__init__` completed (e.g. a
  `get_ca_certs()` call in `tls()`). A **~13 s** connect reached the `getfqdn()` stage and is
  healthy.

## Task settles but no wake arrives

The settlement and the wake are separate records, so read both before editing code:

```bash
sqlite3 -readonly ~/.hermes/a2a-async.sqlite3 \
  "SELECT substr(task,1,8), policy, settled, delivered, attempts FROM watch ORDER BY created DESC LIMIT 5;"
```

- `delivered=1` — the wake was admitted to the session. If no turn appeared, the session was busy
  and the wake ran at the next turn boundary; check the transcript for `[a2a-wake]`.
- `delivered=0` — claimed but not admitted. It is re-driven once after 60s; a second failure sets
  `delivered=-1` and logs `A2A watcher gave up on a wake it could not deliver`.
- `delivered=-1` — suppressed: no adapter owned the route, the wake seam was unavailable (older
  Hermes without `gateway.wake`), a policy of `notify`/`none`, or the hourly per-session wake quota.
- `settled` NULL with a rising `attempts` — the peer never reported a terminal state; the row
  settles locally as `TIMED_OUT` at `deadline_s`.
- No row at all — the calling session had no route when dispatch ran (`HERMES_SESSION_PLATFORM`
  empty), `watch.enabled` is false, or `wake: none` was passed.

A dispatch with `wait_s > 0` that already observed the terminal state settles in place and never
wakes, which is correct: the result is in the tool response.

## Where to look

- Startup log is **`~/.hermes/logs/gateway.log`** (`gateway.error.log` holds stderr; `gateway.info.log`
  is not the startup log). Check `grep -E "✓ a2a-async connected|Reconnect a2a-async error" gateway.log`.
- An isolated `Adapter.connect()` returning `True` while the gateway fails just means `truststore`
  is only injected in the gateway process — capture the real exception by adding a broad
  `except BaseException` that writes `type/str/repr/traceback` to a file and re-raises.
- Config lives at `platforms.a2a-async.extra`; a listener refusing to start usually means the
  policy gate (`approvals.mode` / `security.approval.transport` / `HERMES_YOLO_MODE`) or a peer
  validation (distinct fingerprints/tokens, `[0-9a-f]{64}` fingerprint shape).
