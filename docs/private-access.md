# Reaching the desk from another device

The desk listens only on `127.0.0.1:8787`. There are two supported ways to reach
it from elsewhere. Both keep the desk itself loopback-only. Replace every
`<placeholder>` with your own value, and keep real hostnames, account names, keys
and logs out of this repository.

## 1. Loopback SSH forward (default)

Nothing to configure on the host. From your own machine:

```sh
ssh -N -L 8787:127.0.0.1:8787 <user>@<vps-host>
```

Then open `http://127.0.0.1:8787/` locally. The browser sees a loopback origin,
so reads and writes behave exactly as on the host. Close the tunnel when done.

## 2. Private HTTPS through an authenticating proxy (optional)

Use this when you want a normal HTTPS link on a phone without an SSH client. A
reverse proxy on the same host terminates HTTPS, signs the operator in, and
forwards to the desk on loopback. The desk then checks the account itself.

It is off unless both settings are present. The proxy must:

- run on the same host and connect to `127.0.0.1:8787`;
- keep the original `Host` header (for example `<desk-name>.<tailnet>.ts.net`);
- set the identity header to the signed-in account and drop any value the
  client sent for it.

Tailscale Serve meets all three for tailnet devices. Its identity header is
`Tailscale-User-Login`. Do not use Tailscale Funnel: Funnel traffic has no
identity header.

### Configure the web service

Add the settings to the web unit with a drop-in, not to the repository:

```sh
systemctl --user edit sentinel-web.service
```

```ini
[Service]
Environment=SENTINEL_PRIVATE_ORIGIN=https://<desk-name>.<tailnet>.ts.net
Environment=SENTINEL_PRIVATE_OWNER=<owner-login>
# Only for a proxy other than Tailscale Serve:
# Environment=SENTINEL_PRIVATE_IDENTITY_HEADER=X-Auth-Request-Email
```

`SENTINEL_PRIVATE_OWNER` accepts a comma-separated list. The web service
refuses to start if only one setting is present, if the origin is not
`https://`, or if the origin names a loopback host.

Then publish the desk on the tailnet:

```sh
tailscale serve --bg --https=443 http://127.0.0.1:8787
systemctl --user restart sentinel-web.service
```

### What the desk enforces

Requests that arrive under the private hostname are checked as follows:

| Request | Result |
| --- | --- |
| No identity header | 401 on every path, static files included |
| An account not in `SENTINEL_PRIVATE_OWNER` | 403 |
| Owner, read (`/`, `/api/snapshot`, `/api/stream`) | Allowed |
| Owner, write | Allowed only with `Origin` equal to `SENTINEL_PRIVATE_ORIGIN` and the `X-Sentinel-Action` header the desk sends |

A write from any other origin is refused. Loopback access is unchanged, and the
desk ignores the identity header on loopback requests.

If the proxy rewrites `Host` to `127.0.0.1:8787`, the identity check never runs
and writes are refused. Fix the proxy rather than loosening the desk.

### Rehearse before relying on it

```sh
.venv/bin/python scripts/private_access_rehearsal.py
```

This builds a disposable database and puts a throwaway TLS proxy that behaves
like Tailscale Serve in front of it. It then checks over HTTPS:

- owner access;
- a 401 for an unauthenticated caller;
- a 403 for a different account;
- a 401 for a forged identity header;
- live snapshot delivery over the event stream;
- a same-origin write landing in the disposable database;
- a 403 for a cross-origin write.

CI runs it on every pull request.

To check a real private setup, use a disposable instance, not the live desk:

1. Start the web process on a copy of the database, from a separate checkout and
   port, with its own `tailscale serve` path.
2. From the owner's device, load the page, confirm the badge reads Live, and
   save one setting change.
3. From a device signed in to a different tailnet account, confirm the page
   returns 403.
4. With the proxy stopped, confirm nothing answers on the private hostname.
5. Keep screenshots and command output in your private notes, not in this
   repository.
