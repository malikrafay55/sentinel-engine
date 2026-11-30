import asyncio
import ipaddress
import json
import os
import re
import socket
import stat
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import uuid4

import aiohttp
import feedparser
from yarl import URL

from .models import utc_ms
from .paper import records, transaction
from .polling import bounded_body
from .radar_feeds import CORE, DEFAULT_MOVER_EXCLUSIONS, fetch_equity
from .sec import FILINGS, sec_headers
from .venues.base import VenueError

KINDS = {"rss_feed", "sec_edgar", "telegram", "webhook", "equity_watchlist", "mover_exclude", "llm_provider",
         "binance_demo", "alpaca_paper"}
SINGLETONS = {"sec_edgar", "telegram", "llm_provider", "binance_demo", "alpaca_paper"}
VENUE_KINDS = {"binance_demo", "alpaca_paper"}
VENUE_ENV = {"binance_demo": ("BINANCE_DEMO_API_KEY", "BINANCE_DEMO_API_SECRET"),
             "alpaca_paper": ("ALPACA_PAPER_API_KEY", "ALPACA_PAPER_API_SECRET")}
URL_KINDS = {"rss_feed", "webhook"}
SECRET_ENV = ("SEC_USER_AGENT", "TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID", "BINANCE_DEMO_API_KEY",
              "BINANCE_DEMO_API_SECRET", "ALPACA_PAPER_API_KEY", "ALPACA_PAPER_API_SECRET")
NAME = re.compile(r"[\w .,&()'’+\-–]{1,80}")
LLM_CONFIG_FIELDS = ("base_url", "model", "allow_local_gateway", "max_calls_per_hour", "timeout_sec")
LOOPBACK_GATEWAY = {"127.0.0.1", "localhost", "::1"}
URL_ERROR = "Use a public HTTP or HTTPS URL without embedded credentials."
OFFLINE_ERROR = "The endpoint did not respond successfully or is blocked."
INTEGRATION_LIMIT = 150


def public_address(text):
    try:
        address = ipaddress.ip_address(text)
    except ValueError:
        return False
    if isinstance(address, ipaddress.IPv6Address):
        if address.ipv4_mapped is not None:
            address = address.ipv4_mapped
        elif (address.is_site_local or address.teredo or address.sixtofour
              or address in ipaddress.ip_network("64:ff9b::/96")
              or address in ipaddress.ip_network("64:ff9b:1::/48")):
            return False
    return address.is_global and not (address.is_multicast or address.is_reserved
                                      or address.is_loopback or address.is_link_local
                                      or str(address) == "168.63.129.16")


def public_url(value, *, allow_local_gateway=False):
    if (not isinstance(value, str) or not 1 <= len(value) <= 2048
            or any(c.isspace() or ord(c) < 32 for c in value) or "\\" in value):
        raise ValueError(URL_ERROR)
    try:
        url = URL(value)
        host = (url.raw_host or "").rstrip(".").lower()
        port = url.port
        if (url.scheme not in {"http", "https"} or not host or port is None or not 1 <= port <= 65535
                or url.user is not None or url.password is not None or url.fragment or "%" in host or
                host.endswith((".localhost", ".local", ".internal", ".home.arpa"))):
            raise ValueError
        if allow_local_gateway is True and url.raw_host in LOOPBACK_GATEWAY:
            return url
        try:
            ipaddress.ip_address(host)
        except ValueError:
            # Some network stacks interpret noncanonical numeric hosts as
            # octal or abbreviated IPv4, bypassing a DNS resolver entirely.
            numeric = all(re.fullmatch(r"(?:[0-9]+|0x[0-9a-f]+)", part) for part in host.split("."))
            if "." not in host or numeric:
                raise ValueError
        else:
            if not public_address(host):
                raise ValueError
    except (ValueError, UnicodeError):
        raise ValueError(URL_ERROR) from None
    return url


def public_records(host, port):
    try:
        answers = socket.getaddrinfo(host, port, socket.AF_UNSPEC, socket.SOCK_STREAM)
    except OSError:
        raise ValueError("The endpoint host could not be resolved.") from None
    if not answers or any(not public_address(answer[4][0]) for answer in answers):
        raise ValueError(URL_ERROR)
    return answers


def validate_endpoint(value):
    url = public_url(value)
    public_records(url.raw_host, url.port)
    return str(url)


def llm_endpoint(value, allow_local_gateway):
    base = public_url(value, allow_local_gateway=allow_local_gateway)
    if base.query_string or "?" in value or "#" in value:
        raise ValueError("The AI base URL cannot contain a query or fragment.")
    return base.with_path(base.path.rstrip("/") + "/chat/completions")


class PublicResolver(aiohttp.abc.AbstractResolver):
    def __init__(self, allow_local_gateway=False):
        self.allow_local_gateway = allow_local_gateway

    async def resolve(self, host, port=0, family=socket.AF_UNSPEC):
        if self.allow_local_gateway is True and host == "localhost":
            return [{"hostname": host, "host": address, "port": port, "family": address_family,
                     "proto": socket.IPPROTO_TCP, "flags": socket.AI_NUMERICHOST}
                    for address, address_family in (("127.0.0.1", socket.AF_INET), ("::1", socket.AF_INET6))
                    if family in (socket.AF_UNSPEC, address_family)]
        try:
            answers = await asyncio.to_thread(public_records, host, port)
        except ValueError as error:
            raise OSError(str(error)) from None
        return [{"hostname": host, "host": entry[4][0], "port": port, "family": entry[0],
                 "proto": entry[2], "flags": socket.AI_NUMERICHOST}
                for entry in answers if family in (socket.AF_UNSPEC, entry[0])]

    async def close(self):
        pass


@asynccontextmanager
async def public_session(*, allow_local_gateway=False):
    connector = aiohttp.TCPConnector(resolver=PublicResolver(allow_local_gateway), use_dns_cache=False, force_close=True)
    async with aiohttp.ClientSession(connector=connector, trust_env=False,
                                    timeout=aiohttp.ClientTimeout(total=5)) as session:
        yield session


async def public_feed(session, value, validators=None, headers=None):
    url = public_url(value)
    async with asyncio.timeout(5):
        for _ in range(4):
            async with session.get(url, headers={**(headers or {}), **(validators or {})},
                                   allow_redirects=False) as response:
                location = response.headers.get("Location")
                if response.status in {301, 302, 303, 307, 308} and location:
                    destination = public_url(str(url.join(URL(location))))
                    if headers and destination.origin() != url.origin():
                        raise ValueError("The feed redirected outside its configured origin.")
                    url = destination
                    continue
                if response.status == 304:
                    return None, validators or {}
                response.raise_for_status()
                parsed = await asyncio.to_thread(feedparser.parse, await bounded_body(response))
                if not parsed.version:
                    raise ValueError("The response was not RSS or Atom.")
                tags = {key: response.headers[name] for key, name in
                        (("If-None-Match", "ETag"), ("If-Modified-Since", "Last-Modified"))
                        if name in response.headers}
                return parsed.entries, tags
        raise ValueError("The feed redirected too many times.")


async def webhook_ping(session, value, payload):
    async with session.post(public_url(value), json=payload, allow_redirects=False) as response:
        if not 200 <= response.status < 300:
            raise ValueError(OFFLINE_ERROR)


def secrets_path(database):
    return Path(database).parent / "secrets.json"


def read_secrets(path, *, strict=False):
    path = Path(path)
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(descriptor, encoding="utf-8") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600:
                raise ValueError("The integration secret file must be owned by the service and set to mode 0600.")
            result = json.load(stream)
            if not isinstance(result, dict) or any(not isinstance(entry, dict) for entry in result.values()):
                raise ValueError("The integration secret file is invalid.")
            return result
    except FileNotFoundError:
        return {}
    except (OSError, ValueError):
        if strict:
            raise ValueError("The owner-only integration secret file is unreadable or unsafe.") from None
        return {}


def write_secrets(path, values):
    path = Path(path)
    descriptor, name = tempfile.mkstemp(prefix=".secrets-", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            os.fchmod(stream.fileno(), 0o600)
            json.dump(values, stream, sort_keys=True, allow_nan=False)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        Path(name).unlink(missing_ok=True)


def legacy_env(path):
    # The engine inherits these from systemd. The web unit reads only these
    # three assignments when the service environment does not contain them.
    defaults = {}
    file = Path(path).parent.parent / ".env"
    try:
        fd = os.open(file, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, encoding="utf-8") as stream:
            info = os.fstat(stream.fileno())
            if stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and not (info.st_mode & 0o077):
                for line in stream.read(32_768).splitlines():
                    key, sep, value = line.strip().partition("=")
                    if sep and key in SECRET_ENV:
                        value = value.strip()
                        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
                            value = value[1:-1]
                        defaults[key] = value
    except (OSError, UnicodeError):
        pass
    defaults.update({key: os.environ[key] for key in SECRET_ENV if key in os.environ})
    return defaults


def mask_secret(value):
    return "••••" + value[-4:] if isinstance(value, str) and len(value) > 4 else ("••••" if value else None)


def row_config(row):
    return json.loads(row["config_json"])


def integration_rows(db, kind=None, *, enabled=False):
    return records(db, """
        SELECT * FROM integrations
        WHERE (? IS NULL OR kind=?) AND (?=0 OR enabled=1) ORDER BY kind,name,id
    """, (kind, kind, int(enabled)))


def credentials_for(row, secrets, env):
    config = row_config(row)
    saved = secrets.get(row["secret_key"])
    if saved is not None:
        return saved
    if config.get("_ignore_environment"):
        return {}
    if row["kind"] == "telegram":
        return {"token": env.get("TELEGRAM_BOT_TOKEN"), "chat_id": env.get("TELEGRAM_CHAT_ID")}
    if row["kind"] == "sec_edgar":
        return {"user_agent": env.get("SEC_USER_AGENT")}
    if row["kind"] in VENUE_ENV:
        key, secret = VENUE_ENV[row["kind"]]
        return {"api_key": env.get(key), "api_secret": env.get(secret)}
    return {}


def sec_identity(row, credentials):
    if credentials.get("contact_email"):
        value = (row_config(row).get("app_name") or "SentinelEngine/1.0") + " " + credentials["contact_email"]
        return sec_headers({"sec_user_agent": value}, environ={})
    value = credentials.get("user_agent")
    return sec_headers({"sec_user_agent": value}, environ={})


def configured(row, credentials):
    if row["kind"] == "llm_provider":
        config = row_config(row)
        ready = bool(config.get("model") and (credentials.get("api_key") or (
            config.get("allow_local_gateway") is True and URL(config["base_url"]).raw_host in LOOPBACK_GATEWAY)))
        return ready, "••••" if credentials.get("api_key") else None
    if row["kind"] == "telegram":
        value = credentials.get("token")
        from .telegram import Credentials

        valid = Credentials.from_values(value, credentials.get("chat_id")) is not None
        return valid, mask_secret(value) if valid else None
    if row["kind"] in VENUE_KINDS:
        ready = bool(credentials.get("api_key") and credentials.get("api_secret"))
        return ready, mask_secret(credentials.get("api_key")) if ready else None
    if row["kind"] == "sec_edgar":
        identity = sec_identity(row, credentials)
        return bool(identity), "••••@••••" if identity else None
    if row["kind"] in URL_KINDS:
        value = credentials.get("url")
        # The suffix of a URL can include a bearer token or other credential.
        return bool(value or row_config(row).get("url")), "••••" if value else None
    return bool(row_config(row).get("symbol")), None


def integration_view(row, secrets, env):
    config = row_config(row)
    is_configured, preview = configured(row, credentials_for(row, secrets, env))
    latest = row["last_status"]
    fields = LLM_CONFIG_FIELDS if row["kind"] == "llm_provider" else ("symbol", "app_name")
    return {"id": row["id"], "kind": row["kind"], "name": row["name"], "enabled": bool(row["enabled"]),
            "built_in": bool(config.get("_system_key")), "config": {k: config[k] for k in fields if k in config},
            "secret_configured": is_configured, "secret_preview": preview,
            "endpoint_configured": is_configured if row["kind"] in URL_KINDS else None,
            "last_status": latest or ("unconfigured" if not is_configured else None),
            "last_tested_ts_ms": row["last_tested_ts_ms"], "last_error": row["last_error"]}


def snapshot_integrations(db, path):
    safe_values, env = read_secrets(path), legacy_env(path)
    return [integration_view(row, safe_values, env) for row in integration_rows(db)]


def active_symbols(db, kind, fallback=()):
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='integrations'").fetchone():
        return set(fallback)
    rows = integration_rows(db, kind)
    if not rows and not db.execute("SELECT 1 FROM integrations WHERE kind<>'llm_provider' LIMIT 1").fetchone():
        return set(fallback)
    return {row_config(row)["symbol"] for row in rows if row["enabled"]}


def seed_defaults(db, config, now):
    defaults = [
        ("rss_feed", name, {"url": url}) for name, url in config.get("news", {}).get("feeds", {}).items()
    ] + [("sec_edgar", "SEC EDGAR 8-K", {"app_name": "SentinelEngine/1.0"}),
         ("telegram", "Telegram Alerts", {})]
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='venue_orders'").fetchone():
        defaults += [("binance_demo", "Binance Demo Trading", {}), ("alpaca_paper", "Alpaca Paper Trading", {})]
    defaults.extend(("equity_watchlist", symbol, {"symbol": symbol}) for symbol in CORE)
    exclusions = DEFAULT_MOVER_EXCLUSIONS | set(config.get("mover_exclude_symbols", ()))
    defaults.extend(("mover_exclude", symbol, {"symbol": symbol}) for symbol in sorted(exclusions))
    with transaction(db):
        keys = {row_config(row).get("_system_key") for row in integration_rows(db)}
        for kind, name, value in defaults:
            key = kind + ":" + name
            if key not in keys:
                db.execute("""
                    INSERT OR IGNORE INTO integrations(kind,name,enabled,config_json,created_ts_ms,updated_ts_ms)
                    VALUES (?,?,?,?,?,?)
                """, (kind, name, int(kind not in VENUE_KINDS), json.dumps({**value, "_system_key": key}), now, now))


def get_row(db, ident):
    result = records(db, "SELECT * FROM integrations WHERE id=?", (ident,))
    if not result:
        raise KeyError("Integration not found")
    return result[0]


def text_value(value, pattern, message):
    if not isinstance(value, str) or not pattern.fullmatch(value):
        raise ValueError(message)
    return value


def validate_change(payload, existing=None):
    allowed = {"kind", "name", "enabled", "config", "secret", "clear_secret"}
    if type(payload) is not dict or set(payload) - allowed or (existing and "kind" in payload):
        raise ValueError("Unexpected integration fields.")
    kind = existing["kind"] if existing else payload.get("kind")
    if not isinstance(kind, str) or kind not in KINDS or (not existing and kind in SINGLETONS):
        raise ValueError("Choose a supported integration type.")
    name = payload.get("name", existing["name"] if existing else "")
    name = text_value(name.strip() if isinstance(name, str) else name, NAME, "Enter a display name of up to 80 characters.")
    enabled = payload.get("enabled", bool(existing["enabled"]) if existing else True)
    clear = payload.get("clear_secret", False)
    if type(enabled) is not bool or type(clear) is not bool:
        raise ValueError("The enabled and clear fields must be true or false.")
    if clear and kind not in SINGLETONS | URL_KINDS:
        raise ValueError("This integration has no secret to clear.")
    config = row_config(existing) if existing else {}
    change = payload.get("config", {})
    if type(change) is not dict:
        raise ValueError("Expected a configuration object.")
    allowed_config = {"url"} if kind in URL_KINDS else {"app_name"} if kind == "sec_edgar" else (
        {"symbol"} if kind in {"equity_watchlist", "mover_exclude"} else set())
    if kind == "llm_provider":
        allowed_config = set(LLM_CONFIG_FIELDS) - {"timeout_sec"}
    if set(change) - allowed_config:
        raise ValueError("Unexpected configuration fields.")
    incoming = payload.get("secret")
    if incoming and clear:
        raise ValueError("Choose either a new secret or clear the existing secret.")
    new_secret = {}
    if kind in URL_KINDS:
        if incoming not in (None, "") and not isinstance(incoming, str):
            raise ValueError(URL_ERROR)
        proposed = incoming or change.get("url")
        if "url" in change and not isinstance(change["url"], str):
            raise ValueError(URL_ERROR)
        if proposed:
            if clear:
                raise ValueError("Choose either a new endpoint or clear the existing endpoint.")
            new_secret["url"] = validate_endpoint(proposed)
            config.pop("url", None)
        if not existing and not new_secret:
            raise ValueError("Enter an HTTP or HTTPS endpoint.")
        if clear:
            config.pop("url", None)
    elif kind == "llm_provider":
        config.update(change)
        allow_local = config.get("allow_local_gateway")
        model = config.get("model")
        cap = config.get("max_calls_per_hour")
        if type(allow_local) is not bool or type(cap) is not int or not 1 <= cap <= 60:
            raise ValueError("Choose a valid local gateway setting and an hourly cap from 1 to 60.")
        config["model"] = text_value(model, re.compile(r"[A-Za-z0-9._:/+@-]{0,120}"), "Enter a valid model name.")
        llm_endpoint(config.get("base_url"), allow_local)
        if incoming not in (None, ""):
            new_secret["api_key"] = text_value(incoming, re.compile(r"[!-~]{8,512}"), "Enter a valid API key.")
        if enabled and not model:
            raise ValueError("Enter a model name before enabling the AI Headline Filter.")
    elif kind == "telegram" and incoming not in (None, "", {}):
        if type(incoming) is not dict or set(incoming) - {"token", "chat_id"}:
            raise ValueError("Enter a valid bot token and chat ID.")
        if incoming.get("token"):
            new_secret["token"] = text_value(incoming["token"], re.compile(r"[0-9]{1,20}:[A-Za-z0-9_-]{8,150}"), "Enter a valid bot token.")
        if incoming.get("chat_id"):
            new_secret["chat_id"] = text_value(incoming["chat_id"], re.compile(r"(?:-?[0-9]{1,20}|@[A-Za-z0-9_]{1,64})"), "Enter a valid chat ID.")
    elif kind in VENUE_KINDS:
        if incoming not in (None, "", {}):
            if type(incoming) is not dict or set(incoming) - {"api_key", "api_secret"}:
                raise ValueError("Enter the demo API key and secret.")
            for field in ("api_key", "api_secret"):
                if incoming.get(field):
                    new_secret[field] = text_value(incoming[field], re.compile(r"[A-Za-z0-9_\-]{8,256}"),
                                                   "Enter a valid demo API key and secret.")
    elif kind == "sec_edgar":
        if "app_name" in change:
            config["app_name"] = text_value(change["app_name"], re.compile(r"[A-Za-z0-9][A-Za-z0-9 ._/-]{0,79}"), "Enter a valid SEC app name.")
        if incoming not in (None, "", {}):
            if type(incoming) is not dict or set(incoming) != {"contact_email"}:
                raise ValueError("Enter an SEC contact email.")
            new_secret["contact_email"] = text_value(incoming["contact_email"],
                re.compile(r"[^@\s]{1,64}@[^@\s]{1,85}\.[A-Za-z]{2,24}"), "Enter a valid SEC contact email.")
    else:
        if incoming not in (None, "", {}):
            raise ValueError("This integration has no secret.")
        if kind in {"equity_watchlist", "mover_exclude"}:
            value = change.get("symbol", config.get("symbol"))
            value = value.strip().upper() if isinstance(value, str) else value
            pattern = r"[A-Z][A-Z0-9.\-]{0,14}" if kind == "equity_watchlist" else r"[A-Z0-9]{2,20}USDT"
            config["symbol"] = text_value(value, re.compile(pattern), "Enter a valid symbol.")
    return kind, name, enabled, config, clear, new_secret


def make_adapter(kind, session, credentials):
    from .venues.alpaca_paper import AlpacaPaper
    from .venues.binance_demo import BinanceDemo

    cls = BinanceDemo if kind == "binance_demo" else AlpacaPaper
    return cls(session, credentials.get("api_key"), credentials.get("api_secret"))


def venue_adapters(db, secret_file, session):
    """Adapters for the enabled demo venues that have credentials. Never live hosts."""
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='venue_orders'").fetchone():
        return {}
    values, env = read_secrets(secret_file), legacy_env(secret_file)
    out = {}
    for kind in sorted(VENUE_KINDS):
        for row in integration_rows(db, kind, enabled=True):
            credentials = credentials_for(row, values, env)
            if configured(row, credentials)[0]:
                out[kind] = make_adapter(kind, session, credentials)
    return out


def audit_management(db, now, event, entity, ident, summary, details):
    db.execute("""
        INSERT INTO audit_log(ts_ms,actor,event_type,entity_type,entity_id,summary,details_json)
        VALUES (?,'USER',?,?,?,?,?)
    """, (now, event, entity, ident, summary, json.dumps(details, allow_nan=False)))


def edit_integration(db, path, op, ident, payload):
    from .desk import Conflict

    now = utc_ms()
    existing = get_row(db, ident) if op != "add" else None
    if op == "delete":
        if payload != {}:
            raise ValueError("Expected an empty request.")
        if existing["kind"] in SINGLETONS or row_config(existing).get("_system_key"):
            raise Conflict("Built-in integrations can be disabled from Settings.")
    else:
        kind, name, enabled, config, clear, new_secret = validate_change(payload, existing)
    with transaction(db):
        if existing and dict(get_row(db, ident)) != dict(existing):
            raise Conflict("The integration changed. Refresh and try again.")
        values = read_secrets(path, strict=True)
        env = legacy_env(path)
        if op == "delete":
            db.execute("DELETE FROM integrations WHERE id=?", (ident,))
            audit_management(db, now, "INTEGRATION_DELETED", "integration", ident, "Integration removed",
                             {"kind": existing["kind"]})
            result = {"deleted": True, "id": ident}
        else:
            if not existing and db.execute("SELECT count(*) FROM integrations").fetchone()[0] >= INTEGRATION_LIMIT:
                raise Conflict("The integration limit has been reached.")
            if db.execute("SELECT 1 FROM integrations WHERE kind=? AND name=? COLLATE NOCASE AND id IS NOT ?",
                          (kind, name, ident)).fetchone():
                raise Conflict("An integration with this name already exists.")
            symbol = config.get("symbol")
            if symbol and db.execute("""
                    SELECT 1 FROM integrations WHERE kind=? AND json_extract(config_json,'$.symbol')=? AND id IS NOT ?
                """, (kind, symbol, ident)).fetchone():
                raise Conflict("This symbol is already configured.")
            if new_secret:
                merged = credentials_for(existing, values, env) if existing else {}
                if kind == "sec_edgar":
                    merged = {}
                merged = {**merged, **new_secret}
                if kind == "telegram" and not (merged.get("chat_id") and merged.get("token")):
                    raise ValueError("Enter both the Telegram bot token and chat ID.")
                if kind in VENUE_KINDS and not (merged.get("api_key") and merged.get("api_secret")):
                    raise ValueError("Enter both the demo API key and secret.")
                reference = uuid4().hex
                values[reference] = merged
                config.pop("_ignore_environment", None)
            elif clear:
                reference = None
                config["_ignore_environment"] = True
            else:
                reference = existing["secret_key"] if existing else None
            if kind == "llm_provider":
                keys = [values.get(pointer, {}).get("api_key") for pointer in (reference, existing["secret_key"])]
                if any(key and key in value for key in keys for value in (name, config["base_url"], config["model"])):
                    raise ValueError("Enter the API key only in the password field.")
                local = config["allow_local_gateway"] and URL(config["base_url"]).raw_host in LOOPBACK_GATEWAY
                if enabled and not local and not values.get(reference, {}).get("api_key"):
                    raise ValueError("Save an API key before enabling the AI Headline Filter.")
            encoded = json.dumps(config, allow_nan=False)
            if op == "add":
                ident = db.execute("""
                    INSERT INTO integrations(kind,name,enabled,config_json,secret_key,created_ts_ms,updated_ts_ms)
                    VALUES (?,?,?,?,?,?,?)
                """, (kind, name, int(enabled), encoded, reference, now, now)).lastrowid
            else:
                changed_configuration = encoded != existing["config_json"] or reference != existing["secret_key"]
                db.execute("""
                    UPDATE integrations SET name=?,enabled=?,config_json=?,secret_key=?,updated_ts_ms=?,
                        last_status=CASE WHEN ? THEN NULL ELSE last_status END,
                        last_tested_ts_ms=CASE WHEN ? THEN NULL ELSE last_tested_ts_ms END,
                        last_error=CASE WHEN ? THEN NULL ELSE last_error END WHERE id=?
                """, (name, int(enabled), encoded, reference, now, changed_configuration, changed_configuration,
                      changed_configuration, ident))
            audit_management(db, now, "INTEGRATION_" + ("ADDED" if op == "add" else "UPDATED"),
                             "integration", ident, "Integration settings saved",
                             {"kind": kind, "enabled": enabled, "secret_updated": bool(new_secret), "secret_cleared": clear})
            if new_secret:
                write_secrets(path, values)
            result = integration_view(get_row(db, ident), values, env)
    if existing and existing["secret_key"] and (op == "delete" or new_secret or clear):
        # Remove superseded values only after the SQLite pointer is committed.
        with transaction(db):
            values = read_secrets(path, strict=True)
            key = existing["secret_key"]
            if key in values and not db.execute("SELECT 1 FROM integrations WHERE secret_key=?", (key,)).fetchone():
                del values[key]
                write_secrets(path, values)
    return result


async def test_connection(row, credentials, config):
    kind = row["kind"]
    public = row_config(row)
    if not configured(row, credentials)[0]:
        return "unconfigured", "Add the required credentials or endpoint first."
    if kind == "llm_provider":
        from .llm_triage import check_connection

        return await check_connection(public, credentials)
    try:
        async with public_session() as session:
            if kind == "rss_feed":
                await public_feed(session, credentials.get("url") or public["url"])
            elif kind == "sec_edgar":
                await public_feed(session, FILINGS, headers=sec_identity(row, credentials))
            elif kind == "telegram":
                url = "https://api.telegram.org/bot" + credentials["token"] + "/getMe"
                async with session.get(public_url(url), allow_redirects=False) as response:
                    if response.status != 200 or json.loads(await bounded_body(response)).get("ok") is not True:
                        raise ValueError(OFFLINE_ERROR)
            elif kind == "webhook":
                await webhook_ping(session, credentials["url"], {"event": "sentinel.connection_test", "paper": True})
            elif kind == "equity_watchlist":
                await fetch_equity(session, config["macro"]["urls"], public["symbol"])
            elif kind in VENUE_KINDS:
                adapter = make_adapter(kind, session, credentials)
                state = await adapter.test_connection()
                if kind == "binance_demo":
                    return "ok", f"Binance Demo connected. Virtual balance {state['balance_usdt']:,.2f} USDT."
                return "ok", f"Alpaca Paper connected. Paper equity ${state['equity']:,.2f}."
            else:
                return "ok", "The symbol is valid. It is muted when this entry is enabled."
    except VenueError as error:
        return "error", str(error)
    except (aiohttp.ClientError, OSError, TimeoutError, ValueError, KeyError, TypeError, AttributeError):
        return "error", OFFLINE_ERROR
    descriptions = {"telegram": "Telegram accepted the bot token. No chat message was sent.",
                    "webhook": "The webhook accepted a test ping.", "sec_edgar": "SEC accepted the contact identity."}
    return "ok", descriptions.get(kind, "Connection verified.")
