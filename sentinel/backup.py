import fcntl
import gzip
import os
import re
import sqlite3
import time
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from .storage import require_disk

DISK_FLOOR = 5 * 1024**3
CHUNK = 256 * 1024
KEEP = 7
COPY_TIMEOUT = 300
ARCHIVE = re.compile(r"sentinel-\d{8}-\d{6}\.db\.gz")


@contextmanager
def readonly(path):
    uri = Path(path).resolve(strict=True).as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=5)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA busy_timeout=5000")
        yield db


def copy_blocks(source, target, directory):
    while chunk := source.read(CHUNK):
        require_disk(directory, DISK_FLOOR + len(chunk))
        target.write(chunk)


def backup(source, directory, now=None):
    directory = Path(directory)
    if directory.is_symlink():
        raise ValueError("backup directory cannot be a symlink")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    require_disk(directory, DISK_FLOOR)
    now = now or datetime.now(timezone.utc)
    name = f"sentinel-{now.astimezone(timezone.utc):%Y%m%d-%H%M%S}.db.gz"
    target = directory / name
    with (directory / ".backup.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with TemporaryDirectory(dir=directory, prefix=".sentinel-backup-") as temporary:
            temp = Path(temporary)
            raw, compressed, unpacked = (temp / part for part in ("raw.db", "snapshot.gz", "verify.db"))
            deadline = time.monotonic() + COPY_TIMEOUT

            def progress(status, remaining, total):
                require_disk(directory, DISK_FLOOR + 2 * 1024**2)
                if time.monotonic() > deadline:
                    raise TimeoutError(f"online backup exceeded {COPY_TIMEOUT} seconds")

            with readonly(source) as src, closing(sqlite3.connect(raw)) as dst:
                # Pin one WAL snapshot across incremental copy steps. Otherwise
                # concurrent commits can repeatedly restart a large copy.
                if src.execute("PRAGMA journal_mode").fetchone()[0] == "wal":
                    src.execute("BEGIN")
                    src.execute("SELECT count(*) FROM sqlite_schema").fetchone()
                src.backup(dst, pages=128, progress=progress, sleep=0.1)
                dst.execute("PRAGMA journal_mode=DELETE")
            with raw.open("rb") as src, gzip.open(compressed, "wb", compresslevel=6) as dst:
                copy_blocks(src, dst, directory)
            raw.unlink()
            with gzip.open(compressed, "rb") as src, unpacked.open("wb") as dst:
                copy_blocks(src, dst, directory)
            with readonly(unpacked) as check:
                if check.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                    raise RuntimeError("decompressed backup failed integrity_check")
                if check.execute("PRAGMA foreign_key_check").fetchone() is not None:
                    raise RuntimeError("decompressed backup failed foreign_key_check")
            compressed.chmod(0o600)
            with compressed.open("rb") as file:
                os.fsync(file.fileno())
            os.link(compressed, target)  # Publish only after validation, without overwriting an existing backup.
            directory_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        files = sorted(path for path in directory.iterdir()
                       if ARCHIVE.fullmatch(path.name) and path.is_file() and not path.is_symlink())
        for expired in files[:-KEEP]:
            expired.unlink()
    return target
