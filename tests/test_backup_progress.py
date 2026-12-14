import gzip
import sqlite3
from contextlib import closing

import pytest

from sentinel import backup


def test_concurrent_commit_during_copy(tmp_path, monkeypatch):
    source = tmp_path / "source.db"
    with closing(sqlite3.connect(source, isolation_level=None)) as writer:
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("CREATE TABLE t (v BLOB)")
        writer.execute("INSERT INTO t VALUES(zeroblob(2000000))")
        commits = []

        def check_space(directory, minimum):
            if minimum == backup.DISK_FLOOR + 2 * 1024**2 and not commits:
                writer.execute("INSERT INTO t VALUES(1)")
                commits.append(True)

        monkeypatch.setattr(backup, "require_disk", check_space)
        archive = backup.backup(source, tmp_path / "backups")
        assert commits and writer.execute("SELECT count(*) FROM t").fetchone() == (2,)
        restored = tmp_path / "restored.db"
        restored.write_bytes(gzip.decompress(archive.read_bytes()))
        with closing(sqlite3.connect(restored)) as db:
            assert db.execute("SELECT count(*) FROM t").fetchone() == (1,)


def test_timeout_does_not_publish(tmp_path, monkeypatch):
    source = tmp_path / "source.db"
    with closing(sqlite3.connect(source)) as db:
        db.execute("CREATE TABLE t (v)")
    monkeypatch.setattr(backup, "COPY_TIMEOUT", -1)
    monkeypatch.setattr(backup, "require_disk", lambda *args: None)
    with pytest.raises(TimeoutError):
        backup.backup(source, tmp_path / "backups")
    assert not list(tmp_path.rglob("*.gz"))
