"""Partition files are deleted only for a drop that committed, in the database they belong to."""

import time

import pytest

from conftest import sql
from support.docker import compose, psql, sh

pytestmark = pytest.mark.skipif(
    sql("SHOW kafgres.storage_engine") != "segment",
    reason="engine B only: the table engine has no segment files",
)

OTHER_DB = "kafgres_other"


def broker_in(database, timeout_s=120):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        out = psql("SELECT datname FROM pg_stat_activity WHERE backend_type = 'kafgres_broker'")
        if out.returncode == 0 and out.stdout.strip() == database:
            return
        time.sleep(1)
    raise AssertionError(f"no broker in {database}")


def restart_in(database):
    if database == "postgres":
        sql("ALTER SYSTEM RESET kafgres.database")
    else:
        sql(f"ALTER SYSTEM SET kafgres.database = '{database}'")
    compose("restart", "postgres", timeout=180, check=True)
    broker_in(database)


def swept_or_kept(needle, timeout_s=60):
    """The log line the start-up sweep writes about `needle`."""
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        out = compose("logs", "--no-log-prefix", "--since", "3m", "postgres")
        lines = [line for line in out.stdout.splitlines() if needle in line]
        if lines:
            return lines[-1]
        time.sleep(1)
    raise AssertionError(f"nothing logged about {needle!r}")


def test_starting_against_another_database_keeps_the_log():
    topic = "wrong-database"
    sql(f"SELECT kafgres_drop_topic('{topic}')")
    sql(f"SELECT kafgres_create_topic('{topic}', 1)")
    for i in range(3):
        sql(f"SELECT kafgres_produce('{topic}', 'k', 'v{i}')")
    sql(f"DROP DATABASE IF EXISTS {OTHER_DB}")
    sql(f"CREATE DATABASE {OTHER_DB}")
    compose("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", OTHER_DB,
            "-c", "CREATE EXTENSION IF NOT EXISTS kafgres", check=True)
    try:
        restart_in(OTHER_DB)
        assert "Check kafgres.database" in swept_or_kept("neither lists nor is recorded")
    finally:
        restart_in("postgres")
    assert sql(f"SELECT count(*) FROM kafgres_read('{topic}', 0)") == "3"
    sql(f"DROP DATABASE {OTHER_DB}")
    sql(f"SELECT kafgres_drop_topic('{topic}')")


def test_only_this_databases_dropped_partitions_are_swept_at_start():
    """An unmarked directory may be another database's, or predate the mark."""
    topic, root = "swept", "$PGDATA/kafgres"
    sql(f"SELECT kafgres_drop_topic('{topic}')")
    sql(f"SELECT kafgres_create_topic('{topic}', 1)")
    tid = sql(f"SELECT topic_id FROM kafgres_topics WHERE name = '{topic}'")
    orphan, unmarked = f"{root}/1999999999", f"{root}/1999999998"
    made = sh(f"mkdir {orphan} {unmarked} && cp -r {root}/{tid}/0 {orphan}/0 && "
              f"cp -r {root}/{tid}/0 {unmarked}/0 && rm {unmarked}/0/.database && "
              f"touch -d '1 hour ago' {orphan}/0 {unmarked}/0 && "
              f"chown -R postgres:postgres {orphan} {unmarked}")
    assert made.returncode == 0, made.stderr
    compose("restart", "postgres", timeout=180, check=True)
    broker_in("postgres")
    assert "removing" in swept_or_kept("1999999999/0")
    assert sh(f"ls {orphan}").returncode != 0
    assert sh(f"ls {unmarked}/0").returncode == 0
    assert sh(f"ls {root}/{tid}/0").returncode == 0
    sh(f"rm -r {unmarked}")
    sql(f"SELECT kafgres_drop_topic('{topic}')")


def test_a_topic_cannot_be_dropped_in_a_prepared_transaction():
    topic = "prepared-drop"
    sql(f"SELECT kafgres_drop_topic('{topic}')")
    sql(f"SELECT kafgres_create_topic('{topic}', 1)")
    sql(f"SELECT kafgres_produce('{topic}', 'k', 'v')")
    out = compose("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "postgres", "-tA",
                  "-c", "BEGIN", "-c", f"SELECT kafgres_drop_topic('{topic}')",
                  "-c", "PREPARE TRANSACTION 'kafgres_drop'", "-c", "SELECT 1")
    assert "cannot be dropped in a prepared transaction" in out.stderr, out.stderr
    assert sql(f"SELECT count(*) FROM kafgres_read('{topic}', 0)") == "1"
    sql(f"SELECT kafgres_drop_topic('{topic}')")
