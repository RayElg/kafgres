"""Partition files are written and deleted only by the database they belong to, and deleted only
for a drop that committed."""

import time

import pytest
from kafka.admin import KafkaAdminClient, NewPartitions

from conftest import sql
from support.docker import compose, psql, sh

pytestmark = pytest.mark.skipif(
    sql("SHOW kafgres.storage_engine") != "segment",
    reason="engine B only: the table engine has no segment files",
)

OTHER_DB = "kafgres_other"
ROOT = "$PGDATA/kafgres"


def psql_in(database, statement):
    return compose("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", database,
                   "-v", "ON_ERROR_STOP=1", "-tAc", statement)


def ok_in(database, statement):
    out = psql_in(database, statement)
    assert out.returncode == 0, out.stderr
    return out.stdout.strip()


def new_topic(name, records=3):
    sql(f"SELECT kafgres_drop_topic('{name}')")
    sql(f"SELECT kafgres_create_topic('{name}', 1)")
    for i in range(records):
        sql(f"SELECT kafgres_produce('{name}', 'k', 'v{i}')")
    return int(sql(f"SELECT topic_id FROM kafgres_topics WHERE name = '{name}'"))


def values(name):
    return sql(f"SELECT string_agg(convert_from(value, 'UTF8'), ',' ORDER BY record_offset) "
               f"FROM kafgres_read('{name}', 0)")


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


def test_a_topic_in_another_database_cannot_take_over_a_log():
    """Every database numbers its topics from 1, so two databases reach the same id."""
    tid = new_topic("collide")
    sql(f"DROP DATABASE IF EXISTS {OTHER_DB}")
    sql(f"CREATE DATABASE {OTHER_DB}")
    ok_in(OTHER_DB, "CREATE EXTENSION kafgres")
    try:
        restart_in(OTHER_DB)
        deadline = time.time() + 60
        while ok_in(OTHER_DB, "SELECT to_regclass('kafgres_topics') IS NOT NULL") != "t":
            assert time.time() < deadline, "no kafgres tables in the other database"
            time.sleep(1)

        def refused():
            ok_in(OTHER_DB, f"SELECT setval('kafgres_topic_id_seq', {tid}, false)")
            out = psql_in(OTHER_DB, "SELECT kafgres_create_topic('theirs', 1)")
            assert out.returncode != 0 and "Check kafgres.database" in out.stderr, out.stderr
            assert ok_in(OTHER_DB, "SELECT count(*) FROM kafgres_topics WHERE name = 'theirs'") == "0"

        refused()
        restart_in("postgres")
        # The same with the broker in the right database: these are plain SQL sessions.
        refused()
        # A directory with no mark may belong to any database.
        assert sh(f"rm {ROOT}/{tid}/0/.database").returncode == 0
        refused()
        # The next id is free, and dropping that topic leaves the real one alone.
        ok_in(OTHER_DB, "SELECT setval('kafgres_topic_id_seq', 1900000000, false)")
        ok_in(OTHER_DB, "SELECT kafgres_create_topic('theirs', 1)")
        ok_in(OTHER_DB, "SELECT kafgres_drop_topic('theirs')")
        assert sh(f"ls {ROOT}/1900000000").returncode != 0
    finally:
        restart_in("postgres")
        sql(f"DROP DATABASE {OTHER_DB}")
    assert values("collide") == "v0,v1,v2"
    sql("SELECT kafgres_drop_topic('collide')")


def test_a_copy_of_the_database_leaves_the_originals_files_alone():
    """A copied catalog lists the original's topics under the same ids."""
    sql("ALTER SYSTEM SET kafgres.segment_bytes = 4096")
    sql("SELECT pg_reload_conf()")
    topic = "copied"
    tid = new_topic(topic, records=0)
    sql(f"SELECT kafgres_produce('{topic}', 'k', repeat('x', 3000)) FROM generate_series(1, 6)")
    sql(f"""UPDATE kafgres_topics SET config = '{{"retention.bytes": "1"}}' WHERE name = '{topic}'""")
    sql(f"DROP DATABASE IF EXISTS {OTHER_DB}")
    # As from before 0.4.0: the next start in the right database marks it.
    assert sh(f"rm {ROOT}/{tid}/0/.database").returncode == 0
    restart_in("postgres")
    assert sh(f"cat {ROOT}/{tid}/0/.database").returncode == 0
    try:
        # CREATE DATABASE needs nobody connected to its template.
        sql("ALTER SYSTEM SET kafgres.database = 'template1'")
        compose("restart", "postgres", timeout=180, check=True)
        deadline = time.time() + 120
        while (out := psql_in("template1", f"CREATE DATABASE {OTHER_DB} TEMPLATE postgres")).returncode:
            assert time.time() < deadline, out.stderr
            time.sleep(1)
        before = sh(f"cd {ROOT}/{tid}/0 && md5sum *.log").stdout
        assert len(before.splitlines()) > 1, before
        restart_in(OTHER_DB)

        out = psql_in(OTHER_DB, f"SELECT kafgres_produce('{topic}', 'k', 'theirs')")
        assert out.returncode != 0 and "belongs to another database" in out.stderr, out.stderr
        epoch = f"SELECT leader_epoch FROM kafgres_partition_offsets('{topic}')"
        assert ok_in(OTHER_DB, epoch) == ok_in("postgres", epoch), "the copy raised the epoch"
        ok_in(OTHER_DB, "SELECT kafgres_enforce_retention()")
        assert sh(f"cd {ROOT}/{tid}/0 && md5sum *.log").stdout == before
        ok_in(OTHER_DB, f"SELECT kafgres_drop_topic('{topic}')")
        assert sh(f"cd {ROOT}/{tid}/0 && md5sum *.log").stdout == before
    finally:
        sql("ALTER SYSTEM RESET kafgres.segment_bytes")
        restart_in("postgres")
        sql(f"DROP DATABASE IF EXISTS {OTHER_DB}")
        sql(f"SELECT kafgres_drop_topic('{topic}')")


def mark(tid, text):
    out = sh(f"cd {ROOT}/{tid}/0 && m=\"{text}\" && printf %s \"$m\" > .database")
    assert out.returncode == 0, out.stderr


def test_files_carried_through_pg_upgrade_stay_usable():
    """It changes the cluster's identifier."""
    tid = new_topic("carried", records=1)
    mark(tid, "1/5")
    sql("SELECT kafgres_produce('carried', 'k', 'after')")
    assert values("carried") == "v0,after"
    sql("SELECT kafgres_drop_topic('carried')")
    assert sh(f"ls {ROOT}/{tid}").returncode != 0


def test_a_dropped_databases_files_are_taken_over_only_by_a_start():
    """A start also raises the epoch and reconciles the log, which a mid-run takeover would skip (I5)."""
    tid = new_topic("orphaned", records=1)
    mark(tid, "$(cut -d/ -f1 .database)/4000000000")
    out = psql("SELECT kafgres_produce('orphaned', 'k', 'early')")
    assert out.returncode != 0 and "restart to take the files over" in out.stderr, out.stderr
    restart_in("postgres")
    deadline = time.time() + 60
    while (out := psql("SELECT kafgres_produce('orphaned', 'k', 'after')")).returncode:
        assert time.time() < deadline, out.stderr
        time.sleep(1)
    assert values("orphaned") == "v0,after"
    sql("SELECT kafgres_drop_topic('orphaned')")


def test_a_topic_grows_over_an_empty_directory_a_rollback_left():
    tid = new_topic("grown", records=1)
    try:
        assert sh(f"install -d -o postgres -g postgres -m 700 {ROOT}/{tid}/1").returncode == 0
        admin = KafkaAdminClient(bootstrap_servers="127.0.0.1:9092")
        try:
            admin.create_partitions({"grown": NewPartitions(2)})
        finally:
            admin.close()
        assert sh(f"cat {ROOT}/{tid}/1/.database").returncode == 0
    finally:
        sql("SELECT kafgres_drop_topic('grown')")


def test_a_new_topic_does_not_inherit_a_position_from_files_moved_away():
    """Positions are in memory the whole cluster shares, keyed by topic id."""
    tid = new_topic("moved")
    try:
        assert sh(f"mv {ROOT}/{tid} /tmp/moved-{tid}").returncode == 0
        sql(f"SELECT setval('kafgres_topic_id_seq', {tid}, false)")
        # Not a drop, which would clear the position too: DROP DATABASE does not.
        for table in ("kafgres_markers", "kafgres_partitions", "kafgres_topics"):
            sql(f"DELETE FROM {table} WHERE topic_id = {tid}")
        sql("SELECT kafgres_create_topic('fresh', 1)")
        assert sql("SELECT topic_id FROM kafgres_topics WHERE name = 'fresh'") == str(tid)
        assert sql("SELECT kafgres_produce('fresh', 'k', 'first')") == "0"
        assert values("fresh") == "first"
    finally:
        sql("SELECT kafgres_drop_topic('fresh')")
        sh(f"rm -r /tmp/moved-{tid}")
