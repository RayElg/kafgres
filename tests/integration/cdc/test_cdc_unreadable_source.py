"""A CDC source that its mapping's owner can no longer read, or that no longer has its name,
does not stop other mappings, and changes captured before that are still delivered."""

import time

import pytest
from support.docker import psql, query as sql

TOPIC, OTHER = "cdc-unreadable", "cdc-unrelated"


def must(statement):
    out = psql(statement)
    assert out.returncode == 0, out.stderr[-800:]
    return out.stdout.strip()


def add(name, source, topic):
    must(f"SELECT kafgres_add_mapping('{name}', 'public.{source}', '{topic}', "
         "$$new.val$$, $$new.id::text$$, NULL)")


def values(topic):
    return must("SELECT coalesce(string_agg(convert_from(value, 'UTF8'), ',' "
                f"ORDER BY record_offset), '') FROM kafgres_read('{topic}', 0)")


def errors():
    return must("SELECT coalesce(string_agg(error, '; '), '') FROM kafgres_cdc_errors")


def eventually(probe, wanted, timeout_s=30):
    deadline = time.time() + timeout_s
    while (got := probe()) != wanted:
        assert time.time() < deadline, f"wanted {wanted!r}, still {got!r}; errors: {errors()}"
        time.sleep(0.5)


def worker(interval_ms):
    must(f"ALTER SYSTEM SET kafgres.cdc_interval_ms = {interval_ms}")
    must("SELECT pg_reload_conf()")
    if not interval_ms:
        time.sleep(2)


def cleanup():
    sql("SELECT kafgres_cdc_drop_slot()")
    sql("DELETE FROM kafgres_cdc_mappings")
    sql("DELETE FROM kafgres_cdc_errors")
    sql("DROP TABLE IF EXISTS public.unr_src, public.unr_renamed, public.unr_other")
    sql("DROP OWNED BY cdc_carol; DROP ROLE cdc_carol")
    for topic in (TOPIC, OTHER):
        sql(f"SELECT kafgres_drop_topic('{topic}')")


@pytest.fixture(autouse=True)
def stage():
    worker(0)
    cleanup()
    for topic in (TOPIC, OTHER):
        must(f"SELECT kafgres_create_topic('{topic}', 1)")
    must("CREATE TABLE public.unr_src (id int primary key, val text)")
    must("CREATE TABLE public.unr_other (id int primary key, val text)")
    must("INSERT INTO public.unr_src VALUES (1, 'old')")
    must("CREATE ROLE cdc_carol")
    must("GRANT SELECT ON public.unr_src TO cdc_carol")
    add("carols", "unr_src", TOPIC)
    must("UPDATE kafgres_cdc_mappings SET owner = 'cdc_carol' WHERE mapping_name = 'carols'")
    add("unrelated", "unr_other", OTHER)
    assert must("SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'kafgres_cdc'") == "1"
    yield
    worker(0)
    cleanup()
    must("ALTER SYSTEM RESET kafgres.cdc_interval_ms")
    must("SELECT pg_reload_conf()")


def state():
    return must("SELECT state FROM kafgres_cdc_snapshots() WHERE mapping_name = 'carols'")


@pytest.mark.parametrize("on_error", ["skip", "stall"])
def test_a_refused_snapshot_stops_only_its_own_mapping(on_error):
    must(f"UPDATE kafgres_cdc_mappings SET on_error = '{on_error}' WHERE mapping_name = 'carols'")
    must("REVOKE SELECT ON public.unr_src FROM cdc_carol")
    must("SELECT kafgres_snapshot_mapping('carols')")
    must("INSERT INTO public.unr_other VALUES (1, 'through')")
    worker(200)
    eventually(lambda: values(OTHER), "through")

    if on_error == "skip":
        assert state() == "failed"
        assert "snapshot abandoned: permission denied" in errors()
        # The slot advances, so WAL is not retained.
        lag = ("SELECT confirmed_flush_lsn >= '{}'::pg_lsn FROM pg_replication_slots "
               "WHERE slot_name = 'kafgres_cdc'").format(must("SELECT pg_current_wal_lsn()"))
        must("INSERT INTO public.unr_other VALUES (2, 'more')")
        eventually(lambda: must(lag), "t")
        must("GRANT SELECT ON public.unr_src TO cdc_carol")
        must("SELECT kafgres_snapshot_mapping('carols')")
        eventually(lambda: values(TOPIC), "old")
    else:
        assert state() == "pending"
        must("INSERT INTO public.unr_src VALUES (2, 'new')")
        must("INSERT INTO public.unr_other VALUES (2, 'more')")
        eventually(lambda: values(OTHER), "through,more")
        assert values(TOPIC) == "", "a change overtook the snapshot it waits for"
        must("GRANT SELECT ON public.unr_src TO cdc_carol")
        # The snapshot reads both rows, then the held change replays.
        eventually(lambda: values(TOPIC), "old,new,new")
        assert values(OTHER) == "through,more", "a delivered change was repeated"
        assert errors() == ""


@pytest.mark.parametrize("change", ["ALTER TABLE public.unr_src RENAME TO unr_renamed",
                                    "DROP TABLE public.unr_src"])
def test_changes_captured_before_a_rename_or_drop_are_delivered(change):
    must("INSERT INTO public.unr_src VALUES (2, 'pending')")
    must(change)
    must("SELECT kafgres_cdc_drain()")
    assert (values(TOPIC), errors()) == ("pending", "")


def test_a_rename_does_not_get_around_a_revoked_grant():
    must("INSERT INTO public.unr_src VALUES (2, 'secret')")
    must("REVOKE SELECT ON public.unr_src FROM cdc_carol")
    must("ALTER TABLE public.unr_src RENAME TO unr_renamed")
    must("SELECT kafgres_cdc_drain()")
    assert values(TOPIC) == ""
    assert "permission denied" in errors()
