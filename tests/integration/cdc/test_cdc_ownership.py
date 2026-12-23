"""Who a CDC mapping belongs to, and whose privileges and names it is checked with."""

import subprocess
import time

import pytest
from support.docker import REPO, psql, query as sql

TOPIC = "cdc-ownership"
ROLES = ("cdc_alice", "cdc_bob")
FUNCTIONS = (
    "kafgres_add_mapping(text, text, text, text, text, text)",
    "kafgres_remove_mapping(text)",
    "kafgres_snapshot_mapping(text)",
    "kafgres_cdc_create_slot()",
)


def must(statement):
    out = psql(statement)
    assert out.returncode == 0, out.stderr[-800:]
    return out.stdout.strip()


def as_role(role, statement):
    return subprocess.run(
        ["docker", "compose", "exec", "-T", "postgres", "psql", "-U", role, "-d", "postgres",
         "-v", "ON_ERROR_STOP=1", "-tAc", statement],
        capture_output=True, text=True, timeout=60, cwd=REPO)


def add(name, value="new.val", source="public.own_src", key="new.id::text"):
    return (f"SELECT kafgres_add_mapping('{name}', '{source}', '{TOPIC}', "
            f"$${value}$$, $${key}$$, NULL)")


def owner_of(name):
    return must(f"SELECT owner FROM kafgres_cdc_mappings WHERE mapping_name = '{name}'")


def slots():
    return must("SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'kafgres_cdc'")


def records():
    return int(must(f"SELECT coalesce(sum(offset_span), 0) FROM kafgres_partition_offsets('{TOPIC}')"))


def cleanup():
    sql("SELECT kafgres_cdc_drop_slot()")
    sql("DELETE FROM kafgres_cdc_mappings")
    sql("DELETE FROM kafgres_cdc_errors")
    sql("DROP TABLE IF EXISTS public.own_src, public.own_secret CASCADE")
    sql("DROP SCHEMA IF EXISTS own_s CASCADE")
    for role in ROLES:
        # One psql -c string is one transaction, so an absent role undoes nothing else.
        sql(f"DROP OWNED BY {role}; DROP ROLE {role}")
    sql(f"SELECT kafgres_drop_topic('{TOPIC}')")


@pytest.fixture(autouse=True)
def stage():
    """The worker is stopped, so that the test alone creates the slot and drains it."""
    must("ALTER SYSTEM SET kafgres.cdc_interval_ms = 0")
    must("SELECT pg_reload_conf()")
    time.sleep(2)
    cleanup()
    must(f"SELECT kafgres_create_topic('{TOPIC}', 1)")
    must("CREATE TABLE public.own_src (id int primary key, val text)")
    must("CREATE TABLE public.own_secret (s text)")
    for role in ROLES:
        must(f"CREATE ROLE {role} LOGIN REPLICATION")
        for fn in FUNCTIONS:
            must(f"GRANT EXECUTE ON FUNCTION {fn} TO {role}")
        must(f"GRANT SELECT ON kafgres_topics, public.own_src TO {role}")
    yield
    cleanup()
    must("ALTER SYSTEM RESET kafgres.cdc_interval_ms")
    must("SELECT pg_reload_conf()")


def test_a_documented_role_creates_the_slot_beside_anothers_mapping():
    must(add("theirs"))
    must("SELECT kafgres_cdc_drop_slot()")
    out = as_role("cdc_alice", add("mine"))
    assert out.returncode == 0, out.stderr
    assert "WARNING" not in out.stderr, out.stderr
    assert slots() == "1"
    assert owner_of("mine") == "cdc_alice"

    must("SELECT kafgres_cdc_drop_slot()")
    out = as_role("cdc_alice", "SELECT kafgres_cdc_create_slot()")
    assert out.returncode == 0 and out.stdout.strip() == "t", out.stderr
    assert slots() == "1"


def test_create_slot_writes_the_real_table_whatever_the_callers_search_path():
    """It writes as a superuser, so a caller's table must not be able to stand in."""
    must(add("theirs"))
    must("SELECT kafgres_cdc_drop_slot()")
    must("CREATE SCHEMA own_s AUTHORIZATION cdc_alice")
    out = as_role("cdc_alice", """
        CREATE TABLE own_s.kafgres_cdc_mappings (enabled bool, delivered_lsn pg_lsn, delivered_seq bigint);
        INSERT INTO own_s.kafgres_cdc_mappings VALUES (true, '0/1', 1)""")
    assert out.returncode == 0, out.stderr
    out = as_role("cdc_alice", "SET search_path = own_s, public; SELECT kafgres_cdc_create_slot()")
    assert out.returncode == 0, out.stderr
    assert must("SELECT delivered_seq FROM own_s.kafgres_cdc_mappings") == "1"


def test_two_roles_creating_one_mapping_do_not_overwrite_each_other():
    must(add("other"))  # the slot exists, so neither call waits to create it
    first = subprocess.Popen(
        ["docker", "compose", "exec", "-T", "postgres", "psql", "-U", "cdc_bob", "-d", "postgres",
         "-c", "BEGIN", "-c", add("shared", "'bob'"), "-c", "SELECT pg_sleep(5)", "-c", "COMMIT"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, cwd=REPO)
    try:
        deadline = time.monotonic() + 20
        while must("SELECT count(*) FROM pg_stat_activity WHERE usename = 'cdc_bob' "
                   "AND query LIKE '%pg_sleep%'") == "0":
            assert time.monotonic() < deadline, "bob never reached the sleep"
            time.sleep(0.1)
        # Bob's row is not visible to alice's check, and her insert waits on it.
        out = as_role("cdc_alice", add("shared", "'alice'"))
    finally:
        _, err = first.communicate(timeout=30)
    assert first.returncode == 0, err
    assert out.returncode != 0, "alice's definition was accepted"
    assert "another session" in out.stderr, out.stderr
    assert owner_of("shared") == "cdc_bob"
    assert must("SELECT value_expr FROM kafgres_cdc_mappings WHERE mapping_name = 'shared'") == "'bob'"


def test_a_superuser_edit_keeps_the_owner_and_is_checked_as_that_owner():
    assert as_role("cdc_alice", add("m")).returncode == 0
    must(add("m", "new.val || '!'"))
    assert owner_of("m") == "cdc_alice"
    assert as_role("cdc_alice", add("m")).returncode == 0, "the owner was locked out"

    out = psql(add("m", "(SELECT s FROM public.own_secret LIMIT 1)"))
    assert out.returncode != 0 and "permission denied" in out.stderr, out.stderr

    # One with no owner has nobody to keep.
    must("UPDATE kafgres_cdc_mappings SET owner = NULL WHERE mapping_name = 'm'")
    must(add("m"))
    assert owner_of("m") == "postgres"


def test_an_unqualified_source_is_in_public_and_names_resolve_as_in_the_worker():
    must("CREATE FUNCTION public.own_shout(t text) RETURNS text LANGUAGE sql AS $$ SELECT upper(t) $$")
    must("CREATE SCHEMA own_s")
    must("CREATE FUNCTION own_s.own_hidden(t text) RETURNS text LANGUAGE sql AS $$ SELECT t $$")
    must("GRANT USAGE ON SCHEMA own_s TO cdc_alice")
    try:
        out = as_role("cdc_alice", add("m", "own_shout(new.val)", source="own_src"))
        assert out.returncode == 0, out.stderr
        must("INSERT INTO public.own_src VALUES (1, 'x')")
        must("SELECT kafgres_cdc_drain()")
        assert records() == 1, must("SELECT string_agg(error, '; ') FROM kafgres_cdc_errors")

        # The worker does not have this path, so accepting it would dead-letter every change.
        out = as_role("cdc_alice", "SET search_path = own_s, public; " + add("n", "own_hidden(new.val)"))
        assert out.returncode != 0 and "own_hidden" in out.stderr, out.stderr
        must("ALTER ROLE cdc_alice SET search_path = own_s, public")
        out = as_role("cdc_alice", add("n", "own_hidden(new.val)"))
        assert out.returncode != 0 and "own_hidden" in out.stderr, out.stderr

        # The database's own default is the worker's too.
        must("ALTER DATABASE postgres SET search_path = own_s, public")
        out = as_role("cdc_alice", add("n", "own_hidden(new.val)"))
        assert out.returncode == 0, out.stderr
    finally:
        must("ALTER DATABASE postgres RESET search_path")
        must("ALTER ROLE cdc_alice RESET search_path")
        sql("DELETE FROM kafgres_cdc_mappings")
        must("DROP FUNCTION public.own_shout(text)")


def test_column_grants_render_until_any_column_is_revoked():
    must("REVOKE SELECT ON public.own_src FROM cdc_alice")
    must("GRANT SELECT (id, val) ON public.own_src TO cdc_alice")
    out = as_role("cdc_alice", add("m"))
    assert out.returncode == 0, out.stderr
    must("INSERT INTO public.own_src VALUES (1, 'x')")
    must("SELECT kafgres_cdc_drain()")
    assert records() == 1, must("SELECT string_agg(error, '; ') FROM kafgres_cdc_errors")

    # Any column still granted is not enough: the change carries the revoked one too.
    must("REVOKE SELECT (val) ON public.own_src FROM cdc_alice")
    must("INSERT INTO public.own_src VALUES (2, 'secret')")
    must("SELECT kafgres_cdc_drain()")
    assert records() == 1, "a revoked column was rendered"
    assert "permission denied" in must("SELECT error FROM kafgres_cdc_errors LIMIT 1")
