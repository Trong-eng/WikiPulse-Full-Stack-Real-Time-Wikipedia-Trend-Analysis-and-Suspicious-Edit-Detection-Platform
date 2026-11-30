"""Synthetic PostgreSQL ACL experiment; these grants are not deployed to EKS."""

import os
from uuid import uuid4

import pytest

from api.app.continuity_postgres import PostgresContinuityStore
from ingestion.collector.app.history_pg_egress import Dispatcher
from ingestion.collector.app.history_pg_jobs import Coordinator

psycopg = pytest.importorskip("psycopg")
DSN = os.environ.get("WIKIPULSE_TEST_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="isolated PostgreSQL DSN not configured")

READ_TABLES = ("continuity_schema_meta", "state", "reconciliation_fences", "conflicts", "minutes", "revisions")


@pytest.fixture
def isolated_acl():
    from psycopg import sql
    from psycopg.conninfo import make_conninfo

    suffix = uuid4().hex
    schema, reader, inherited = ("wp_acl_" + suffix, "wp_reader_" + suffix, "wp_inherit_" + suffix)
    with psycopg.connect(DSN, autocommit=True) as db:
        # These unique roles and schema exist only in the disposable test cluster.
        created_schema = created_reader = created_inherited = False
        try:
            db.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
            created_schema = True
            test_password = "synthetic-" + suffix
            db.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {} INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS").format(sql.Identifier(reader), sql.Literal(test_password)))
            created_reader = True
            db.execute(sql.SQL("CREATE ROLE {} NOLOGIN INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS").format(sql.Identifier(inherited)))
            created_inherited = True
            db.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
            Coordinator(db).initialize()
            Dispatcher(db).initialize()
            db.execute("INSERT INTO state VALUES ('enwiki',1000,2000,2,1)")
            db.execute("INSERT INTO revisions VALUES ('enwiki',1,1900,NULL,1)")
            db.execute("INSERT INTO minutes VALUES ('enwiki',1860,1)")
            db.execute(sql.SQL("REVOKE ALL ON SCHEMA {} FROM PUBLIC").format(sql.Identifier(schema)))
            db.execute(sql.SQL("REVOKE ALL ON ALL TABLES IN SCHEMA {} FROM PUBLIC").format(sql.Identifier(schema)))
            db.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(sql.Identifier(schema), sql.Identifier(reader)))
            db.execute(sql.SQL("GRANT SELECT ON {} TO {}").format(
                sql.SQL(", ").join(sql.Identifier(schema, name) for name in READ_TABLES), sql.Identifier(reader)))
            read_dsn = make_conninfo(DSN, user=reader, password=test_password, options=f"-c search_path={schema}")
            yield db, schema, reader, inherited, read_dsn
        finally:
            db.execute("RESET ROLE")
            db.execute("SET search_path TO public")
            if created_schema:
                db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
            if created_reader:
                db.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(reader)))
            if created_inherited:
                db.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(inherited)))


def test_api_reads_continuity_under_restricted_role(isolated_acl):
    _, _, _, _, dsn = isolated_acl
    with PostgresContinuityStore(dsn) as store:
        result = store.read("enwiki", "1970-01-01T00:16:40Z", "1970-01-01T00:33:20Z", "1970-01-01T00:33:20Z")
    assert result["revision_count"] == 1
    assert result["generation"] == 2


def test_reader_has_no_ownership_superuser_or_role_membership(isolated_acl):
    db, schema, reader, _, dsn = isolated_acl
    flags = db.execute("SELECT rolcanlogin,rolsuper,rolcreatedb,rolcreaterole,rolreplication,rolbypassrls "
                       "FROM pg_roles WHERE rolname=%s", (reader,)).fetchone()
    assert flags == (True, False, False, False, False, False)
    assert db.execute("SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname=%s", (schema,)).fetchone()[0] != reader
    owners = db.execute("SELECT pg_get_userbyid(c.relowner) FROM pg_class c "
                        "JOIN pg_namespace n ON n.oid=c.relnamespace "
                        "WHERE n.nspname=%s AND c.relkind IN ('r','p')", (schema,)).fetchall()
    assert owners and all(owner != reader for (owner,) in owners)
    assert db.execute("SELECT rolname FROM pg_roles WHERE rolname<>%s AND pg_has_role(%s,oid,'MEMBER')", (reader, reader)).fetchall() == []
    with psycopg.connect(dsn, autocommit=True) as restricted:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            restricted.execute("SET ROLE postgres")


def test_reader_cannot_modify_protected_tables_or_create_objects(isolated_acl):
    db, schema, reader, _, dsn = isolated_acl
    with psycopg.connect(dsn, autocommit=True) as restricted:
        assert restricted.execute("SELECT current_user").fetchone()[0] == reader
        assert restricted.execute("SELECT session_user").fetchone()[0] == reader
        restricted.execute("RESET ROLE")
        assert restricted.execute("SELECT current_user").fetchone()[0] == reader
        for statement in (
            "INSERT INTO state(wiki,scope_start,tx) VALUES ('viwiki',1,2)",
            "UPDATE state SET tx=9999", "DELETE FROM state", "TRUNCATE state",
            "INSERT INTO reconciliation_fences VALUES ('enwiki',1,1,2,'x')",
            "UPDATE reconciliation_fences SET frontier=9999", "DELETE FROM reconciliation_fences",
            "TRUNCATE reconciliation_fences", "DELETE FROM egress_page_receipts",
            "INSERT INTO egress_page_receipts(request_id) VALUES ('forged')",
            "UPDATE egress_page_receipts SET cursor_out='forged'", "TRUNCATE egress_page_receipts",
            "CREATE TABLE forged_table (id INT)",
        ):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                restricted.execute(statement)
        for table in READ_TABLES:
            assert restricted.execute("SELECT has_table_privilege(current_user,%s,'SELECT')", (f'{schema}.{table}',)).fetchone()[0]
        assert not restricted.execute("SELECT has_table_privilege(current_user,%s,'SELECT')", (f'{schema}.egress_page_receipts',)).fetchone()[0]
        assert not restricted.execute("SELECT has_schema_privilege(current_user,%s,'CREATE')", (schema,)).fetchone()[0]
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_public_and_inherited_grants_are_effective_and_must_be_audited(isolated_acl):
    from psycopg import sql

    db, schema, reader, inherited, dsn = isolated_acl
    target = sql.Identifier(schema, "state")
    with psycopg.connect(dsn, autocommit=True) as restricted:
        assert not restricted.execute("SELECT has_table_privilege(current_user,%s,'UPDATE')", (f'{schema}.state',)).fetchone()[0]
        db.execute(sql.SQL("GRANT UPDATE ON {} TO PUBLIC").format(target))
        assert restricted.execute("SELECT has_table_privilege(current_user,%s,'UPDATE')", (f'{schema}.state',)).fetchone()[0]
        restricted.execute("UPDATE state SET tx=tx")
        db.execute(sql.SQL("REVOKE UPDATE ON {} FROM PUBLIC").format(target))
        db.execute(sql.SQL("GRANT UPDATE ON {} TO {}").format(target, sql.Identifier(inherited)))
        db.execute(sql.SQL("GRANT {} TO {}").format(sql.Identifier(inherited), sql.Identifier(reader)))
        assert restricted.execute("SELECT has_table_privilege(current_user,%s,'UPDATE')", (f'{schema}.state',)).fetchone()[0]
        restricted.execute("UPDATE state SET tx=tx")
        db.execute(sql.SQL("REVOKE {} FROM {}").format(sql.Identifier(inherited), sql.Identifier(reader)))
        assert not restricted.execute("SELECT has_table_privilege(current_user,%s,'UPDATE')", (f'{schema}.state',)).fetchone()[0]
