"""Read-only PG catalog fences and owned UDF cleanup for Resident fixtures."""
import json


def checked_query(peer, sql):
    rows, errors, _, _ = peer.query(sql)
    assert not errors, (sql, errors)
    return rows


def snapshot(peer):
    # PostgreSQL supplies version-correct default ACLs. Compare JSON elements as
    # a set order, so restoring PUBLIC grants does not confuse explicit/default ACLs.
    queries = {
        'memberships': "SELECT roleid,member,grantor,admin_option FROM pg_auth_members ORDER BY roleid,member,grantor",
        'event_triggers': "SELECT oid,evtname,evtevent,evtowner,evtfoid,evtenabled,evttags::text FROM pg_event_trigger ORDER BY oid",
        'wrappers': "SELECT oid,fdwname,fdwowner,fdwhandler,fdwvalidator,fdwacl::text,fdwoptions::text FROM pg_foreign_data_wrapper ORDER BY oid",
        'servers': "SELECT oid,srvname,srvowner,srvfdw,srvtype,srvversion,srvacl::text,srvoptions::text FROM pg_foreign_server ORDER BY oid",
        'constraints': "SELECT c.oid,c.conrelid,c.conname,c.contype,c.convalidated,pg_get_constraintdef(c.oid) FROM pg_constraint c JOIN pg_namespace n ON n.oid=c.connamespace WHERE n.nspname !~ '^pg_' AND n.nspname<>'information_schema' ORDER BY c.oid",
        'triggers': "SELECT t.oid,t.tgrelid,t.tgname,t.tgenabled,pg_get_triggerdef(t.oid) FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE NOT t.tgisinternal AND n.nspname !~ '^pg_' AND n.nspname<>'information_schema' ORDER BY t.oid",
        'roles': "SELECT oid,rolname,rolsuper,rolinherit,rolcreaterole,rolcreatedb,rolcanlogin,rolreplication,rolbypassrls,rolconnlimit,rolvaliduntil,rolconfig FROM pg_roles ORDER BY oid",
        'schemas': "SELECT oid,nspname,nspowner,array_to_json(COALESCE(nspacl,acldefault('n',nspowner)))::text FROM pg_namespace WHERE nspname !~ '^pg_' AND nspname<>'information_schema' ORDER BY oid",
        'relations': "SELECT c.oid,n.nspname,c.relname,c.relkind,c.relowner,c.reloptions::text,CASE WHEN f.ftoptions IS NULL THEN NULL ELSE ARRAY(SELECT option FROM unnest(f.ftoptions) AS option ORDER BY option) END::text,array_to_json(COALESCE(c.relacl,acldefault((CASE WHEN c.relkind='S' THEN 'S' ELSE 'r' END)::\"char\",c.relowner)))::text FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace LEFT JOIN pg_foreign_table f ON f.ftrelid=c.oid WHERE n.nspname !~ '^pg_' AND n.nspname<>'information_schema' ORDER BY c.oid",
        'columns': "SELECT a.attrelid,a.attnum,a.attname,a.atttypid,a.atttypmod,a.attnotnull,a.attisdropped,array_to_json(COALESCE(a.attacl,'{}'::aclitem[]))::text FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE a.attnum>0 AND n.nspname !~ '^pg_' AND n.nspname<>'information_schema' ORDER BY a.attrelid,a.attnum",
        'functions': "SELECT p.oid,n.nspname,p.proname,p.proowner,p.prolang,p.proargtypes::text,p.proallargtypes::text,p.proargmodes::text,p.proargnames::text,p.proargdefaults::text,p.prosrc,p.probin,p.provolatile,p.proisstrict,p.prosecdef,p.proconfig::text,array_to_json(COALESCE(p.proacl,acldefault('f',p.proowner)))::text FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE (n.nspname !~ '^pg_' AND n.nspname<>'information_schema') OR (n.nspname='pg_catalog' AND (p.proname IN ('abs','generate_series','int8eq','lag','stddev_pop','count','regr_count') OR p.proname LIKE 'lemo_%')) ORDER BY p.oid",
        'views': "SELECT c.oid,r.ev_action::text FROM pg_rewrite r JOIN pg_class c ON c.oid=r.ev_class JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname !~ '^pg_' AND n.nspname<>'information_schema' ORDER BY c.oid,r.oid",
    }
    result = {}
    for name, sql in queries.items():
        rows = checked_query(peer, sql)
        if name in ('schemas', 'relations', 'columns', 'functions'):
            rows = [row[:-1] + [sorted(json.loads(row[-1]))] for row in rows]
        result[name] = rows
    return result


def close(peer):
    try:
        peer.close()
    finally:
        peer.socket.close()


def reset_udfs(peer):
    # Only fixture-owned objects; defaults depend on udf_strict and are dropped first.
    checked_query(peer, 'DROP FUNCTION IF EXISTS public.udf_default_call(integer,integer), '
        'public.udf_args(integer,integer), public.udf_nested(integer), public.udf_strict(bigint), '
        'public.udf_strict(integer), public.udf_null(integer), public.udf_explicit_nullable(integer), '
        'public.udf_explicit_strict(integer), public.udf_volatile(bigint)')
    checked_query(peer, 'DROP SEQUENCE IF EXISTS public.udf_calls')
