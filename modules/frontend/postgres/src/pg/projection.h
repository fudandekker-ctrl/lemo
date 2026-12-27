/* Included by ddl.c. Only catalog-derived, quoted DDL is projected. Never
 * retain statement text, business rows, sessions or uncommitted receipts. */
static char *projection_key;
static bool projection_dirty;
static char projection_previous[33], projection_revision[33];
static bool projection_enabled(void) {
    return projection_key && *projection_key && IsTransactionState() &&
           OidIsValid(MyDatabaseId) && OidIsValid(get_namespace_oid("lemo_control",true));
}
void lemo_pg_projection_changed(void) {
    if (projection_enabled()) projection_dirty = true;
}
static Oid projection_id(char kind, Oid id, bool local) {
    bool isnull;
    if (!projection_enabled()) return id;
    control_sql(psprintf("SELECT %s FROM lemo_control.projection_ids WHERE kind='%c' AND %s=%u",
        local ? "object_id" : "stable", kind, local ? "stable" : "object_id",id),true);
    if (SPI_processed != 1) lemo_pg_unsupported("original PG object identity unavailable");
    return DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1,&isnull));
}
static char *projection_rpc(const char *previous, const char *revision, const char *snapshot) {
    LemoPgError error;
    void *rpc = lemo_pg_projection(lemo_master_endpoint,projection_key,previous,revision,snapshot,&error);
    char *volatile result = NULL;
    if (!rpc) lemo_pg_abi_error(&error);
    PG_TRY(); {
        const char *value = NULL;
        int state;
        while (!(state=lemo_pg_rpc_poll(rpc,&value,&error))) lemo_pg_wait_fd(lemo_pg_rpc_wait_fd(rpc));
        if (state < 0) lemo_pg_abi_error(&error);
        result = pstrdup(value);
    } PG_FINALLY(); { lemo_pg_rpc_free(rpc); } PG_END_TRY();
    return result;
}
static void projection_rows(StringInfo sql,const char *query) {
    control_sql(query,true);
    for (uint64 i=0; i<SPI_processed; ++i) {
        char *row = SPI_getvalue(SPI_tuptable->vals[i],SPI_tuptable->tupdesc,1);
        if (!row) lemo_pg_unsupported("cluster metadata cannot restore cyclic view dependencies");
        appendStringInfo(sql,"%s;\n",row);
    }
}
#define USER_NS "n.nspname !~ '^pg_' AND n.nspname NOT IN ('information_schema','lemo_control')"
#define MAPPINGS " FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_foreign_table f ON f.ftrelid=c.oid JOIN pg_foreign_server s ON s.oid=f.ftserver WHERE s.srvname='lemo' AND " USER_NS
static void project_metadata(StringInfo sql) {
    control_sql(psprintf("SELECT 1 FROM pg_authid WHERE oid=10 AND rolsuper AND rolcanlogin AND rolname=%s",
                         quote_literal_cstr(ddl_role)),true);
    if (SPI_processed!=1) lemo_pg_unsupported("cluster bootstrap administrator must retain name, login and superuser");
    projection_rows(sql,"SELECT format('UPDATE lemo_control.projection SET high_water=%s',high_water) FROM lemo_control.projection");
    projection_rows(sql,"SELECT format('UPDATE lemo_control.ddl_state SET origin=%L',origin) FROM lemo_control.ddl_state");
    projection_rows(sql,
        "SELECT format('ALTER ROLE %I %s %s %s %s %s CONNECTION LIMIT %s PASSWORD %L VALID UNTIL %L',rolname,"
        "CASE WHEN rolinherit THEN 'INHERIT' ELSE 'NOINHERIT' END,"
        "CASE WHEN rolcreaterole THEN 'CREATEROLE' ELSE 'NOCREATEROLE' END,"
        "CASE WHEN rolcreatedb THEN 'CREATEDB' ELSE 'NOCREATEDB' END,"
        "CASE WHEN rolreplication THEN 'REPLICATION' ELSE 'NOREPLICATION' END,"
        "CASE WHEN rolbypassrls THEN 'BYPASSRLS' ELSE 'NOBYPASSRLS' END,rolconnlimit,rolpassword,coalesce(rolvaliduntil,'infinity')) "
        "FROM pg_authid WHERE oid=10");
    projection_rows(sql,
        "SELECT format('CREATE ROLE %I %s %s %s %s %s %s %s CONNECTION LIMIT %s PASSWORD %L VALID UNTIL %L',"
        "rolname,CASE WHEN rolsuper THEN 'SUPERUSER' ELSE 'NOSUPERUSER' END,"
        "CASE WHEN rolinherit THEN 'INHERIT' ELSE 'NOINHERIT' END,"
        "CASE WHEN rolcreaterole THEN 'CREATEROLE' ELSE 'NOCREATEROLE' END,"
        "CASE WHEN rolcreatedb THEN 'CREATEDB' ELSE 'NOCREATEDB' END,"
        "CASE WHEN rolcanlogin THEN 'LOGIN' ELSE 'NOLOGIN' END,"
        "CASE WHEN rolreplication THEN 'REPLICATION' ELSE 'NOREPLICATION' END,"
        "CASE WHEN rolbypassrls THEN 'BYPASSRLS' ELSE 'NOBYPASSRLS' END,"
        "rolconnlimit,rolpassword,coalesce(rolvaliduntil,'infinity')) FROM pg_authid WHERE oid>=16384 ORDER BY oid");
    projection_rows(sql,
        "SELECT format('GRANT %I TO %I WITH %sINHERIT %s%s GRANTED BY %I',"
        "pg_get_userbyid(roleid),pg_get_userbyid(member),CASE WHEN admin_option THEN 'ADMIN OPTION, ' ELSE '' END,"
        "inherit_option::text,CASE WHEN set_option THEN '' ELSE ', SET FALSE' END,pg_get_userbyid(grantor)) "
        "FROM pg_auth_members WHERE member>=16384 OR roleid>=16384 ORDER BY admin_option DESC,oid");
    projection_rows(sql,"SELECT format('ALTER SCHEMA public OWNER TO %I',pg_get_userbyid(nspowner)) FROM pg_namespace WHERE nspname='public'");
    projection_rows(sql,"SELECT format('CREATE SCHEMA %I AUTHORIZATION %I',nspname,pg_get_userbyid(nspowner)) "
        "FROM pg_namespace n WHERE " USER_NS " AND nspname<>'public' ORDER BY oid");
    projection_rows(sql,
        "SELECT format('CREATE FOREIGN TABLE %I.%I (%s) SERVER lemo OPTIONS (%s); ALTER FOREIGN TABLE %I.%I OWNER TO %I',"
        "n.nspname,c.relname,(SELECT string_agg(format('%I %s%s',a.attname,format_type(a.atttypid,a.atttypmod),"
        "CASE WHEN a.attnotnull THEN ' NOT NULL' ELSE '' END),', ' ORDER BY a.attnum) FROM pg_attribute a "
        "WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped),"
        "(SELECT string_agg(format('%I %L',option_name,option_value),', ') FROM pg_options_to_table(f.ftoptions)),"
        "n.nspname,c.relname,pg_get_userbyid(c.relowner))" MAPPINGS " ORDER BY c.oid");
    projection_rows(sql,
        "WITH RECURSIVE views AS (SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
        "WHERE c.relkind='v' AND " USER_NS "), edges AS (SELECT DISTINCT r.ev_class child,d.refobjid parent "
        "FROM pg_rewrite r JOIN pg_depend d ON d.classid='pg_rewrite'::regclass AND d.objid=r.oid "
        "JOIN views v ON v.oid=r.ev_class WHERE d.refclassid='pg_class'::regclass AND d.deptype='n'),"
        "levels AS (SELECT oid,0 depth FROM views UNION SELECT child,depth+1 FROM levels JOIN edges ON parent=oid "
        "WHERE depth<(SELECT count(*) FROM views)) "
        "SELECT CASE WHEN depth>=(SELECT count(*) FROM views) THEN NULL ELSE format('CREATE VIEW %I.%I %s AS %s; ALTER VIEW %I.%I OWNER TO %I',"
        "n.nspname,c.relname,coalesce((SELECT 'WITH ('||string_agg(format('%I=%L',option_name,option_value),',')||')' "
        "FROM pg_options_to_table(c.reloptions)),''), pg_get_viewdef(c.oid,false),n.nspname,c.relname,pg_get_userbyid(c.relowner)) "
        "END FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
        "JOIN (SELECT oid,max(depth) depth FROM levels GROUP BY oid) ranks ON ranks.oid=c.oid ORDER BY depth,c.oid");
    projection_rows(sql,
        "WITH objects AS (SELECT format('SCHEMA %I',nspname) obj,nspacl acl,nspowner owner,NULL::text col,NULL::oid ns "
        "FROM pg_namespace n WHERE " USER_NS
        " UNION ALL SELECT format('TABLE %I.%I',nspname,relname),relacl,relowner,NULL,n.oid "
        "FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.relkind IN ('f','v') AND " USER_NS
        " UNION ALL SELECT format('TABLE %I.%I',nspname,relname),attacl,relowner,attname,n.oid "
        "FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_attribute a ON a.attrelid=c.oid "
        "WHERE c.relkind IN ('f','v') AND NOT attisdropped AND " USER_NS
        " UNION ALL SELECT 'FOREIGN SERVER lemo',srvacl,srvowner,NULL,NULL FROM pg_foreign_server WHERE srvname='lemo'"
        " UNION ALL SELECT 'DATABASE postgres',datacl,datdba,NULL,NULL FROM pg_database WHERE datname='postgres'"
        " UNION ALL SELECT format('FUNCTION %s',p.oid::regprocedure),proacl,proowner,NULL,NULL FROM pg_proc p "
        "WHERE pronamespace='pg_catalog'::regnamespace AND proacl IS NOT NULL),"
        // An earlier grant survives losing USAGE on its namespace. Give
        // only that grantor the lookup right for this one restore command.
        " grants AS (SELECT obj,col,x.*,CASE WHEN ns IS NOT NULL AND NOT has_schema_privilege(x.grantor,ns,'USAGE') "
        "THEN ns::regnamespace END lookup_ns FROM objects "
        "CROSS JOIN LATERAL aclexplode(acl) WITH ORDINALITY AS x(grantor,grantee,privilege_type,is_grantable,num)),"
        " cmds AS (SELECT 0 ord,0 seq,format('REVOKE ALL ON %s FROM PUBLIC,%I',obj,pg_get_userbyid(owner)) cmd "
        "FROM objects WHERE acl IS NOT NULL AND col IS NULL UNION ALL "
        "SELECT CASE WHEN col IS NOT NULL THEN 3 WHEN obj LIKE 'SCHEMA %' THEN 1 ELSE 2 END,x.num,"
        "CASE WHEN lookup_ns IS NULL THEN '' ELSE format('GRANT USAGE ON SCHEMA %s TO %I; ',lookup_ns,pg_get_userbyid(x.grantor)) END || "
        "format('SET LOCAL ROLE %I; GRANT %s%s ON %s TO %s%s; RESET ROLE',"
        "pg_get_userbyid(x.grantor),x.privilege_type,CASE WHEN col IS NULL THEN '' ELSE format(' (%I)',col) END,obj,"
        "CASE WHEN x.grantee=0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(x.grantee)) END,"
        "CASE WHEN x.is_grantable THEN ' WITH GRANT OPTION' ELSE '' END) || "
        "CASE WHEN lookup_ns IS NULL THEN '' ELSE format('; REVOKE USAGE ON SCHEMA %s FROM %I',lookup_ns,pg_get_userbyid(x.grantor)) END "
        "FROM grants x) "
        "SELECT cmd FROM cmds ORDER BY ord,seq");
    // Install defaults last so they cannot alter the permissions of
    // already-existing objects while reconstructing the projection.
    projection_rows(sql,
        "WITH defaults AS (SELECT format('ALTER DEFAULT PRIVILEGES FOR ROLE %I%s',pg_get_userbyid(defaclrole),"
        "CASE WHEN defaclnamespace=0 THEN '' ELSE format(' IN SCHEMA %I',nspname) END) prefix,"
        "CASE defaclobjtype WHEN 'r' THEN 'TABLES' WHEN 'S' THEN 'SEQUENCES' WHEN 'f' THEN 'FUNCTIONS' "
        "WHEN 'T' THEN 'TYPES' WHEN 'n' THEN 'SCHEMAS' END kind,defaclrole,defaclnamespace,defaclacl "
        "FROM pg_default_acl LEFT JOIN pg_namespace n ON n.oid=defaclnamespace),"
        "cmds AS (SELECT 0 ord,format('%s REVOKE ALL ON %s FROM PUBLIC,%I',prefix,kind,pg_get_userbyid(defaclrole)) cmd "
        "FROM defaults WHERE defaclnamespace=0 UNION ALL "
        "SELECT 1,format('%s GRANT %s ON %s TO %s%s',prefix,x.privilege_type,kind,"
        "CASE WHEN x.grantee=0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(x.grantee)) END,"
        "CASE WHEN x.is_grantable THEN ' WITH GRANT OPTION' ELSE '' END) "
        "FROM defaults CROSS JOIN LATERAL aclexplode(defaclacl) x) SELECT cmd FROM cmds ORDER BY ord");
    projection_rows(sql,"SELECT format('INSERT INTO lemo_control.ddl_receipts VALUES (%L,%L,%L,%L)',"
        "operation,mapping,table_id,outcome) FROM lemo_control.ddl_receipts ORDER BY operation");
    projection_rows(sql,"SELECT format('INSERT INTO lemo_control.ddl_recovery_errors VALUES (%L,%L,%L)',"
        "operation,mapping,message) FROM lemo_control.ddl_recovery_errors ORDER BY operation");
    projection_rows(sql,
        "SELECT format('INSERT INTO lemo_control.projection_ids VALUES (%L,%L::%s,%s)',kind,"
        "CASE WHEN kind='n' THEN object_id::regnamespace::text ELSE object_id::regrole::text END,"
        "CASE WHEN kind='n' THEN 'regnamespace' ELSE 'regrole' END,stable) FROM lemo_control.projection_ids ORDER BY stable");
}
#undef MAPPINGS
#undef USER_NS

static void projection_bootstrap(void) {
    if (!projection_key || !*projection_key) return;
    if (GetUserId()!=BOOTSTRAP_SUPERUSERID) elog(ERROR,"PG projection bootstrap requires original administrator");
    if (OidIsValid(get_relname_relid("projection",get_namespace_oid("lemo_control",false)))) return;
    char *data = projection_rpc("","",NULL);
    char previous[33] = "";
    control_sql("CREATE TABLE lemo_control.projection(singleton boolean PRIMARY KEY CHECK(singleton),revision text NOT NULL,high_water bigint NOT NULL);"
        "CREATE TABLE lemo_control.projection_ids(kind text NOT NULL,object_id oid NOT NULL,stable oid UNIQUE NOT NULL,PRIMARY KEY(kind,object_id));"
        "REVOKE ALL ON lemo_control.projection,lemo_control.projection_ids FROM PUBLIC",false);
    if (*data) memcpy(previous,data,32);
    control_sql(psprintf("INSERT INTO lemo_control.projection VALUES(true,%s,0)",quote_literal_cstr(previous)),false);
    if (*data) {
        bool saved = lemo_pg_control_command;
        PG_TRY(); {
            lemo_pg_control_command = true;
            if (SPI_execute("SET LOCAL search_path=pg_catalog; SET LOCAL standard_conforming_strings=on; SET LOCAL DateStyle='ISO,YMD'; SET LOCAL TimeZone='UTC'",false,0)<0)
                elog(ERROR,"cannot configure PG restore");
            PG_TRY(); {
                if (SPI_execute(data+32,false,0)<0) elog(ERROR,"cannot restore PG projection");
            } PG_CATCH(); {
                /* Never include the sealed snapshot or login verifiers in diagnostics. */
                int code = geterrcode();
                FlushErrorState();
                ereport(ERROR,(errcode(code),errmsg("cannot restore PG projection (%s)",unpack_sql_state(code))));
            } PG_END_TRY();
        } PG_FINALLY(); { lemo_pg_control_command=saved; } PG_END_TRY();
    }
    projection_dirty = true;
}
static void projection_stage(void) {
    StringInfoData sql;
    unsigned char random[16];
    initStringInfo(&sql);
    if (!pg_strong_random(random,sizeof(random))) elog(ERROR,"cannot allocate PG projection revision");
    for (unsigned i=0;i<sizeof(random);++i) snprintf(projection_revision+i*2,3,"%02x",random[i]);
    PushActiveSnapshot(GetTransactionSnapshot());
    SPI_connect();
    PG_TRY(); {
        // Serialize projections on the same row through transaction end.
        control_sql("SELECT revision FROM lemo_control.projection WHERE singleton FOR UPDATE",false);
        if (SPI_processed!=1) elog(ERROR,"missing PG projection revision");
        strlcpy(projection_previous,SPI_getvalue(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1),sizeof(projection_previous));
        control_sql("DELETE FROM lemo_control.projection_ids i WHERE "
            "(kind='n' AND NOT EXISTS (SELECT FROM pg_namespace WHERE oid=i.object_id)) OR "
            "(kind='r' AND NOT EXISTS (SELECT FROM pg_authid WHERE oid=i.object_id));"
            "WITH objects AS (SELECT 'n' kind,oid FROM pg_namespace WHERE nspname !~ '^pg_' AND nspname NOT IN ('information_schema','lemo_control') "
            "UNION ALL SELECT 'r',oid FROM pg_authid WHERE oid=10 OR oid>=16384) "
            "INSERT INTO lemo_control.projection_ids SELECT kind,oid,(high_water+row_number() OVER (ORDER BY kind,oid))::oid "
            "FROM objects,lemo_control.projection WHERE NOT EXISTS(SELECT FROM lemo_control.projection_ids i "
            "WHERE i.kind=objects.kind AND i.object_id=objects.oid)",false);
        control_sql(psprintf("UPDATE lemo_control.projection SET revision=%s,high_water=greatest(high_water,"
            "(SELECT max(stable::bigint) FROM lemo_control.projection_ids))",quote_literal_cstr(projection_revision)),false);
        int guc_level = NewGUCNestLevel();
        (void)set_config_option("DateStyle","ISO,YMD",PGC_USERSET,PGC_S_SESSION,GUC_ACTION_SAVE,true,0,false);
        (void)set_config_option("TimeZone","UTC",PGC_USERSET,PGC_S_SESSION,GUC_ACTION_SAVE,true,0,false);
        project_metadata(&sql);
        AtEOXact_GUC(true,guc_level);
        projection_rpc(projection_previous,projection_revision,sql.data);
    } PG_FINALLY(); { SPI_finish(); PopActiveSnapshot(); } PG_END_TRY();
}
static void projection_xact(XactEvent event,void *arg) {
    (void)arg;
    if (event==XACT_EVENT_PRE_COMMIT && projection_dirty) {
        projection_stage();
    } else if (event==XACT_EVENT_ABORT || event==XACT_EVENT_COMMIT) {
        projection_dirty=false;
        if (event==XACT_EVENT_COMMIT && *projection_revision) {
            // The PG commit record is final. No ERROR or success response
            // may escape with a PG-only revision. Restart from Catalog.
            PG_TRY(); {
                projection_rpc(projection_previous,projection_revision,NULL);
            } PG_CATCH(); {
                ereport(PANIC,(errmsg("PG projection publication uncertain, rebuild from Catalog")));
            } PG_END_TRY();
        }
        projection_previous[0]=projection_revision[0]='\0';
    }
}
