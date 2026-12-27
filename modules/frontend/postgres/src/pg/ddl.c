/* PostgreSQL owns catalog transactions, relation locks and invalidation. The
 * independent metadata service owns the irreversible business Schema commit. */
#include "internal.h"
#include "field_contract.h"
#include <access/xact.h>
#include <access/htup_details.h>
#include <catalog/pg_namespace.h>
#include <catalog/pg_event_trigger.h>
#include <nodes/makefuncs.h>
#include <common/hashfn.h>
#include <utils/fmgrprotos.h>
#include <utils/syscache.h>
#include <utils/varlena.h>
#include <ctype.h>
#include <catalog/namespace.h>
#include <catalog/pg_authid_d.h>
#include <commands/tablecmds.h>
#include <commands/event_trigger.h>
#include <executor/spi.h>
#include <parser/parse_type.h>
#include <postmaster/bgworker.h>
#include <postmaster/syslogger.h>
#include <dirent.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <time.h>
#include <storage/ipc.h>
#include <storage/lmgr.h>
#include <tcop/utility.h>
#include <utils/snapmgr.h>
#include <utils/acl.h>
#include <utils/inval.h>
#include <utils/wait_event.h>
#include <utils/resowner.h>
#include <postmaster/interrupt.h>
#include <libpq/pqsignal.h>

PG_FUNCTION_INFO_V1(lemo_ddl_initialize);
PG_FUNCTION_INFO_V1(lemo_recover_ddl);
PG_FUNCTION_INFO_V1(lemo_ddl_status);
PGDLLEXPORT void lemo_ddl_worker(Datum argument);
static bool applying_mapping=false;
static char *last_ddl_operation=NULL;
static char *ddl_database=NULL,*ddl_role=NULL,*ddl_library=NULL;
bool lemo_pg_control_command=false;

static void trusted_control_catalogs(void) {
    const Oid namespace_id=get_namespace_oid("lemo_control",true);const char *names[]={"ddl_state","ddl_receipts","ddl_recovery_errors","projection","projection_ids"};unsigned i;
    if(!OidIsValid(namespace_id))return;
    HeapTuple tuple=SearchSysCache1(NAMESPACEOID,ObjectIdGetDatum(namespace_id));
    if(!HeapTupleIsValid(tuple))elog(ERROR,"DDL control namespace disappeared");
    bool trusted=((Form_pg_namespace)GETSTRUCT(tuple))->nspowner==BOOTSTRAP_SUPERUSERID;ReleaseSysCache(tuple);
    if(!trusted)ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("DDL control namespace has an untrusted owner")));
    for(i=0;i<lengthof(names);++i){const Oid id=get_relname_relid(names[i],namespace_id);if(!OidIsValid(id))continue;
        tuple=SearchSysCache1(RELOID,ObjectIdGetDatum(id));if(!HeapTupleIsValid(tuple))elog(ERROR,"DDL control table disappeared");
        Form_pg_class relation=(Form_pg_class)GETSTRUCT(tuple);trusted=relation->relowner==BOOTSTRAP_SUPERUSERID && relation->relkind==RELKIND_RELATION;ReleaseSysCache(tuple);
        if(!trusted)ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("DDL control relation has an untrusted owner or kind")));
    }
}
/* Fixed catalog-control SQL only. Never run user ALTER under this identity. */
static int control_sql(const char *sql,bool read_only) {
    Oid user;int context,result=0;const int guc_level=NewGUCNestLevel();volatile bool pushed=false;bool previous=lemo_pg_control_command;GetUserIdAndSecContext(&user,&context);
    PG_TRY();{
        lemo_pg_control_command=true;SetUserIdAndSecContext(BOOTSTRAP_SUPERUSERID,context|SECURITY_LOCAL_USERID_CHANGE);
        (void)set_config_option("search_path","pg_catalog",PGC_USERSET,PGC_S_SESSION,GUC_ACTION_SAVE,true,0,false);
        trusted_control_catalogs();
        if(read_only){CommandCounterIncrement();PushActiveSnapshot(GetLatestSnapshot());pushed=true;}
        result=SPI_execute(sql,read_only,0);
        if(pushed){PopActiveSnapshot();pushed=false;}
        if(result<0)elog(ERROR,"lemo DDL catalog operation failed");
    }PG_FINALLY();{if(pushed)PopActiveSnapshot();lemo_pg_control_command=previous;AtEOXact_GUC(true,guc_level);SetUserIdAndSecContext(user,context);}PG_END_TRY();return result;
}
#include "projection.h"
static char *origin(void) {
    char *value;
    control_sql("SELECT origin FROM lemo_control.ddl_state WHERE singleton",true);
    if(SPI_processed!=1)lemo_pg_unsupported("DDL control catalogs are not initialized");
    value=SPI_getvalue(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1);return pstrdup(value);
}
char *lemo_pg_write_scope(void) {
    char *scope;
    if (!projection_enabled()) return psprintf(UINT64_FORMAT ":%u:%u", GetSystemIdentifier(), MyDatabaseId, GetUserId());
    SPI_connect();
    PG_TRY(); {
        const Oid role = projection_id('r',GetUserId(),false);
        const char *identity = psprintf("%s:%u",origin(),role);
        scope = SPI_palloc(strlen(identity)+1);
        strcpy(scope,identity);
    } PG_FINALLY(); { SPI_finish(); } PG_END_TRY();
    return scope;
}
static const char *mapping_id(Oid relid) {
    ForeignTable *table=GetForeignTable(relid);ListCell *cell;
    foreach(cell,table->options){DefElem *option=lfirst(cell);if(!strcmp(option->defname,"mapping_id"))return defGetString(option);}
    lemo_pg_unsupported("mapping requires an identity upgrade before SQL DDL");return NULL;
}
static void *ddl_request(const char *source,const char *action,const char *client,const char *mapping,const char *operation,const char *table_id,const char *column,uint32 type,uint32 precision,uint32 scale,bool drop,Oid ns,const LemoPgField *fields,uint32 count,uint32 partition_source,bool partition_day,const LemoPgPartitionField *partition_fields,uint32 partition_count) {
    void *volatile rpc=NULL,*volatile reply=NULL;LemoPgError error;
    rpc=lemo_pg_ddl_start(lemo_master_endpoint,GetUserNameFromId(GetUserId(),false),source,action,client,mapping,operation,table_id,column,type,precision,scale,drop,ns,count?projection_id('r',GetUserId(),false):InvalidOid,fields,count,partition_source,partition_day,partition_fields,partition_count,&error);
    if(!rpc)lemo_pg_abi_error(&error);
    PG_TRY();{
        int state;while(!(state=lemo_pg_rpc_poll(rpc,NULL,&error)))lemo_pg_wait_fd(lemo_pg_rpc_wait_fd(rpc));
        if(state<0)lemo_pg_abi_error(&error);reply=lemo_pg_ddl_reply(rpc,&error);if(!reply)lemo_pg_abi_error(&error);
    }PG_FINALLY();{lemo_pg_rpc_free(rpc);}PG_END_TRY();return reply;
}
static void *request(const char *source,const char *action,const char *client,const char *mapping,const char *operation,const char *table_id,const char *column,uint32 type,uint32 precision,uint32 scale,bool drop) {
    return ddl_request(source,action,client,mapping,operation,table_id,column,type,precision,scale,drop,InvalidOid,NULL,0,0,false,NULL,0);
}

static const char *parse_partition_field(const char *input, const LemoPgField *fields,
                                         uint32 count, LemoPgPartitionField *result) {
    while (isspace((unsigned char)*input)) ++input;
    if (strncmp(input, "day(", 4) == 0) {
        result->day = true;
        input += 4;
    } else if (strncmp(input, "identity(", 9) == 0) {
        result->day = false;
        input += 9;
    } else {
        lemo_pg_unsupported("partition field requires identity(column) or day(column)");
    }
    const char *end = input;
    bool quoted = false;
    for (; *end; ++end) {
        if (*end == '"') quoted = !quoted;
        if (*end == ')' && !quoted) break;
    }
    if (!*end) lemo_pg_unsupported("unterminated partition field");
    List *names = NIL;
    if (!SplitIdentifierString(pnstrdup(input, end - input), ',', &names) || list_length(names) != 1)
        lemo_pg_unsupported("partition field requires one column name");
    const char *column = linitial(names);
    result->source_id = 0;
    for (uint32 i = 0; i < count; ++i)
        if (strcmp(column, fields[i].name) == 0) result->source_id = fields[i].id;
    if (!result->source_id) lemo_pg_unsupported("partition field must name a declared column");
    ++end;
    while (isspace((unsigned char)*end)) ++end;
    return end;
}
static void *create_request(const char *source,const char *action,const char *client,const char *mapping,
                            const char *operation,const char *table,Oid ns,const LemoPgField *fields,uint32 count,uint32 partition_source,bool partition_day,const LemoPgPartitionField *partition_fields,uint32 partition_count) {
    return ddl_request(source,action,client,mapping,operation,table,"",0,0,0,false,ns,fields,count,partition_source,partition_day,partition_fields,partition_count);
}
static void standalone_mapping(Oid relid) {
    control_sql(psprintf("SELECT 1 FROM pg_catalog.pg_inherits WHERE inhparent=%u OR inhrelid=%u LIMIT 1",relid,relid),true);
    if(SPI_processed)lemo_pg_unsupported("SQL Schema changes require a standalone mapping without inheritance");
}
static bool matches(Oid relid,void *binding) {
    Relation rel=table_open(relid,NoLock);bool same=true;uint32 i;
    if(strcmp(lemo_pg_mapped_table_id(relid),lemo_pg_source_table_id(binding)) || RelationGetDescr(rel)->natts!=(int)lemo_pg_field_count(binding))same=false;
    for(i=0;same && i<lemo_pg_field_count(binding);++i){LemoPgField field;Form_pg_attribute attr=TupleDescAttr(RelationGetDescr(rel),i);
        if(!lemo_pg_field(binding,i,&field) || attr->attisdropped || strcmp(NameStr(attr->attname),field.name) || attr->attnotnull==field.nullable ||
            attr->atttypid!=lemo_pg_output_type(field.type) || (field.type==1 && attr->atttypmod!=(int32)(((field.precision<<16)|field.scale)+VARHDRSZ)))same=false;
    }
    table_close(rel,NoLock);return same;
}
static char *column_type(const LemoPgField *field) {
    if(field->type==1)return psprintf("numeric(%u,%u)",field->precision,field->scale);
    return format_type_be(lemo_pg_output_type(field->type));
}
static void apply_mapping(Oid relid,void *before,void *after) {
    const uint32 count=lemo_pg_field_count(before);LemoPgField field;uint32 i;
    if(matches(relid,after))return;
    if(!matches(relid,before) || lemo_pg_field_count(after)!=count+1)lemo_pg_unsupported("DDL mapping diverged; original operation requires administrator reconciliation");
    for(i=0;i<count;++i){LemoPgField a,b;lemo_pg_field(before,i,&a);lemo_pg_field(after,i,&b);
        if(a.id!=b.id || a.type!=b.type || a.precision!=b.precision || a.scale!=b.scale || a.nullable!=b.nullable || strcmp(a.name,b.name))lemo_pg_unsupported("DDL changed existing fields");}
    if(!lemo_pg_field(after,count,&field) || !field.nullable)lemo_pg_unsupported("DDL result is not an optional column append");
    PG_TRY();{
        applying_mapping=true;
        if(SPI_execute(psprintf("ALTER FOREIGN TABLE ONLY %s.%s ADD COLUMN %s %s",quote_identifier(get_namespace_name(get_rel_namespace(relid))),quote_identifier(get_rel_name(relid)),quote_identifier(field.name),column_type(&field)),false,0)!=SPI_OK_UTILITY)elog(ERROR,"cannot apply DDL mapping");
    }PG_FINALLY();{applying_mapping=false;}PG_END_TRY();
    CommandCounterIncrement();if(!matches(relid,after))lemo_pg_unsupported("applied DDL mapping differs from remote Schema");
}
static void record_outcome(const char *operation,const char *mapping,const char *table,const char *outcome) {
    lemo_pg_projection_changed();
    control_sql(psprintf("INSERT INTO lemo_control.ddl_receipts(operation,mapping,table_id,outcome) VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING",quote_literal_cstr(operation),quote_literal_cstr(mapping),quote_literal_cstr(table),quote_literal_cstr(outcome)),false);
    control_sql(psprintf("SELECT 1 FROM lemo_control.ddl_receipts WHERE operation=%s AND mapping=%s AND table_id=%s AND outcome=%s",quote_literal_cstr(operation),quote_literal_cstr(mapping),quote_literal_cstr(table),quote_literal_cstr(outcome)),true);
    if(SPI_processed!=1)lemo_pg_unsupported("DDL local receipt identity conflict");
}
static void receipt(const char *operation,const char *mapping,void *binding) {record_outcome(operation,mapping,lemo_pg_source_table_id(binding),"applied");}
static Oid find_mapping(const char *mapping) {
    Oid relid=InvalidOid;bool isnull;
    control_sql(psprintf("SELECT f.ftrelid FROM pg_catalog.pg_foreign_table f CROSS JOIN LATERAL pg_catalog.pg_options_to_table(f.ftoptions) o WHERE o.option_name='mapping_id' AND o.option_value=%s",quote_literal_cstr(mapping)),true);
    if(SPI_processed>1)lemo_pg_unsupported("duplicate DDL mapping identity");
    if(SPI_processed==1)relid=DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1,&isnull));return relid;
}
/* Reject configured triggers using a fresh snapshot even during manual
 * recovery. An earlier uncommitted catalog change can still become visible
 * after this check, so suppress event delivery in the native DROP itself. */
static void ddl_event_guard(void) {
    LockRelationOid(EventTriggerRelationId,ShareLock);
    control_sql("SELECT 1 FROM pg_catalog.pg_event_trigger WHERE evtenabled<>'D' AND evtevent IN ('ddl_command_start','ddl_command_end','sql_drop') LIMIT 1",true);
    if(SPI_processed)lemo_pg_unsupported("managed DDL requires DDL event triggers to be disabled");
}

static void check_ddl_reply(void *reply,const char *operation,const char *mapping,
                             const char *source,const char *table) {
    if(lemo_pg_ddl_count(reply)!=1 || !lemo_pg_ddl_identity_matches(
       lemo_pg_ddl_text(reply,0,0),lemo_pg_ddl_text(reply,0,1),lemo_pg_ddl_text(reply,0,2),
       lemo_pg_ddl_text(reply,0,4),operation,mapping,source,table))
        lemo_pg_unsupported("SQL DDL reply identity mismatch");
}

static bool create_name_lock(Oid ns,const char *name,bool background) {
    const uint32 key=hash_bytes((const unsigned char *)name,strlen(name));
    if(background)return DatumGetBool(DirectFunctionCall2(pg_try_advisory_xact_lock_int4,
        ObjectIdGetDatum(ns),UInt32GetDatum(key)));
    DirectFunctionCall2(pg_advisory_xact_lock_int4,ObjectIdGetDatum(ns),UInt32GetDatum(key));
    return true;
}

static void create_mapping(const char *schema,const char *name,const char *source,const char *mapping,
                           const char *table,const LemoPgField *fields,uint32 count) {
    StringInfoData sql;
    const bool saved_event_triggers=event_triggers;
    initStringInfo(&sql);
    appendStringInfo(&sql,"CREATE FOREIGN TABLE %s (",quote_qualified_identifier(schema,name));
    for(uint32 i=0;i<count;++i) {
        const LemoPgField *field=&fields[i];
        appendStringInfo(&sql,"%s%s %s%s",i?", ":"",quote_identifier(field->name),column_type(field),
                         field->nullable?"":" NOT NULL");
    }
    appendStringInfo(&sql,") SERVER lemo OPTIONS (source %s, table_id %s, mapping_id %s)",
        quote_literal_cstr(source),quote_literal_cstr(table),quote_literal_cstr(mapping));
    PG_TRY();{
        event_triggers=false;
        if(SPI_execute(sql.data,false,0)!=SPI_OK_UTILITY)elog(ERROR,"cannot create managed table mapping");
    }PG_FINALLY();{event_triggers=saved_event_triggers;}PG_END_TRY();
    CommandCounterIncrement();
}

static Oid mapping_owner(Oid relid) {
    Relation rel=table_open(relid,NoLock);
    Oid owner=rel->rd_rel->relowner;
    table_close(rel,NoLock);
    return owner;
}

static bool recover_create(const char *client,const char *source,const char *mapping,
                            const char *operation,const char *table,Oid ns,bool background) {
    const char *sep=strchr(source+Min(strlen(source),8),':');
    void *volatile reply=NULL,*volatile binding=NULL;
    LemoPgError error;
    volatile bool applied=true;
    if(strncmp(source,"managed:",8) || !sep || !sep[1])lemo_pg_unsupported("invalid CREATE source identity");
    const char *name=sep+1;
    const Oid remote_ns=ns;
    ns=projection_id('n',remote_ns,true);
    if(!create_name_lock(ns,name,background))return false;
    PG_TRY();{
        reply=create_request(source,"recover",client,mapping,operation,table,remote_ns,NULL,0,0,false,NULL,0);
        check_ddl_reply(reply,operation,mapping,source,table);
        if(lemo_pg_ddl_create_namespace(reply,0)!=remote_ns)lemo_pg_unsupported("CREATE namespace identity changed");
        const char *state=lemo_pg_ddl_text(reply,0,3);
        if(!strcmp(state,"committed")) {
            if(lemo_pg_ddl_create_superseded(reply,0)) {
                record_outcome(operation,mapping,table,"create_superseded");
            } else {
                LockDatabaseObject(NamespaceRelationId,ns,0,AccessShareLock);
                const char *schema=get_namespace_name(ns);
                if(!schema || strlen(schema)!=(size_t)(sep-(source+8)) || strncmp(schema,source+8,strlen(schema)))
                    lemo_pg_unsupported("original PG schema changed before CREATE recovery");
                const Oid owner=projection_id('r',lemo_pg_ddl_create_owner(reply,0),true);
                if(!OidIsValid(owner) || !superuser_arg(owner) ||
                   get_role_oid(lemo_pg_ddl_text(reply,0,5),true)!=owner)
                    lemo_pg_unsupported("original CREATE administrator changed");
                binding=lemo_pg_ddl_binding(reply,0,1,&error);
                if(!binding)lemo_pg_abi_error(&error);
                Oid relid=get_relname_relid(name,ns);
                if(!OidIsValid(relid)) {
                    uint32 count=lemo_pg_field_count(binding);
                    LemoPgField *fields=palloc(sizeof(*fields)*count);
                    for(uint32 i=0;i<count;++i)
                        if(!lemo_pg_field(binding,i,&fields[i]))elog(ERROR,"invalid CREATE recovery Schema");
                    ddl_event_guard();
                    Oid saved_user;int saved_context;
                    GetUserIdAndSecContext(&saved_user,&saved_context);
                    PG_TRY();{
                        SetUserIdAndSecContext(owner,saved_context|SECURITY_LOCAL_USERID_CHANGE);
                        create_mapping(schema,name,source,mapping,table,fields,count);
                    }PG_FINALLY();{SetUserIdAndSecContext(saved_user,saved_context);}PG_END_TRY();
                    relid=get_relname_relid(name,ns);
                } else if(background) {
                    applied=ConditionalLockRelationOid(relid,AccessExclusiveLock);
                } else LockRelationOid(relid,AccessExclusiveLock);
                if(applied) {
                    if(get_relname_relid(name,ns)!=relid || !lemo_pg_mapped(relid) ||
                       strcmp(mapping_id(relid),mapping) || strcmp(lemo_pg_mapped_source(relid),source) ||
                       mapping_owner(relid)!=owner || !matches(relid,binding))
                        lemo_pg_unsupported("CREATE recovery target conflicts with the original PG mapping");
                    record_outcome(operation,mapping,table,"applied");
                }
            }
            if(applied)ForceSyncCommit();
        } else if(strcmp(state,"aborted"))lemo_pg_unsupported("SQL CREATE recovery is unresolved");
    }PG_FINALLY();{lemo_pg_ddl_free(reply);lemo_pg_plan_free(binding);}PG_END_TRY();
    return applied;
}

static bool recover_drop(const char *client,const char *source,const char *mapping,
                         const char *operation,const char *table,bool background) {
    Oid relid=find_mapping(mapping);
    void *volatile reply=NULL;
    if(OidIsValid(relid)) {
        if(background) {
            if(!ConditionalLockRelationOid(relid,AccessExclusiveLock))return false;
        } else LockRelationOid(relid,AccessExclusiveLock);
        if(find_mapping(mapping)!=relid || !lemo_pg_mapped(relid) ||
           strcmp(lemo_pg_mapped_source(relid),source) || strcmp(lemo_pg_mapped_table_id(relid),table))
            lemo_pg_unsupported("SQL drop mapping identity changed");
    }
    PG_TRY();{
        reply=request(source,"recover",client,mapping,operation,table,"",0,0,0,true);
        check_ddl_reply(reply,operation,mapping,source,table);
        const char *state=lemo_pg_ddl_text(reply,0,3);
        if(!strcmp(state,"committed")) {
            if(OidIsValid(relid)) {
                standalone_mapping(relid);
                ddl_event_guard();
                const char *name=quote_qualified_identifier(get_namespace_name(get_rel_namespace(relid)),get_rel_name(relid));
                const bool saved_event_triggers=event_triggers;
                PG_TRY();{
                    event_triggers=false;
                    if(SPI_execute(psprintf("DROP FOREIGN TABLE %s RESTRICT",name),false,0)!=SPI_OK_UTILITY)
                        elog(ERROR,"cannot remove original SQL drop mapping");
                }PG_FINALLY();{event_triggers=saved_event_triggers;}PG_END_TRY();
                if(OidIsValid(find_mapping(mapping)))elog(ERROR,"original SQL drop mapping still exists");
            }
            record_outcome(operation,mapping,table,OidIsValid(relid)?"applied":"mapping_removed");
            ForceSyncCommit();
        } else if(strcmp(state,"aborted"))lemo_pg_unsupported("SQL drop recovery is unresolved");
    }PG_FINALLY();{lemo_pg_ddl_free(reply);}PG_END_TRY();
    return true;
}

static bool recover_one(const char *client,const char *source,const char *mapping,const char *operation,const char *dropped_table,bool background) {
    if(*dropped_table)return recover_drop(client,source,mapping,operation,dropped_table,background);
    Oid relid=find_mapping(mapping);void *volatile reply=NULL,*volatile before=NULL,*volatile after=NULL;LemoPgError error;
    if(!OidIsValid(relid)) {
        PG_TRY();{
            reply=request(source,"recover",client,mapping,operation,"","",0,0,0,false);
            if(lemo_pg_ddl_count(reply)!=1)lemo_pg_unsupported("missing retired DDL mapping operation");
            const char *state=lemo_pg_ddl_text(reply,0,3);
            if(strcmp(state,"committed") && strcmp(state,"aborted"))lemo_pg_unsupported("retired mapping DDL is unresolved");
            after=lemo_pg_ddl_binding(reply,0,!strcmp(state,"committed"),&error);if(!after)lemo_pg_abi_error(&error);
            record_outcome(operation,mapping,lemo_pg_source_table_id(after),"mapping_removed");
            control_sql(psprintf("INSERT INTO lemo_control.ddl_recovery_errors VALUES(%s,%s,'mapping removed; original DDL was not applied to a replacement') ON CONFLICT(operation) DO UPDATE SET message=EXCLUDED.message",quote_literal_cstr(operation),quote_literal_cstr(mapping)),false);
        }PG_FINALLY();{lemo_pg_ddl_free(reply);lemo_pg_plan_free(after);}PG_END_TRY();return true;
    }
    if(background){if(!ConditionalLockRelationOid(relid,AccessExclusiveLock))return false;}else LockRelationOid(relid,AccessExclusiveLock);
    if(!lemo_pg_mapped(relid) || strcmp(mapping_id(relid),mapping) || strcmp(lemo_pg_mapped_source(relid),source))lemo_pg_unsupported("DDL source mapping changed");
    standalone_mapping(relid);
    PG_TRY();{
        reply=request(source,"recover",client,mapping,operation,"","",0,0,0,false);
        if(lemo_pg_ddl_count(reply)!=1)lemo_pg_unsupported("missing recovery operation");
        if(!strcmp(lemo_pg_ddl_text(reply,0,3),"committed")) {
            before=lemo_pg_ddl_binding(reply,0,0,&error);after=lemo_pg_ddl_binding(reply,0,1,&error);if(!before || !after)lemo_pg_abi_error(&error);
            if(strcmp(lemo_pg_mapped_table_id(relid),lemo_pg_source_table_id(after)))lemo_pg_unsupported("DDL target identity changed");
            control_sql(psprintf("SELECT 1 FROM lemo_control.ddl_receipts WHERE operation=%s AND mapping=%s AND table_id=%s",quote_literal_cstr(operation),quote_literal_cstr(mapping),quote_literal_cstr(lemo_pg_source_table_id(after))),true);
            if(!SPI_processed){apply_mapping(relid,before,after);receipt(operation,mapping,after);}
        } else if(strcmp(lemo_pg_ddl_text(reply,0,3),"aborted"))lemo_pg_unsupported("DDL recovery is unresolved");
    }PG_FINALLY();{lemo_pg_ddl_free(reply);lemo_pg_plan_free(before);lemo_pg_plan_free(after);}PG_END_TRY();
    return true;
}
/* Acknowledge only in a subsequent transaction: a local mapping change and its
 * receipt may still roll back until CommitTransactionCommand has completed. */
static bool receipt_exists(const void *list,uint32 i) {
    const char *operation=lemo_pg_ddl_text(list,i,0),*mapping=lemo_pg_ddl_text(list,i,1);
    const char *table=lemo_pg_ddl_text(list,i,4);
    char *identity=*table?psprintf(" AND table_id=%s",quote_literal_cstr(table)):"";
    control_sql(psprintf("SELECT 1 FROM lemo_control.ddl_receipts WHERE operation=%s AND mapping=%s%s",
        quote_literal_cstr(operation),quote_literal_cstr(mapping),identity),true);
    return SPI_processed==1;
}
static bool recover_item(const char *client,void *list,uint32 i,bool background,bool can_ack) {
    const char *operation=lemo_pg_ddl_text(list,i,0),*mapping=lemo_pg_ddl_text(list,i,1);
    const char *source=lemo_pg_ddl_text(list,i,2),*state=lemo_pg_ddl_text(list,i,3);
    const char *table=lemo_pg_ddl_text(list,i,4);
    const Oid ns=lemo_pg_ddl_create_namespace(list,i);
    if(!strcmp(state,"aborted") || (!strcmp(state,"committed") && receipt_exists(list,i))) {
        /* Only the background worker can acknowledge. A manual invocation
         * may observe its own uncommitted receipt in an explicit transaction. */
        if(background && can_ack) {
            void *reply=ns?create_request(source,"ack",client,mapping,operation,table,ns,NULL,0,0,false,NULL,0):
                request(source,"ack",client,mapping,operation,table,"",0,0,0,*table!=0);
            lemo_pg_ddl_free(reply);
            return true;
        }
        return false;
    }
    if(ns)return recover_create(client,source,mapping,operation,table,ns,background);
    return recover_one(client,source,mapping,operation,table,background);
}
static void recover_all(bool background) {
    char *client=origin();void *volatile list=NULL;uint32 i;
    PG_TRY();{
        list=request("","list",client,"","","","",0,0,0,false);
        const uint32 count=lemo_pg_ddl_count(list);
        bool *can_ack=palloc0(sizeof(bool)*count);
        if(background) {
            for(i=0;i<count;++i) {
                const char *state=lemo_pg_ddl_text(list,i,3);
                can_ack[i]=!strcmp(state,"aborted") || (!strcmp(state,"committed") && receipt_exists(list,i));
            }
            if (count && projection_enabled()) {
                // A PG commit becomes visible before XACT_EVENT_COMMIT
                // publishes its snapshot. Only acknowledge receipts covered
                // by a revision already durable at the Catalog.
                control_sql("SELECT revision FROM lemo_control.projection WHERE singleton",true);
                if (SPI_processed != 1) elog(ERROR,"missing PG projection");
                projection_rpc(SPI_getvalue(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1),"",NULL);
            }
        }
        for(i=0;i<count;++i) {
            MemoryContext saved_context=CurrentMemoryContext;
            ResourceOwner saved_owner=CurrentResourceOwner;
            const char *operation=lemo_pg_ddl_text(list,i,0);
            const char *mapping=lemo_pg_ddl_text(list,i,1);
            BeginInternalSubTransaction(NULL);
            PG_TRY();{
                if(recover_item(client,list,i,background,can_ack[i])) {
                    control_sql(psprintf("DELETE FROM lemo_control.ddl_recovery_errors e WHERE operation=%s AND NOT EXISTS(SELECT 1 FROM lemo_control.ddl_receipts r WHERE r.operation=e.operation AND r.outcome='mapping_removed')",quote_literal_cstr(operation)),false);
                    if (SPI_processed) lemo_pg_projection_changed();
                }
                ReleaseCurrentSubTransaction();
            }PG_CATCH();{
                ErrorData *failure;
                MemoryContextSwitchTo(saved_context);
                failure=CopyErrorData();
                if(background)EmitErrorReport();
                FlushErrorState();
                RollbackAndReleaseCurrentSubTransaction();
                MemoryContextSwitchTo(saved_context);
                CurrentResourceOwner=saved_owner;
                if(failure->sqlerrcode==ERRCODE_QUERY_CANCELED)ReThrowError(failure);
                control_sql(psprintf("INSERT INTO lemo_control.ddl_recovery_errors VALUES(%s,%s,%s) ON CONFLICT(operation) DO UPDATE SET message=EXCLUDED.message WHERE ddl_recovery_errors.message IS DISTINCT FROM EXCLUDED.message",
                    quote_literal_cstr(operation),quote_literal_cstr(mapping),quote_literal_cstr(failure->message)),false);
                if (SPI_processed) lemo_pg_projection_changed();
                FreeErrorData(failure);
            }PG_END_TRY();
            MemoryContextSwitchTo(saved_context);
            CurrentResourceOwner=saved_owner;
        }
    }PG_FINALLY();{lemo_pg_ddl_free(list);}PG_END_TRY();
}
Datum lemo_recover_ddl(PG_FUNCTION_ARGS) {
    if(!superuser())ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("DDL reconciliation requires administrator")));
    SPI_connect();PG_TRY();{recover_all(false);}PG_FINALLY();{SPI_finish();}PG_END_TRY();PG_RETURN_VOID();
}
Datum lemo_ddl_status(PG_FUNCTION_ARGS) {
    char *result;
    if(!superuser())ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("DDL diagnostics requires administrator")));
    SPI_connect();PG_TRY();{
        control_sql("SELECT coalesce(json_agg(row_to_json(t)), '[]'::json)::text FROM (SELECT coalesce(r.operation,e.operation) AS operation,coalesce(r.mapping,e.mapping) AS mapping,r.table_id,r.outcome,e.message FROM lemo_control.ddl_receipts r FULL JOIN lemo_control.ddl_recovery_errors e USING(operation)) t",true);
        result=SPI_palloc(strlen(SPI_getvalue(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1))+1);strcpy(result,SPI_getvalue(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1));
    }PG_FINALLY();{SPI_finish();}PG_END_TRY();PG_RETURN_TEXT_P(cstring_to_text(result));
}
Datum lemo_ddl_initialize(PG_FUNCTION_ARGS) {
    LemoPgError error;char id[96];
    if(!superuser())ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("DDL initialization requires administrator")));
    if(!lemo_pg_new_identity(id,sizeof(id),&error))lemo_pg_abi_error(&error);
    SPI_connect();PG_TRY();{
        control_sql("CREATE SCHEMA IF NOT EXISTS lemo_control; REVOKE ALL ON SCHEMA lemo_control FROM PUBLIC; CREATE TABLE IF NOT EXISTS lemo_control.ddl_state(singleton boolean PRIMARY KEY CHECK(singleton),origin text NOT NULL); CREATE TABLE IF NOT EXISTS lemo_control.ddl_receipts(operation text PRIMARY KEY,mapping text NOT NULL,table_id text NOT NULL,outcome text NOT NULL DEFAULT 'applied'); CREATE TABLE IF NOT EXISTS lemo_control.ddl_recovery_errors(operation text PRIMARY KEY,mapping text NOT NULL,message text NOT NULL); REVOKE ALL ON lemo_control.ddl_state,lemo_control.ddl_receipts,lemo_control.ddl_recovery_errors FROM PUBLIC",false);
        control_sql(psprintf("INSERT INTO lemo_control.ddl_state VALUES(true,%s) ON CONFLICT DO NOTHING",quote_literal_cstr(id)),false);
        {
            uint64 count,i;Oid *relations;
            control_sql("SELECT f.ftrelid FROM pg_catalog.pg_foreign_table f JOIN pg_catalog.pg_foreign_server s ON s.oid=f.ftserver JOIN pg_catalog.pg_foreign_data_wrapper w ON w.oid=s.srvfdw WHERE w.fdwname='lemo_fdw' AND EXISTS(SELECT 1 FROM pg_catalog.pg_options_to_table(f.ftoptions) o WHERE o.option_name='table_id') AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_options_to_table(f.ftoptions) o WHERE o.option_name='mapping_id') ORDER BY f.ftrelid",true);
            count=SPI_processed;relations=palloc(sizeof(Oid)*count);
            for(i=0;i<count;++i){bool isnull;relations[i]=DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[i],SPI_tuptable->tupdesc,1,&isnull));}
            for(i=0;i<count;++i){Oid relid=relations[i];if(!lemo_pg_new_identity(id,sizeof(id),&error))lemo_pg_abi_error(&error);
                if(SPI_execute(psprintf("ALTER FOREIGN TABLE %s.%s OPTIONS (ADD mapping_id %s)",quote_identifier(get_namespace_name(get_rel_namespace(relid))),quote_identifier(get_rel_name(relid)),quote_literal_cstr(id)),false,0)!=SPI_OK_UTILITY)elog(ERROR,"cannot upgrade mapping identity");}
        }
        projection_bootstrap();
    }PG_FINALLY();{SPI_finish();}PG_END_TRY();PG_RETURN_VOID();
}
static bool drop_utility(PlannedStmt *stmt,const char *text,bool readonly,ProcessUtilityContext context,
                         ParamListInfo params,QueryEnvironment *env,DestReceiver *dest,
                         QueryCompletion *completion,ProcessUtility_hook_type previous) {
    DropStmt *drop=castNode(DropStmt,stmt->utilityStmt);
    ListCell *cell;
    RangeVar *target=NULL;
    Oid relid=InvalidOid;
    char operation[96];
    LemoPgError error;
    void *volatile reply=NULL;
    volatile bool committing=false;
    if(drop->removeType!=OBJECT_TABLE)return false;
    foreach(cell,drop->objects) {
        RangeVar *candidate=makeRangeVarFromNameList(lfirst(cell));
        Oid oid=RangeVarGetRelid(candidate,NoLock,true);
        if(OidIsValid(oid) && lemo_pg_mapped(oid)) {
            target=candidate;
            relid=oid;
            break;
        }
    }
    if(!target)return false;
    if(list_length(drop->objects)!=1 || drop->behavior!=DROP_RESTRICT || drop->missing_ok || drop->concurrent)
        lemo_pg_unsupported("managed DROP requires one table and RESTRICT");
    PreventInTransactionBlock(context==PROCESS_UTILITY_TOPLEVEL,"lemo DROP TABLE");
    if(XactReadOnly || XactIsoLevel!=XACT_READ_COMMITTED)
        lemo_pg_unsupported("DROP requires writable autocommit at READ COMMITTED");

    /* Match PG's owner or schema-owner check before waiting for the lock.
     * The native DROP repeats its permission and dependency checks. */
    Oid namespace_id=get_rel_namespace(relid);
    if(!object_ownercheck(RelationRelationId,relid,GetUserId()) &&
       !object_ownercheck(NamespaceRelationId,namespace_id,GetUserId()))
        aclcheck_error(ACLCHECK_NOT_OWNER,OBJECT_FOREIGN_TABLE,target->relname);
    if(RangeVarGetRelid(target,AccessExclusiveLock,false)!=relid || !lemo_pg_mapped(relid))
        ereport(ERROR,(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),errmsg("DROP target changed while acquiring its lock")));
    const char *table=pstrdup(lemo_pg_mapped_table_id(relid));
    const char *mapping=pstrdup(mapping_id(relid));
    const char *source=pstrdup(lemo_pg_mapped_source(relid));
    if(!*table)lemo_pg_unsupported("DROP target requires stable managed table identity");
    if(!lemo_pg_new_identity(operation,sizeof(operation),&error))lemo_pg_abi_error(&error);
    SetConfigOption("lemo.session_last_ddl_operation",operation,PGC_INTERNAL,PGC_S_OVERRIDE);
    SPI_connect();
    PG_TRY();{
        PG_TRY();{
            standalone_mapping(relid);
            ddl_event_guard();
            char *client=origin();
            if(find_mapping(mapping)!=relid)lemo_pg_unsupported("DROP requires a unique mapping identity");
            PlannedStmt *local=copyObject(stmt);
            DropStmt *native=castNode(DropStmt,local->utilityStmt);
            native->removeType=OBJECT_FOREIGN_TABLE;
            native->objects=list_make1(list_make2(makeString(get_namespace_name(get_rel_namespace(relid))),
                                                  makeString(get_rel_name(relid))));
            const bool saved_event_triggers=event_triggers;
            PG_TRY();{
                event_triggers=false;
                if(previous)previous(local,text,readonly,context,params,env,dest,completion);
                else standard_ProcessUtility(local,text,readonly,context,params,env,dest,completion);
            }PG_FINALLY();{event_triggers=saved_event_triggers;}PG_END_TRY();
            if(OidIsValid(find_mapping(mapping)))elog(ERROR,"original SQL drop mapping still exists");
            reply=request(source,"prepare",client,mapping,operation,table,"",0,0,0,true);
            check_ddl_reply(reply,operation,mapping,source,table);
            if(strcmp(lemo_pg_ddl_text(reply,0,3),"prepared"))
                lemo_pg_unsupported("SQL drop operation is not newly prepared");
            lemo_pg_ddl_free(reply);reply=NULL;
            committing=true;
            reply=request(source,"commit",client,mapping,operation,table,"",0,0,0,true);
            check_ddl_reply(reply,operation,mapping,source,table);
            if(strcmp(lemo_pg_ddl_text(reply,0,3),"committed"))
                lemo_pg_unsupported("SQL drop commit is unconfirmed");
            record_outcome(operation,mapping,table,"applied");
            ForceSyncCommit();
            if(completion)SetQueryCompletion(completion,CMDTAG_DROP_TABLE,0);
        }PG_CATCH();{
            if(committing && geterrcode()!=ERRCODE_T_R_SERIALIZATION_FAILURE) {
                ErrorData *failure=CopyErrorData();FlushErrorState();
                ereport(ERROR,(errcode(ERRCODE_TRANSACTION_RESOLUTION_UNKNOWN),
                    errmsg("lemo DROP requires confirmation; operation=%s; %s",operation,failure->message)));
            }
            PG_RE_THROW();
        }PG_END_TRY();
    }PG_FINALLY();{lemo_pg_ddl_free(reply);SPI_finish();}PG_END_TRY();
    return true;
}

static bool managed_name(const char *name) {
    return *name && strlen(name)<NAMEDATALEN &&
        strspn(name,"abcdefghijklmnopqrstuvwxyz0123456789_")==strlen(name);
}

static LemoPgField create_column(ColumnDef *column,uint32 id) {
    LemoPgField field={.id=id,.nullable=!column->is_not_null,.name=column->colname};
    Oid type;
    int32 typmod;
    ListCell *cell;
    bool specified=column->is_not_null;
    if(!managed_name(column->colname) || !strcmp(column->colname,"file_row_number") ||
       column->raw_default || column->cooked_default || column->identity || column->generated ||
       column->collClause || column->fdwoptions || column->compression || column->storage)
        lemo_pg_unsupported("CREATE supports plain scalar column definitions");
    foreach(cell,column->constraints) {
        Constraint *constraint=lfirst_node(Constraint,cell);
        if(constraint->conname || (constraint->contype!=CONSTR_NULL && constraint->contype!=CONSTR_NOTNULL))
            lemo_pg_unsupported("CREATE supports only column nullability");
        const bool nullable=constraint->contype==CONSTR_NULL;
        if(specified && field.nullable!=nullable)
            ereport(ERROR,(errcode(ERRCODE_SYNTAX_ERROR),errmsg("conflicting NULL/NOT NULL declarations for column %s",column->colname)));
        field.nullable=nullable;
        specified=true;
    }
    typenameTypeIdAndMod(NULL,column->typeName,&type,&typmod);
    if(type==INT8OID)field.type=0;
    else if(type==INT4OID || type==INT2OID)field.type=5;
    else if(type==BOOLOID)field.type=2;
    else if(type==TEXTOID)field.type=3;
    else if(type==DATEOID)field.type=4;
    else if(type==FLOAT4OID)field.type=8;
    else if(type==FLOAT8OID)field.type=6;
    else if(type==BYTEAOID)field.type=10;
    else if(type==TIMESTAMPOID)field.type=11;
    else if(type==TIMESTAMPTZOID)field.type=13;
    else if(type==TIMEOID)field.type=12;
    else if(type==UUIDOID)field.type=9;
    else if(type==NUMERICOID && typmod>=VARHDRSZ) {
        field.type=1;
        field.precision=((typmod-VARHDRSZ)>>16)&65535;
        field.scale=(typmod-VARHDRSZ)&2047;
        if(!field.precision || field.precision>38 || field.scale>field.precision)
            lemo_pg_unsupported("unsupported CREATE decimal typmod");
    } else lemo_pg_unsupported("unsupported CREATE scalar type");
    if(field.type!=1 && typmod!=-1)lemo_pg_unsupported("CREATE type modifiers unsupported");
    return field;
}

static bool create_utility(PlannedStmt *stmt,ProcessUtilityContext context,QueryCompletion *completion) {
    CreateStmt *create=castNode(CreateStmt,stmt->utilityStmt);
    const uint32 count=list_length(create->tableElts);
    if(!superuser())ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("managed CREATE requires a PG administrator")));
    PreventInTransactionBlock(context==PROCESS_UTILITY_TOPLEVEL,"lemo CREATE TABLE");
    if(XactReadOnly || XactIsoLevel!=XACT_READ_COMMITTED)
        lemo_pg_unsupported("CREATE requires writable autocommit at READ COMMITTED");
    if(!count || count>1000 || create->if_not_exists || create->inhRelations || create->partbound ||
       create->partspec || create->ofTypename || create->constraints || create->tablespacename ||
       create->accessMethod || create->oncommit!=ONCOMMIT_NOOP ||
       create->relation->relpersistence!=RELPERSISTENCE_PERMANENT)
        lemo_pg_unsupported("CREATE requires a single permanent table with plain columns");
    RangeVar *target=copyObject(create->relation);
    const Oid ns=RangeVarGetAndCheckCreationNamespace(target,NoLock,NULL);
    const char *schema=get_namespace_name(ns),*name=target->relname;
    if(target->relpersistence!=RELPERSISTENCE_PERMANENT || !schema || !managed_name(schema) || !managed_name(name))
        lemo_pg_unsupported("CREATE requires simple names in a configured permanent PG schema");
    create_name_lock(ns,name,false);
    if(OidIsValid(get_relname_relid(name,ns)))
        ereport(ERROR,(errcode(ERRCODE_DUPLICATE_TABLE),errmsg("relation %s already exists",name)));
    const char *source=psprintf("managed:%s:%s",schema,name);
    LemoPgField *fields=palloc(sizeof(*fields)*count);
    uint32 i=0;
    ListCell *cell;
    foreach(cell,create->tableElts) {
        if(!IsA(lfirst(cell),ColumnDef))lemo_pg_unsupported("CREATE requires explicit column definitions");
        fields[i]=create_column(lfirst_node(ColumnDef,cell),i+1);
        for(uint32 j=0;j<i;++j)if(!strcmp(fields[j].name,fields[i].name))
            ereport(ERROR,(errcode(ERRCODE_DUPLICATE_COLUMN),errmsg("column %s already exists",fields[i].name)));
        ++i;
    }
    uint32 partition_source=0;
    bool partition_day=false;
    const char *partition_column=NULL;
    const char *multi_spec=NULL;
    LemoPgPartitionField *partition_fields=NULL;
    uint32 partition_count=0;
    ListCell *option_cell;
    foreach(option_cell,create->options) {
        DefElem *option=lfirst_node(DefElem,option_cell);
        if(!option->defnamespace && !strcmp(option->defname,"lemo_partition_by") && !partition_column)
            partition_column=defGetString(option);
        else if(!option->defnamespace && !strcmp(option->defname,"lemo_partition_spec") && !multi_spec)
            multi_spec=defGetString(option);
        else if(!option->defnamespace && !strcmp(option->defname,"lemo_partition_transform") &&
                !partition_day && !strcmp(defGetString(option),"day"))
            partition_day=true;
        else
            lemo_pg_unsupported("unsupported managed CREATE option");
    }
    if(partition_column) {
        for(uint32 j=0;j<count;++j)
            if(!strcmp(fields[j].name,partition_column))
                partition_source=fields[j].id;
        if(!partition_source)
            lemo_pg_unsupported("lemo_partition_by must name a declared column");
    }
    if(partition_day && !partition_source)
        lemo_pg_unsupported("lemo_partition_transform requires lemo_partition_by");
    if (multi_spec) {
        if (partition_column || partition_day)
            lemo_pg_unsupported("lemo_partition_spec cannot be combined with the single-field options");
        partition_fields = palloc_array(LemoPgPartitionField, count);
        const char *next = multi_spec;
        for (;;) {
            if (partition_count == count)
                lemo_pg_unsupported("partition specification exceeds the declared column count");
            LemoPgPartitionField *field = &partition_fields[partition_count];
            const char *end = parse_partition_field(next, fields, count, field);
            for (uint32 i = 0; i < partition_count; ++i)
                if (partition_fields[i].source_id == field->source_id)
                    lemo_pg_unsupported("partition fields require distinct source columns");
            ++partition_count;
            if (!*end) break;
            if (*end != ',')
                lemo_pg_unsupported("partition fields must be separated by commas");
            next = end + 1;
        }
    }
    LemoPgError error;
    char operation[96],mapping[96];
    if(!lemo_pg_new_identity(operation,sizeof(operation),&error) ||
       !lemo_pg_new_identity(mapping,sizeof(mapping),&error))lemo_pg_abi_error(&error);
    SetConfigOption("lemo.session_last_ddl_operation",operation,PGC_INTERNAL,PGC_S_OVERRIDE);
    void *volatile reply=NULL,*volatile binding=NULL;
    volatile bool committing=false;
    SPI_connect();
    PG_TRY();{
        PG_TRY();{
            ddl_event_guard();
            const char *client=origin();
            const Oid remote_ns=projection_id('n',ns,false);
            reply=create_request(source,multi_spec?"prepare-partition-spec":partition_day?"prepare-day":"prepare",client,mapping,operation,"",remote_ns,fields,count,partition_source,partition_day,partition_fields,partition_count);
            const char *table=pstrdup(lemo_pg_ddl_text(reply,0,4));
            check_ddl_reply(reply,operation,mapping,source,table);
            if(!*table || lemo_pg_ddl_create_namespace(reply,0)!=remote_ns ||
               strcmp(lemo_pg_ddl_text(reply,0,3),"prepared"))
                lemo_pg_unsupported("SQL CREATE operation is not newly prepared");
            create_mapping(schema,name,source,mapping,table,fields,count);
            const Oid relid=get_relname_relid(name,ns);
            if(!lemo_pg_mapped(relid) || strcmp(mapping_id(relid),mapping) ||
               strcmp(lemo_pg_mapped_source(relid),source) || strcmp(lemo_pg_mapped_table_id(relid),table))
                lemo_pg_unsupported("local CREATE mapping identity changed");
            lemo_pg_ddl_free(reply);reply=NULL;
            committing=true;
            reply=create_request(source,"commit",client,mapping,operation,table,remote_ns,NULL,0,0,false,NULL,0);
            check_ddl_reply(reply,operation,mapping,source,table);
            if(strcmp(lemo_pg_ddl_text(reply,0,3),"committed"))
                lemo_pg_unsupported("SQL CREATE commit is unconfirmed");
            binding=lemo_pg_ddl_binding(reply,0,1,&error);
            if(!binding)lemo_pg_abi_error(&error);
            if(!matches(relid,binding))lemo_pg_unsupported("local CREATE mapping differs from committed Schema");
            record_outcome(operation,mapping,table,"applied");
            ForceSyncCommit();
            if(completion)SetQueryCompletion(completion,CMDTAG_CREATE_TABLE,0);
        }PG_CATCH();{
            if(committing && geterrcode()!=ERRCODE_T_R_SERIALIZATION_FAILURE && geterrcode()!=ERRCODE_DUPLICATE_TABLE) {
                ErrorData *failure=CopyErrorData();FlushErrorState();
                ereport(ERROR,(errcode(ERRCODE_TRANSACTION_RESOLUTION_UNKNOWN),
                    errmsg("lemo CREATE requires confirmation; operation=%s; %s",operation,failure->message)));
            }
            PG_RE_THROW();
        }PG_END_TRY();
    }PG_FINALLY();{lemo_pg_ddl_free(reply);lemo_pg_plan_free(binding);SPI_finish();}PG_END_TRY();
    return true;
}

bool lemo_pg_schema_utility(PlannedStmt *stmt,const char *text,bool readonly,ProcessUtilityContext context,ParamListInfo params,QueryEnvironment *env,DestReceiver *dest,QueryCompletion *completion,ProcessUtility_hook_type previous) {
    AlterTableStmt *alter;AlterTableCmd *command;ColumnDef *column;Oid relid,type;int32 typmod;uint32 kind,precision=0,scale=0;
    ListCell *cell;char operation[96];char *client,*mapping,*source,*table_id;void *volatile prepared=NULL,*volatile committed=NULL,*volatile base=NULL,*volatile result=NULL;LemoPgError error;volatile bool publishing=false;
    if(applying_mapping)return false;
    if(IsA(stmt->utilityStmt,CreateStmt))return create_utility(stmt,context,completion);
    if(IsA(stmt->utilityStmt,DropStmt))return drop_utility(stmt,text,readonly,context,params,env,dest,completion,previous);
    if(!IsA(stmt->utilityStmt,AlterTableStmt))return false;
    alter=(AlterTableStmt *)stmt->utilityStmt;
    if(alter->objtype!=OBJECT_TABLE)return false; /* Explicit FOREIGN TABLE remains the administrator mapping interface. */
    relid=RangeVarGetRelid(alter->relation,NoLock,alter->missing_ok);
    if(!OidIsValid(relid) || !lemo_pg_mapped(relid))return false;
    /* Existing administrative option edits remain local, including same-name
     * table-ID rebinding. Column additions use the managed DDL path. */
    foreach(cell,alter->cmds){AlterTableCmd *item=lfirst(cell);if(item->subtype==AT_AddColumn)break;}
    if(!cell)return false;
    PreventInTransactionBlock(context==PROCESS_UTILITY_TOPLEVEL,"lemo ALTER TABLE");
    if(XactReadOnly || XactIsoLevel!=XACT_READ_COMMITTED)lemo_pg_unsupported("DDL requires writable autocommit at READ COMMITTED");
    if(list_length(alter->cmds)!=1)lemo_pg_unsupported("DDL supports one optional column at a time");
    command=linitial_node(AlterTableCmd,alter->cmds);column=castNode(ColumnDef,command->def);
    if(command->missing_ok || column->is_not_null || column->raw_default || column->cooked_default || column->identity || column->generated || column->collClause || column->fdwoptions || column->compression || column->storage)lemo_pg_unsupported("DDL supports optional columns without defaults or modifiers");
    foreach(cell,column->constraints){Constraint *constraint=lfirst(cell);if(constraint->contype!=CONSTR_NULL)lemo_pg_unsupported("DDL column constraints unsupported");}
    typenameTypeIdAndMod(NULL,column->typeName,&type,&typmod);
    if(type==INT8OID)kind=0;else if(type==INT4OID || type==INT2OID)kind=5;else if(type==BOOLOID)kind=2;else if(type==TEXTOID)kind=3;else if(type==DATEOID)kind=4;
    else if(type==FLOAT4OID)kind=8;else if(type==FLOAT8OID)kind=6;else if(type==BYTEAOID)kind=10;
    else if(type==TIMESTAMPOID)kind=11;else if(type==TIMESTAMPTZOID)kind=13;
    else if(type==TIMEOID)kind=12;else if(type==UUIDOID)kind=9;
    else if(type==NUMERICOID && typmod>=VARHDRSZ){kind=1;precision=((typmod-VARHDRSZ)>>16)&65535;scale=(typmod-VARHDRSZ)&2047;if(!precision || precision>38 || scale>precision)lemo_pg_unsupported("unsupported DDL decimal typmod");}
    else lemo_pg_unsupported("unsupported DDL scalar type");
    if(kind!=1 && typmod!=-1)lemo_pg_unsupported("DDL type modifiers unsupported");
    alter=copyObject(alter);alter->objtype=OBJECT_FOREIGN_TABLE;alter->relation->inh=false;relid=AlterTableLookupRelation(alter,AccessExclusiveLock);
    if(type==INT2OID) {
        ColumnDef *mapped=castNode(ColumnDef,linitial_node(AlterTableCmd,alter->cmds)->def);
        mapped->typeName=makeTypeNameFromOid(INT4OID,-1);
    }
    mapping=pstrdup(mapping_id(relid));source=pstrdup(lemo_pg_mapped_source(relid));table_id=pstrdup(lemo_pg_mapped_table_id(relid));
    if(!*table_id)lemo_pg_unsupported("DDL target requires stable managed table identity");
    if(!lemo_pg_new_identity(operation,sizeof(operation),&error))lemo_pg_abi_error(&error);
    SetConfigOption("lemo.session_last_ddl_operation",operation,PGC_INTERNAL,PGC_S_OVERRIDE);
    SPI_connect();standalone_mapping(relid);
    if(get_attnum(relid,column->colname)!=InvalidAttrNumber)ereport(ERROR,(errcode(ERRCODE_DUPLICATE_COLUMN),errmsg("column %s already exists",column->colname)));
    client=origin();
    PG_TRY();{
      PG_TRY();{
        prepared=request(source,"prepare",client,mapping,operation,table_id,column->colname,kind,precision,scale,false);
        if(lemo_pg_ddl_count(prepared)!=1 || strcmp(lemo_pg_ddl_text(prepared,0,3),"prepared"))lemo_pg_unsupported("DDL operation is not newly prepared");
        base=lemo_pg_ddl_binding(prepared,0,0,&error);if(!base)lemo_pg_abi_error(&error);
        if(!matches(relid,base))lemo_pg_unsupported("DDL target mapping is stale; reconcile before retry");
        {
            PlannedStmt *local=copyObject(stmt);local->utilityStmt=(Node *)alter;applying_mapping=true;
            if(previous)previous(local,text,readonly,context,params,env,dest,completion);else standard_ProcessUtility(local,text,readonly,context,params,env,dest,completion);
            applying_mapping=false;
        }
        publishing=true;committed=request(source,"commit",client,mapping,operation,table_id,"",0,0,0,false);
        result=lemo_pg_ddl_binding(committed,0,1,&error);if(!result)lemo_pg_abi_error(&error);
        CommandCounterIncrement();if(!matches(relid,result))lemo_pg_unsupported("local DDL differs from committed Schema");receipt(operation,mapping,result);
    }PG_CATCH();{
        applying_mapping=false;
        if(publishing && geterrcode()!=ERRCODE_T_R_SERIALIZATION_FAILURE){ErrorData *failure=CopyErrorData();FlushErrorState();ereport(ERROR,(errcode(ERRCODE_TRANSACTION_RESOLUTION_UNKNOWN),errmsg("lemo DDL requires confirmation; operation=%s; %s",operation,failure->message)));}
        PG_RE_THROW();
      }PG_END_TRY();
    }PG_FINALLY();{applying_mapping=false;lemo_pg_ddl_free(prepared);lemo_pg_ddl_free(committed);lemo_pg_plan_free(base);lemo_pg_plan_free(result);SPI_finish();}PG_END_TRY();return true;
}
// PG owns rotation. Limit completed files in this instance's private log
// directory without touching the writer, unrelated logs, or redirected paths.
static void prune_cluster_logs(void) {
    char expected[MAXPGPATH], current[MAXPGPATH+16], names[23][23];
    const time_t now = time(NULL);
    unsigned count = 0;
    if (!projection_key || !*projection_key || !Log_directory || !Log_filename ||
        strcmp(Log_filename, "pg-%Y%m%d-%H%M%S.log")) return;
    strlcpy(expected,DataDir,sizeof(expected));
    get_parent_directory(expected);
    get_parent_directory(expected);
    if (strlcat(expected,"/logs",sizeof(expected)) >= sizeof(expected) || strcmp(expected,Log_directory)) return;
    FILE *info = fopen(LOG_METAINFO_DATAFILE,"r");
    if (!info) return;
    const bool found = fgets(current,sizeof(current),info) && !strncmp(current,"stderr ",7);
    fclose(info);
    if (!found) return;
    current[strcspn(current,"\n")] = 0;
    const char *active = strrchr(current,'/');
    if (!active || strncmp(current+7,expected,strlen(expected)) || active != current+7+strlen(expected)) return;
    int fd = open(expected,O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0) return;
    DIR *dir = fdopendir(fd);
    if (!dir) { close(fd); return; }
    struct dirent *entry;
    while ((entry=readdir(dir))) {
        const char *name = entry->d_name;
        struct stat st;
        if (strlen(name)!=22 || strncmp(name,"pg-",3) || strspn(name+3,"0123456789")!=8 ||
            name[11]!='-' || strspn(name+12,"0123456789")!=6 || strcmp(name+18,".log") ||
            !strcmp(name,active+1) || fstatat(fd,name,&st,AT_SYMLINK_NOFOLLOW) ||
            !S_ISREG(st.st_mode) || st.st_mtime>=now) continue;
        if (now-st.st_mtime>=86400) {
            (void)unlinkat(fd,name,0);
        } else if (count<lengthof(names)) {
            strlcpy(names[count++],name,sizeof(names[0]));
        } else {
            unsigned oldest = 0;
            for (unsigned i=1;i<count;++i)
                if (strcmp(names[i],names[oldest])<0) oldest=i;
            if (strcmp(name,names[oldest])<0) {
                (void)unlinkat(fd,name,0);
            } else {
                (void)unlinkat(fd,names[oldest],0);
                strlcpy(names[oldest],name,sizeof(names[0]));
            }
        }
    }
    closedir(dir);
}

void lemo_ddl_worker(Datum argument) {
    time_t next_log_sweep = 0;
    (void)argument;pqsignal(SIGTERM,die);BackgroundWorkerUnblockSignals();BackgroundWorkerInitializeConnection(ddl_database,*ddl_role?ddl_role:NULL,0);
    for(;;){
        CHECK_FOR_INTERRUPTS();
        if (time(NULL)>=next_log_sweep) {
            prune_cluster_logs();
            next_log_sweep = time(NULL)+10;
        }
        PG_TRY();{SetCurrentStatementStartTimestamp();StartTransactionCommand();SPI_connect();PushActiveSnapshot(GetTransactionSnapshot());
            control_sql("SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='lemo_control' AND c.relname='ddl_state'",true);
            if(SPI_processed)recover_all(true);
            PopActiveSnapshot();SPI_finish();CommitTransactionCommand();
        }PG_CATCH();{if(geterrcode()!=ERRCODE_FEATURE_NOT_SUPPORTED)EmitErrorReport();FlushErrorState();AbortCurrentTransaction();}PG_END_TRY();
        (void)WaitLatch(MyLatch,WL_LATCH_SET|WL_TIMEOUT|WL_EXIT_ON_PM_DEATH,1000L,PG_WAIT_EXTENSION);ResetLatch(MyLatch);
    }
}
void lemo_pg_register_ddl(void) {
    BackgroundWorker worker;
    DefineCustomStringVariable("lemo.frontend_pg_projection_key","File containing the PG projection key",NULL,
        &projection_key,"",PGC_POSTMASTER,GUC_SUPERUSER_ONLY,NULL,NULL,NULL);
    RegisterXactCallback(projection_xact,NULL);
    DefineCustomStringVariable("lemo.session_last_ddl_operation","Last SQL Schema operation",NULL,&last_ddl_operation,"",PGC_INTERNAL,0,NULL,NULL,NULL);
    DefineCustomStringVariable("lemo.frontend_pg_ddl_database","Database containing managed mappings",NULL,&ddl_database,"postgres",PGC_POSTMASTER,0,NULL,NULL,NULL);
    DefineCustomStringVariable("lemo.frontend_pg_ddl_role","DDL recovery catalog role",NULL,&ddl_role,"",PGC_POSTMASTER,0,NULL,NULL,NULL);
    DefineCustomStringVariable("lemo.frontend_pg_ddl_library_path","DDL recovery module path",NULL,&ddl_library,"../modules/lemo_pg.so",PGC_POSTMASTER,0,NULL,NULL,NULL);
    if(!process_shared_preload_libraries_in_progress)return;
    if(strlen(ddl_library)>=BGW_MAXLEN)ereport(ERROR,(errmsg("lemo.frontend_pg_ddl_library_path path is too long")));
    memset(&worker,0,sizeof(worker));worker.bgw_flags=BGWORKER_SHMEM_ACCESS|BGWORKER_BACKEND_DATABASE_CONNECTION;worker.bgw_start_time=BgWorkerStart_RecoveryFinished;worker.bgw_restart_time=1;
    strlcpy(worker.bgw_library_name,ddl_library,BGW_MAXLEN);strlcpy(worker.bgw_function_name,"lemo_ddl_worker",BGW_MAXLEN);strlcpy(worker.bgw_name,"lemo DDL recovery",BGW_MAXLEN);strlcpy(worker.bgw_type,"lemo DDL recovery",BGW_MAXLEN);
    RegisterBackgroundWorker(&worker);
}
