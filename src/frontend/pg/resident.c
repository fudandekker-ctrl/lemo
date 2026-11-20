/* PG 17.4 backend integration. PG memory/errors stay in the PG C layer;
 * C++ descriptors, transports and threads are behind the exception-safe ABI. */
#include "internal.h"
#include "cspark/common/query_trace.h"
#include <time.h>
#include <parser/parse_expr.h>
PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(cspark_source_ddl);
PG_FUNCTION_INFO_V1(cspark_write_receipt);
PG_FUNCTION_INFO_V1(cspark_count_transition);
PG_FUNCTION_INFO_V1(cspark_compile);
PG_FUNCTION_INFO_V1(cspark_fdw_handler);
PG_FUNCTION_INFO_V1(cspark_fdw_validator);
void _PG_init(void);
static planner_hook_type old_planner;
static post_parse_analyze_hook_type old_analyze;
static ProcessUtility_hook_type old_utility;
char *cspark_master_endpoint=NULL;
char *cspark_write_operation=NULL;
static char *last_write_operation=NULL,*last_query_id=NULL;
static bool session_trace=false;
static void assign_session_trace(bool enabled,void *extra) {
    (void)extra;
    cspark_query_trace_exchange(enabled ? 1 : 0);
}
int cspark_partition_count=2,cspark_batch_rows=256,cspark_batch_bytes=262144;
void cspark_pg_unsupported(const char *message) {ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("cspark: %s",message)));}
void cspark_pg_abi_error(const CsparkPgError *e) {
    ereport(ERROR,(errcode(MAKE_SQLSTATE(e->sqlstate[0],e->sqlstate[1],e->sqlstate[2],e->sqlstate[3],e->sqlstate[4])),errmsg("cspark: %s",e->message)));
}
void cspark_pg_wait_fd(int fd) {
    if(fd<0)ereport(ERROR,(errcode(ERRCODE_INTERNAL_ERROR),errmsg("cspark: missing completion descriptor")));
    CHECK_FOR_INTERRUPTS();
    (void)WaitLatchOrSocket(MyLatch,WL_LATCH_SET|WL_SOCKET_READABLE|WL_EXIT_ON_PM_DEATH,fd,-1,PG_WAIT_EXTENSION);
    ResetLatch(MyLatch);CHECK_FOR_INTERRUPTS();
}
static bool check_write_operation(char **value, void **extra, GucSource source) {
    (void)extra;
    (void)source;
    if (!*value || (strlen(*value) == 32 && strspn(*value, "0123456789abcdef") == 32))
        return true;
    GUC_check_errdetail("Write operation must be 32 lowercase hexadecimal characters.");
    return false;
}
char *cspark_pg_write_scope(void) {
    return psprintf(UINT64_FORMAT ":%u:%u", GetSystemIdentifier(), MyDatabaseId, GetUserId());
}
Datum cspark_write_receipt(PG_FUNCTION_ARGS) {
    char *operation = text_to_cstring(PG_GETARG_TEXT_PP(0));
    if (VARSIZE_ANY_EXHDR(PG_GETARG_TEXT_PP(0)) != 32)
        ereport(ERROR,(errcode(ERRCODE_INVALID_PARAMETER_VALUE),errmsg("write operation must be 32 lowercase hexadecimal characters")));
    CsparkPgError error;
    void *rpc = cspark_pg_write_receipt_start(cspark_master_endpoint,
        GetUserNameFromId(GetUserId(), false), cspark_pg_write_scope(), operation, &error);
    if (!rpc) cspark_pg_abi_error(&error);
    text *result = NULL;
    PG_TRY(); {
        const char *response = NULL;
        int state;
        while (!(state = cspark_pg_rpc_poll(rpc, &response, &error)))
            cspark_pg_wait_fd(cspark_pg_rpc_wait_fd(rpc));
        if (state < 0) cspark_pg_abi_error(&error);
        result = cstring_to_text(response);
    } PG_FINALLY(); {
        cspark_pg_rpc_free(rpc);
    } PG_END_TRY();
    PG_RETURN_TEXT_P(result);
}
static void wait_source_rpc(void *rpc) {cspark_pg_wait_fd(cspark_pg_rpc_wait_fd(rpc));}
bool cspark_pg_mapped(Oid relid) {
    ForeignTable *table;ForeignServer *server;ForeignDataWrapper *wrapper;
    if(get_rel_relkind(relid)!=RELKIND_FOREIGN_TABLE)return false;
    table=GetForeignTable(relid);server=GetForeignServer(table->serverid);wrapper=GetForeignDataWrapper(server->fdwid);
    return !strcmp(wrapper->fdwname,"cspark_fdw");
}
const char *cspark_pg_mapped_source(Oid relid) {
    ForeignTable *table=GetForeignTable(relid);ListCell *cell;const char *name=NULL;
    foreach(cell,table->options){DefElem *d=lfirst(cell);if(!strcmp(d->defname,"source")){if(name)cspark_pg_unsupported("duplicate source option");name=defGetString(d);}else if(strcmp(d->defname,"table_id") && strcmp(d->defname,"mapping_id"))cspark_pg_unsupported("unsupported foreign table option");}
    if(!name || !*name || strlen(name)>256)cspark_pg_unsupported("foreign table requires source option");return name;
}
const char *cspark_pg_mapped_table_id(Oid relid) {
    ForeignTable *table=GetForeignTable(relid);ListCell *cell;
    foreach(cell,table->options){DefElem *d=lfirst(cell);if(!strcmp(d->defname,"table_id"))return defGetString(d);}
    return "";
}
typedef struct BusinessShape {bool mapped,values,relation;} BusinessShape;
static bool business_shape(Node *node,void *opaque){
    BusinessShape *shape=opaque;if(!node)return false;check_stack_depth();
    if(IsA(node,Query)){Query *q=(Query *)node;ListCell *cell;
        foreach(cell,q->rtable){RangeTblEntry *r=lfirst(cell);
            if(r->rtekind==RTE_RELATION){shape->relation=true;if(cspark_pg_mapped(r->relid))shape->mapped=true;}
            if(r->rtekind==RTE_VALUES)shape->values=true;
        }
        return query_tree_walker(q,business_shape,opaque,0);
    }
    if(cspark_pg_generator(node) || (IsA(node,FuncExpr) && get_func_namespace(((FuncExpr *)node)->funcid)!=PG_CATALOG_NAMESPACE))shape->values=true;
    return expression_tree_walker(node,business_shape,opaque);
}
bool cspark_pg_business(Query *q) {
    BusinessShape shape={false,false,false};business_shape((Node *)q,&shape);
    return shape.mapped || (shape.values && !shape.relation);
}
/* Converter fixes result types before PG freezes cached Describe metadata.
 * Real PG coercion nodes preserve function signatures during PG optimization. */
static void analyze(ParseState *pstate,Query *q,JumbleState *jstate) {
    if(old_analyze)old_analyze(pstate,q,jstate);
    if(cspark_pg_control_command)return;
    /* PG has already analyzed DECLARE's SELECT with this ParseState, but
     * invokes post_parse_analyze only for its utility wrapper. */
    if(q->commandType==CMD_UTILITY && IsA(q->utilityStmt,DeclareCursorStmt) && IsA(((DeclareCursorStmt *)q->utilityStmt)->query,Query))
        q=(Query *)((DeclareCursorStmt *)q->utilityStmt)->query;
    if(!cspark_pg_business(q)){
        if(q->commandType!=CMD_UTILITY)cspark_pg_local_guard((Node *)q,NULL);return;
    }
    cspark_pg_check_parameters(q);
    const uint64 startup_begin=cspark_pg_startup_clock_ns();
    cspark_pg_prepare_native_query(pstate,q);
    cspark_pg_startup_phase("frontend.prepare_types",startup_begin,0,0);
}
/* Acquire metadata without a PG API call on a C++ stack. */
void *cspark_pg_read_sources(const char **names,uint32_t count) {
    void *volatile rpc=NULL;void *volatile context=NULL;CsparkPgError error;
    const uint64 startup_begin=cspark_pg_startup_clock_ns();
    if(!cspark_master_endpoint || !*cspark_master_endpoint)cspark_pg_unsupported("cspark.master_endpoint is not configured");
    rpc=cspark_pg_read_context_start(cspark_master_endpoint,GetUserNameFromId(GetUserId(),false),names,count,&error);
    if(!rpc)cspark_pg_abi_error(&error);
    PG_TRY();{
        int state;const char *response=NULL;
        while(!(state=cspark_pg_rpc_poll(rpc,&response,&error))){
            wait_source_rpc(rpc);}

        if(state<0)cspark_pg_abi_error(&error);
        context=cspark_pg_context(response,&error);if(!context)cspark_pg_abi_error(&error);
    }PG_FINALLY();{cspark_pg_rpc_free(rpc);}PG_END_TRY();
    cspark_pg_startup_phase("frontend.read_context",startup_begin,count,0);return context;
}
/* Request and RPC ownership remain on the PG side across interrupt/error
 * longjmps. The C++ helper thread never calls PostgreSQL APIs. */
void *cspark_pg_describe_native(const CsparkPgQuery *query) {
    void *volatile request=NULL;void *volatile rpc=NULL;void *volatile result=NULL;CsparkPgError error;
    uint64 startup_begin=cspark_pg_startup_clock_ns();
    if(!cspark_master_endpoint || !*cspark_master_endpoint)cspark_pg_unsupported("cspark.master_endpoint is not configured");
    PG_TRY();{
        int state;const char *response=NULL;
        request=cspark_pg_adapt_native_analysis(query,&error);if(!request)cspark_pg_abi_error(&error);
        cspark_pg_startup_phase("frontend.analysis_adapt",startup_begin,query->sources,query->native_blocks);
        startup_begin=cspark_pg_startup_clock_ns();
        rpc=cspark_pg_describe_native_plan_start(cspark_master_endpoint,GetUserNameFromId(GetUserId(),false),request,&error);
        if(!rpc)cspark_pg_abi_error(&error);
        while(!(state=cspark_pg_rpc_poll(rpc,&response,&error))){
            wait_source_rpc(rpc);}
        if(state<0)cspark_pg_abi_error(&error);
        cspark_pg_startup_phase("frontend.analysis_rpc",startup_begin,query->sources,query->native_blocks);
        startup_begin=cspark_pg_startup_clock_ns();
        result=cspark_pg_native_analysis_result(response,&error);if(!result)cspark_pg_abi_error(&error);
        cspark_pg_startup_phase("frontend.analysis_decode",startup_begin,query->sources,query->native_blocks);
    }PG_FINALLY();{
        if(rpc)cspark_pg_rpc_free(rpc);
        if(request)cspark_pg_plan_free(request);
    }PG_END_TRY();return result;
}
/* Local compatibility is limited to system metadata and built-in session
 * expressions. Inspect nested queries before PG can inline user functions. */
bool cspark_pg_local_guard(Node *node,void *context) {
    Oid function=InvalidOid;(void)context;if(!node)return false;
    if(IsA(node,Query)){
        Query *q=(Query *)node;ListCell *cell;
        foreach(cell,q->rteperminfos){RTEPermissionInfo *permission=lfirst(cell);const char *name=get_namespace_name(get_rel_namespace(permission->relid));
            if(strcmp(name,"pg_catalog") && strcmp(name,"information_schema"))cspark_pg_unsupported("local user relation permissions cannot authorize frontend execution");}
        foreach(cell,q->rtable){RangeTblEntry *r=lfirst(cell);if(r->rtekind==RTE_RELATION){const char *name=get_namespace_name(get_rel_namespace(r->relid));
            if(strcmp(name,"pg_catalog") && strcmp(name,"information_schema"))cspark_pg_unsupported("local user relations are not frontend execution sources");}}
        return query_tree_walker(q,cspark_pg_local_guard,NULL,0);
    }
    if(IsA(node,FuncExpr))function=((FuncExpr *)node)->funcid;
    else if(IsA(node,Aggref))function=((Aggref *)node)->aggfnoid;
    else if(IsA(node,WindowFunc))function=((WindowFunc *)node)->winfnoid;
    else if(IsA(node,OpExpr) || IsA(node,DistinctExpr) || IsA(node,NullIfExpr))function=get_opcode(((OpExpr *)node)->opno);
    else if(IsA(node,ScalarArrayOpExpr))function=get_opcode(((ScalarArrayOpExpr *)node)->opno);
    if(OidIsValid(function) && get_func_namespace(function)!=PG_CATALOG_NAMESPACE)cspark_pg_unsupported("local user function execution is outside the frontend capability set");
    return expression_tree_walker(node,cspark_pg_local_guard,NULL);
}
Datum cspark_source_ddl(PG_FUNCTION_ARGS) {
    char *schema=text_to_cstring(PG_GETARG_TEXT_PP(0)),*relation=text_to_cstring(PG_GETARG_TEXT_PP(1)),*source=text_to_cstring(PG_GETARG_TEXT_PP(2));
    StringInfoData ddl;const char *sources[]={source};void *volatile context=NULL;void *volatile binding=NULL;CsparkPgError error;uint32_t i;
    if(!superuser())ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("cspark mapping provisioning requires a PG administrator")));
    if(!*schema || !*relation || strlen(schema)>=NAMEDATALEN || strlen(relation)>=NAMEDATALEN || !*source || strlen(source)>256)cspark_pg_unsupported("invalid mapping identity");
    context=cspark_pg_read_sources(sources,1);
    initStringInfo(&ddl);
    PG_TRY();{
        if(cspark_pg_context_count(context)!=1)cspark_pg_unsupported("read context source count");binding=cspark_pg_binding(cspark_pg_context_binding(context,0),&error);if(!binding)cspark_pg_abi_error(&error);
        if(strcmp(cspark_pg_source_name(binding),source) || cspark_pg_field_count(binding)>1600)cspark_pg_unsupported("source binding identity/width");
        appendStringInfo(&ddl,"CREATE FOREIGN TABLE %s.%s (",quote_identifier(schema),quote_identifier(relation));
        for(i=0;i<cspark_pg_field_count(binding);++i){CsparkPgField field;
            if(!cspark_pg_field(binding,i,&field) || strlen(field.name)>=NAMEDATALEN)cspark_pg_unsupported("unsupported PG source field mapping");
            appendStringInfo(&ddl,"%s%s ",i?", ":"",quote_identifier(field.name));
            if(field.type==18)appendStringInfoString(&ddl,"numeric(20,0)");
            else if(field.type==1)appendStringInfo(&ddl,"numeric(%u,%u)",field.precision,field.scale);
            else appendStringInfoString(&ddl,format_type_be(cspark_pg_output_type(field.type)));
            if(!field.nullable)appendStringInfoString(&ddl," NOT NULL");
        }
        appendStringInfo(&ddl,") SERVER cspark OPTIONS (source %s",quote_literal_cstr(source));
        if(*cspark_pg_source_table_id(binding)) {
            char identity[96];if(!cspark_pg_new_identity(identity,sizeof(identity),&error))cspark_pg_abi_error(&error);
            appendStringInfo(&ddl,", table_id %s, mapping_id %s",quote_literal_cstr(cspark_pg_source_table_id(binding)),quote_literal_cstr(identity));
        }
        appendStringInfoChar(&ddl,')');
    }PG_FINALLY();{cspark_pg_plan_free(binding);cspark_pg_context_free(context);}PG_END_TRY();PG_RETURN_TEXT_P(cstring_to_text(ddl.data));
}
Datum cspark_compile(PG_FUNCTION_ARGS) {
    char *sql=text_to_cstring(PG_GETARG_TEXT_PP(0));List *raw,*queries;Query *query;PlannedStmt *planned;
    if(strlen(sql)>65536)cspark_pg_unsupported("compiler SQL length limit");raw=pg_parse_query(sql);
    if(list_length(raw)!=1 || !IsA(((RawStmt *)linitial(raw))->stmt,SelectStmt))cspark_pg_unsupported("compiler requires one business SELECT");
    queries=pg_analyze_and_rewrite_fixedparams(linitial(raw),sql,NULL,0,NULL);
    if(list_length(queries)!=1)cspark_pg_unsupported("compiler rewrite shape");query=linitial(queries);
    if(!cspark_pg_business(query))cspark_pg_unsupported("compiler requires registered business sources");planned=pg_plan_query(query,sql,0,NULL);
    ExecCheckPermissions(planned->rtable,planned->permInfos,true);
    if(!planned->externalExecution)cspark_pg_unsupported("compiler did not produce a Portal handoff");
    PG_RETURN_TEXT_P(cstring_to_text(cspark_pg_adapt_plan(planned,NULL)));
}
static void rel_size(PlannerInfo *root,RelOptInfo *rel,Oid table){(void)root;(void)table;rel->rows=10000;}
static void rel_paths(PlannerInfo *root,RelOptInfo *rel,Oid table){(void)table;add_path(rel,(Path *)create_foreignscan_path(root,rel,NULL,rel->rows,10,10010,NIL,NULL,NULL,NIL,NIL));}
static ForeignScan *foreign_plan(PlannerInfo *root,RelOptInfo *rel,Oid table,ForeignPath *path,List *target,List *clauses,Plan *outer){
    (void)root;(void)table;(void)path;return make_foreignscan(target,extract_actual_clauses(clauses,false),rel->relid,NIL,NIL,NIL,NIL,outer);
}
static void deny_scan(ForeignScanState *state,int flags){(void)state;if(!(flags&EXEC_FLAG_EXPLAIN_ONLY))cspark_pg_unsupported("business scan escaped the top-level distributed handoff");}
static TupleTableSlot *deny_next(ForeignScanState *state){(void)state;cspark_pg_unsupported("local business scan is forbidden");return NULL;}
static void foreign_end(ForeignScanState *state){(void)state;}
Datum cspark_fdw_handler(PG_FUNCTION_ARGS){FdwRoutine *fdw=makeNode(FdwRoutine);(void)fcinfo;fdw->GetForeignRelSize=rel_size;fdw->GetForeignPaths=rel_paths;fdw->GetForeignPlan=foreign_plan;fdw->BeginForeignScan=deny_scan;fdw->IterateForeignScan=deny_next;fdw->EndForeignScan=foreign_end;PG_RETURN_POINTER(fdw);}
Datum cspark_fdw_validator(PG_FUNCTION_ARGS){
    List *options=untransformRelOptions(PG_GETARG_DATUM(0));Oid catalog=PG_GETARG_OID(1);ListCell *cell;bool source=false,identity=false,mapping=false;
    if(catalog==ForeignTableRelationId && !superuser())
        ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("cspark mapping options require a PG administrator")));
    foreach(cell,options){DefElem *d=lfirst(cell);const char *value=defGetString(d);
        if(catalog!=ForeignTableRelationId || !*value || strlen(value)>16384)cspark_pg_unsupported("invalid foreign table option");
        if(!strcmp(d->defname,"source") && !source && strlen(value)<=256)source=true;
        else if(!strcmp(d->defname,"table_id") && !identity)identity=true;
        else if(!strcmp(d->defname,"mapping_id") && !mapping && strlen(value)<96)mapping=true;
        else cspark_pg_unsupported("unknown or duplicate foreign table option");
    }PG_RETURN_VOID();
}
static void utility_guard(Node *node) {
    if(!node)return;
    if(IsA(node,CreateTableAsStmt) || IsA(node,RefreshMatViewStmt) ||
        IsA(node,TruncateStmt) || IsA(node,DoStmt) || IsA(node,CallStmt))cspark_pg_unsupported("local data writes and procedural business wrappers are unsupported");
    if(IsA(node,SelectStmt) && ((SelectStmt *)node)->intoClause)cspark_pg_unsupported("SELECT INTO is unsupported");
    if(IsA(node,Query))utility_guard(((Query *)node)->utilityStmt);
    if(IsA(node,ExplainStmt))utility_guard(((ExplainStmt *)node)->query);
}
static void utility(PlannedStmt *stmt,const char *text,bool readonly,ProcessUtilityContext context,ParamListInfo params,QueryEnvironment *env,DestReceiver *dest,QueryCompletion *completion){
    Node *node=stmt->utilityStmt;
    if(cspark_pg_control_command){if(old_utility)old_utility(stmt,text,readonly,context,params,env,dest,completion);else standard_ProcessUtility(stmt,text,readonly,context,params,env,dest,completion);return;}
    utility_guard(node);
    if(cspark_pg_schema_utility(stmt,text,readonly,context,params,env,dest,completion,old_utility))return;
    if(IsA(node,CopyStmt))cspark_pg_unsupported("COPY is outside the resident frontend capability set");
    if(IsA(node,DeclareCursorStmt) && (((DeclareCursorStmt *)node)->options&(CURSOR_OPT_HOLD|CURSOR_OPT_SCROLL)))cspark_pg_unsupported("WITH HOLD/SCROLL cursors are unsupported");
    if(IsA(node,TransactionStmt)){
        TransactionStmt *t=(TransactionStmt *)node;if(t->kind==TRANS_STMT_PREPARE || t->kind==TRANS_STMT_COMMIT_PREPARED || t->kind==TRANS_STMT_ROLLBACK_PREPARED)cspark_pg_unsupported("PG two-phase transactions do not enlist business tables");
    }
    if(old_utility)old_utility(stmt,text,readonly,context,params,env,dest,completion);else standard_ProcessUtility(stmt,text,readonly,context,params,env,dest,completion);
}
static PlannedStmt *plan_business(Query *query,const char *text,int options,ParamListInfo params) {
    if(cspark_pg_control_command)return old_planner?old_planner(query,text,options,params):standard_planner(query,text,options,params);
    return cspark_pg_plan_business(query,text,options,params,old_planner);
}
void _PG_init(void){
    DefineCustomBoolVariable("trace","Trace subsequent queries in this session",NULL,
        &session_trace,false,PGC_USERSET,0,NULL,assign_session_trace,NULL);
    DefineCustomStringVariable("cspark.last_query_id","Last confirmed master query identity",NULL,&last_query_id,"",PGC_INTERNAL,0,NULL,NULL,NULL);
    external_preserve_explicit_casts=true;
    DefineCustomStringVariable("cspark.master_endpoint","Trusted master endpoint",NULL,&cspark_master_endpoint,"",PGC_SUSET,0,NULL,NULL,NULL);
    DefineCustomStringVariable("cspark.write_operation","Client operation ID for managed Iceberg writes",
        NULL,&cspark_write_operation,NULL,PGC_USERSET,0,check_write_operation,NULL,NULL);
    DefineCustomStringVariable("cspark.last_write_operation","Last internal write operation identity",NULL,&last_write_operation,"",PGC_INTERNAL,0,NULL,NULL,NULL);
    DefineCustomIntVariable("cspark.partitions","Business query partitions",NULL,&cspark_partition_count,2,1,10000,PGC_USERSET,0,NULL,NULL,NULL);
    DefineCustomIntVariable("cspark.batch_rows","Result batch row limit",NULL,&cspark_batch_rows,256,1,1024,PGC_USERSET,0,NULL,NULL,NULL);
    DefineCustomIntVariable("cspark.batch_bytes","Result batch encoded byte limit",NULL,&cspark_batch_bytes,262144,256,1048576,PGC_USERSET,0,NULL,NULL,NULL);
    cspark_pg_register_runtime();
    cspark_pg_register_ddl();
    old_analyze=post_parse_analyze_hook;post_parse_analyze_hook=analyze;old_planner=planner_hook;planner_hook=plan_business;old_utility=ProcessUtility_hook;ProcessUtility_hook=utility;
}

/* Signature-only compatibility aggregate. Business data must never enter PG's
 * aggregate executor; the adapter owns its typed argument vector instead. */
Datum cspark_count_transition(PG_FUNCTION_ARGS) {
    (void)fcinfo;
    cspark_pg_unsupported("multi-argument COUNT requires the cspark business execution path");
    PG_RETURN_NULL();
}
