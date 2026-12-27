/* PG 17.4 backend integration. PG memory/errors stay in the PG C layer;
 * C++ descriptors, transports and threads are behind the exception-safe ABI. */
#include "internal.h"
#include "field_contract.h"
#include "lemo/common/query_partitions.h"
#include "lemo/common/query_trace.h"
#include <time.h>
#include <parser/parse_expr.h>
#include <parser/parse_clause.h>
#include <utils/fmgroids.h>
PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(lemo_source_ddl);
PG_FUNCTION_INFO_V1(lemo_write_receipt);
PG_FUNCTION_INFO_V1(lemo_count_transition);
PG_FUNCTION_INFO_V1(lemo_compile);
PG_FUNCTION_INFO_V1(lemo_fdw_handler);
PG_FUNCTION_INFO_V1(lemo_fdw_validator);
void _PG_init(void);
static planner_hook_type old_planner;
static post_parse_analyze_hook_type old_analyze;
static ProcessUtility_hook_type old_utility;
char *lemo_master_endpoint=NULL;
char *lemo_write_operation=NULL;
static char *last_write_operation=NULL,*last_query_id=NULL;
static bool session_trace=false;
static void assign_session_trace(bool enabled,void *extra) {
    (void)extra;
    lemo_query_trace_exchange(enabled ? 1 : 0);
}
int lemo_result_retention_ms=0;
int lemo_partition_count=LEMO_QUERY_PARTITIONS_DEFAULT,lemo_batch_rows=256,lemo_batch_bytes=262144;
void lemo_pg_unsupported_at(const char *message,const char *file,const char *function,int line) {
    const char *relative=strstr(file,"modules/");
    ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("lemo: %s",message),
        errdetail_log("component=frontend_pg phase=adapt reason_code=frontend_unsupported source=%s:%d function=%s",
            relative ? relative : file,line,function)));
}
void (lemo_pg_unsupported)(const char *message) {lemo_pg_unsupported_at(message,__FILE__,__func__,__LINE__);}
void lemo_pg_abi_error(const LemoPgError *e) {
    ereport(ERROR,(errcode(MAKE_SQLSTATE(e->sqlstate[0],e->sqlstate[1],e->sqlstate[2],e->sqlstate[3],e->sqlstate[4])),errmsg("lemo: %s",e->message),
        errdetail_log("component=frontend_pg phase=abi_error origin=forwarded; inspect the originating service failure diagnostic")));
}
void lemo_pg_wait_fd(int fd) {
    if(fd<0)ereport(ERROR,(errcode(ERRCODE_INTERNAL_ERROR),errmsg("lemo: missing completion descriptor")));
    CHECK_FOR_INTERRUPTS();
    (void)WaitLatchOrSocket(MyLatch,WL_LATCH_SET|WL_SOCKET_READABLE|WL_EXIT_ON_PM_DEATH,fd,-1,PG_WAIT_EXTENSION);
    ResetLatch(MyLatch);CHECK_FOR_INTERRUPTS();
}
static bool check_write_operation(char **value, void **extra, GucSource source) {
    (void)extra;
    (void)source;
    if (lemo_pg_valid_write_operation(*value))
        return true;
    GUC_check_errdetail("Write operation must be 32 lowercase hexadecimal characters.");
    return false;
}
Datum lemo_write_receipt(PG_FUNCTION_ARGS) {
    char *operation = text_to_cstring(PG_GETARG_TEXT_PP(0));
    if (VARSIZE_ANY_EXHDR(PG_GETARG_TEXT_PP(0)) != 32)
        ereport(ERROR,(errcode(ERRCODE_INVALID_PARAMETER_VALUE),errmsg("write operation must be 32 lowercase hexadecimal characters")));
    LemoPgError error;
    void *rpc = lemo_pg_write_receipt_start(lemo_master_endpoint,
        GetUserNameFromId(GetUserId(), false), lemo_pg_write_scope(), operation, &error);
    if (!rpc) lemo_pg_abi_error(&error);
    text *result = NULL;
    PG_TRY(); {
        const char *response = NULL;
        int state;
        while (!(state = lemo_pg_rpc_poll(rpc, &response, &error)))
            lemo_pg_wait_fd(lemo_pg_rpc_wait_fd(rpc));
        if (state < 0) lemo_pg_abi_error(&error);
        result = cstring_to_text(response);
    } PG_FINALLY(); {
        lemo_pg_rpc_free(rpc);
    } PG_END_TRY();
    PG_RETURN_TEXT_P(result);
}
static void wait_source_rpc(void *rpc) {lemo_pg_wait_fd(lemo_pg_rpc_wait_fd(rpc));}
bool lemo_pg_mapped(Oid relid) {
    ForeignTable *table;ForeignServer *server;ForeignDataWrapper *wrapper;
    if(get_rel_relkind(relid)!=RELKIND_FOREIGN_TABLE)return false;
    table=GetForeignTable(relid);server=GetForeignServer(table->serverid);wrapper=GetForeignDataWrapper(server->fdwid);
    return !strcmp(wrapper->fdwname,"lemo_fdw");
}
const char *lemo_pg_mapped_source(Oid relid) {
    ForeignTable *table=GetForeignTable(relid);ListCell *cell;const char *name=NULL;
    foreach(cell,table->options){DefElem *d=lfirst(cell);if(!strcmp(d->defname,"source")){if(name)lemo_pg_unsupported("duplicate source option");name=defGetString(d);}else if(strcmp(d->defname,"table_id") && strcmp(d->defname,"mapping_id"))lemo_pg_unsupported("unsupported foreign table option");}
    if(!name || !*name || strlen(name)>256)lemo_pg_unsupported("foreign table requires source option");return name;
}
const char *lemo_pg_mapped_table_id(Oid relid) {
    ForeignTable *table=GetForeignTable(relid);ListCell *cell;
    foreach(cell,table->options){DefElem *d=lfirst(cell);if(!strcmp(d->defname,"table_id"))return defGetString(d);}
    return "";
}
typedef struct BusinessShape {bool mapped,values,relation;} BusinessShape;
static bool business_shape(Node *node,void *opaque){
    BusinessShape *shape=opaque;if(!node)return false;check_stack_depth();
    if(IsA(node,Query)){Query *q=(Query *)node;ListCell *cell;
        foreach(cell,q->rtable){RangeTblEntry *r=lfirst(cell);
            if(r->rtekind==RTE_RELATION){shape->relation=true;if(lemo_pg_mapped(r->relid))shape->mapped=true;}
            if(r->rtekind==RTE_VALUES)shape->values=true;
        }
        return query_tree_walker(q,business_shape,opaque,0);
    }
    if(lemo_pg_generator(node) || (IsA(node,FuncExpr) && get_func_namespace(((FuncExpr *)node)->funcid)!=PG_CATALOG_NAMESPACE))shape->values=true;
    return expression_tree_walker(node,business_shape,opaque);
}
bool lemo_pg_business(Query *q) {
    BusinessShape shape={false,false,false};business_shape((Node *)q,&shape);
    return shape.mapped || (shape.values && !shape.relation);
}
static bool contains_view(Node *node,void *context) {
    if(!node)return false;
    check_stack_depth();
    if(IsA(node,Query)){
        Query *query=(Query *)node;
        ListCell *cell;
        foreach(cell,query->rteperminfos){
            RTEPermissionInfo *permission=lfirst_node(RTEPermissionInfo,cell);
            if(get_rel_relkind(permission->relid)==RELKIND_VIEW)return true;
        }
        foreach(cell,query->rtable){
            RangeTblEntry *entry=lfirst_node(RangeTblEntry,cell);
            if(entry->rtekind==RTE_RELATION && get_rel_relkind(entry->relid)==RELKIND_VIEW)return true;
        }
        return query_tree_walker(query,contains_view,context,0);
    }
    return expression_tree_walker(node,contains_view,context);
}
/* Converter fixes result types before PG freezes cached Describe metadata.
 * Real PG coercion nodes preserve function signatures during PG optimization. */
static void analyze(ParseState *pstate,Query *q,JumbleState *jstate) {
    if(old_analyze)old_analyze(pstate,q,jstate);
    if(lemo_pg_control_command)return;
    /* PG has already analyzed DECLARE's SELECT with this ParseState, but
     * invokes post_parse_analyze only for its utility wrapper. */
    if(q->commandType==CMD_UTILITY && IsA(q->utilityStmt,DeclareCursorStmt) && IsA(((DeclareCursorStmt *)q->utilityStmt)->query,Query))
        q=(Query *)((DeclareCursorStmt *)q->utilityStmt)->query;
    // PG has yet to expand views and attach their real permission owners.
    // The planner hook classifies the rewritten Query and runs the native or
    // local permission checks before making it executable.
    if(q->commandType==CMD_SELECT && !q->hasModifyingCTE && !q->rowMarks &&
        contains_view((Node *)q,NULL)){
        lemo_pg_check_parameters(q);
        lemo_pg_capture_function_permissions(q,false);
        return;
    }
    if(!lemo_pg_business(q)){
        if(q->commandType!=CMD_UTILITY)lemo_pg_local_guard((Node *)q,NULL);return;
    }
    lemo_pg_check_parameters(q);
    const uint64 startup_begin=lemo_pg_startup_clock_ns();
    lemo_pg_prepare_native_query(pstate,q);
    lemo_pg_startup_phase("frontend.prepare_types",startup_begin,0,0);
}
/* Acquire metadata without a PG API call on a C++ stack. */
void *lemo_pg_read_sources(const char **names,uint32_t count) {
    void *volatile rpc=NULL;void *volatile context=NULL;LemoPgError error;
    const uint64 startup_begin=lemo_pg_startup_clock_ns();
    if(!lemo_master_endpoint || !*lemo_master_endpoint)lemo_pg_unsupported("lemo.frontend_pg_master_endpoint is not configured");
    rpc=lemo_pg_read_context_start(lemo_master_endpoint,GetUserNameFromId(GetUserId(),false),names,count,&error);
    if(!rpc)lemo_pg_abi_error(&error);
    PG_TRY();{
        int state;const char *response=NULL;
        while(!(state=lemo_pg_rpc_poll(rpc,&response,&error))){
            wait_source_rpc(rpc);}

        if(state<0)lemo_pg_abi_error(&error);
        context=lemo_pg_context(response,&error);if(!context)lemo_pg_abi_error(&error);
    }PG_FINALLY();{lemo_pg_rpc_free(rpc);}PG_END_TRY();
    lemo_pg_startup_phase("frontend.read_context",startup_begin,count,0);return context;
}
/* Request and RPC ownership remain on the PG side across interrupt/error
 * longjmps. The C++ helper thread never calls PostgreSQL APIs. */
void *lemo_pg_describe_native(const LemoPgQuery *query) {
    void *volatile request=NULL;void *volatile rpc=NULL;void *volatile result=NULL;LemoPgError error;
    uint64 startup_begin=lemo_pg_startup_clock_ns();
    if(!lemo_master_endpoint || !*lemo_master_endpoint)lemo_pg_unsupported("lemo.frontend_pg_master_endpoint is not configured");
    PG_TRY();{
        int state;const char *response=NULL;
        request=lemo_pg_adapt_native_analysis(query,&error);if(!request)lemo_pg_abi_error(&error);
        lemo_pg_startup_phase("frontend.analysis_adapt",startup_begin,query->sources,query->native_blocks);
        startup_begin=lemo_pg_startup_clock_ns();
        rpc=lemo_pg_describe_native_plan_start(lemo_master_endpoint,GetUserNameFromId(GetUserId(),false),request,&error);
        if(!rpc)lemo_pg_abi_error(&error);
        while(!(state=lemo_pg_rpc_poll(rpc,&response,&error))){
            wait_source_rpc(rpc);}
        if(state<0)lemo_pg_abi_error(&error);
        lemo_pg_startup_phase("frontend.analysis_rpc",startup_begin,query->sources,query->native_blocks);
        startup_begin=lemo_pg_startup_clock_ns();
        result=lemo_pg_native_analysis_result(response,&error);if(!result)lemo_pg_abi_error(&error);
        lemo_pg_startup_phase("frontend.analysis_decode",startup_begin,query->sources,query->native_blocks);
    }PG_FINALLY();{
        if(rpc)lemo_pg_rpc_free(rpc);
        if(request)lemo_pg_plan_free(request);
    }PG_END_TRY();return result;
}
/* Local compatibility is limited to system metadata and built-in session
 * expressions. Inspect nested queries before PG can inline user functions. */
bool lemo_pg_local_guard(Node *node,void *context) {
    Oid function=InvalidOid;(void)context;if(!node)return false;
    if(IsA(node,Query)){
        Query *q=(Query *)node;ListCell *cell;
        foreach(cell,q->rteperminfos){RTEPermissionInfo *permission=lfirst(cell);const char *name=get_namespace_name(get_rel_namespace(permission->relid));
            if(strcmp(name,"pg_catalog") && strcmp(name,"information_schema"))lemo_pg_unsupported("local user relation permissions cannot authorize frontend execution");}
        foreach(cell,q->rtable){RangeTblEntry *r=lfirst(cell);if(r->rtekind==RTE_RELATION){const char *name=get_namespace_name(get_rel_namespace(r->relid));
            if(strcmp(name,"pg_catalog") && strcmp(name,"information_schema"))lemo_pg_unsupported("local user relations are not frontend execution sources");}}
        return query_tree_walker(q,lemo_pg_local_guard,NULL,0);
    }
    if(IsA(node,FuncExpr))function=((FuncExpr *)node)->funcid;
    else if(IsA(node,Aggref))function=((Aggref *)node)->aggfnoid;
    else if(IsA(node,WindowFunc))function=((WindowFunc *)node)->winfnoid;
    else if(IsA(node,OpExpr) || IsA(node,DistinctExpr) || IsA(node,NullIfExpr))function=get_opcode(((OpExpr *)node)->opno);
    else if(IsA(node,ScalarArrayOpExpr))function=get_opcode(((ScalarArrayOpExpr *)node)->opno);
    if(OidIsValid(function) && get_func_namespace(function)!=PG_CATALOG_NAMESPACE)lemo_pg_unsupported("local user function execution is outside the frontend capability set");
    return expression_tree_walker(node,lemo_pg_local_guard,NULL);
}
Datum lemo_source_ddl(PG_FUNCTION_ARGS) {
    char *schema=text_to_cstring(PG_GETARG_TEXT_PP(0)),*relation=text_to_cstring(PG_GETARG_TEXT_PP(1)),*source=text_to_cstring(PG_GETARG_TEXT_PP(2));
    StringInfoData ddl;const char *sources[]={source};void *volatile context=NULL;void *volatile binding=NULL;LemoPgError error;uint32_t i;
    if(!superuser())ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("lemo mapping provisioning requires a PG administrator")));
    if(!*schema || !*relation || strlen(schema)>=NAMEDATALEN || strlen(relation)>=NAMEDATALEN || !*source || strlen(source)>256)lemo_pg_unsupported("invalid mapping identity");
    context=lemo_pg_read_sources(sources,1);
    initStringInfo(&ddl);
    PG_TRY();{
        if(lemo_pg_context_count(context)!=1)lemo_pg_unsupported("read context source count");binding=lemo_pg_binding(lemo_pg_context_binding(context,0),&error);if(!binding)lemo_pg_abi_error(&error);
        if(strcmp(lemo_pg_source_name(binding),source) || lemo_pg_field_count(binding)>1600)lemo_pg_unsupported("source binding identity/width");
        appendStringInfo(&ddl,"CREATE FOREIGN TABLE %s.%s (",quote_identifier(schema),quote_identifier(relation));
        for(i=0;i<lemo_pg_field_count(binding);++i){LemoPgField field;
            if(!lemo_pg_field(binding,i,&field) || strlen(field.name)>=NAMEDATALEN)lemo_pg_unsupported("unsupported PG source field mapping");
            appendStringInfo(&ddl,"%s%s ",i?", ":"",quote_identifier(field.name));
            if(field.type==18)appendStringInfoString(&ddl,"numeric(20,0)");
            else if(field.type==1)appendStringInfo(&ddl,"numeric(%u,%u)",field.precision,field.scale);
            else appendStringInfoString(&ddl,format_type_be(lemo_pg_output_type(field.type)));
            if(!field.nullable)appendStringInfoString(&ddl," NOT NULL");
        }
        appendStringInfo(&ddl,") SERVER lemo OPTIONS (source %s",quote_literal_cstr(source));
        if(*lemo_pg_source_table_id(binding)) {
            char identity[96];if(!lemo_pg_new_identity(identity,sizeof(identity),&error))lemo_pg_abi_error(&error);
            appendStringInfo(&ddl,", table_id %s, mapping_id %s",quote_literal_cstr(lemo_pg_source_table_id(binding)),quote_literal_cstr(identity));
        }
        appendStringInfoChar(&ddl,')');
    }PG_FINALLY();{lemo_pg_plan_free(binding);lemo_pg_context_free(context);}PG_END_TRY();PG_RETURN_TEXT_P(cstring_to_text(ddl.data));
}
Datum lemo_compile(PG_FUNCTION_ARGS) {
    char *sql=text_to_cstring(PG_GETARG_TEXT_PP(0));List *raw,*queries;Query *query;PlannedStmt *planned;
    if(strlen(sql)>65536)lemo_pg_unsupported("compiler SQL length limit");raw=pg_parse_query(sql);
    if(list_length(raw)!=1 || !IsA(((RawStmt *)linitial(raw))->stmt,SelectStmt))lemo_pg_unsupported("compiler requires one business SELECT");
    queries=pg_analyze_and_rewrite_fixedparams(linitial(raw),sql,NULL,0,NULL);
    if(list_length(queries)!=1)lemo_pg_unsupported("compiler rewrite shape");query=linitial(queries);
    if(!lemo_pg_business(query))lemo_pg_unsupported("compiler requires registered business sources");planned=pg_plan_query(query,sql,0,NULL);
    ExecCheckPermissions(planned->rtable,planned->permInfos,true);
    if(!planned->externalExecution)lemo_pg_unsupported("compiler did not produce a Portal handoff");
    PG_RETURN_TEXT_P(cstring_to_text(lemo_pg_adapt_plan(planned,NULL)));
}
static void rel_size(PlannerInfo *root,RelOptInfo *rel,Oid table){(void)root;(void)table;rel->rows=10000;}
static void rel_paths(PlannerInfo *root,RelOptInfo *rel,Oid table){(void)table;add_path(rel,(Path *)create_foreignscan_path(root,rel,NULL,rel->rows,10,10010,NIL,NULL,NULL,NIL,NIL));}
static ForeignScan *foreign_plan(PlannerInfo *root,RelOptInfo *rel,Oid table,ForeignPath *path,List *target,List *clauses,Plan *outer){
    (void)root;(void)table;(void)path;return make_foreignscan(target,extract_actual_clauses(clauses,false),rel->relid,NIL,NIL,NIL,NIL,outer);
}
static void deny_scan(ForeignScanState *state,int flags){(void)state;if(!(flags&EXEC_FLAG_EXPLAIN_ONLY))lemo_pg_unsupported("business scan escaped the top-level distributed handoff");}
static TupleTableSlot *deny_next(ForeignScanState *state){(void)state;lemo_pg_unsupported("local business scan is forbidden");return NULL;}
static void foreign_end(ForeignScanState *state){(void)state;}
Datum lemo_fdw_handler(PG_FUNCTION_ARGS){FdwRoutine *fdw=makeNode(FdwRoutine);(void)fcinfo;fdw->GetForeignRelSize=rel_size;fdw->GetForeignPaths=rel_paths;fdw->GetForeignPlan=foreign_plan;fdw->BeginForeignScan=deny_scan;fdw->IterateForeignScan=deny_next;fdw->EndForeignScan=foreign_end;PG_RETURN_POINTER(fdw);}
Datum lemo_fdw_validator(PG_FUNCTION_ARGS){
    List *options=untransformRelOptions(PG_GETARG_DATUM(0));Oid catalog=PG_GETARG_OID(1);ListCell *cell;bool source=false,identity=false,mapping=false;
    if(catalog==ForeignTableRelationId && !superuser())
        ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("lemo mapping options require a PG administrator")));
    foreach(cell,options){DefElem *d=lfirst(cell);const char *value=defGetString(d);
        if(catalog!=ForeignTableRelationId || !*value || strlen(value)>16384)lemo_pg_unsupported("invalid foreign table option");
        if(!strcmp(d->defname,"source") && !source && strlen(value)<=256)source=true;
        else if(!strcmp(d->defname,"table_id") && !identity)identity=true;
        else if(!strcmp(d->defname,"mapping_id") && !mapping && strlen(value)<96)mapping=true;
        else lemo_pg_unsupported("unknown or duplicate foreign table option");
    }PG_RETURN_VOID();
}
static void utility_guard(Node *node) {
    if(!node)return;
    if(IsA(node,CreateTableAsStmt) || IsA(node,RefreshMatViewStmt) ||
        IsA(node,TruncateStmt) || IsA(node,DoStmt) || IsA(node,CallStmt))lemo_pg_unsupported("local data writes and procedural business wrappers are unsupported");
    if(IsA(node,SelectStmt) && ((SelectStmt *)node)->intoClause)lemo_pg_unsupported("SELECT INTO is unsupported");
    if(IsA(node,Query))utility_guard(((Query *)node)->utilityStmt);
    if(IsA(node,ExplainStmt))utility_guard(((ExplainStmt *)node)->query);
}
static void utility(PlannedStmt *stmt,const char *text,bool readonly,ProcessUtilityContext context,ParamListInfo params,QueryEnvironment *env,DestReceiver *dest,QueryCompletion *completion){
    Node *node=stmt->utilityStmt;
    if(lemo_pg_control_command){if(old_utility)old_utility(stmt,text,readonly,context,params,env,dest,completion);else standard_ProcessUtility(stmt,text,readonly,context,params,env,dest,completion);return;}
    utility_guard(node);
    if (IsA(node,CreateRoleStmt) || IsA(node,AlterRoleStmt) || IsA(node,DropRoleStmt) ||
        IsA(node,GrantRoleStmt) || IsA(node,AlterDefaultPrivilegesStmt) || IsA(node,GrantStmt) || IsA(node,CreateSchemaStmt) ||
        IsA(node,CreateForeignTableStmt) || IsA(node,AlterTableStmt) || IsA(node,DropStmt) ||
        IsA(node,RenameStmt) || IsA(node,AlterOwnerStmt) || IsA(node,ViewStmt) ||
        IsA(node,AlterObjectSchemaStmt) || IsA(node,DropOwnedStmt) || IsA(node,ReassignOwnedStmt))
        lemo_pg_projection_changed();
    if(lemo_pg_schema_utility(stmt,text,readonly,context,params,env,dest,completion,old_utility))return;
    if(IsA(node,CopyStmt))lemo_pg_unsupported("COPY is outside the resident frontend capability set");
    if(IsA(node,DeclareCursorStmt) && (((DeclareCursorStmt *)node)->options&(CURSOR_OPT_HOLD|CURSOR_OPT_SCROLL)))lemo_pg_unsupported("WITH HOLD/SCROLL cursors are unsupported");
    if(IsA(node,FetchStmt)){
        FetchStmt *fetch=(FetchStmt *)node;
        Portal portal=GetPortalByName(fetch->portalname);
        // Refuse an unsupported direction before PortalRunFetch activates
        // the cursor. Rolling back the command then preserves its position.
        if(PortalIsValid(portal) && portal->strategy==PORTAL_EXTERNAL_SELECT && portal->status==PORTAL_READY &&
            (fetch->direction!=FETCH_FORWARD || fetch->howMany<0))
            lemo_pg_unsupported("Portal engine supports nonnegative forward fetch only");
    }
    if(IsA(node,TransactionStmt)){
        TransactionStmt *t=(TransactionStmt *)node;if(t->kind==TRANS_STMT_PREPARE || t->kind==TRANS_STMT_COMMIT_PREPARED || t->kind==TRANS_STMT_ROLLBACK_PREPARED)lemo_pg_unsupported("PG two-phase transactions do not enlist business tables");
    }
    if(old_utility)old_utility(stmt,text,readonly,context,params,env,dest,completion);else standard_ProcessUtility(stmt,text,readonly,context,params,env,dest,completion);
}
static PlannedStmt *plan_business(Query *query,const char *text,int options,ParamListInfo params) {
    if(lemo_pg_control_command)return old_planner?old_planner(query,text,options,params):standard_planner(query,text,options,params);
    if(query->commandType==CMD_SELECT && contains_view((Node *)query,NULL) && lemo_pg_business(query))
        lemo_pg_capture_function_permissions(query,true);
    return lemo_pg_plan_business(query,text,options,params,old_planner);
}
static bool admit_native_tablesample(Oid relation_id,Oid handler_id) {
    return handler_id==F_BERNOULLI && lemo_pg_mapped(relation_id);
}
LemoPgAdmissionHook lemo_pg_admission_hook = NULL;

static void check_business_admission(LemoPgAdmissionPhase phase, Query *query, PlannedStmt *planned) {
    if (phase == LEMO_PG_ADMISSION_EXECUTE) {
        lemo_pg_check_function_permissions(planned->externalFunctionChecks);
        ExecCheckPermissions(planned->rtable, planned->permInfos, true);
        return;
    }
    if (!query->externalFunctionChecksSet)
        lemo_pg_unsupported("business query lacks original function permission metadata");
    lemo_pg_check_function_permissions(query->externalFunctionChecks);
    if (query->commandType == CMD_INSERT || query->commandType == CMD_DELETE ||
        query->commandType == CMD_UPDATE) return;
    if (XactIsoLevel != XACT_READ_COMMITTED)
        lemo_pg_unsupported("native business reads require READ COMMITTED");
    if (IsTransactionBlock() && !XactReadOnly)
        ereport(ERROR, (errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),
            errmsg("lemo business queries require autocommit or BEGIN READ ONLY; PG local transactions do not enlist business data")));
    ExecCheckPermissions(query->rtable, query->rteperminfos, true);
}

static List *simple_plan(RawStmt *raw, const char *text) {
    /* Never elide another extension's analysis or planning hook. */
    if (old_analyze || old_planner || post_parse_analyze_hook != analyze ||
        planner_hook != plan_business) return NIL;
    return lemo_pg_simple_plan(raw, text);
}

static List *(*simple_plan_hook)(RawStmt *, const char *) = simple_plan;

void _PG_init(void){
    lemo_pg_register_plan_reuse();
    *find_rendezvous_variable("lemo.simple_plan_v1") = &simple_plan_hook;
    lemo_pg_admission_hook = check_business_admission;
    /* Reject obsolete placeholders before they can silently fall back to defaults. */
    if (GetConfigOptionByName("lemo.master_endpoint",NULL,true)) ereport(ERROR,(errmsg("parameter lemo.master_endpoint was renamed to lemo.frontend_pg_master_endpoint; update PostgreSQL configuration")));
    if (GetConfigOptionByName("lemo.partitions",NULL,true)) ereport(ERROR,(errmsg("parameter lemo.partitions was renamed to lemo.query_partitions; update PostgreSQL configuration")));
    if (GetConfigOptionByName("lemo.batch_rows",NULL,true)) ereport(ERROR,(errmsg("parameter lemo.batch_rows was renamed to lemo.query_result_batch_rows; update PostgreSQL configuration")));
    if (GetConfigOptionByName("lemo.batch_bytes",NULL,true)) ereport(ERROR,(errmsg("parameter lemo.batch_bytes was renamed to lemo.query_result_batch_bytes; update PostgreSQL configuration")));
    if (GetConfigOptionByName("lemo.write_operation",NULL,true)) ereport(ERROR,(errmsg("parameter lemo.write_operation was renamed to lemo.query_write_operation_id; update PostgreSQL configuration")));
    if (GetConfigOptionByName("lemo.last_query_id",NULL,true)) ereport(ERROR,(errmsg("parameter lemo.last_query_id was renamed to lemo.session_last_query_id; update PostgreSQL configuration")));
    if (GetConfigOptionByName("lemo.last_write_operation",NULL,true)) ereport(ERROR,(errmsg("parameter lemo.last_write_operation was renamed to lemo.session_last_write_operation; update PostgreSQL configuration")));
    if (GetConfigOptionByName("lemo.last_ddl_operation",NULL,true)) ereport(ERROR,(errmsg("parameter lemo.last_ddl_operation was renamed to lemo.session_last_ddl_operation; update PostgreSQL configuration")));
    if (GetConfigOptionByName("lemo.ddl_database",NULL,true)) ereport(ERROR,(errmsg("parameter lemo.ddl_database was renamed to lemo.frontend_pg_ddl_database; update PostgreSQL configuration")));
    if (GetConfigOptionByName("lemo.ddl_role",NULL,true)) ereport(ERROR,(errmsg("parameter lemo.ddl_role was renamed to lemo.frontend_pg_ddl_role; update PostgreSQL configuration")));
    if (GetConfigOptionByName("lemo.ddl_library",NULL,true)) ereport(ERROR,(errmsg("parameter lemo.ddl_library was renamed to lemo.frontend_pg_ddl_library_path; update PostgreSQL configuration")));

    DefineCustomBoolVariable("trace","Trace subsequent queries in this session",NULL,
        &session_trace,false,PGC_USERSET,0,NULL,assign_session_trace,NULL);
    DefineCustomStringVariable("lemo.session_last_query_id","Last confirmed master query identity",NULL,&last_query_id,"",PGC_INTERNAL,0,NULL,NULL,NULL);
    if(external_tablesample_hook && external_tablesample_hook!=admit_native_tablesample)
        lemo_pg_unsupported("external TABLESAMPLE parser hook already owned");
    external_tablesample_hook=admit_native_tablesample;
    external_preserve_explicit_casts=true;
    DefineCustomStringVariable("lemo.frontend_pg_master_endpoint","Trusted master endpoint",NULL,&lemo_master_endpoint,"",PGC_SUSET,0,NULL,NULL,NULL);
    DefineCustomStringVariable("lemo.query_write_operation_id","Client operation ID for managed Iceberg writes",
        NULL,&lemo_write_operation,NULL,PGC_USERSET,0,check_write_operation,NULL,NULL);
    DefineCustomStringVariable("lemo.session_last_write_operation","Last internal write operation identity",NULL,&last_write_operation,"",PGC_INTERNAL,0,NULL,NULL,NULL);
    DefineCustomIntVariable("lemo.query_partitions","Business query partitions",NULL,&lemo_partition_count,
        LEMO_QUERY_PARTITIONS_DEFAULT,LEMO_QUERY_PARTITIONS_MIN,LEMO_QUERY_PARTITIONS_MAX,PGC_USERSET,0,NULL,NULL,NULL);
    DefineCustomIntVariable("lemo.console_result_retention_ms","Keep completed console results for re-reading",NULL,
                            &lemo_result_retention_ms,0,0,604800000,PGC_SUSET,0,NULL,NULL,NULL);
    DefineCustomIntVariable("lemo.query_result_batch_rows","Result batch row limit",NULL,&lemo_batch_rows,256,1,1024,PGC_USERSET,0,NULL,NULL,NULL);
    DefineCustomIntVariable("lemo.query_result_batch_bytes","Result batch encoded byte limit",NULL,&lemo_batch_bytes,262144,256,1048576,PGC_USERSET,0,NULL,NULL,NULL);
    lemo_pg_register_runtime();
    lemo_pg_register_ddl();
    old_analyze=post_parse_analyze_hook;post_parse_analyze_hook=analyze;old_planner=planner_hook;planner_hook=plan_business;old_utility=ProcessUtility_hook;ProcessUtility_hook=utility;
    MarkGUCPrefixReserved("lemo");
}

/* Signature-only compatibility aggregate. Business data must never enter PG's
 * aggregate executor; the adapter owns its typed argument vector instead. */
Datum lemo_count_transition(PG_FUNCTION_ARGS) {
    (void)fcinfo;
    lemo_pg_unsupported("multi-argument COUNT requires the lemo business execution path");
    PG_RETURN_NULL();
}
