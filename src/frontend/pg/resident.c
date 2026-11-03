/* PG 17.4 backend integration. PG memory/errors stay in the PG C layer;
 * C++ descriptors, transports and threads are behind the exception-safe ABI. */
#include "internal.h"
#include <time.h>
#include <parser/parse_expr.h>
/* Protocol-only observer: no PG allocation, errors, SQL text or execution state. */
#include <storage/ipc.h>
#include <sys/stat.h>
#include <errno.h>
#define TRACE_PENDING_LIMIT 1024
#define TRACE_RECORD_LIMIT 100000
struct ProtocolRequest {
    bool used, done;
    uint64 sequence, begin, dispatch_end;
    int message;
    uint64 sql_hash, error_at, drained_at;
    char sqlstate[6];
    const char *outcome;
    char statement[513], portal[513];
};
static struct ProtocolRequest protocol_requests[TRACE_PENDING_LIMIT];
static int protocol_active=-1, protocol_pid=0;
static uint64 protocol_sequence=0, protocol_epoch=0, protocol_origin=0, protocol_nonce=0;
static uint64 protocol_records=0, protocol_dropped=0;
static FILE *protocol_file=NULL;
static ProtocolTraceHook previous_protocol_hook=NULL;
static uint64 protocol_now(void) {
    struct timespec stamp;
    if(clock_gettime(CLOCK_MONOTONIC,&stamp)!=0)return 0;
    return protocol_epoch+((uint64)stamp.tv_sec*1000000000ULL+stamp.tv_nsec)-protocol_origin;
}
static void protocol_hex(char *out,const char *name) {
    static const char digits[]="0123456789abcdef";size_t i;
    if(!name){out[0]=0;return;}
    for(i=0;i<256 && name[i];++i){unsigned char c=(unsigned char)name[i];out[i*2]=digits[c>>4];out[i*2+1]=digits[c&15];}
    out[i*2]=0;if(i==256 && name[i])++protocol_dropped;
}
static bool protocol_writeable(void) {
    if(!protocol_file)return false;
    if(protocol_records++>=TRACE_RECORD_LIMIT){++protocol_dropped;return false;}
    return true;
}
static void protocol_close_request(struct ProtocolRequest *r,uint64 now,const char *delivery) {
    if(protocol_writeable())fprintf(protocol_file,
        "{\"kind\":\"request\",\"backend\":\"%d-%llu\",\"request_id\":\"%d-%llu-%llu\",\"message\":%d,\"begin_ns\":%llu,\"dispatch_end_ns\":%llu,\"end_ns\":%llu,\"outcome\":\"%s\",\"delivery\":\"%s\",\"sqlstate\":\"%s\",\"sql_hash_fnv1a64\":\"%016llx\",\"statement\":\"%s\",\"portal\":\"%s\",\"dropped_events\":%llu}\n",
        MyProcPid,(unsigned long long)protocol_nonce,MyProcPid,(unsigned long long)protocol_nonce,(unsigned long long)r->sequence,r->message,
        (unsigned long long)r->begin,(unsigned long long)(r->dispatch_end?r->dispatch_end:now),(unsigned long long)now,r->outcome,delivery,r->sqlstate,(unsigned long long)r->sql_hash,r->statement,r->portal,(unsigned long long)protocol_dropped);
    r->used=false;
}
static void protocol_exit(int code,Datum arg) {
    int i;uint64 now=protocol_now();(void)arg;
    if(!protocol_file)return;
    for(i=0;i<TRACE_PENDING_LIMIT;++i)if(protocol_requests[i].used){
        if(!protocol_requests[i].done && strcmp(protocol_requests[i].outcome,"succeeded")==0)protocol_requests[i].outcome=code?"terminated":"disconnected";
        protocol_close_request(&protocol_requests[i],now,code?"process_exit":"disconnected");
    }
    fprintf(protocol_file,"{\"kind\":\"exit\",\"exit_code\":%d,\"requests_seen\":%llu,\"dropped_events\":%llu,\"end_ns\":%llu}\n",code,(unsigned long long)protocol_sequence,(unsigned long long)protocol_dropped,(unsigned long long)now);
    fclose(protocol_file);protocol_file=NULL;
}
static bool protocol_open(void) {
    const char *sink;char path[MAXPGPATH],folder[MAXPGPATH];size_t i;struct timespec mono,wall;
    if(protocol_pid==MyProcPid)return protocol_file!=NULL;
    protocol_pid=MyProcPid;
    sink=cspark_query_trace_directory();if(!sink || !*sink)return false;
    if(strlen(sink)>=sizeof(folder))return false;
    strcpy(folder,sink);
    for(i=1;folder[i];++i)if(folder[i]=='/'){folder[i]=0;(void)mkdir(folder,0700);folder[i]='/';}
    (void)mkdir(folder,0700);
    if(clock_gettime(CLOCK_MONOTONIC,&mono)!=0 || clock_gettime(CLOCK_REALTIME,&wall)!=0)return false;
    protocol_origin=(uint64)mono.tv_sec*1000000000ULL+mono.tv_nsec;
    protocol_epoch=(uint64)wall.tv_sec*1000000000ULL+wall.tv_nsec;protocol_nonce=protocol_epoch;
    if(snprintf(path,sizeof(path),"%s/frontend-%d-%llu.jsonl",sink,MyProcPid,(unsigned long long)protocol_nonce)>=(int)sizeof(path))return false;
    protocol_file=fopen(path,"w");if(!protocol_file)return false;
    fprintf(protocol_file,"{\"kind\":\"backend\",\"version\":1,\"backend\":\"%d-%llu\",\"clock\":\"local_epoch_plus_monotonic\"}\n",MyProcPid,(unsigned long long)protocol_nonce);
    return true;
}
static void protocol_event(const char *event,int message,const char *name,const char *parent) {
    uint64 now;struct ProtocolRequest *r=NULL;int i;
    if(previous_protocol_hook)previous_protocol_hook(event,message,name,parent);
    if(strcmp(event,"exit")==0){if(protocol_pid==MyProcPid && protocol_file)protocol_exit(message,(Datum)0);return;}
    if(!protocol_open())return;now=protocol_now();
    if(strcmp(event,"receive")==0){
        protocol_active=-1;++protocol_sequence;
        for(i=0;i<TRACE_PENDING_LIMIT;++i)if(!protocol_requests[i].used){protocol_active=i;break;}
        if(protocol_active<0){++protocol_dropped;return;}
        r=&protocol_requests[protocol_active];memset(r,0,sizeof(*r));r->used=true;r->sequence=protocol_sequence;r->begin=now;r->message=message;r->outcome="succeeded";
        if(protocol_writeable())fprintf(protocol_file,"{\"kind\":\"receive\",\"request_id\":\"%d-%llu-%llu\",\"begin_ns\":%llu}\n",MyProcPid,(unsigned long long)protocol_nonce,(unsigned long long)r->sequence,(unsigned long long)now);
        if(message=='X'){r->outcome="terminated";r->done=true;r->dispatch_end=now;protocol_close_request(r,now,"no_response");}
        fflush(protocol_file);return;
    }
    if(protocol_active>=0 && protocol_requests[protocol_active].used)r=&protocol_requests[protocol_active];
    if(strcmp(event,"drain")==0 || strcmp(event,"transport_error")==0){
        bool failed=strcmp(event,"transport_error")==0;
        for(i=0;i<TRACE_PENDING_LIMIT;++i)if(protocol_requests[i].used){
            protocol_requests[i].drained_at=now;
            if(!(protocol_requests[i].done || failed))continue;
            if(failed && !protocol_requests[i].done)protocol_requests[i].outcome="disconnected";
            protocol_close_request(&protocol_requests[i],now,failed?"transport_error":"sent");
        }
        fflush(protocol_file);return;
    }
    if(!r)return;
    if(strcmp(event,"sql")==0){
        size_t count=0;r->sql_hash=14695981039346656037ULL;
        if(name)while(count<1048576 && name[count]){r->sql_hash^=(unsigned char)name[count++];r->sql_hash*=1099511628211ULL;}
        if(name && count==1048576 && name[count])++protocol_dropped;
    } else if(strcmp(event,"parse")==0)protocol_hex(r->statement,name);
    else if(strcmp(event,"bind")==0){protocol_hex(r->portal,name);protocol_hex(r->statement,parent);}
    else if(strcmp(event,"execute")==0)protocol_hex(r->portal,name);
    else if(strcmp(event,"dispatch_end")==0 || strcmp(event,"ignored")==0){
        r->done=true;r->dispatch_end=now;
        if(strcmp(event,"ignored")==0)r->outcome="ignored";
        if((r->message=='H' && strcmp(r->outcome,"succeeded")==0) || strcmp(event,"ignored")==0)protocol_close_request(r,now,"no_response");
        else if(r->message!='Q' && r->error_at && r->drained_at>=r->error_at)protocol_close_request(r,now,"sent");
        protocol_active=-1;
    } else if(strcmp(event,"error")==0){
        unsigned int code=(unsigned int)message;
        r->error_at=now;r->outcome=message==ERRCODE_QUERY_CANCELED?"cancelled":"failed";
        for(i=0;i<5;++i){r->sqlstate[i]=(char)((code&0x3f)+'0');code>>=6;}r->sqlstate[5]=0;
    }
}
void cspark_pg_trace_link(const void *session,const char *portal) {
    char encoded[513];const char *id;struct ProtocolRequest *r;
    if(!cspark_query_trace_enabled() || !session || !protocol_open() || protocol_active<0)return;
    r=&protocol_requests[protocol_active];if(!r->used)return;
    id=cspark_pg_session_operation(session);if(!id)return;protocol_hex(encoded,portal);
    if(protocol_writeable())fprintf(protocol_file,"{\"kind\":\"link\",\"backend\":\"%d-%llu\",\"request_id\":\"%d-%llu-%llu\",\"operation_id\":\"%s\",\"portal\":\"%s\",\"at_ns\":%llu}\n",MyProcPid,(unsigned long long)protocol_nonce,MyProcPid,(unsigned long long)protocol_nonce,(unsigned long long)r->sequence,id,encoded,(unsigned long long)protocol_now());
}
void cspark_pg_trace_portal(const char *portal) {
    char encoded[513];struct ProtocolRequest *r;
    if(!cspark_query_trace_enabled() || !protocol_open() || protocol_active<0)return;
    r=&protocol_requests[protocol_active];if(!r->used)return;protocol_hex(encoded,portal);
    if(protocol_writeable())fprintf(protocol_file,"{\"kind\":\"portal\",\"backend\":\"%d-%llu\",\"request_id\":\"%d-%llu-%llu\",\"portal\":\"%s\",\"at_ns\":%llu}\n",MyProcPid,(unsigned long long)protocol_nonce,MyProcPid,(unsigned long long)protocol_nonce,(unsigned long long)r->sequence,encoded,(unsigned long long)protocol_now());
}

uint64 cspark_pg_phase_clock(void) {
    const char *sink=cspark_query_trace_directory();struct timespec stamp;
    if(!cspark_query_trace_enabled() || !sink || !*sink || clock_gettime(CLOCK_MONOTONIC,&stamp)!=0)return 0;
    return (uint64)stamp.tv_sec*1000000000ULL+(uint64)stamp.tv_nsec;
}
void cspark_pg_phase_record(const char *phase,uint64 start) {
    if(start){uint64 end=cspark_pg_phase_clock();if(end>=start){
        struct timespec stamp;
        if(cspark_query_trace_enabled() && clock_gettime(CLOCK_REALTIME,&stamp)==0){
            uint64 wall=(uint64)stamp.tv_sec*1000000000ULL+(uint64)stamp.tv_nsec;
            fprintf(stderr,"CSPARK_FRONTEND_PHASE phase=%s ns=" UINT64_FORMAT " begin_unix_ns=" UINT64_FORMAT " end_unix_ns=" UINT64_FORMAT "\n",phase,end-start,wall-(end-start),wall);
        }else fprintf(stderr,"CSPARK_FRONTEND_PHASE phase=%s ns=" UINT64_FORMAT "\n",phase,end-start);
    }}
}
PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(cspark_source_ddl);
PG_FUNCTION_INFO_V1(cspark_count_transition);
PG_FUNCTION_INFO_V1(cspark_compile);
PG_FUNCTION_INFO_V1(cspark_fdw_handler);
PG_FUNCTION_INFO_V1(cspark_fdw_validator);
void _PG_init(void);
static planner_hook_type old_planner;
static post_parse_analyze_hook_type old_analyze;
static ProcessUtility_hook_type old_utility;
char *cspark_master_endpoint=NULL;
static char *last_write_operation=NULL;
int cspark_partition_count=2,cspark_batch_rows=256,cspark_batch_bytes=262144;
void cspark_pg_unsupported(const char *message) {ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("cspark: %s",message)));}
void cspark_pg_abi_error(const CsparkPgError *e) {
    ereport(ERROR,(errcode(MAKE_SQLSTATE(e->sqlstate[0],e->sqlstate[1],e->sqlstate[2],e->sqlstate[3],e->sqlstate[4])),errmsg("cspark: %s",e->message)));
}
void cspark_pg_wait_interrupt(void) {
    CHECK_FOR_INTERRUPTS();(void)WaitLatch(MyLatch,WL_LATCH_SET|WL_TIMEOUT|WL_EXIT_ON_PM_DEATH,20,PG_WAIT_EXTENSION);ResetLatch(MyLatch);CHECK_FOR_INTERRUPTS();
}
static void wait_source_rpc(void *rpc) {
    const int fd=cspark_pg_rpc_wait_fd(rpc);
    if(fd<0){cspark_pg_wait_interrupt();return;}
    CHECK_FOR_INTERRUPTS();
    (void)WaitLatchOrSocket(MyLatch,WL_LATCH_SET|WL_SOCKET_READABLE|WL_TIMEOUT|WL_EXIT_ON_PM_DEATH,fd,20,PG_WAIT_EXTENSION);
    ResetLatch(MyLatch);CHECK_FOR_INTERRUPTS();
}
bool cspark_pg_mapped(Oid relid) {
    ForeignTable *table;ForeignServer *server;ForeignDataWrapper *wrapper;
    if(get_rel_relkind(relid)!=RELKIND_FOREIGN_TABLE)return false;
    table=GetForeignTable(relid);server=GetForeignServer(table->serverid);wrapper=GetForeignDataWrapper(server->fdwid);
    return !strcmp(wrapper->fdwname,"cspark_fdw");
}
const char *cspark_pg_mapped_source(Oid relid) {
    ForeignTable *table=GetForeignTable(relid);ListCell *cell;const char *name=NULL;
    foreach(cell,table->options){DefElem *d=lfirst(cell);if(!strcmp(d->defname,"source")){if(name)cspark_pg_unsupported("duplicate source option");name=defGetString(d);}else cspark_pg_unsupported("unsupported foreign table option");}
    if(!name || !*name || strlen(name)>256)cspark_pg_unsupported("foreign table requires source option");return name;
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
    /* PG has already analyzed DECLARE's SELECT with this ParseState, but
     * invokes post_parse_analyze only for its utility wrapper. */
    if(q->commandType==CMD_UTILITY && IsA(q->utilityStmt,DeclareCursorStmt) && IsA(((DeclareCursorStmt *)q->utilityStmt)->query,Query))
        q=(Query *)((DeclareCursorStmt *)q->utilityStmt)->query;
    if(!cspark_pg_business(q)){
        if(q->commandType!=CMD_UTILITY)cspark_pg_local_guard((Node *)q,NULL);return;
    }
    cspark_pg_check_parameters(q);
    cspark_pg_prepare_native_query(pstate,q);
}
/* Acquire metadata without a PG API call on a C++ stack. */
void *cspark_pg_read_sources(const char **names,uint32_t count) {
    void *volatile rpc=NULL;void *volatile context=NULL;CsparkPgError error;
    if(!cspark_master_endpoint || !*cspark_master_endpoint)cspark_pg_unsupported("cspark.master_endpoint is not configured");
    rpc=cspark_pg_read_context_start(cspark_master_endpoint,GetUserNameFromId(GetUserId(),false),names,count,&error);
    if(!rpc)cspark_pg_abi_error(&error);
    PG_TRY();{
        int state;const char *response=NULL;
        while(!(state=cspark_pg_rpc_poll(rpc,&response,&error))){uint64 wait_started=cspark_pg_phase_clock();
            wait_source_rpc(rpc);cspark_pg_phase_record("source_rpc_wait",wait_started);}

        if(state<0)cspark_pg_abi_error(&error);
        context=cspark_pg_context(response,&error);if(!context)cspark_pg_abi_error(&error);
    }PG_FINALLY();{cspark_pg_rpc_free(rpc);}PG_END_TRY();return context;
}
/* Request and RPC ownership remain on the PG side across interrupt/error
 * longjmps. The C++ helper thread never calls PostgreSQL APIs. */
void *cspark_pg_describe_native(const CsparkPgQuery *query) {
    void *volatile request=NULL;void *volatile rpc=NULL;void *volatile result=NULL;CsparkPgError error;
    if(!cspark_master_endpoint || !*cspark_master_endpoint)cspark_pg_unsupported("cspark.master_endpoint is not configured");
    PG_TRY();{
        int state;const char *response=NULL;
        request=cspark_pg_adapt_native_analysis(query,&error);if(!request)cspark_pg_abi_error(&error);
        rpc=cspark_pg_describe_native_start(cspark_master_endpoint,GetUserNameFromId(GetUserId(),false),cspark_pg_plan_wire(request),&error);
        if(!rpc)cspark_pg_abi_error(&error);
        while(!(state=cspark_pg_rpc_poll(rpc,&response,&error))){uint64 wait_started=cspark_pg_phase_clock();
            wait_source_rpc(rpc);cspark_pg_phase_record("native_describe_rpc_wait",wait_started);}
        if(state<0)cspark_pg_abi_error(&error);
        result=cspark_pg_native_analysis_result(response,&error);if(!result)cspark_pg_abi_error(&error);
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
        appendStringInfo(&ddl,") SERVER cspark OPTIONS (source %s)",quote_literal_cstr(source));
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
Datum cspark_fdw_validator(PG_FUNCTION_ARGS){List *options=untransformRelOptions(PG_GETARG_DATUM(0));Oid catalog=PG_GETARG_OID(1);ListCell *cell;bool seen=false;
    foreach(cell,options){DefElem *d=lfirst(cell);if(catalog!=ForeignTableRelationId || strcmp(d->defname,"source") || seen || !*defGetString(d) || strlen(defGetString(d))>256)cspark_pg_unsupported("only one foreign table source option is supported");seen=true;}PG_RETURN_VOID();}
static void utility_guard(Node *node) {
    if(!node)return;
    if(IsA(node,CreateTableAsStmt) || IsA(node,RefreshMatViewStmt) || IsA(node,CreateStmt) ||
        IsA(node,TruncateStmt) || IsA(node,DoStmt) || IsA(node,CallStmt))cspark_pg_unsupported("local data writes and procedural business wrappers are unsupported");
    if(IsA(node,SelectStmt) && ((SelectStmt *)node)->intoClause)cspark_pg_unsupported("SELECT INTO is unsupported");
    if(IsA(node,Query))utility_guard(((Query *)node)->utilityStmt);
    if(IsA(node,ExplainStmt))utility_guard(((ExplainStmt *)node)->query);
}
static void utility(PlannedStmt *stmt,const char *text,bool readonly,ProcessUtilityContext context,ParamListInfo params,QueryEnvironment *env,DestReceiver *dest,QueryCompletion *completion){
    Node *node=stmt->utilityStmt;utility_guard(node);
    if(IsA(node,CopyStmt))cspark_pg_unsupported("COPY is outside the resident frontend capability set");
    if(IsA(node,DeclareCursorStmt) && (((DeclareCursorStmt *)node)->options&(CURSOR_OPT_HOLD|CURSOR_OPT_SCROLL)))cspark_pg_unsupported("WITH HOLD/SCROLL cursors are unsupported");
    if(IsA(node,TransactionStmt)){
        TransactionStmt *t=(TransactionStmt *)node;if(t->kind==TRANS_STMT_PREPARE || t->kind==TRANS_STMT_COMMIT_PREPARED || t->kind==TRANS_STMT_ROLLBACK_PREPARED)cspark_pg_unsupported("PG two-phase transactions do not enlist business tables");
    }
    if(old_utility)old_utility(stmt,text,readonly,context,params,env,dest,completion);else standard_ProcessUtility(stmt,text,readonly,context,params,env,dest,completion);
}
static PlannedStmt *plan_business(Query *query,const char *text,int options,ParamListInfo params) {
    return cspark_pg_plan_business(query,text,options,params,old_planner);
}
void _PG_init(void){
    if(cspark_query_trace_enabled()){previous_protocol_hook=pg_protocol_trace_hook;pg_protocol_trace_hook=protocol_event;}
    external_preserve_explicit_casts=true;
    DefineCustomStringVariable("cspark.master_endpoint","Trusted master endpoint",NULL,&cspark_master_endpoint,"",PGC_SUSET,0,NULL,NULL,NULL);
    DefineCustomStringVariable("cspark.last_write_operation","Last internal write operation identity",NULL,&last_write_operation,"",PGC_INTERNAL,0,NULL,NULL,NULL);
    DefineCustomIntVariable("cspark.partitions","Business query partitions",NULL,&cspark_partition_count,2,1,10000,PGC_USERSET,0,NULL,NULL,NULL);
    DefineCustomIntVariable("cspark.batch_rows","Result batch row limit",NULL,&cspark_batch_rows,256,1,1024,PGC_USERSET,0,NULL,NULL,NULL);
    DefineCustomIntVariable("cspark.batch_bytes","Result batch encoded byte limit",NULL,&cspark_batch_bytes,262144,256,1048576,PGC_USERSET,0,NULL,NULL,NULL);
    cspark_pg_register_runtime();
    old_analyze=post_parse_analyze_hook;post_parse_analyze_hook=analyze;old_planner=planner_hook;planner_hook=plan_business;old_utility=ProcessUtility_hook;ProcessUtility_hook=utility;
}

/* Signature-only compatibility aggregate. Business data must never enter PG's
 * aggregate executor; the adapter owns its typed argument vector instead. */
Datum cspark_count_transition(PG_FUNCTION_ARGS) {
    (void)fcinfo;
    cspark_pg_unsupported("multi-argument COUNT requires the cspark business execution path");
    PG_RETURN_NULL();
}
