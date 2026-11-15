#include "internal.h"
#include <executor/tuptable.h>
#include <commands/explain.h>
#include <tcop/dest.h>
#include <time.h>

typedef struct ResidentState {
    Portal portal;
    void *session;
    const char *wire;
    TupleTableSlot *slot;
    bool done,ready,writing,cleaned,query_linked,overwrite;
    uint64 affected;
    uint32_t row;
    MemoryContext row_context;
    MemoryContextCallback cleanup;
    Oid *input,*parameter;
} ResidentState;
static uint64 started=0,runs=0,finished=0,closed=0,custom_plans=0;
static bool contains_custom(Plan *plan) {
    return plan && (IsA(plan,CustomScan) || contains_custom(outerPlan(plan)) || contains_custom(innerPlan(plan)));
}
PG_FUNCTION_INFO_V1(cspark_execution_stats);
Datum cspark_execution_stats(PG_FUNCTION_ARGS) {
    (void)fcinfo;
    PG_RETURN_TEXT_P(cstring_to_text(psprintf("portal_starts=" UINT64_FORMAT " portal_runs=" UINT64_FORMAT
        " completed=" UINT64_FORMAT " cleaned=" UINT64_FORMAT " executor_entries=" UINT64_FORMAT
        " custom_scan_plans=" UINT64_FORMAT " backend_pid=%d postmaster_pid=%d",
        started,runs,finished,closed,portal_engine_executor_entries,custom_plans,MyProcPid,(int)PostmasterPid)));
}
static void close_state(void *arg) {
    ResidentState *state=arg;
    if(state->session){void *session=state->session;state->session=NULL;cspark_pg_session_free(session);}
    if(state->slot){ExecDropSingleTupleTableSlot(state->slot);state->slot=NULL;if(!state->cleaned){++closed;state->cleaned=true;}}
    if(state->writing && !state->cleaned){++closed;state->cleaned=true;}
    state->done=true;
}
static void portal_cleanup(Portal portal) {
    ResidentState *state=portal->engineState;
    portal->engineState=NULL;
    if(state)close_state(state);
}
static void start(Portal portal,ParamListInfo params,int flags) {
    ResidentState *state=palloc0(sizeof(*state));void *volatile owned=NULL;
    PlannedStmt *plan=linitial_node(PlannedStmt,portal->stmts);uint32_t i,count;List *labels=NIL;ListCell *cell;
    (void)flags;
    if(portal->cursorOptions&(CURSOR_OPT_SCROLL|CURSOR_OPT_HOLD))cspark_pg_unsupported("SCROLL/WITH HOLD are unsupported by the Portal engine");
    if(contains_custom(plan->planTree)){++custom_plans;cspark_pg_unsupported("CustomScan cannot enter the business Portal engine");}
    portal->engineState=state;state->portal=portal;

    state->cleanup.func=close_state;state->cleanup.arg=state;
    MemoryContextRegisterResetCallback(portal->portalContext,&state->cleanup);
    state->writing=plan->commandType==CMD_INSERT || plan->commandType==CMD_DELETE || plan->commandType==CMD_UPDATE;
    if(state->writing){state->overwrite=plan->externalBindings && IsA(llast(plan->externalBindings),List);state->wire=cspark_pg_adapt_plan(plan,params);portal->tupDesc=NULL;++started;return;}
    owned=cspark_pg_adapt_owned_plan(plan,params);
    PG_TRY();{
        state->wire=pstrdup(cspark_pg_plan_wire(owned));
        count=cspark_pg_field_count(owned);
        /* Result labels are positional PG metadata, independent of unique
         * storage names. The original target list also drives cached Describe. */
        foreach(cell,plan->planTree->targetlist){TargetEntry *entry=lfirst_node(TargetEntry,cell);
            if(!entry->resjunk)labels=lappend(labels,entry->resname?entry->resname:"?column?");
        }
        if(list_length(labels)!=(int)count)cspark_pg_unsupported("Portal result label width differs from converted Schema");
        portal->tupDesc=CreateTemplateTupleDesc(count);
        state->input=palloc0(sizeof(Oid)*count);state->parameter=palloc0(sizeof(Oid)*count);
        for(i=0;i<count;++i){CsparkPgField field;
            if(!cspark_pg_field(owned,i,&field))cspark_pg_unsupported("missing Portal result field");
            TupleDescInitEntry(portal->tupDesc,i+1,(const char *)list_nth(labels,i),cspark_pg_output_type(field.type),field.type==1?(int32)(((field.precision<<16)|field.scale)+VARHDRSZ):-1,0);
            getTypeInputInfo(cspark_pg_output_type(field.type),&state->input[i],&state->parameter[i]);
        }
        state->slot=MakeSingleTupleTableSlot(portal->tupDesc,&TTSOpsVirtual);
        state->row_context=AllocSetContextCreate(portal->portalContext,"cspark Portal row",ALLOCSET_SMALL_SIZES);
    }PG_FINALLY();{cspark_pg_plan_free(owned);}PG_END_TRY();
    ++started;

}
static void observe_query(ResidentState *state) {
    const char *identity;
    if(state->query_linked || !state->session)return;
    identity=cspark_pg_session_query_id(state->session);
    if(identity){SetConfigOption("cspark.last_query_id",identity,PGC_INTERNAL,PGC_S_OVERRIDE);state->query_linked=true;}
}
static bool next(ResidentState *state) {
    TupleTableSlot *slot=state->slot;CsparkPgError error;int i;
    ExecClearTuple(slot);MemoryContextReset(state->row_context);CHECK_FOR_INTERRUPTS();
    if(state->done)return false;
    for(;;){
        if(!state->ready){int n;while(!(n=cspark_pg_session_poll(state->session,&error))){observe_query(state);cspark_pg_wait_fd(cspark_pg_session_wait_fd(state->session));}observe_query(state);if(n<0)cspark_pg_abi_error(&error);state->ready=true;state->row=0;}
        if(state->row<cspark_pg_session_rows(state->session))break;
        if(cspark_pg_session_end(state->session)){state->done=true;++finished;return false;}
        state->ready=false;cspark_pg_session_next(state->session);
    }
    for(i=0;i<slot->tts_tupleDescriptor->natts;++i){const char *value;uint32_t bytes;int present=cspark_pg_session_cell(state->session,state->row,i,&value,&bytes);
        slot->tts_isnull[i]=(present==0);if(present<0)cspark_pg_unsupported("result row width mismatch");
        if(present){MemoryContext previous;char *input;
            if(memchr(value,'\0',bytes))ereport(ERROR,(errcode(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),errmsg("cspark result contains NUL not representable in a PG scalar")));
            previous=MemoryContextSwitchTo(state->row_context);input=pnstrdup(value,bytes);
            slot->tts_values[i]=OidInputFunctionCall(state->input[i],input,state->parameter[i],TupleDescAttr(slot->tts_tupleDescriptor,i)->atttypmod);MemoryContextSwitchTo(previous);
        }
    }
    ++state->row;ExecStoreVirtualTuple(slot);return true;
}
static uint64 run(Portal portal,bool forward,long count,DestReceiver *dest) {
    ResidentState *state=portal->engineState;CsparkPgError error;uint64 processed=0;
    PlannedStmt *plan=linitial_node(PlannedStmt,portal->stmts);
    if(!forward || count<0 || !state)cspark_pg_unsupported("Portal engine supports nonnegative forward fetch only");
    ++runs;
    if(state->writing){
        if(!state->done && count>0){
            if(XactIsoLevel!=XACT_READ_COMMITTED || IsTransactionBlock() || XactReadOnly ||
               (state->overwrite && IsInTransactionBlock(true)))
                ereport(ERROR,(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),errmsg("cspark INSERT requires writable autocommit at READ COMMITTED")));
            ExecCheckPermissions(plan->rtable,plan->permInfos,true);
            if(!state->session){
                const char *principal = GetUserNameFromId(GetUserId(), false);
                if (cspark_write_operation)
                    state->session = cspark_pg_write_session_start(cspark_master_endpoint, state->wire, principal,
                        cspark_pg_write_scope(), cspark_write_operation, cspark_partition_count,
                        cspark_batch_rows, cspark_batch_bytes, &error);
                else
                    state->session = cspark_pg_session_start(cspark_master_endpoint, state->wire, principal,
                        cspark_partition_count, cspark_batch_rows, cspark_batch_bytes, &error);
                if(!state->session)cspark_pg_abi_error(&error);

                SetConfigOption("cspark.last_write_operation",cspark_pg_session_operation(state->session),PGC_INTERNAL,PGC_S_OVERRIDE);
            }
            {
                MemoryContext previous=CurrentMemoryContext;
                const char *operation=pstrdup(cspark_pg_session_operation(state->session));
                PG_TRY();{
                    int ready;while(!(ready=cspark_pg_session_poll(state->session,&error))){observe_query(state);cspark_pg_wait_fd(cspark_pg_session_wait_fd(state->session));}observe_query(state);
                    if(ready<0)cspark_pg_abi_error(&error);
                }PG_CATCH();{
                    ErrorData *failure;MemoryContextSwitchTo(previous);failure=CopyErrorData();FlushErrorState();
                    cspark_pg_session_free(state->session);state->session=NULL;
                    if(failure->sqlerrcode==ERRCODE_QUERY_CANCELED)
                        ereport(ERROR,(errcode(ERRCODE_TRANSACTION_RESOLUTION_UNKNOWN),errmsg("cspark INSERT interrupted; confirm result using operation=%s",operation)));
                    ReThrowError(failure);
                }PG_END_TRY();
            }
            state->affected=cspark_pg_session_affected(state->session);state->done=true;++finished;
            cspark_pg_session_free(state->session);state->session=NULL;
        }
        SetQueryCompletion(&portal->qc,plan->commandType==CMD_UPDATE ? CMDTAG_UPDATE : plan->commandType==CMD_DELETE ? CMDTAG_DELETE : CMDTAG_INSERT,state->affected);
        portal->atStart=false;portal->atEnd=state->done;return state->affected;
    }
    dest->rStartup(dest,CMD_SELECT,portal->tupDesc);
    if(count>0 && !state->done){
        if(XactIsoLevel!=XACT_READ_COMMITTED)cspark_pg_unsupported("business execution requires READ COMMITTED");
        if(IsTransactionBlock() && !XactReadOnly)
            ereport(ERROR,(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),errmsg("cspark business queries require autocommit or BEGIN READ ONLY")));
        ExecCheckPermissions(plan->rtable,plan->permInfos,true);
        if(!state->session){state->session=cspark_pg_session_start(cspark_master_endpoint,state->wire,GetUserNameFromId(GetUserId(),false),cspark_partition_count,cspark_batch_rows,cspark_batch_bytes,&error);if(!state->session)cspark_pg_abi_error(&error);}
        while((count==FETCH_ALL || processed<(uint64)count) && next(state)){
            ++processed;
            if(!dest->receiveSlot(state->slot,dest))break;
        }
        if(!state->done && state->ready && state->row>=cspark_pg_session_rows(state->session) && cspark_pg_session_end(state->session)){state->done=true;++finished;}
        if(state->done && state->session){void *session=state->session;state->session=NULL;cspark_pg_session_free(session);}
    }
    dest->rShutdown(dest);
    if(processed)portal->atStart=false;
    portal->portalPos+=processed;portal->atEnd=state->done;
    return processed;
}
static void explain_native_plan(const char *wire,ExplainState *es) {
    ExplainPropertyText("Planning Path","native",es);
    ExplainPropertyText("Fallback","disabled (explicit path selection)",es);
    void *volatile rpc=NULL;CsparkPgError error;
    if(!cspark_master_endpoint || !*cspark_master_endpoint)cspark_pg_unsupported("cspark.master_endpoint is not configured");
    rpc=cspark_pg_explain_start(cspark_master_endpoint,wire,GetUserNameFromId(GetUserId(),false),cspark_partition_count,&error);
    if(!rpc)cspark_pg_abi_error(&error);
    PG_TRY();{
        const char *response=NULL;int ready;
        while(!(ready=cspark_pg_rpc_poll(rpc,&response,&error)))cspark_pg_wait_fd(cspark_pg_rpc_wait_fd(rpc));
        if(ready<0)cspark_pg_abi_error(&error);
        /* PG owns format-specific escaping, including JSON/XML/YAML. */
        ExplainPropertyText("Distributed Plan",response,es);
    }PG_FINALLY();{cspark_pg_rpc_free(rpc);}PG_END_TRY();
}
static void explain(PlannedStmt *stmt,ExplainState *es,const char *text,ParamListInfo params,QueryEnvironment *env) {
    Portal volatile portal=NULL;QueryCompletion qc;
    (void)env;
    /* The external hook runs before ExplainOnePlan opens its Query group. */
    ExplainOpenGroup("Query",NULL,true,es);
    ExplainPropertyText("Execution Engine","Cspark Portal (PG Executor bypassed)",es);
    if((stmt->commandType!=CMD_SELECT) && es->analyze)cspark_pg_unsupported("EXPLAIN ANALYZE write is unsupported");
    if(!es->analyze){
        if(stmt->commandType==CMD_INSERT)ExplainPropertyText("Planning Scope","INSERT source query",es);
        if(stmt->commandType==CMD_DELETE)ExplainPropertyText("Planning Scope","DELETE retained-row query",es);
        const char *wire=cspark_pg_adapt_plan(stmt,params);
        explain_native_plan(wire,es);
        ExplainCloseGroup("Query",NULL,true,es);
        return;
    }
    PG_TRY();{
        portal=CreateNewPortal();
        PortalDefineQuery(portal,NULL,text,CMDTAG_SELECT,list_make1(stmt),NULL);
        PortalStart(portal,params,0,InvalidSnapshot);
        explain_native_plan(((ResidentState *)portal->engineState)->wire,es);
        (void)PortalRun(portal,FETCH_ALL,false,true,None_Receiver,None_Receiver,&qc);
        ExplainPropertyInteger("Actual Rows",NULL,qc.nprocessed,es);
    }PG_FINALLY();{if(portal)PortalDrop(portal,false);}PG_END_TRY();
    ExplainCloseGroup("Query",NULL,true,es);
}
static const PortalEngineMethods methods={.start=start,.run=run,.cleanup=portal_cleanup,.explain=explain};
void cspark_pg_register_runtime(void) {portal_engine_methods=&methods;}
