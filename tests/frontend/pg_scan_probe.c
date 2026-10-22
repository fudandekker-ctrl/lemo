/* Test-only PG 17.4 lifecycle gate. Synthetic rows never run in the service. */
#include "postgres.h"
#include "access/xact.h"
#include "catalog/pg_type_d.h"
#include "executor/executor.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "nodes/extensible.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/planner.h"
#include "storage/latch.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/wait_event.h"
PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(cspark_probe_stats);
void _PG_init(void);
static planner_hook_type previous_planner;
static int row_count=130, delay_ms=0, fail_at=-1;
static unsigned submissions=0, batches=0, active=0, aborts=0;
typedef struct ProbeState {
    CustomScanState scan;
    int next, end;
    bool submitted;
} ProbeState;
static void begin_probe(CustomScanState *state,EState *estate,int flags) {
    (void)state; (void)estate; (void)flags;
}
static TupleTableSlot *next_probe(CustomScanState *custom) {
    ProbeState *state=(ProbeState *)custom;
    TupleTableSlot *slot=custom->ss.ss_ScanTupleSlot;
    ExecClearTuple(slot);
    if (!state->submitted) { state->submitted=true; ++submissions; ++active; }
    if (state->next>=row_count) return slot;
    if (state->next==state->end) {
        ++batches; state->end=Min(row_count,state->next+64);
        if (delay_ms) {
            (void)WaitLatch(MyLatch,WL_LATCH_SET|WL_TIMEOUT|WL_EXIT_ON_PM_DEATH,delay_ms,PG_WAIT_EXTENSION);
            ResetLatch(MyLatch); CHECK_FOR_INTERRUPTS();
        }
    }
    CHECK_FOR_INTERRUPTS();
    if (state->next==fail_at) ereport(ERROR,(errcode(ERRCODE_DATA_EXCEPTION),errmsg("probe batch failure")));
    slot->tts_values[0]=Int64GetDatum(state->next);
    slot->tts_isnull[0]=(state->next%7==0);
    ++state->next;
    ExecStoreVirtualTuple(slot);
    return slot;
}
static void end_probe(CustomScanState *custom) {
    ProbeState *state=(ProbeState *)custom;
    if (state->submitted && active) --active;
    state->submitted=false;
}
static void rescan_probe(CustomScanState *state) {
    (void)state;
    ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("probe cannot resubmit a Portal")));
}
static const CustomExecMethods execution={
    .CustomName="CsparkLifecycleProbe",.BeginCustomScan=begin_probe,.ExecCustomScan=next_probe,
    .EndCustomScan=end_probe,.ReScanCustomScan=rescan_probe
};
static Node *create_state(CustomScan *plan) {
    ProbeState *state=palloc0(sizeof(ProbeState));
    (void)plan;
    NodeSetTag(&state->scan,T_CustomScanState);
    state->scan.methods=&execution;
    return (Node *)state;
}
static const CustomScanMethods methods={.CustomName="CsparkLifecycleProbe",.CreateCustomScanState=create_state};
static PlannedStmt *plan_probe(Query *query,const char *text,int options,ParamListInfo params) {
    ListCell *cell;
    bool business=false;
    PlannedStmt *planned;
    CustomScan *scan;
    TargetEntry *target;
    Var *value;
    foreach(cell,query->rtable) {
        RangeTblEntry *r=lfirst(cell);
        if (r->rtekind==RTE_RELATION && !strcmp(get_rel_name(r->relid),"cspark_probe") &&
            !strcmp(get_namespace_name(get_rel_namespace(r->relid)),"cspark_test")) business=true;
    }
    if (!business) return previous_planner?previous_planner(query,text,options,params):standard_planner(query,text,options,params);
    if (query->commandType!=CMD_SELECT || list_length(query->rtable)!=1 || list_length(query->targetList)!=1 ||
        query->hasAggs || query->jointree->quals || query->limitCount || query->limitOffset || query->sortClause ||
        !IsA(((TargetEntry *)linitial(query->targetList))->expr,Var))
        ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("probe only supports SELECT n")));
    planned=previous_planner?previous_planner(query,text,options,params):standard_planner(query,text,options,params);
    target=linitial(planned->planTree->targetlist);
    if (exprType((Node *)target->expr)!=INT8OID) ereport(ERROR,(errmsg("probe output must be BIGINT")));
    scan=makeNode(CustomScan);scan->methods=&methods;scan->scan.scanrelid=0;
    scan->custom_scan_tlist=copyObject(planned->planTree->targetlist);
    value=makeVar(INDEX_VAR,1,INT8OID,-1,InvalidOid,0);
    scan->scan.plan.targetlist=list_make1(makeTargetEntry((Expr *)value,1,pstrdup(target->resname),false));
    scan->custom_private=list_make1(makeString(pstrdup("copyable probe descriptor v1")));
    planned->planTree=(Plan *)scan;
    return planned;
}
static void transaction_event(XactEvent event,void *arg) {
    (void)arg;
    if (event==XACT_EVENT_ABORT) { active=0; ++aborts; }
}
Datum cspark_probe_stats(PG_FUNCTION_ARGS) {
    PG_RETURN_TEXT_P(cstring_to_text(psprintf("%u %u %u %u",submissions,batches,active,aborts)));
}
void _PG_init(void) {
    DefineCustomIntVariable("cspark_probe.rows","Fixture row count",NULL,&row_count,130,0,100000,PGC_USERSET,0,NULL,NULL,NULL);
    DefineCustomIntVariable("cspark_probe.delay_ms","Fixture batch wait",NULL,&delay_ms,0,0,1000,PGC_USERSET,0,NULL,NULL,NULL);
    DefineCustomIntVariable("cspark_probe.fail_at","Fixture failing row",NULL,&fail_at,-1,-1,100000,PGC_USERSET,0,NULL,NULL,NULL);
    RegisterCustomScanMethods(&methods);RegisterXactCallback(transaction_event,NULL);
    previous_planner=planner_hook;planner_hook=plan_probe;
}
