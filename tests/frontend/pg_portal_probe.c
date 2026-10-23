/* Test-only: exercise cached-plan copy/read support and the core Executor fence. */
#include <postgres.h>
#include <fmgr.h>
#include <nodes/nodeFuncs.h>
#include <nodes/print.h>
#include <tcop/tcopprot.h>
#include <tcop/portal_engine.h>
#include <utils/builtins.h>
PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(cspark_portal_probe);
static bool custom(Plan *plan) {
    return plan && (IsA(plan,CustomScan) || custom(outerPlan(plan)) || custom(innerPlan(plan)));
}
Datum cspark_portal_probe(PG_FUNCTION_ARGS) {
    char *sql=text_to_cstring(PG_GETARG_TEXT_PP(0));
    bool enter=PG_GETARG_BOOL(1);
    List *raw=pg_parse_query(sql);
    List *queries=pg_analyze_and_rewrite_fixedparams(linitial_node(RawStmt,raw),sql,NULL,0,NULL);
    List *plans=pg_plan_queries(queries,sql,0,NULL);
    PlannedStmt *plan=linitial_node(PlannedStmt,plans);
    PlannedStmt *copied=copyObject(plan);
    PlannedStmt *read=stringToNode(nodeToString(copied));
    if(!plan->externalExecution || !copied->externalExecution || !read->externalExecution ||
       !equal(plan->externalBindings,read->externalBindings) || custom(read->planTree))
        elog(ERROR,"external plan lost its ownership/source descriptors or contains CustomScan");
    if(enter){
        QueryDesc desc={0};
        desc.plannedstmt=read;
        ExecutorStart(&desc,0);
        elog(ERROR,"external plan entered PG Executor");
    }
    PG_RETURN_BOOL(true);
}
