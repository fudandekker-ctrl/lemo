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

/* Test-only malformed bindings cannot be produced by a valid wire Bind.
 * Exercise adapter fences without exposing a production fault switch. */
#include <tcop/pquery.h>
#include <utils/portal.h>
#include <catalog/pg_type_d.h>
PG_FUNCTION_INFO_V1(cspark_parameter_probe);
static bool internal_parameter(Node *node,void *context) {
    (void)context;
    if(!node)return false;
    if(IsA(node,Param)){((Param *)node)->paramkind=PARAM_EXEC;return false;}
    return expression_tree_walker(node,internal_parameter,NULL);
}
Datum cspark_parameter_probe(PG_FUNCTION_ARGS) {
    int mode=PG_GETARG_INT32(0);
    char *sql="SELECT user_id FROM business.orders WHERE user_id>$1";
    Oid type=INT8OID;
    List *raw=pg_parse_query(sql);
    List *queries=pg_analyze_and_rewrite_fixedparams(linitial_node(RawStmt,raw),sql,&type,1,NULL);
    List *plans=pg_plan_queries(queries,sql,0,NULL);
    PlannedStmt *plan=copyObject(linitial_node(PlannedStmt,plans));
    ParamListInfo params=NULL;
    Portal portal;
    if(mode==0){
        /* Native Portal binding owns the cached Query, not PG's planTree. */
        if(!plan->externalBindings || !IsA(llast(plan->externalBindings),Query))
            elog(ERROR,"parameter probe requires native cached Query");
        (void)query_tree_walker((Query *)llast(plan->externalBindings),internal_parameter,NULL,0);
    }
    if(mode==2){params=makeParamList(1);params->params[0].ptype=INT4OID;params->params[0].value=Int32GetDatum(1);}
    portal=CreateNewPortal();
    PortalDefineQuery(portal,NULL,sql,CMDTAG_SELECT,list_make1(plan),NULL);
    PortalStart(portal,params,0,InvalidSnapshot);
    PortalDrop(portal,false);
    elog(ERROR,"malformed parameter binding was accepted");
    PG_RETURN_BOOL(false);
}
