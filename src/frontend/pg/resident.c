/* PG 17.4 backend integration. PG memory/errors stay entirely in this C file;
 * C++ descriptors, transports and threads are behind the exception-safe ABI. */
#include <postgres.h>
#include "cspark/frontend/pg_bridge.h"
#include <access/table.h>
#include <access/reloptions.h>
#include <access/xact.h>
#include <catalog/pg_foreign_table_d.h>
#include <catalog/pg_class_d.h>
#include <catalog/pg_collation_d.h>
#include <catalog/pg_namespace_d.h>
#include <catalog/pg_type_d.h>
#include <commands/defrem.h>
#include <executor/executor.h>
#include <foreign/fdwapi.h>
#include <foreign/foreign.h>
#include <fmgr.h>
#include <lib/stringinfo.h>
#include <miscadmin.h>
#include <nodes/extensible.h>
#include <nodes/makefuncs.h>
#include <nodes/nodeFuncs.h>
#include <optimizer/pathnode.h>
#include <optimizer/planmain.h>
#include <optimizer/planner.h>
#include <optimizer/restrictinfo.h>
#include <parser/analyze.h>
#include <storage/latch.h>
#include <tcop/utility.h>
#include <tcop/tcopprot.h>
#include <utils/builtins.h>
#include <utils/date.h>
#include <utils/datetime.h>
#include <utils/guc.h>
#include <utils/lsyscache.h>
#include <utils/memutils.h>
#include <utils/pg_locale.h>
#include <utils/rel.h>
#include <utils/wait_event.h>
PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(cspark_source_ddl);
PG_FUNCTION_INFO_V1(cspark_compile);
PG_FUNCTION_INFO_V1(cspark_fdw_handler);
PG_FUNCTION_INFO_V1(cspark_fdw_validator);
void _PG_init(void);
static planner_hook_type old_planner;
static post_parse_analyze_hook_type old_analyze;
static ProcessUtility_hook_type old_utility;
static char *master_endpoint=NULL;
static int partition_count=2,batch_rows=256,batch_bytes=262144;
static void unsupported(const char *message) {ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("cspark: %s",message)));}
static void abi_error(const CsparkPgError *e) {
    ereport(ERROR,(errcode(MAKE_SQLSTATE(e->sqlstate[0],e->sqlstate[1],e->sqlstate[2],e->sqlstate[3],e->sqlstate[4])),errmsg("cspark: %s",e->message)));
}
static void wait_interrupt(void) {
    CHECK_FOR_INTERRUPTS();(void)WaitLatch(MyLatch,WL_LATCH_SET|WL_TIMEOUT|WL_EXIT_ON_PM_DEATH,20,PG_WAIT_EXTENSION);ResetLatch(MyLatch);CHECK_FOR_INTERRUPTS();
}
static void quoted_wire(StringInfo out,const char *s) {
    const char *p;appendStringInfoChar(out,'"');for(p=s;*p;++p){if(*p=='"' || *p=='\\')appendStringInfoChar(out,'\\');appendStringInfoChar(out,*p);}appendStringInfoChar(out,'"');
}
static bool mapped(Oid relid) {
    ForeignTable *table;ForeignServer *server;ForeignDataWrapper *wrapper;
    if(get_rel_relkind(relid)!=RELKIND_FOREIGN_TABLE)return false;
    table=GetForeignTable(relid);server=GetForeignServer(table->serverid);wrapper=GetForeignDataWrapper(server->fdwid);
    return !strcmp(wrapper->fdwname,"cspark_fdw");
}
static const char *source_name(Oid relid) {
    ForeignTable *table=GetForeignTable(relid);ListCell *cell;const char *name=NULL;
    foreach(cell,table->options){DefElem *d=lfirst(cell);if(!strcmp(d->defname,"source")){if(name)unsupported("duplicate source option");name=defGetString(d);}else unsupported("unsupported foreign table option");}
    if(!name || !*name || strlen(name)>256)unsupported("foreign table requires source option");return name;
}
static bool business(Query *q) {
    ListCell *cell;
    foreach(cell,q->rtable){RangeTblEntry *r=lfirst(cell);if(r->rtekind==RTE_RELATION && mapped(r->relid))return true;if(r->rtekind==RTE_SUBQUERY && business(r->subquery))return true;}
    foreach(cell,q->cteList){CommonTableExpr *cte=lfirst(cell);if(IsA(cte->ctequery,Query) && business((Query *)cte->ctequery))return true;}return false;
}
/* The cspark semantic profile adopts SUM(integer) -> DECIMAL(38,0). Set the
 * public PG NUMERIC type before CompleteCachedPlan/Describe freeze resultDesc.
 * PG's aggregate executor never runs this business plan. HAVING retains PG's
 * separately bound comparison, then the owned adapter applies its exact types. */
static bool local_query_guard(Node *node,void *context);
static bool has_parameter(Node *node,void *context) {
    (void)context;if(!node)return false;if(IsA(node,Param))return true;
    return expression_tree_walker(node,has_parameter,NULL);
}
static void analyze(ParseState *pstate,Query *q,JumbleState *jstate) {
    ListCell *cell;if(old_analyze)old_analyze(pstate,q,jstate);if(!business(q)){
        if(q->commandType!=CMD_UTILITY)local_query_guard((Node *)q,NULL);return;
    }
    if(query_tree_walker(q,has_parameter,NULL,0))unsupported("business query parameters are not supported yet");
    foreach(cell,q->targetList){TargetEntry *t=lfirst(cell);if(IsA(t->expr,Aggref)){
        Aggref *a=(Aggref *)t->expr;
        if(get_func_namespace(a->aggfnoid)==PG_CATALOG_NAMESPACE && !strcmp(get_func_name(a->aggfnoid),"sum") && a->aggtype==INT8OID)a->aggtype=NUMERICOID;
    }}
}
static uint32_t owned_type(Oid type) {
    switch(type){case INT8OID:return 0;case NUMERICOID:return 1;case BOOLOID:return 2;case TEXTOID:return 3;case DATEOID:return 4;case INT4OID:return 5;default:unsupported("unsupported PG type");}return 0;
}
static Oid pg_type(uint32_t type) {
    switch(type){case 0:return INT8OID;case 1:return NUMERICOID;case 2:return BOOLOID;case 3:return TEXTOID;case 4:return DATEOID;case 5:return INT4OID;default:unsupported("invalid owned output type");}return InvalidOid;
}
typedef struct PlanContext {
    int relation_ids[4],sources,entries;
    const char *bindings[2],*aliases[2];
} PlanContext;
static CsparkPgExpr *owned_expr(Node *node,Plan *owner,PlanContext *context,int depth);
static void children(CsparkPgExpr *out,List *args,Plan *owner,PlanContext *context,int depth) {
    ListCell *cell;int i=0;out->children=list_length(args);out->args=palloc0(sizeof(CsparkPgExpr *)*out->children);
    foreach(cell,args)out->args[i++]=owned_expr(lfirst(cell),owner,context,depth+1);
}
static CsparkPgExpr *owned_expr(Node *node,Plan *owner,PlanContext *context,int depth) {
    CsparkPgExpr *out;
    if(!node || depth>=64 || ++context->entries>100000)unsupported("expression limits");
    if(IsA(node,Var)){
        Var *v=(Var *)node;
        if(v->varlevelsup || v->varattno<=0)unsupported("outer/system column reference");
        if(v->varno==OUTER_VAR || v->varno==INNER_VAR){
            Plan *child=owner?(v->varno==OUTER_VAR?outerPlan(owner):innerPlan(owner)):NULL;TargetEntry *target;
            if(!child || v->varattno>list_length(child->targetlist))unsupported("invalid planned child slot");
            target=list_nth(child->targetlist,v->varattno-1);if(exprType((Node *)target->expr)!=v->vartype)unsupported("planned slot type mismatch");
            return owned_expr((Node *)target->expr,child,context,depth+1);
        }
    }
    out=palloc0(sizeof(*out));out->type=owned_type(exprType(node));
    if(exprType(node)==TEXTOID && !lc_collate_is_c(exprCollation(node)))unsupported("text requires C collation");
    if(IsA(node,Var)){
        Var *v=(Var *)node;if(v->varno>=4 || !context->relation_ids[v->varno])unsupported("unmapped relation reference");
        out->kind=CSPARK_PG_COLUMN;out->relation=context->relation_ids[v->varno];out->slot=v->varattno;
    }else if(IsA(node,Const)){
        Const *c=(Const *)node;
        if(c->constisnull)out->kind=CSPARK_PG_NULL;
        else {Oid output;bool var;getTypeOutputInfo(c->consttype,&output,&var);out->value=OidOutputFunctionCall(output,c->constvalue);
            if(c->consttype==INT4OID || c->consttype==INT8OID)out->kind=CSPARK_PG_INTEGER;
            else if(c->consttype==DATEOID){
                DateADT date=DatumGetDateADT(c->constvalue);int year,month,day;
                if(DATE_NOT_FINITE(date))unsupported("infinite DATE literal unsupported");
                j2date(date+POSTGRES_EPOCH_JDATE,&year,&month,&day);if(year<1 || year>9999)unsupported("DATE literal outside the admitted ISO range");
                out->kind=CSPARK_PG_DATE;out->value=psprintf("%04d-%02d-%02d",year,month,day);
            }
            else if(c->consttype==NUMERICOID)out->kind=CSPARK_PG_DECIMAL;
            else unsupported("unsupported literal semantics");}
    }else if(IsA(node,OpExpr)){
        OpExpr *o=(OpExpr *)node;char *name=get_opname(o->opno);
        if(get_func_namespace(o->opfuncid)!=PG_CATALOG_NAMESPACE || !func_strict(o->opfuncid) || !name ||
            (strcmp(name,"=") && strcmp(name,"<>") && strcmp(name,"<") && strcmp(name,">") && strcmp(name,"<=") && strcmp(name,">=")))unsupported("unsupported comparison operator");
        out->kind=CSPARK_PG_COMPARE;out->value=name;children(out,o->args,owner,context,depth);
    }else if(IsA(node,BoolExpr)){
        BoolExpr *b=(BoolExpr *)node;if(b->boolop!=AND_EXPR && b->boolop!=OR_EXPR)unsupported("NOT expression unsupported");
        out->kind=b->boolop==AND_EXPR?CSPARK_PG_AND:CSPARK_PG_OR;children(out,b->args,owner,context,depth);
    }else if(IsA(node,NullTest)){
        NullTest *n=(NullTest *)node;if(n->argisrow)unsupported("row NULL test");out->kind=n->nulltesttype==IS_NULL?CSPARK_PG_IS_NULL:CSPARK_PG_IS_NOT_NULL;children(out,list_make1(n->arg),owner,context,depth);
    }else if(IsA(node,FuncExpr)){
        FuncExpr *f=(FuncExpr *)node;
        if(f->funcformat!=COERCE_IMPLICIT_CAST || f->funcresulttype!=NUMERICOID || get_func_namespace(f->funcid)!=PG_CATALOG_NAMESPACE ||
            list_length(f->args)!=1 || (exprType(linitial(f->args))!=INT4OID && exprType(linitial(f->args))!=INT8OID))unsupported("function or explicit cast unsupported");
        out->kind=CSPARK_PG_NUMERIC_WIDEN;children(out,f->args,owner,context,depth);
    }else if(IsA(node,Aggref)){
        Aggref *a=(Aggref *)node;char *name=get_func_name(a->aggfnoid);List *args=NIL;ListCell *cell;
        if(get_func_namespace(a->aggfnoid)!=PG_CATALOG_NAMESPACE || !name ||
            (strcmp(name,"sum") && strcmp(name,"count") && strcmp(name,"min") && strcmp(name,"max")) ||
            a->aggdistinct || a->aggorder || a->aggfilter || a->aggsplit!=AGGSPLIT_SIMPLE)unsupported("unsupported aggregate");
        foreach(cell,a->args)args=lappend(args,((TargetEntry *)lfirst(cell))->expr);
        if(a->aggstar){if(strcmp(name,"count") || args)unsupported("invalid star aggregate");name="count_star";}
        else {Oid t;if(list_length(args)!=1 || !IsA(linitial(args),Var))unsupported("aggregate requires source column");t=exprType(linitial(args));
            if(!strcmp(name,"sum") && t!=INT4OID && t!=INT8OID)unsupported("SUM requires integer input");
            if((!strcmp(name,"min") || !strcmp(name,"max")) && t!=INT4OID && t!=INT8OID && t!=DATEOID && t!=TEXTOID)unsupported("unsupported MIN/MAX type");}
        out->kind=CSPARK_PG_AGGREGATE;out->value=name;children(out,args,owner,context,depth);
    }else unsupported("unsupported expression node");
    return out;
}
static CsparkPgExpr *predicate(List *clauses,Plan *owner,PlanContext *context) {
    CsparkPgExpr *out;if(!clauses)return NULL;if(list_length(clauses)==1)return owned_expr(linitial(clauses),owner,context,0);
    out=palloc0(sizeof(*out));out->kind=CSPARK_PG_AND;out->type=2;children(out,clauses,owner,context,0);return out;
}
/* Acquire metadata without a PG API call on a C++ stack. */
static char *rpc_text(const char *request) {
    void *volatile rpc=NULL;char *result=NULL;CsparkPgError error;
    if(!master_endpoint || !*master_endpoint)unsupported("cspark.master_endpoint is not configured");
    rpc=cspark_pg_rpc_start(master_endpoint,request,&error);if(!rpc)abi_error(&error);
    PG_TRY();{
        int state;const char *response=NULL;
        while(!(state=cspark_pg_rpc_poll(rpc,&response,&error)))wait_interrupt();
        if(state<0)abi_error(&error);result=pstrdup(response);
    }PG_FINALLY();{cspark_pg_rpc_free(rpc);}PG_END_TRY();return result;
}
static void verify_mapping(Oid relid,const char *wire) {
    void *volatile binding=NULL;CsparkPgError error;volatile Relation relation=NULL;uint32_t i;
    binding=cspark_pg_binding(wire,&error);if(!binding)abi_error(&error);
    PG_TRY();{
        relation=table_open(relid,AccessShareLock);
        if(RelationGetDescr(relation)->natts!=(int)cspark_pg_field_count(binding))unsupported("foreign table Schema width differs from fixed source");
        for(i=0;i<cspark_pg_field_count(binding);++i){CsparkPgField field;Form_pg_attribute attr=TupleDescAttr(RelationGetDescr(relation),i);
            if(!cspark_pg_field(binding,i,&field) || attr->attisdropped || attr->atttypid!=pg_type(field.type) ||
                field.type==1 || strcmp(NameStr(attr->attname),field.name) || attr->attnotnull==field.nullable)unsupported("foreign table mapping is stale or unsupported; refresh Schema before reprepare");
        }
    }PG_FINALLY();{if(relation)table_close(relation,AccessShareLock);cspark_pg_plan_free(binding);}PG_END_TRY();
}
static void get_bindings(Query *q,PlanContext *context) {
    ListCell *cell;int index=0,count=0,i;const char *names[2];Oid relids[2];
    StringInfoData request;char *response;void *volatile sources=NULL;CsparkPgError error;
    foreach(cell,q->rtable){RangeTblEntry *r=lfirst(cell);++index;
        if(index>=4)unsupported("too many range table entries");
        if(r->rtekind==RTE_JOIN){if(r->jointype!=JOIN_INNER)unsupported("outer Join unsupported");continue;}
        if(r->rtekind!=RTE_RELATION || !mapped(r->relid) || count>=2)unsupported("business queries require only registered foreign sources");
        context->relation_ids[index]=count+1;context->aliases[count]=pstrdup(r->eref->aliasname);names[count]=source_name(r->relid);relids[count++]=r->relid;
    }
    if(count<1)unsupported("missing business source");context->sources=count;
    initStringInfo(&request);appendStringInfoString(&request,"CSPARK_CLUSTER 1 read_context 1 ");quoted_wire(&request,GetUserNameFromId(GetUserId(),false));
    appendStringInfo(&request," %d ",count==2 && !strcmp(names[0],names[1])?1:count);
    quoted_wire(&request,names[0]);if(count==2 && strcmp(names[0],names[1])){appendStringInfoChar(&request,' ');quoted_wire(&request,names[1]);}
    response=rpc_text(request.data);sources=cspark_pg_context(response,&error);if(!sources)abi_error(&error);
    PG_TRY();{
        if(cspark_pg_context_count(sources)!=(uint32_t)(count==2 && !strcmp(names[0],names[1])?1:count))unsupported("read context source count mismatch");
        for(i=0;i<count;++i){const char *wire=cspark_pg_context_binding(sources,i==1 && !strcmp(names[0],names[1])?0:i);
            if(!wire)unsupported("missing read context source");context->bindings[i]=pstrdup(wire);verify_mapping(relids[i],wire);
        }
    }PG_FINALLY();{cspark_pg_context_free(sources);}PG_END_TRY();
}
static CsparkPgExpr *combine(CsparkPgExpr *left,CsparkPgExpr *right) {
    CsparkPgExpr *result;if(!left)return right;if(!right)return left;result=palloc0(sizeof(*result));result->kind=CSPARK_PG_AND;result->type=2;result->children=2;
    result->args=palloc(sizeof(CsparkPgExpr *)*2);result->args[0]=left;result->args[1]=right;return result;
}
static void collect_input(Plan *node,PlanContext *context,CsparkPgQuery *query,int *scans) {
    if(!node)unsupported("missing planned input");
    if(IsA(node,HashJoin)){
        HashJoin *join=(HashJoin *)node;
        if(query->join || join->join.jointype!=JOIN_INNER || list_length(join->hashclauses)!=1)unsupported("requires one inner equi Join key");
        query->join=owned_expr(linitial(join->hashclauses),node,context,0);
        query->filter=combine((CsparkPgExpr *)query->filter,predicate(join->join.joinqual,node,context));
    }else if(IsA(node,MergeJoin)){
        MergeJoin *join=(MergeJoin *)node;
        if(query->join || join->join.jointype!=JOIN_INNER || list_length(join->mergeclauses)!=1)unsupported("requires one inner equi Join key");
        query->join=owned_expr(linitial(join->mergeclauses),node,context,0);
        query->filter=combine((CsparkPgExpr *)query->filter,predicate(join->join.joinqual,node,context));
    }else if(IsA(node,NestLoop)){
        NestLoop *join=(NestLoop *)node;
        if(query->join || join->join.jointype!=JOIN_INNER || join->nestParams || list_length(join->join.joinqual)!=1)unsupported("requires an unparameterized inner equi Join");
        query->join=owned_expr(linitial(join->join.joinqual),node,context,0);
    }else if(IsA(node,ForeignScan)){
        ForeignScan *scan=(ForeignScan *)node;
        if(scan->scan.scanrelid>=4 || !context->relation_ids[scan->scan.scanrelid] || node->lefttree || node->righttree || scan->fdw_scan_tlist || scan->fdw_exprs)unsupported("unsupported foreign input plan");++*scans;
    }else if(!IsA(node,Hash) && !IsA(node,Sort) && !IsA(node,Material))unsupported("unsupported initial PG plan node");
    query->filter=combine((CsparkPgExpr *)query->filter,predicate(node->qual,node,context));
    if(outerPlan(node))collect_input(outerPlan(node),context,query,scans);if(innerPlan(node))collect_input(innerPlan(node),context,query,scans);
}
/* Local compatibility is limited to system metadata and built-in session
 * expressions. Inspect nested queries before PG can inline user functions. */
static bool local_query_guard(Node *node,void *context) {
    Oid function=InvalidOid;(void)context;if(!node)return false;
    if(IsA(node,Query)){
        Query *q=(Query *)node;ListCell *cell;
        foreach(cell,q->rteperminfos){RTEPermissionInfo *permission=lfirst(cell);const char *name=get_namespace_name(get_rel_namespace(permission->relid));
            if(strcmp(name,"pg_catalog") && strcmp(name,"information_schema"))unsupported("local user relation permissions cannot authorize frontend execution");}
        foreach(cell,q->rtable){RangeTblEntry *r=lfirst(cell);if(r->rtekind==RTE_RELATION){const char *name=get_namespace_name(get_rel_namespace(r->relid));
            if(strcmp(name,"pg_catalog") && strcmp(name,"information_schema"))unsupported("local user relations are not frontend execution sources");}}
        return query_tree_walker(q,local_query_guard,NULL,0);
    }
    if(IsA(node,FuncExpr))function=((FuncExpr *)node)->funcid;
    else if(IsA(node,Aggref))function=((Aggref *)node)->aggfnoid;
    else if(IsA(node,WindowFunc))function=((WindowFunc *)node)->winfnoid;
    else if(IsA(node,OpExpr) || IsA(node,DistinctExpr) || IsA(node,NullIfExpr))function=get_opcode(((OpExpr *)node)->opno);
    else if(IsA(node,ScalarArrayOpExpr))function=get_opcode(((ScalarArrayOpExpr *)node)->opno);
    if(OidIsValid(function) && get_func_namespace(function)!=PG_CATALOG_NAMESPACE)unsupported("local user function execution is outside the frontend capability set");
    return expression_tree_walker(node,local_query_guard,NULL);
}
static const CustomScanMethods custom_methods;
static PlannedStmt *plan_business(Query *q,const char *text,int options,ParamListInfo params) {
    PlanContext context;PlannedStmt *planned;Plan *root,*input;Agg *agg=NULL;int scans=0,outputs=0,i=0;ListCell *cell;
    CsparkPgQuery query;CsparkPgOutput *target;void *volatile owned=NULL;CsparkPgError error;CustomScan *custom;
    if(!business(q)){
        local_query_guard((Node *)q,NULL);
        return old_planner?old_planner(q,text,options,params):standard_planner(q,text,options,params);
    }
    if(q->commandType!=CMD_SELECT || q->hasSubLinks || q->hasModifyingCTE || q->cteList || q->setOperations || q->groupingSets ||
        list_length(q->groupClause)>1 || q->sortClause || q->limitCount || q->limitOffset || q->distinctClause || q->windowClause ||
        q->rowMarks || q->resultRelation || list_length(q->rtable)>3)unsupported("unsupported business query shape");
    if(XactIsoLevel!=XACT_READ_COMMITTED)unsupported("business reads currently use statement-scoped fixed contexts at READ COMMITTED only");
    if(IsTransactionBlock() && !XactReadOnly)ereport(ERROR,(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),errmsg("cspark business queries require autocommit or BEGIN READ ONLY; PG local transactions do not enlist business data")));
    ExecCheckPermissions(q->rtable,q->rteperminfos,true);
    memset(&context,0,sizeof(context));memset(&query,0,sizeof(query));get_bindings(q,&context);
    /* Validate analyzed expressions before constant folding can invoke or hide
     * unsupported functions. Param nodes are deliberately rejected here. */
    foreach(cell,q->targetList){TargetEntry *t=lfirst(cell);owned_expr((Node *)t->expr,NULL,&context,0);
        if(!t->resjunk && !IsA(t->expr,Var) && !IsA(t->expr,Aggref))unsupported("output requires source column or aggregate");}
    if(q->jointree->quals)owned_expr(q->jointree->quals,NULL,&context,0);
    foreach(cell,q->jointree->fromlist)if(IsA(lfirst(cell),JoinExpr)){JoinExpr *j=lfirst(cell);if(j->jointype!=JOIN_INNER || j->usingClause || j->isNatural)unsupported("requires explicit inner Join");if(j->quals)owned_expr(j->quals,NULL,&context,0);}
    if(q->havingQual)owned_expr(q->havingQual,NULL,&context,0);
    planned=old_planner?old_planner(q,text,options,params):standard_planner(q,text,options,params);
    if(planned->subplans)unsupported("planned subqueries unsupported");root=planned->planTree;input=root;
    if(IsA(root,Agg)){
        agg=(Agg *)root;if(agg->numCols>1 || agg->aggsplit!=AGGSPLIT_SIMPLE)unsupported("unsupported initial aggregation");
        input=outerPlan(root);if(IsA(input,Sort))input=outerPlan(input);
        if(agg->numCols){Plan *child=outerPlan(root);TargetEntry *key=list_nth(child->targetlist,agg->grpColIdx[0]-1);query.group=owned_expr((Node *)key->expr,child,&context,0);}
        query.having=predicate(root->qual,root,&context);query.aggregation=1;
    }
    query.sources=context.sources;query.bindings=context.bindings;query.aliases=context.aliases;collect_input(input,&context,&query,&scans);
    if(scans!=context.sources || (context.sources==2)!=!!query.join)unsupported("initial plan source/Join mismatch");
    foreach(cell,root->targetlist)if(!((TargetEntry *)lfirst(cell))->resjunk)++outputs;
    query.outputs=outputs;target=palloc0(sizeof(*target)*outputs);query.target=target;
    foreach(cell,root->targetlist){TargetEntry *t=lfirst(cell);if(t->resjunk)continue;target[i].name=t->resname?t->resname:"?column?";target[i++].expression=owned_expr((Node *)t->expr,root,&context,0);}
    owned=cspark_pg_adapt(&query,&error);if(!owned)abi_error(&error);
    PG_TRY();{
        custom=makeNode(CustomScan);custom->methods=&custom_methods;custom->scan.scanrelid=0;
        custom->scan.plan.startup_cost=root->startup_cost;custom->scan.plan.total_cost=root->total_cost;custom->scan.plan.plan_rows=root->plan_rows;custom->scan.plan.plan_width=root->plan_width;
        for(i=0;i<outputs;++i){CsparkPgField field;Oid type;Var *value;
            if(!cspark_pg_field(owned,i,&field))unsupported("missing output Schema");type=pg_type(field.type);
            value=makeVar(INDEX_VAR,i+1,type,-1,type==TEXTOID?DEFAULT_COLLATION_OID:InvalidOid,0);
            custom->custom_scan_tlist=lappend(custom->custom_scan_tlist,makeTargetEntry((Expr *)value,i+1,pstrdup(field.name),false));
        }
        custom->scan.plan.targetlist=copyObject(custom->custom_scan_tlist);
        custom->custom_private=list_make1(makeString(pstrdup(cspark_pg_plan_wire(owned))));planned->planTree=(Plan *)custom;
    }PG_FINALLY();{cspark_pg_plan_free(owned);}PG_END_TRY();return planned;
}
Datum cspark_source_ddl(PG_FUNCTION_ARGS) {
    char *schema=text_to_cstring(PG_GETARG_TEXT_PP(0)),*relation=text_to_cstring(PG_GETARG_TEXT_PP(1)),*source=text_to_cstring(PG_GETARG_TEXT_PP(2));
    StringInfoData request,ddl;char *response;void *volatile context=NULL;void *volatile binding=NULL;CsparkPgError error;uint32_t i;
    if(!superuser())ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("cspark mapping provisioning requires a PG administrator")));
    if(!*schema || !*relation || strlen(schema)>=NAMEDATALEN || strlen(relation)>=NAMEDATALEN || !*source || strlen(source)>256)unsupported("invalid mapping identity");
    initStringInfo(&request);appendStringInfoString(&request,"CSPARK_CLUSTER 1 read_context 1 ");quoted_wire(&request,GetUserNameFromId(GetUserId(),false));appendStringInfoString(&request," 1 ");quoted_wire(&request,source);
    response=rpc_text(request.data);context=cspark_pg_context(response,&error);if(!context)abi_error(&error);
    initStringInfo(&ddl);
    PG_TRY();{
        if(cspark_pg_context_count(context)!=1)unsupported("read context source count");binding=cspark_pg_binding(cspark_pg_context_binding(context,0),&error);if(!binding)abi_error(&error);
        if(strcmp(cspark_pg_source_name(binding),source) || cspark_pg_field_count(binding)>1600)unsupported("source binding identity/width");
        appendStringInfo(&ddl,"CREATE FOREIGN TABLE %s.%s (",quote_identifier(schema),quote_identifier(relation));
        for(i=0;i<cspark_pg_field_count(binding);++i){CsparkPgField field;
            if(!cspark_pg_field(binding,i,&field) || field.type==1 || strlen(field.name)>=NAMEDATALEN)unsupported("unsupported PG source field mapping");
            appendStringInfo(&ddl,"%s%s %s%s",i?", ":"",quote_identifier(field.name),format_type_be(pg_type(field.type)),field.nullable?"":" NOT NULL");
        }
        appendStringInfo(&ddl,") SERVER cspark OPTIONS (source %s)",quote_literal_cstr(source));
    }PG_FINALLY();{cspark_pg_plan_free(binding);cspark_pg_context_free(context);}PG_END_TRY();PG_RETURN_TEXT_P(cstring_to_text(ddl.data));
}
Datum cspark_compile(PG_FUNCTION_ARGS) {
    char *sql=text_to_cstring(PG_GETARG_TEXT_PP(0));List *raw,*queries;Query *query;PlannedStmt *planned;CustomScan *scan;
    if(strlen(sql)>65536)unsupported("compiler SQL length limit");raw=pg_parse_query(sql);
    if(list_length(raw)!=1 || !IsA(((RawStmt *)linitial(raw))->stmt,SelectStmt))unsupported("compiler requires one business SELECT");
    queries=pg_analyze_and_rewrite_fixedparams(linitial(raw),sql,NULL,0,NULL);
    if(list_length(queries)!=1)unsupported("compiler rewrite shape");query=linitial(queries);
    if(!business(query))unsupported("compiler requires registered business sources");planned=pg_plan_query(query,sql,0,NULL);
    ExecCheckPermissions(planned->rtable,planned->permInfos,true);
    if(!IsA(planned->planTree,CustomScan))unsupported("compiler did not produce an owned handoff");scan=(CustomScan *)planned->planTree;
    if(scan->methods!=&custom_methods)unsupported("foreign compiler handoff");PG_RETURN_TEXT_P(cstring_to_text(strVal(linitial(scan->custom_private))));
}
typedef struct ResidentState {
    CustomScanState scan;
    struct ResidentState *next;
    void *session;
    const char *wire;
    bool explain,done,ready,linked;
    uint32_t row;
    SubTransactionId subtransaction;
    MemoryContext row_context;
    MemoryContextCallback cleanup;
    Oid *input,*parameter;
} ResidentState;
static ResidentState *active=NULL;
static void close_state(void *arg) {
    ResidentState *state=arg;ResidentState **p;
    if(state->session){cspark_pg_session_free(state->session);state->session=NULL;}
    if(state->linked){for(p=&active;*p;p=&(*p)->next)if(*p==state){*p=state->next;break;}state->linked=false;}
    state->done=true;
}
static void transaction_event(XactEvent event,void *arg) {
    (void)arg;if(event==XACT_EVENT_ABORT || event==XACT_EVENT_COMMIT || event==XACT_EVENT_PREPARE)while(active)close_state(active);
}
static void subtransaction_event(SubXactEvent event,SubTransactionId id,SubTransactionId parent,void *arg) {
    ResidentState *state=active;(void)arg;
    while(state){ResidentState *next_state=state->next;
        if(state->subtransaction==id){if(event==SUBXACT_EVENT_ABORT_SUB)close_state(state);else if(event==SUBXACT_EVENT_COMMIT_SUB)state->subtransaction=parent;}
        state=next_state;
    }
}
static void begin(CustomScanState *custom,EState *estate,int flags) {
    ResidentState *state=(ResidentState *)custom;CustomScan *plan=(CustomScan *)custom->ss.ps.plan;TupleDesc desc=custom->ss.ss_ScanTupleSlot->tts_tupleDescriptor;int i;
    state->subtransaction=GetCurrentSubTransactionId();state->explain=(flags&EXEC_FLAG_EXPLAIN_ONLY)!=0;state->wire=strVal(linitial(plan->custom_private));
    state->cleanup.func=close_state;state->cleanup.arg=state;MemoryContextRegisterResetCallback(estate->es_query_cxt,&state->cleanup);
    state->row_context=AllocSetContextCreate(estate->es_query_cxt,"cspark result row",ALLOCSET_SMALL_SIZES);
    state->input=palloc0(sizeof(Oid)*desc->natts);state->parameter=palloc0(sizeof(Oid)*desc->natts);
    for(i=0;i<desc->natts;++i)getTypeInputInfo(TupleDescAttr(desc,i)->atttypid,&state->input[i],&state->parameter[i]);
    state->next=active;active=state;state->linked=true;
}
static TupleTableSlot *next(CustomScanState *custom) {
    ResidentState *state=(ResidentState *)custom;TupleTableSlot *slot=custom->ss.ss_ScanTupleSlot;CsparkPgError error;int i;
    ExecClearTuple(slot);MemoryContextReset(state->row_context);CHECK_FOR_INTERRUPTS();
    if(state->done || state->explain)return slot;
    if(!state->session){state->session=cspark_pg_session_start(master_endpoint,state->wire,GetUserNameFromId(GetUserId(),false),partition_count,batch_rows,batch_bytes,&error);if(!state->session)abi_error(&error);}
    for(;;){
        if(!state->ready){int n;while(!(n=cspark_pg_session_poll(state->session,&error)))wait_interrupt();if(n<0)abi_error(&error);state->ready=true;state->row=0;}
        if(state->row<cspark_pg_session_rows(state->session))break;
        if(cspark_pg_session_end(state->session)){close_state(state);return slot;}
        state->ready=false;cspark_pg_session_next(state->session);
    }
    for(i=0;i<slot->tts_tupleDescriptor->natts;++i){const char *value;uint32_t bytes;int present=cspark_pg_session_cell(state->session,state->row,i,&value,&bytes);
        slot->tts_isnull[i]=(present==0);if(present<0)unsupported("result row width mismatch");
        if(present){MemoryContext previous;char *input;
            if(memchr(value,'\0',bytes))ereport(ERROR,(errcode(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),errmsg("cspark result contains NUL not representable in a PG scalar")));
            previous=MemoryContextSwitchTo(state->row_context);input=pnstrdup(value,bytes);
            slot->tts_values[i]=OidInputFunctionCall(state->input[i],input,state->parameter[i],TupleDescAttr(slot->tts_tupleDescriptor,i)->atttypmod);MemoryContextSwitchTo(previous);
        }
    }
    ++state->row;ExecStoreVirtualTuple(slot);return slot;
}
static void end(CustomScanState *state){close_state(state);}
static void rescan(CustomScanState *state){(void)state;unsupported("a business Portal cannot be rescanned or submitted twice");}
static const CustomExecMethods exec_methods={.CustomName="CsparkDistributedQuery",.BeginCustomScan=begin,.ExecCustomScan=next,.EndCustomScan=end,.ReScanCustomScan=rescan};
static Node *create_state(CustomScan *plan){ResidentState *state=palloc0(sizeof(*state));(void)plan;NodeSetTag(&state->scan,T_CustomScanState);state->scan.methods=&exec_methods;return (Node *)state;}
static const CustomScanMethods custom_methods={.CustomName="CsparkDistributedQuery",.CreateCustomScanState=create_state};
static void rel_size(PlannerInfo *root,RelOptInfo *rel,Oid table){(void)root;(void)table;rel->rows=10000;}
static void rel_paths(PlannerInfo *root,RelOptInfo *rel,Oid table){(void)table;add_path(rel,(Path *)create_foreignscan_path(root,rel,NULL,rel->rows,10,10010,NIL,NULL,NULL,NIL,NIL));}
static ForeignScan *foreign_plan(PlannerInfo *root,RelOptInfo *rel,Oid table,ForeignPath *path,List *target,List *clauses,Plan *outer){
    (void)root;(void)table;(void)path;return make_foreignscan(target,extract_actual_clauses(clauses,false),rel->relid,NIL,NIL,NIL,NIL,outer);
}
static void deny_scan(ForeignScanState *state,int flags){(void)state;if(!(flags&EXEC_FLAG_EXPLAIN_ONLY))unsupported("business scan escaped the top-level distributed handoff");}
static TupleTableSlot *deny_next(ForeignScanState *state){(void)state;unsupported("local business scan is forbidden");return NULL;}
static void foreign_end(ForeignScanState *state){(void)state;}
Datum cspark_fdw_handler(PG_FUNCTION_ARGS){FdwRoutine *fdw=makeNode(FdwRoutine);(void)fcinfo;fdw->GetForeignRelSize=rel_size;fdw->GetForeignPaths=rel_paths;fdw->GetForeignPlan=foreign_plan;fdw->BeginForeignScan=deny_scan;fdw->IterateForeignScan=deny_next;fdw->EndForeignScan=foreign_end;PG_RETURN_POINTER(fdw);}
Datum cspark_fdw_validator(PG_FUNCTION_ARGS){List *options=untransformRelOptions(PG_GETARG_DATUM(0));Oid catalog=PG_GETARG_OID(1);ListCell *cell;bool seen=false;
    foreach(cell,options){DefElem *d=lfirst(cell);if(catalog!=ForeignTableRelationId || strcmp(d->defname,"source") || seen || !*defGetString(d) || strlen(defGetString(d))>256)unsupported("only one foreign table source option is supported");seen=true;}PG_RETURN_VOID();}
static void utility_guard(Node *node) {
    if(!node)return;
    if(IsA(node,CreateTableAsStmt) || IsA(node,RefreshMatViewStmt) || IsA(node,CreateStmt) ||
        IsA(node,TruncateStmt) || IsA(node,DoStmt) || IsA(node,CallStmt))unsupported("local data writes and procedural business wrappers are unsupported");
    if(IsA(node,SelectStmt) && ((SelectStmt *)node)->intoClause)unsupported("SELECT INTO is unsupported");
    if(IsA(node,Query))utility_guard(((Query *)node)->utilityStmt);
    if(IsA(node,ExplainStmt))utility_guard(((ExplainStmt *)node)->query);
}
static void utility(PlannedStmt *stmt,const char *text,bool readonly,ProcessUtilityContext context,ParamListInfo params,QueryEnvironment *env,DestReceiver *dest,QueryCompletion *completion){
    Node *node=stmt->utilityStmt;utility_guard(node);
    if(IsA(node,CopyStmt))unsupported("COPY is outside the resident frontend capability set");
    if(IsA(node,DeclareCursorStmt) && (((DeclareCursorStmt *)node)->options&(CURSOR_OPT_HOLD|CURSOR_OPT_SCROLL)))unsupported("WITH HOLD/SCROLL cursors are unsupported");
    if(IsA(node,TransactionStmt)){
        TransactionStmt *t=(TransactionStmt *)node;if(t->kind==TRANS_STMT_PREPARE || t->kind==TRANS_STMT_COMMIT_PREPARED || t->kind==TRANS_STMT_ROLLBACK_PREPARED)unsupported("PG two-phase transactions do not enlist business tables");
    }
    if(old_utility)old_utility(stmt,text,readonly,context,params,env,dest,completion);else standard_ProcessUtility(stmt,text,readonly,context,params,env,dest,completion);
}
void _PG_init(void){
    DefineCustomStringVariable("cspark.master_endpoint","Trusted master endpoint",NULL,&master_endpoint,"",PGC_SUSET,0,NULL,NULL,NULL);
    DefineCustomIntVariable("cspark.partitions","Business query partitions",NULL,&partition_count,2,1,10000,PGC_USERSET,0,NULL,NULL,NULL);
    DefineCustomIntVariable("cspark.batch_rows","Result batch row limit",NULL,&batch_rows,256,1,1024,PGC_USERSET,0,NULL,NULL,NULL);
    DefineCustomIntVariable("cspark.batch_bytes","Result batch encoded byte limit",NULL,&batch_bytes,262144,256,1048576,PGC_USERSET,0,NULL,NULL,NULL);
    RegisterCustomScanMethods(&custom_methods);RegisterXactCallback(transaction_event,NULL);RegisterSubXactCallback(subtransaction_event,NULL);
    old_analyze=post_parse_analyze_hook;post_parse_analyze_hook=analyze;old_planner=planner_hook;planner_hook=plan_business;old_utility=ProcessUtility_hook;ProcessUtility_hook=utility;
}
