#include "internal.h"
#include <parser/parsetree.h>

static uint32_t owned_type(Oid type) {
    switch(type){case INT8OID:return 0;case NUMERICOID:return 1;case BOOLOID:return 2;case TEXTOID:return 3;case DATEOID:return 4;case INT4OID:return 5;default:cspark_pg_unsupported("unsupported PG type");}return 0;
}
static bool check_parameter(Node *node,void *context) {
    (void)context;
    if(!node)return false;
    if(IsA(node,Query))return query_tree_walker((Query *)node,check_parameter,NULL,0);
    if(IsA(node,Param)){
        Param *param=(Param *)node;
        if(param->paramkind!=PARAM_EXTERN)cspark_pg_unsupported("internal execution parameters are unsupported");
        if(param->paramid<=0)cspark_pg_unsupported("invalid external parameter number");
        (void)owned_type(param->paramtype);
        return false;
    }
    return expression_tree_walker(node,check_parameter,NULL);
}
void cspark_pg_check_parameters(Query *query) {
    (void)query_tree_walker(query,check_parameter,NULL,0);
}
Oid cspark_pg_output_type(uint32_t type) {
    switch(type){case 0:return INT8OID;case 1:return NUMERICOID;case 2:return BOOLOID;case 3:return TEXTOID;case 4:return DATEOID;case 5:return INT4OID;default:cspark_pg_unsupported("invalid owned output type");}return InvalidOid;
}
typedef struct PlanContext {
    int relation_ids[4],sources,entries;
    ParamListInfo params;
    bool validating;
    const char *bindings[2],*aliases[2];
} PlanContext;
static CsparkPgExpr *owned_expr(Node *node,Plan *owner,PlanContext *context,int depth);
static void children(CsparkPgExpr *out,List *args,Plan *owner,PlanContext *context,int depth) {
    ListCell *cell;int i=0;out->children=list_length(args);out->args=palloc0(sizeof(CsparkPgExpr *)*out->children);
    foreach(cell,args)out->args[i++]=owned_expr(lfirst(cell),owner,context,depth+1);
}
static CsparkPgExpr *owned_expr(Node *node,Plan *owner,PlanContext *context,int depth) {
    CsparkPgExpr *out;
    if(!node || depth>=64 || ++context->entries>100000)cspark_pg_unsupported("expression limits");
    if(IsA(node,Param)){
        Param *param=(Param *)node;ParamExternData fetched,*value;int16 length;bool byval;
        if(param->paramkind!=PARAM_EXTERN)cspark_pg_unsupported("internal execution parameters are unsupported");
        if(param->paramid<=0)cspark_pg_unsupported("invalid external parameter number");
        (void)owned_type(param->paramtype);
        if(context->validating){
            /* Type/shape validation only; no value belongs to the cached plan. */
            node=(Node *)makeNullConst(param->paramtype,param->paramtypmod,param->paramcollid);
        }else{
            if(!context->params || param->paramid>context->params->numParams)
                ereport(ERROR,(errcode(ERRCODE_UNDEFINED_PARAMETER),errmsg("cspark: missing parameter $%d",param->paramid)));
            value=context->params->paramFetch?context->params->paramFetch(context->params,param->paramid,false,&fetched):&context->params->params[param->paramid-1];
            if(!value || value->ptype!=param->paramtype)
                ereport(ERROR,(errcode(ERRCODE_DATATYPE_MISMATCH),errmsg("cspark: parameter $%d type mismatch",param->paramid)));
            get_typlenbyval(param->paramtype,&length,&byval);
            /* Only this Portal owns the Const and copied pass-by-reference Datum. */
            node=(Node *)makeConst(param->paramtype,param->paramtypmod,param->paramcollid,length,
                value->isnull?(Datum)0:datumCopy(value->value,byval,length),value->isnull,byval);
        }
    }
    if(IsA(node,Var)){
        Var *v=(Var *)node;
        if(v->varlevelsup || v->varattno<=0)cspark_pg_unsupported("outer/system column reference");
        if(v->varno==OUTER_VAR || v->varno==INNER_VAR){
            Plan *child=owner?(v->varno==OUTER_VAR?outerPlan(owner):innerPlan(owner)):NULL;TargetEntry *target;
            if(!child || v->varattno>list_length(child->targetlist))cspark_pg_unsupported("invalid planned child slot");
            target=list_nth(child->targetlist,v->varattno-1);if(exprType((Node *)target->expr)!=v->vartype)cspark_pg_unsupported("planned slot type mismatch");
            return owned_expr((Node *)target->expr,child,context,depth+1);
        }
    }
    out=palloc0(sizeof(*out));out->type=owned_type(exprType(node));
    if(exprType(node)==TEXTOID && !lc_collate_is_c(exprCollation(node)))cspark_pg_unsupported("text requires C collation");
    if(IsA(node,Var)){
        Var *v=(Var *)node;if(v->varno>=4 || !context->relation_ids[v->varno])cspark_pg_unsupported("unmapped relation reference");
        out->kind=CSPARK_PG_COLUMN;out->relation=context->relation_ids[v->varno];out->slot=v->varattno;
    }else if(IsA(node,Const)){
        Const *c=(Const *)node;
        if(c->constisnull)out->kind=CSPARK_PG_NULL;
        else {Oid output;bool var;getTypeOutputInfo(c->consttype,&output,&var);out->value=OidOutputFunctionCall(output,c->constvalue);
            if(c->consttype==INT4OID || c->consttype==INT8OID)out->kind=CSPARK_PG_INTEGER;
            else if(c->consttype==DATEOID){
                DateADT date=DatumGetDateADT(c->constvalue);int year,month,day;
                if(DATE_NOT_FINITE(date))cspark_pg_unsupported("infinite DATE literal unsupported");
                j2date(date+POSTGRES_EPOCH_JDATE,&year,&month,&day);if(year<1 || year>9999)cspark_pg_unsupported("DATE literal outside the admitted ISO range");
                out->kind=CSPARK_PG_DATE;out->value=psprintf("%04d-%02d-%02d",year,month,day);
            }
            else if(c->consttype==NUMERICOID)out->kind=CSPARK_PG_DECIMAL;
            else if(c->consttype==BOOLOID)out->kind=CSPARK_PG_BOOLEAN;
            else if(c->consttype==TEXTOID)out->kind=CSPARK_PG_TEXT;
            else cspark_pg_unsupported("unsupported literal semantics");}
    }else if(IsA(node,OpExpr)){
        OpExpr *o=(OpExpr *)node;char *name=get_opname(o->opno);
        if(get_func_namespace(o->opfuncid)!=PG_CATALOG_NAMESPACE || !func_strict(o->opfuncid) || !name ||
            (strcmp(name,"=") && strcmp(name,"<>") && strcmp(name,"<") && strcmp(name,">") && strcmp(name,"<=") && strcmp(name,">=")))cspark_pg_unsupported("unsupported comparison operator");
        out->kind=CSPARK_PG_COMPARE;out->value=name;children(out,o->args,owner,context,depth);
    }else if(IsA(node,BoolExpr)){
        BoolExpr *b=(BoolExpr *)node;if(b->boolop!=AND_EXPR && b->boolop!=OR_EXPR)cspark_pg_unsupported("NOT expression unsupported");
        out->kind=b->boolop==AND_EXPR?CSPARK_PG_AND:CSPARK_PG_OR;children(out,b->args,owner,context,depth);
    }else if(IsA(node,NullTest)){
        NullTest *n=(NullTest *)node;if(n->argisrow)cspark_pg_unsupported("row NULL test");out->kind=n->nulltesttype==IS_NULL?CSPARK_PG_IS_NULL:CSPARK_PG_IS_NOT_NULL;children(out,list_make1(n->arg),owner,context,depth);
    }else if(IsA(node,FuncExpr)){
        FuncExpr *f=(FuncExpr *)node;
        if(f->funcformat!=COERCE_IMPLICIT_CAST || f->funcresulttype!=NUMERICOID || get_func_namespace(f->funcid)!=PG_CATALOG_NAMESPACE ||
            list_length(f->args)!=1 || (exprType(linitial(f->args))!=INT4OID && exprType(linitial(f->args))!=INT8OID))cspark_pg_unsupported("function or explicit cast unsupported");
        out->kind=CSPARK_PG_NUMERIC_WIDEN;children(out,f->args,owner,context,depth);
    }else if(IsA(node,Aggref)){
        Aggref *a=(Aggref *)node;char *name=get_func_name(a->aggfnoid);List *args=NIL;ListCell *cell;
        if(get_func_namespace(a->aggfnoid)!=PG_CATALOG_NAMESPACE || !name ||
            (strcmp(name,"sum") && strcmp(name,"count") && strcmp(name,"min") && strcmp(name,"max")) ||
            a->aggdistinct || a->aggorder || a->aggfilter || a->aggsplit!=AGGSPLIT_SIMPLE)cspark_pg_unsupported("unsupported aggregate");
        foreach(cell,a->args)args=lappend(args,((TargetEntry *)lfirst(cell))->expr);
        if(a->aggstar){if(strcmp(name,"count") || args)cspark_pg_unsupported("invalid star aggregate");name="count_star";}
        else {Oid t;if(list_length(args)!=1 || !IsA(linitial(args),Var))cspark_pg_unsupported("aggregate requires source column");t=exprType(linitial(args));
            if(!strcmp(name,"sum") && t!=INT4OID && t!=INT8OID)cspark_pg_unsupported("SUM requires integer input");
            if((!strcmp(name,"min") || !strcmp(name,"max")) && t!=INT4OID && t!=INT8OID && t!=DATEOID && t!=TEXTOID)cspark_pg_unsupported("unsupported MIN/MAX type");}
        out->kind=CSPARK_PG_AGGREGATE;out->value=name;children(out,args,owner,context,depth);
    }else cspark_pg_unsupported("unsupported expression node");
    return out;
}
static CsparkPgExpr *predicate(List *clauses,Plan *owner,PlanContext *context) {
    CsparkPgExpr *out;if(!clauses)return NULL;if(list_length(clauses)==1)return owned_expr(linitial(clauses),owner,context,0);
    out=palloc0(sizeof(*out));out->kind=CSPARK_PG_AND;out->type=2;children(out,clauses,owner,context,0);return out;
}
static void verify_mapping(Oid relid,const char *wire) {
    void *volatile binding=NULL;CsparkPgError error;volatile Relation relation=NULL;uint32_t i;
    binding=cspark_pg_binding(wire,&error);if(!binding)cspark_pg_abi_error(&error);
    PG_TRY();{
        relation=table_open(relid,AccessShareLock);
        if(RelationGetDescr(relation)->natts!=(int)cspark_pg_field_count(binding))cspark_pg_unsupported("foreign table Schema width differs from fixed source");
        for(i=0;i<cspark_pg_field_count(binding);++i){CsparkPgField field;Form_pg_attribute attr=TupleDescAttr(RelationGetDescr(relation),i);
            if(!cspark_pg_field(binding,i,&field) || attr->attisdropped || attr->atttypid!=cspark_pg_output_type(field.type) ||
                field.type==1 || strcmp(NameStr(attr->attname),field.name) || attr->attnotnull==field.nullable)cspark_pg_unsupported("foreign table mapping is stale or unsupported; refresh Schema before reprepare");
        }
    }PG_FINALLY();{if(relation)table_close(relation,AccessShareLock);cspark_pg_plan_free(binding);}PG_END_TRY();
}
static void get_bindings(List *rtable,List *seeds,PlanContext *context) {
    ListCell *cell;int index=0,count=0,i;const char *names[2];Oid relids[2];
    void *volatile sources=NULL;
    foreach(cell,rtable){RangeTblEntry *r=lfirst(cell);++index;
        if(index>=4)cspark_pg_unsupported("too many range table entries");
        if(r->rtekind==RTE_JOIN){if(r->jointype!=JOIN_INNER)cspark_pg_unsupported("outer Join unsupported");continue;}
        if(r->rtekind!=RTE_RELATION || !cspark_pg_mapped(r->relid) || count>=2)cspark_pg_unsupported("business queries require only registered foreign sources");
        context->relation_ids[index]=count+1;context->aliases[count]=pstrdup(r->eref->aliasname);names[count]=cspark_pg_mapped_source(r->relid);relids[count++]=r->relid;
    }
    if(count<1)cspark_pg_unsupported("missing business source");context->sources=count;
    if(seeds){
        if(list_length(seeds)!=count)cspark_pg_unsupported("cached source description count mismatch");
        for(i=0;i<count;++i){Node *seed=list_nth(seeds,i);
            if(!IsA(seed,String))cspark_pg_unsupported("invalid cached source description");
            context->bindings[i]=strVal(seed);verify_mapping(relids[i],context->bindings[i]);
        }
        return;
    }
    sources=cspark_pg_read_sources(names,count==2 && !strcmp(names[0],names[1])?1:count);
    PG_TRY();{
        if(cspark_pg_context_count(sources)!=(uint32_t)(count==2 && !strcmp(names[0],names[1])?1:count))cspark_pg_unsupported("read context source count mismatch");
        for(i=0;i<count;++i){const char *wire=cspark_pg_context_binding(sources,i==1 && !strcmp(names[0],names[1])?0:i);
            if(!wire)cspark_pg_unsupported("missing read context source");context->bindings[i]=pstrdup(wire);verify_mapping(relids[i],wire);
        }
    }PG_FINALLY();{cspark_pg_context_free(sources);}PG_END_TRY();
}
static CsparkPgExpr *combine(CsparkPgExpr *left,CsparkPgExpr *right) {
    CsparkPgExpr *result;if(!left)return right;if(!right)return left;result=palloc0(sizeof(*result));result->kind=CSPARK_PG_AND;result->type=2;result->children=2;
    result->args=palloc(sizeof(CsparkPgExpr *)*2);result->args[0]=left;result->args[1]=right;return result;
}
static void collect_input(Plan *node,PlanContext *context,CsparkPgQuery *query,int *scans) {
    if(!node)cspark_pg_unsupported("missing planned input");
    if(IsA(node,HashJoin)){
        HashJoin *join=(HashJoin *)node;
        if(query->join || join->join.jointype!=JOIN_INNER || list_length(join->hashclauses)!=1)cspark_pg_unsupported("requires one inner equi Join key");
        query->join=owned_expr(linitial(join->hashclauses),node,context,0);
        query->filter=combine((CsparkPgExpr *)query->filter,predicate(join->join.joinqual,node,context));
    }else if(IsA(node,MergeJoin)){
        MergeJoin *join=(MergeJoin *)node;
        if(query->join || join->join.jointype!=JOIN_INNER || list_length(join->mergeclauses)!=1)cspark_pg_unsupported("requires one inner equi Join key");
        query->join=owned_expr(linitial(join->mergeclauses),node,context,0);
        query->filter=combine((CsparkPgExpr *)query->filter,predicate(join->join.joinqual,node,context));
    }else if(IsA(node,NestLoop)){
        NestLoop *join=(NestLoop *)node;
        if(query->join || join->join.jointype!=JOIN_INNER || join->nestParams || list_length(join->join.joinqual)!=1)cspark_pg_unsupported("requires an unparameterized inner equi Join");
        query->join=owned_expr(linitial(join->join.joinqual),node,context,0);
    }else if(IsA(node,Result)){
        Result *result=(Result *)node;
        if(!outerPlan(node) || innerPlan(node))cspark_pg_unsupported("unsupported parameter gating plan");
        if(result->resconstantqual)query->filter=combine((CsparkPgExpr *)query->filter,predicate((List *)result->resconstantqual,node,context));
    }else if(IsA(node,ForeignScan)){
        ForeignScan *scan=(ForeignScan *)node;
        if(scan->scan.scanrelid>=4 || !context->relation_ids[scan->scan.scanrelid] || node->lefttree || node->righttree || scan->fdw_scan_tlist || scan->fdw_exprs)cspark_pg_unsupported("unsupported foreign input plan");++*scans;
    }else if(!IsA(node,Hash) && !IsA(node,Sort) && !IsA(node,Material))cspark_pg_unsupported("unsupported initial PG plan node");
    query->filter=combine((CsparkPgExpr *)query->filter,predicate(node->qual,node,context));
    if(outerPlan(node))collect_input(outerPlan(node),context,query,scans);if(innerPlan(node))collect_input(innerPlan(node),context,query,scans);
}
/* INSERT is compiled as an owned SELECT plus a fixed target descriptor.
 * Its target ACL stays in PlannedStmt, but no ModifyTable or FDW writer runs. */
static PlannedStmt *plan_insert(Query *q,const char *text,int options,ParamListInfo params,planner_hook_type previous) {
    RangeTblEntry *target,*source=NULL,*target_copy;RTEPermissionInfo *permission;Relation relation;
    Query *select;PlannedStmt *planned;ListCell *cell;int index=0,column=0;const char *names[1];
    void *volatile context=NULL;char *binding=NULL;
    if(!q->resultRelation || q->returningList || q->onConflict || q->cteList || q->hasSubLinks ||
       q->hasModifyingCTE || q->withCheckOptions || q->override!=OVERRIDING_NOT_SET ||
       !q->jointree || q->jointree->quals || list_length(q->jointree->fromlist)!=1)
        cspark_pg_unsupported("INSERT requires a full-column SELECT without RETURNING/ON CONFLICT/CTE");
    if(IsTransactionBlock() || XactReadOnly)
        ereport(ERROR,(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),errmsg("cspark INSERT requires autocommit and a writable session; PG transactions do not enlist business data")));
    target=rt_fetch(q->resultRelation,q->rtable);
    if(target->rtekind!=RTE_RELATION || !cspark_pg_mapped(target->relid) || !target->perminfoindex)
        cspark_pg_unsupported("INSERT requires a mapped internal target");
    foreach(cell,q->rtable){RangeTblEntry *r=lfirst(cell);++index;
        if(index==q->resultRelation)continue;
        if(r->rtekind!=RTE_SUBQUERY || source)cspark_pg_unsupported("INSERT requires one SELECT input");source=r;
    }
    if(!source || source->subquery->commandType!=CMD_SELECT || !cspark_pg_business(source->subquery))
        cspark_pg_unsupported("INSERT VALUES and local input queries are unsupported");
    ExecCheckPermissions(q->rtable,q->rteperminfos,true);
    relation=table_open(target->relid,AccessShareLock);
    if(relation->trigdesc || relation->rd_rel->relhasrules || (relation->rd_att->constr && relation->rd_att->constr->num_check))
        cspark_pg_unsupported("INSERT target triggers/rules/check constraints are unsupported");
    if(list_length(q->targetList)!=RelationGetDescr(relation)->natts)
        cspark_pg_unsupported("INSERT must provide all target columns");
    foreach(cell,q->targetList){TargetEntry *t=lfirst(cell);Var *v;Form_pg_attribute attr;
        ++column;attr=TupleDescAttr(RelationGetDescr(relation),column-1);
        if(t->resjunk || t->resno!=column || !IsA(t->expr,Var) || attr->attisdropped || attr->attgenerated || attr->attidentity)
            cspark_pg_unsupported("INSERT target mapping/defaults/generated columns are unsupported");
        v=(Var *)t->expr;
        if(v->varlevelsup || v->varattno!=column || v->vartype!=attr->atttypid ||
           rt_fetch(v->varno,q->rtable)!=source)cspark_pg_unsupported("INSERT requires exact ordered target types without coercion");
    }
    table_close(relation,AccessShareLock);
    names[0]=cspark_pg_mapped_source(target->relid);context=cspark_pg_read_sources(names,1);
    PG_TRY();{
        if(cspark_pg_context_count(context)!=1)cspark_pg_unsupported("INSERT target context count");
        binding=pstrdup(cspark_pg_context_binding(context,0));verify_mapping(target->relid,binding);
    }PG_FINALLY();{cspark_pg_context_free(context);}PG_END_TRY();
    select=copyObject(source->subquery);select->canSetTag=true;
    planned=cspark_pg_plan_business(select,text,options,params,previous);
    planned->commandType=CMD_INSERT;planned->canSetTag=q->canSetTag;
    planned->stmt_location=q->stmt_location;planned->stmt_len=q->stmt_len;
    target_copy=copyObject(target);permission=copyObject(list_nth(q->rteperminfos,target->perminfoindex-1));
    target_copy->perminfoindex=list_length(planned->permInfos)+1;
    planned->rtable=lappend(planned->rtable,target_copy);planned->permInfos=lappend(planned->permInfos,permission);
    planned->relationOids=list_append_unique_oid(planned->relationOids,target->relid);
    planned->externalBindings=lappend(planned->externalBindings,makeString(binding));
    return planned;
}
PlannedStmt *cspark_pg_plan_business(Query *q,const char *text,int options,ParamListInfo params,planner_hook_type old_planner) {
    PlanContext context;PlannedStmt *planned;ListCell *cell;
    if(!cspark_pg_business(q)){
        cspark_pg_local_guard((Node *)q,NULL);
        return old_planner?old_planner(q,text,options,params):standard_planner(q,text,options,params);
    }
    if(q->commandType==CMD_INSERT)return plan_insert(q,text,options,params,old_planner);
    if(q->commandType!=CMD_SELECT || q->hasSubLinks || q->hasModifyingCTE || q->cteList || q->setOperations || q->groupingSets ||
        list_length(q->groupClause)>1 || q->sortClause || q->limitCount || q->limitOffset || q->distinctClause || q->windowClause ||
        q->rowMarks || q->resultRelation || list_length(q->rtable)>3)cspark_pg_unsupported("unsupported business query shape");
    if(XactIsoLevel!=XACT_READ_COMMITTED)cspark_pg_unsupported("business reads currently use statement-scoped fixed contexts at READ COMMITTED only");
    if(IsTransactionBlock() && !XactReadOnly)ereport(ERROR,(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),errmsg("cspark business queries require autocommit or BEGIN READ ONLY; PG local transactions do not enlist business data")));
    ExecCheckPermissions(q->rtable,q->rteperminfos,true);
    memset(&context,0,sizeof(context));context.validating=true;get_bindings(q->rtable,NIL,&context);
    /* Validate analyzed expressions before constant folding can invoke or hide
     * unsupported functions. External parameters are validated without binding values. */
    foreach(cell,q->targetList){TargetEntry *t=lfirst(cell);owned_expr((Node *)t->expr,NULL,&context,0);
        if(!t->resjunk && !IsA(t->expr,Var) && !IsA(t->expr,Aggref))cspark_pg_unsupported("output requires source column or aggregate");}
    if(q->jointree->quals)owned_expr(q->jointree->quals,NULL,&context,0);
    foreach(cell,q->jointree->fromlist)if(IsA(lfirst(cell),JoinExpr)){JoinExpr *j=lfirst(cell);if(j->jointype!=JOIN_INNER || j->usingClause || j->isNatural)cspark_pg_unsupported("requires explicit inner Join");if(j->quals)owned_expr(j->quals,NULL,&context,0);}
    if(q->havingQual)owned_expr(q->havingQual,NULL,&context,0);
    /* Keep a value-independent PG plan even for custom-plan requests. PG must
     * not fold a NULL/false binding into Result or hide the admitted shape. */
    planned=old_planner?old_planner(q,text,options,NULL):standard_planner(q,text,options,NULL);
    planned->externalExecution=true;
    planned->externalBindings=NIL;
    for(int i=0;i<context.sources;++i)planned->externalBindings=lappend(planned->externalBindings,makeString(pstrdup(context.bindings[i])));
    return planned;
}
char *cspark_pg_adapt_plan(PlannedStmt *planned,ParamListInfo params) {
    PlanContext context;Plan *root,*input;Agg *agg=NULL;int scans=0,outputs=0,i=0;ListCell *cell;
    CsparkPgQuery query;CsparkPgOutput *target;void *volatile owned=NULL;CsparkPgError error;
    char *wire=NULL;
    if(!planned->externalExecution || !planned->externalBindings)cspark_pg_unsupported("plan lacks Portal engine ownership/source descriptions");
    ExecCheckPermissions(planned->rtable,planned->permInfos,true);
    memset(&context,0,sizeof(context));context.params=params;memset(&query,0,sizeof(query));
    if(planned->commandType==CMD_INSERT)
        get_bindings(list_truncate(list_copy(planned->rtable),list_length(planned->rtable)-1),
                     list_truncate(list_copy(planned->externalBindings),list_length(planned->externalBindings)-1),&context);
    else get_bindings(planned->rtable,planned->externalBindings,&context);
    if(planned->subplans)cspark_pg_unsupported("planned subqueries unsupported");root=planned->planTree;input=root;
    if(IsA(root,Agg)){
        agg=(Agg *)root;if(agg->numCols>1 || agg->aggsplit!=AGGSPLIT_SIMPLE)cspark_pg_unsupported("unsupported initial aggregation");
        input=outerPlan(root);if(IsA(input,Sort))input=outerPlan(input);
        if(agg->numCols){Plan *child=outerPlan(root);TargetEntry *key=list_nth(child->targetlist,agg->grpColIdx[0]-1);query.group=owned_expr((Node *)key->expr,child,&context,0);}
        query.having=predicate(root->qual,root,&context);query.aggregation=1;
    }
    query.sources=context.sources;query.bindings=context.bindings;query.aliases=context.aliases;collect_input(input,&context,&query,&scans);
    if(scans!=context.sources || (context.sources==2)!=!!query.join)cspark_pg_unsupported("initial plan source/Join mismatch");
    foreach(cell,root->targetlist)if(!((TargetEntry *)lfirst(cell))->resjunk)++outputs;
    query.outputs=outputs;target=palloc0(sizeof(*target)*outputs);query.target=target;
    foreach(cell,root->targetlist){TargetEntry *t=lfirst(cell);if(t->resjunk)continue;target[i].name=t->resname?t->resname:"?column?";target[i++].expression=owned_expr((Node *)t->expr,root,&context,0);}
    owned=cspark_pg_adapt(&query,&error);if(!owned)cspark_pg_abi_error(&error);
    PG_TRY();{
        wire=pstrdup(cspark_pg_plan_wire(owned));
    }PG_FINALLY();{cspark_pg_plan_free(owned);}PG_END_TRY();
    if(planned->commandType==CMD_INSERT){
        owned=cspark_pg_insert_plan(wire,strVal(llast(planned->externalBindings)),&error);
        if(!owned)cspark_pg_abi_error(&error);
        PG_TRY();{wire=pstrdup(cspark_pg_plan_wire(owned));}PG_FINALLY();{cspark_pg_plan_free(owned);}PG_END_TRY();
    }
    return wire;
}
