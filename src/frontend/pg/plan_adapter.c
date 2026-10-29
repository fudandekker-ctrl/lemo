#include "internal.h"
#include <utils/timestamp.h>
#include <common/int.h>
#include <utils/fmgroids.h>
#include <parser/parsetree.h>
#include <parser/parse_coerce.h>
#include <parser/parse_clause.h>
#include <parser/parse_agg.h>
#include <parser/parse_oper.h>
#include <parser/parse_func.h>
#include <parser/parse_collate.h>
#include <parser/parser.h>
#include <parser/parse_type.h>
#include <parser/parse_expr.h>
#include <parser/parse_relation.h>
#include <catalog/pg_collation_d.h>
#include <utils/array.h>
#include <utils/numeric.h>
#include <utils/syscache.h>
#include <utils/acl.h>
#include <catalog/pg_proc_d.h>
#include <catalog/pg_aggregate.h>
#include <optimizer/optimizer.h>
#include <optimizer/clauses.h>
#if !defined(PG_EXTERNAL_SQL_INLINE_ABI) || PG_EXTERNAL_SQL_INLINE_ABI != 1
#error "cspark requires the PG inline-only SQL expression binding API"
#endif
#include <optimizer/cost.h>
#include <rewrite/rewriteManip.h>

/* Stable frontend capability refusals are planning errors, never a signal to
 * retry business execution through another engine. Permissions retain PG codes. */
static void native_unsupported(const char *code,const char *reason) pg_attribute_noreturn();
static void native_unsupported(const char *code,const char *reason) {
    ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
        errmsg("cspark native planning [frontend/%s]: %s",code,reason),
        errhint("Native planning is explicitly selected. Use cspark.native_planning=off before preparing a new query to select the existing path.")));
}

/* Preserve original call identities before numeric/aggregate normalization.
 * These PG-only OIDs never cross the owned-plan ABI. */
static bool function_checks(Node *node,void *opaque) {
    List **checks=opaque;Oid function=InvalidOid;ListCell *cell;
    if(!node)return false;check_stack_depth();
    if(IsA(node,Query)){
        Query *query=(Query *)node;
        if(!query->externalFunctionChecksSet){
            List *original=NIL;query_tree_walker(query,function_checks,&original,0);
            if(list_length(original)>10000)cspark_pg_unsupported("function permission identity limit");
            query->externalFunctionChecks=original;query->externalFunctionChecksSet=true;
        }
        foreach(cell,query->externalFunctionChecks)*checks=list_append_unique_oid(*checks,lfirst_oid(cell));
        return false;
    }
    if(IsA(node,FuncExpr))function=((FuncExpr *)node)->funcid;
    else if(IsA(node,Aggref))function=((Aggref *)node)->aggfnoid;
    else if(IsA(node,WindowFunc))function=((WindowFunc *)node)->winfnoid;
    else if(IsA(node,OpExpr) || IsA(node,DistinctExpr) || IsA(node,NullIfExpr))function=get_opcode(((OpExpr *)node)->opno);
    else if(IsA(node,ScalarArrayOpExpr))function=get_opcode(((ScalarArrayOpExpr *)node)->opno);
    if(IsA(node,CoerceViaIO)){
        CoerceViaIO *cast=(CoerceViaIO *)node;Oid input,parameter,output;bool variable;
        getTypeInputInfo(cast->resulttype,&input,&parameter);getTypeOutputInfo(exprType((Node *)cast->arg),&output,&variable);
        *checks=list_append_unique_oid(*checks,input);*checks=list_append_unique_oid(*checks,output);
    }
    if(OidIsValid(function))*checks=list_append_unique_oid(*checks,function);
    if(list_length(*checks)>10000)cspark_pg_unsupported("function permission identity limit");
    return expression_tree_walker(node,function_checks,opaque);
}
static void check_function_permissions(List *functions) {
    ListCell *cell;
    foreach(cell,functions){Oid function=lfirst_oid(cell);const char *name=get_func_name(function);AclResult permission;
        if(!name)cspark_pg_unsupported("original function identity no longer exists");
        permission=object_aclcheck(ProcedureRelationId,function,GetUserId(),ACL_EXECUTE);
        if(permission!=ACLCHECK_OK)aclcheck_error(permission,OBJECT_FUNCTION,name);
    }
}
/* PG expands table-free immutable SQL expressions; the owned adapter then
 * handles the resulting tree exactly like caller-written expressions. */
typedef struct SqlInlineContext {List **checks;List *active;unsigned depth;} SqlInlineContext;
static Node *expand_sql_functions(Node *node,void *opaque) {
    SqlInlineContext *context=opaque;
    if(!node)return NULL;
    check_stack_depth();
    if(context->depth>=64)cspark_pg_unsupported("SQL function expansion depth limit");
    if(IsA(node,Query)){
        Query *query=(Query *)node;SqlInlineContext nested=*context;
        nested.checks=&query->externalFunctionChecks;++nested.depth;
        query=query_tree_mutator(query,expand_sql_functions,&nested,QTW_DONT_COPY_QUERY);
        if(context->checks!=nested.checks)*context->checks=list_concat_unique_oid(*context->checks,list_copy(query->externalFunctionChecks));
        return (Node *)query;
    }
    if(IsA(node,FuncExpr) && get_func_namespace(((FuncExpr *)node)->funcid)!=PG_CATALOG_NAMESPACE){
        FuncExpr *call=copyObject((FuncExpr *)node);HeapTuple tuple;
        SqlInlineContext nested=*context;Expr *body;
        tuple=SearchSysCache1(PROCOID,ObjectIdGetDatum(call->funcid));
        if(!HeapTupleIsValid(tuple))cspark_pg_unsupported("SQL function identity no longer exists");
        /* PG owns named positions, default expressions and their coercions.
         * Expand before walking arguments so defaults get the same ACL,
         * dependency and nested-function treatment as explicit arguments. */
        call->args=expand_function_arguments(call->args,false,call->funcresulttype,tuple);
        ReleaseSysCache(tuple);
        function_checks((Node *)call->args,context->checks);check_function_permissions(*context->checks);
        call=(FuncExpr *)expression_tree_mutator((Node *)call,expand_sql_functions,context);
        if(list_member_oid(context->active,call->funcid))cspark_pg_unsupported("recursive SQL expression function requires a separate execution contract");
        *context->checks=list_append_unique_oid(*context->checks,call->funcid);
        check_function_permissions(*context->checks);
        body=external_inline_sql_function(call,context->active);
        if(!body)cspark_pg_unsupported("SQL function is not an immutable safely inlineable scalar expression");
        /* Nested body calls retain their original ACL identities before they
         * too disappear. This metadata also feeds PG cache invalidation. */
        function_checks((Node *)body,context->checks);check_function_permissions(*context->checks);
        nested.active=lappend_oid(list_copy(context->active),call->funcid);++nested.depth;
        return expand_sql_functions((Node *)body,&nested);
    }
    return expression_tree_mutator(node,expand_sql_functions,context);
}
static void add_function_dependencies(PlannedStmt *planned,List *functions) {
    PlannerGlobal global;PlannerInfo root;ListCell *cell;
    memset(&global,0,sizeof(global));memset(&root,0,sizeof(root));root.glob=&global;
    foreach(cell,functions)record_plan_function_dependency(&root,lfirst_oid(cell));
    planned->invalItems=list_concat(planned->invalItems,global.invalItems);
}
bool cspark_pg_generator(Node *node) {
    if(!node || !IsA(node,FuncExpr))return false;
    FuncExpr *function=(FuncExpr *)node;const char *name=get_func_name(function->funcid);
    return function->funcretset && get_func_namespace(function->funcid)==PG_CATALOG_NAMESPACE && name &&
        (!strcmp(name,"generate_series") || !strcmp(name,"unnest"));
}
bool cspark_pg_integer_series(Node *node) {
    if(!node || !IsA(node,FuncExpr))return false;
    FuncExpr *function=(FuncExpr *)node;
    return function->funcid==F_GENERATE_SERIES_INT4_INT4 || function->funcid==F_GENERATE_SERIES_INT4_INT4_INT4 ||
        function->funcid==F_GENERATE_SERIES_INT8_INT8 || function->funcid==F_GENERATE_SERIES_INT8_INT8_INT8;
}
static bool integer_series_fixed_argument(Node *node) {
    ListCell *cell;if(!node)return false;check_stack_depth();
    if(IsA(node,MinMaxExpr)){foreach(cell,((MinMaxExpr *)node)->args){Node *argument=lfirst(cell);Oid type=exprType(argument);
            if((type!=INT2OID && type!=INT4OID && type!=INT8OID) || !integer_series_fixed_argument(argument))return false;
        }return true;
    }
    if(IsA(node,NullIfExpr)){OpExpr *op=(OpExpr *)node;
        if(get_func_namespace(get_opcode(op->opno))!=PG_CATALOG_NAMESPACE || list_length(op->args)!=2)return false;
        foreach(cell,op->args){Node *argument=lfirst(cell);Oid type=exprType(argument);
            if((type!=INT2OID && type!=INT4OID && type!=INT8OID) || !integer_series_fixed_argument(argument))return false;
        }return true;
    }
    if(IsA(node,CoalesceExpr)){foreach(cell,((CoalesceExpr *)node)->args)if(!integer_series_fixed_argument(lfirst(cell)))return false;return true;}
    if(IsA(node,NullTest))return integer_series_fixed_argument((Node *)((NullTest *)node)->arg);
    if(IsA(node,BooleanTest))return integer_series_fixed_argument((Node *)((BooleanTest *)node)->arg);
    if(IsA(node,CaseTestExpr))return true;
    if(IsA(node,BoolExpr)){foreach(cell,((BoolExpr *)node)->args)if(!integer_series_fixed_argument(lfirst(cell)))return false;return true;}
    if(IsA(node,OpExpr)){OpExpr *op=(OpExpr *)node;char *name=get_opname(op->opno);
        if(!name || get_func_namespace(get_opcode(op->opno))!=PG_CATALOG_NAMESPACE || list_length(op->args)!=2 ||
           (strcmp(name,"=") && strcmp(name,"<>") && strcmp(name,"<") && strcmp(name,"<=") && strcmp(name,">") && strcmp(name,">=")))return false;
        foreach(cell,op->args){Node *argument=lfirst(cell);Oid type=exprType(argument);
            if((type!=INT2OID && type!=INT4OID && type!=INT8OID && type!=BOOLOID) || !integer_series_fixed_argument(argument))return false;
        }return true;
    }

    if(IsA(node,CaseExpr)){CaseExpr *value=(CaseExpr *)node;if(value->arg && !integer_series_fixed_argument((Node *)value->arg))return false;
        foreach(cell,value->args){CaseWhen *arm=lfirst(cell);if(!integer_series_fixed_argument((Node *)arm->expr) || !integer_series_fixed_argument((Node *)arm->result))return false;}
        return integer_series_fixed_argument((Node *)value->defresult);
    }
    if(IsA(node,FuncExpr)){
        FuncExpr *cast=(FuncExpr *)node;
        if((cast->funcid==F_INT8_INT4 || cast->funcid==F_INT8_INT2 || cast->funcid==F_INT4_INT2) && list_length(cast->args)==1)
            return integer_series_fixed_argument(linitial(cast->args));
        return false;
    }
    return IsA(node,Const) || (IsA(node,Param) && ((Param *)node)->paramkind==PARAM_EXTERN);
}
static FuncExpr *integer_series_call(RangeTblFunction *entry) {
    if(!cspark_pg_integer_series(entry->funcexpr) || entry->funccolcount!=1 || entry->funccolnames || entry->funccoltypes)
        cspark_pg_unsupported("only integer generate_series without column definitions is supported");
    FuncExpr *function=(FuncExpr *)entry->funcexpr;ListCell *cell;
    if(!function->funcretset || list_length(function->args)<2 || list_length(function->args)>3)cspark_pg_unsupported("integer generate_series arity");
    foreach(cell,function->args){Node *argument=lfirst(cell);
        if(!integer_series_fixed_argument(argument) || exprType(argument)!=function->funcresulttype)
            cspark_pg_unsupported("integer generate_series arguments require fixed literals/parameters or pure CASE/COALESCE");
    }
    return function;
}
static bool pair_statistical_name(const char *name) {
    return name && (!strcmp(name,"covar_samp") || !strcmp(name,"covar_pop") || !strcmp(name,"corr") || !strcmp(name,"regr_avgx") || !strcmp(name,"regr_avgy"));
}
static uint32_t owned_type(Oid type) {
    switch(type){case INT8OID:return 0;case NUMERICOID:return 1;case BOOLOID:return 2;case TEXTOID:return 3;case DATEOID:return 4;case INT2OID:return 7;case INT4OID:return 5;case FLOAT4OID:return 8;case FLOAT8OID:return 6;case UUIDOID:return 9;case BYTEAOID:return 10;case TIMESTAMPOID:return 11;case TIMEOID:return 12;case TIMESTAMPTZOID:return 13;default:cspark_pg_unsupported("unsupported PG type");}return 0;
}
static bool check_parameter(Node *node,void *context) {
    (void)context;
    if(!node)return false;
    if(IsA(node,Query))return query_tree_walker((Query *)node,check_parameter,NULL,QTW_EXAMINE_SORTGROUP);
    if(IsA(node,SubLink)){
        SubLink *link=(SubLink *)node;
        if(link->testexpr)check_parameter(link->testexpr,(void *)1);
        check_parameter(link->subselect,NULL);return false;
    }
    if(IsA(node,WindowClause)){WindowClause *window=(WindowClause *)node;
        check_parameter(window->startOffset,(void *)2);check_parameter(window->endOffset,(void *)2);return false;
    }
    if(IsA(node,Param)){
        Param *param=(Param *)node;
        if(param->paramkind==PARAM_EXTERN && param->paramtype==INTERVALOID && context==(void *)2){if(param->paramid<=0)cspark_pg_unsupported("invalid calendar parameter number");return false;}
        if(param->paramkind==PARAM_SUBLINK && context){if(param->paramid<=0)cspark_pg_unsupported("invalid sublink parameter");(void)owned_type(param->paramtype);return false;}
        if(param->paramkind!=PARAM_EXTERN)cspark_pg_unsupported("internal execution parameters are unsupported");
        if(param->paramid<=0)cspark_pg_unsupported("invalid external parameter number");
        (void)owned_type(param->paramtype);
        return false;
    }
    return expression_tree_walker(node,check_parameter,context);
}
void cspark_pg_check_parameters(Query *query) {
    (void)query_tree_walker(query,check_parameter,NULL,QTW_EXAMINE_SORTGROUP);
}
Oid cspark_pg_output_type(uint32_t type) {
    switch(type){case 0:return INT8OID;case 1:return NUMERICOID;case 2:return BOOLOID;case 3:return TEXTOID;case 4:return DATEOID;case 7:return INT2OID;case 5:return INT4OID;case 8:return FLOAT4OID;case 6:return FLOAT8OID;case 9:return UUIDOID;case 10:return BYTEAOID;case 11:return TIMESTAMPOID;case 12:return TIMEOID;case 13:return TIMESTAMPTZOID;case 14:case 15:return INT2OID;case 16:return INT4OID;case 17:return INT8OID;case 18:return NUMERICOID;default:cspark_pg_unsupported("invalid owned output type");}return InvalidOid;
}
typedef struct QueryScope {
    Query *query;
    struct QueryScope *parent;
    List *ctes;
    List *native_sublinks;
    const char *cte_name;
    bool converted,validated;
    uint32 native_id;bool native_materialized;
    int relation_ids[257];
    struct QueryScope *children[257];
} QueryScope;

typedef struct NativeSubLinkScope {SubLink *link;QueryScope *scope;} NativeSubLinkScope;
typedef struct GraphBuild GraphBuild;
typedef struct ScopedExecBinding {int parameter;uint32 scope,identity;} ScopedExecBinding;
typedef struct GroupCaptureBinding {uint32 scope,position;int parameter;Node *expression;} GroupCaptureBinding;
typedef struct NativeObservation {Node *node;const CsparkPgExpr *semantic;uint32 id;CsparkPgField field;bool public_type;const char *kernel_type;} NativeObservation;
typedef struct PlanContext {
    int relation_ids[257],sources,entries;
    QueryScope *scope;
    GraphBuild *build;
    List *mark_params,*correlated_params;
    uint32 capture_scope;
    List *exec_bindings;
    List *group_capture_bindings;
    const CsparkPgExpr **capture_args;
    ParamListInfo params;
    bool validating,mark_true_only;
    bool child_refs,native_query,native_composition,native_range_numeric,native_analysis,native_values_cells,native_lexical_analysis,native_generator_args;
    FuncExpr *native_series_node;
    QueryScope *native_test_scope;
    QueryScope *native_values_probe_scope;
    QueryScope *native_set_probe_scope;
    uint32 *native_set_probe_ids;
    RangeTblEntry *native_values_probe;
    uint32 *native_values_probe_ids;
    QueryScope *observation_scope;
    List *observations;
    uint32 next_observation;
    Node *case_argument;
    CsparkPgNativeWindow *native_windows;
    List *native_window_nodes;
    uint32 native_window_count;
    CsparkPgNativeAggregate *native_aggregates;
    List *native_aggregate_nodes;
    uint32 native_aggregate_count;
    const char *bindings[128],*aliases[128];
} PlanContext;
static CsparkPgExpr *native_window_value(WindowFunc *window,PlanContext *context);
static CsparkPgExpr *native_aggregate_value(Aggref *aggregate,PlanContext *context);
static bool supported_join(JoinType type) {
    return type==JOIN_SEMI || type==JOIN_INNER || type==JOIN_LEFT || type==JOIN_RIGHT || type==JOIN_FULL || type==JOIN_ANTI || type==JOIN_RIGHT_ANTI;
}
static bool nullable_join_child(Plan *owner,Index side) {
    JoinType type;
    if(!owner || (!IsA(owner,HashJoin) && !IsA(owner,MergeJoin) && !IsA(owner,NestLoop)))return false;
    type=((Join *)owner)->jointype;
    return type==JOIN_FULL || ((type==JOIN_LEFT || type==JOIN_ANTI) && side==(Index)INNER_VAR) || ((type==JOIN_RIGHT || type==JOIN_RIGHT_ANTI) && side==(Index)OUTER_VAR);
}
static bool empty_result(Plan *plan) {
    ListCell *cell;
    if(!plan || !IsA(plan,Result) || outerPlan(plan))return false;
    foreach(cell,(List *)((Result *)plan)->resconstantqual){Node *term=lfirst(cell);
        if(IsA(term,Const)){Const *value=(Const *)term;
            if(value->consttype==BOOLOID && (value->constisnull || !DatumGetBool(value->constvalue)))return true;
        }
    }
    return false;
}
static uint32 register_correlated_scalar(SubPlan *sub,Plan *owner,PlanContext *context,int depth);
static uint32 register_mark_subplan(SubPlan *sub,Plan *owner,PlanContext *context,int depth);
static void query_bindings(Query *query,PlanContext *context);
static QueryScope *query_scope(Query *query,QueryScope *parent,int depth);
static void scope_bindings(QueryScope *scope,PlanContext *context);
static void native_collect_sublinks(QueryScope *scope,List **seen);
static bool native_collect_sublink(Node *node,void *opaque){
    QueryScope *scope=opaque;if(!node)return false;check_stack_depth();
    if(IsA(node,Query))return false;
    if(IsA(node,SubLink)){
        SubLink *link=(SubLink *)node;
        if(!IsA(link->subselect,Query) || (link->subLinkType!=EXPR_SUBLINK && link->subLinkType!=EXISTS_SUBLINK && link->subLinkType!=ANY_SUBLINK && link->subLinkType!=ALL_SUBLINK))cspark_pg_unsupported("native subquery kind");
        NativeSubLinkScope *item=palloc0(sizeof(*item));item->link=link;item->scope=query_scope((Query *)link->subselect,scope,0);scope->native_sublinks=lappend(scope->native_sublinks,item);
        return native_collect_sublink(link->testexpr,opaque);
    }
    return expression_tree_walker(node,native_collect_sublink,opaque);
}
static void native_collect_sublinks(QueryScope *scope,List **seen){
    if(list_member_ptr(*seen,scope))return;if(list_length(*seen)>=128)cspark_pg_unsupported("native lexical scope limit");*seen=lappend(*seen,scope);ListCell *cell;
    query_tree_walker(scope->query,native_collect_sublink,scope,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES|QTW_EXAMINE_SORTGROUP);
    foreach(cell,scope->ctes)native_collect_sublinks(lfirst(cell),seen);
    for(int i=1;i<=list_length(scope->query->rtable);++i)if(scope->children[i])native_collect_sublinks(scope->children[i],seen);
    foreach(cell,scope->native_sublinks)native_collect_sublinks(((NativeSubLinkScope *)lfirst(cell))->scope,seen);
}
static void scope_relations(QueryScope *scope,List **relations,List **seen);
static void validate_scope(QueryScope *scope,PlanContext *context);
static Plan *cte_subplan(Plan *owner,PlanContext *context);
static uint32 owned_exec_identity(PlanContext *context,int parameter);
static CsparkPgExpr *owned_expr(Node *node,Plan *owner,PlanContext *context,int depth);
static void children(CsparkPgExpr *out,List *args,Plan *owner,PlanContext *context,int depth) {
    ListCell *cell;int i=0;out->children=list_length(args);out->args=palloc0(sizeof(CsparkPgExpr *)*out->children);
    foreach(cell,args)out->args[i++]=owned_expr(lfirst(cell),owner,context,depth+1);
}
/* Retain PG's eager argument pair before lowering REGR_COUNT to Count.
 * The leading marker is 1 only for non-NULL pairs. Keeping the original two
 * values after it also preserves the DISTINCT pair equivalence relation. */
static void regr_count_pair(CsparkPgExpr *out) {
    CsparkPgExpr *pair=palloc0(sizeof(*pair));const CsparkPgExpr **args;
    if(out->children<2)cspark_pg_unsupported("REGR_COUNT argument pair");
    pair->kind=CSPARK_PG_SCALAR;pair->type=0;pair->value="__cspark_regr_pair";pair->children=2;
    pair->args=palloc0(2*sizeof(*pair->args));pair->args[0]=out->args[0];pair->args[1]=out->args[1];
    args=palloc0((out->children+1)*sizeof(*args));args[0]=pair;
    for(uint32 i=0;i<out->children;++i){
        if(i<2){
            /* NULL pairs are excluded by pair already. Non-NULL padding keeps
             * Count's NULL-OR simplification from dropping that eager guard;
             * it is identity on every pair that reaches DISTINCT/counting. */
            CsparkPgExpr *zero=palloc0(sizeof(*zero)),*value=palloc0(sizeof(*value));
            zero->kind=CSPARK_PG_DOUBLE;zero->type=6;zero->value="0";
            value->kind=CSPARK_PG_COALESCE;value->type=6;value->children=2;value->args=palloc0(2*sizeof(*value->args));
            value->args[0]=out->args[i];value->args[1]=zero;args[i+1]=value;
        }else args[i+1]=out->args[i];
    }
    out->args=args;++out->children;
}
typedef struct ValuesField {Index relation;AttrNumber column;Var *found;} ValuesField;
static bool values_field(Node *node,void *opaque){
    ValuesField *field=opaque;if(!node)return false;
    if(IsA(node,Var)){Var *var=(Var *)node;
        if(var->varno==(int)field->relation && var->varattno==field->column && !var->varlevelsup){field->found=var;return true;}
    }
    return expression_tree_walker(node,values_field,opaque);
}
static bool volatile_computation(Node *node) {
    return contain_volatile_functions(node);
}
static void slot_numeric_typmod(CsparkPgExpr *out,Oid type,int32 typmod) {
    if(type==NUMERICOID && typmod>=VARHDRSZ){int32 numeric=typmod-VARHDRSZ;out->precision=(numeric>>16)&65535;out->scale=numeric&2047;}
}
static CsparkPgExpr *owned_expr_impl(Node *node,Plan *owner,PlanContext *context,int depth);
static bool native_observer_expr(const CsparkPgExpr *e){return e && e->kind==CSPARK_PG_SCALAR && e->value && !strcmp(e->value,"__cspark_native_analysis_expression") && e->children==1;}
static bool native_semantic_equal(const CsparkPgExpr *a,const CsparkPgExpr *b,unsigned depth){
    if(depth>=64)cspark_pg_unsupported("native analysis semantic depth");
    while(native_observer_expr(a))a=a->args[0];while(native_observer_expr(b))b=b->args[0];
    if(!a || !b)return a==b;
    if(a->kind!=b->kind || a->type!=b->type || a->precision!=b->precision || a->scale!=b->scale || a->relation!=b->relation || a->slot!=b->slot || a->children!=b->children || (a->value!=NULL)!=(b->value!=NULL) || (a->value && strcmp(a->value,b->value)))return false;
    for(uint32 i=0;i<a->children;++i)if(!native_semantic_equal(a->args[i],b->args[i],depth+1))return false;return true;
}
static CsparkPgExpr *owned_expr(Node *node,Plan *owner,PlanContext *context,int depth){
    CsparkPgExpr *value=owned_expr_impl(node,owner,context,depth);
    const bool numeric_literal=node && IsA(node,Const) && exprType(node)==NUMERICOID;
    const bool structural=node && (IsA(node,OpExpr) || IsA(node,FuncExpr) || IsA(node,Aggref) || IsA(node,WindowFunc) || IsA(node,CoalesceExpr) || IsA(node,CaseExpr) || IsA(node,MinMaxExpr) || IsA(node,RelabelType));
    if(!context->native_analysis || context->native_values_cells || context->native_generator_args || context->scope!=context->observation_scope || value->kind==CSPARK_PG_NUMERIC_WIDEN || (!numeric_literal && !structural && !IsA(node,SubLink) && !context->native_lexical_analysis))return value;
    uint32 id=0;ListCell *cell;foreach(cell,context->observations){NativeObservation *o=lfirst(cell);if(native_semantic_equal(o->semantic,value,0)){id=o->id;break;}}
    if(!id){if(context->next_observation>=100000)cspark_pg_unsupported("native observation budget");id=++context->next_observation;}
    NativeObservation *observation=palloc0(sizeof(*observation));observation->node=node;observation->semantic=value;observation->id=id;context->observations=lappend(context->observations,observation);
    CsparkPgExpr *out=palloc0(sizeof(*out));out->kind=CSPARK_PG_SCALAR;out->value="__cspark_native_analysis_expression";out->type=value->type;out->precision=value->precision;out->scale=value->scale;out->slot=id;out->children=1;out->args=palloc(sizeof(*out->args));out->args[0]=value;return out;
}
static CsparkPgExpr *owned_expr_impl(Node *node,Plan *owner,PlanContext *context,int depth) {
    CsparkPgExpr *out;bool integral_numeric_parameter=false;
    if(!node || depth>=64 || ++context->entries>100000)cspark_pg_unsupported("expression limits");
    if(!context->native_range_numeric && (context->native_analysis || context->native_values_cells) && IsA(node,Const) && exprType(node)==NUMERICOID && exprTypmod(node)<VARHDRSZ){
        Const *c=(Const *)node;
        if(!c->constisnull || context->native_values_cells){
            out=palloc0(sizeof(*out));out->kind=CSPARK_PG_SCALAR;out->type=1;out->precision=38;out->value="__cspark_native_analysis_numeric";out->children=1;out->args=palloc0(sizeof(*out->args));CsparkPgExpr *lexeme=palloc0(sizeof(*lexeme));lexeme->kind=CSPARK_PG_TEXT;lexeme->type=3;lexeme->value=c->constisnull?"":DatumGetCString(DirectFunctionCall1(numeric_out,c->constvalue));out->args[0]=lexeme;return out;
        }
    }
    if(context->native_query && context->scope && IsA(node,Var)){
        Var *var=(Var *)node;
        if(!var->varlevelsup && var->varno>0 && var->varno<=list_length(context->scope->query->rtable) && rt_fetch(var->varno,context->scope->query->rtable)->rtekind==RTE_JOIN)
            return owned_expr(flatten_join_alias_vars(NULL,context->scope->query,node),owner,context,depth+1);
    }
    if(context->native_range_numeric && exprType(node)==NUMERICOID && exprTypmod(node)<VARHDRSZ && (IsA(node,Const) || IsA(node,Param))){
        Datum datum=0;bool null=true;
        if(IsA(node,Const)){Const *c=(Const *)node;datum=c->constvalue;null=c->constisnull;}
        else {Param *p=(Param *)node;ParamExternData fetched,*value;
            if(p->paramkind!=PARAM_EXTERN || p->paramid<=0)native_unsupported("unsupported_range_numeric","RANGE numeric parameter identity");
            if(!context->validating){
                if(!context->params || p->paramid>context->params->numParams)ereport(ERROR,(errcode(ERRCODE_UNDEFINED_PARAMETER),errmsg("cspark: missing RANGE numeric parameter")));
                value=context->params->paramFetch?context->params->paramFetch(context->params,p->paramid,false,&fetched):&context->params->params[p->paramid-1];
                if(!value || value->ptype!=NUMERICOID)ereport(ERROR,(errcode(ERRCODE_DATATYPE_MISMATCH),errmsg("cspark: RANGE numeric parameter type mismatch")));
                datum=value->value;null=value->isnull;
            }
        }
        if(!null && (numeric_is_nan(DatumGetNumeric(datum)) || numeric_is_inf(DatumGetNumeric(datum))))
            cspark_pg_unsupported("nonfinite NUMERIC RANGE value has no bounded DECIMAL representation");
        out=palloc0(sizeof(*out));out->kind=CSPARK_PG_SCALAR;out->type=1;out->precision=38;out->value="__cspark_native_range_numeric";out->children=1;out->args=palloc0(sizeof(*out->args));
        CsparkPgExpr *lexeme=palloc0(sizeof(*lexeme));lexeme->kind=CSPARK_PG_TEXT;lexeme->type=3;lexeme->value=null?"":DatumGetCString(DirectFunctionCall1(numeric_out,datum));out->args[0]=lexeme;return out;
    }
    /* Restore a complete PG-bound grouping operand before translating its
     * internals. A raw parameter is not the grouped value of that operand. */
    {ListCell *cell;foreach(cell,context->group_capture_bindings){GroupCaptureBinding *binding=lfirst(cell);
        if(binding->scope==context->capture_scope && equal(node,binding->expression)){
            const uint32 position=binding->position;
            if(!position || position>(uint32)list_length(context->correlated_params))cspark_pg_unsupported("group capture scope identity");
            const CsparkPgExpr *value=context->capture_args[position-1];out=palloc0(sizeof(*out));out->kind=CSPARK_PG_SCALAR;out->type=value->type;out->precision=value->precision;out->scale=value->scale;out->value="__cspark_bound_parameter";out->children=2;
            const CsparkPgExpr **args=palloc0(2*sizeof(*args));CsparkPgExpr *typed=palloc0(sizeof(*typed)),*identity=palloc0(sizeof(*identity));typed->kind=CSPARK_PG_NULL;typed->type=value->type;typed->precision=value->precision;typed->scale=value->scale;
            identity->kind=CSPARK_PG_INTEGER;identity->type=0;identity->value=psprintf("%d",position);args[0]=typed;args[1]=identity;out->args=args;return out;
        }
    }}
    if(cspark_pg_integer_series(node)){
        RangeTblFunction descriptor={0};descriptor.funcexpr=node;descriptor.funccolcount=1;(void)integer_series_call(&descriptor);
        out=palloc0(sizeof(*out));out->type=owned_type(exprType(node));
        if(context->native_composition){if(!context->native_series_node || !equal(node,context->native_series_node))cspark_pg_unsupported("native target generator identity");out->kind=CSPARK_PG_SCALAR;out->slot=1;out->value="__cspark_native_series_value";return out;}
        if(owner){if(!IsA(owner,ProjectSet))cspark_pg_unsupported("target generator requires ProjectSet owner");out->kind=CSPARK_PG_SERIES_OUTPUT;}
        else out->kind=CSPARK_PG_NULL; /* Type/coercion validation, no relational lowering. */
        return out;
    }
    if(IsA(node,SubPlan)){
        SubPlan *sub=(SubPlan *)node;
        if(sub->subLinkType==EXPR_SUBLINK || sub->subLinkType==EXISTS_SUBLINK){
            out=palloc0(sizeof(*out));out->kind=CSPARK_PG_EXEC_PARAM;out->type=sub->subLinkType==EXISTS_SUBLINK?2:owned_type(sub->firstColType);out->slot=register_correlated_scalar(sub,owner,context,depth);return out;
        }
        out=palloc0(sizeof(*out));out->kind=CSPARK_PG_EXEC_PARAM;out->type=2;out->slot=register_mark_subplan(sub,owner,context,depth);
        return out;
    }
    if(IsA(node,SubLink)){
        SubLink *link=(SubLink *)node;Query *q=(Query *)link->subselect;TargetEntry *target;
        if(context->native_composition){
            uint32 position=0;ListCell *cell;foreach(cell,context->scope->native_sublinks){NativeSubLinkScope *item=lfirst(cell);++position;if(item->link==link || item->link->subselect==link->subselect || equal(item->link,link))break;}
            if(!cell)cspark_pg_unsupported("native subquery scope identity");
            out=palloc0(sizeof(*out));out->kind=CSPARK_PG_SCALAR;out->value="__cspark_native_subquery";out->slot=position;out->type=owned_type(exprType(node));slot_numeric_typmod(out,exprType(node),exprTypmod(node));return out;
        }
        if((link->subLinkType!=EXPR_SUBLINK && link->subLinkType!=EXISTS_SUBLINK && link->subLinkType!=ANY_SUBLINK && link->subLinkType!=ALL_SUBLINK) || !IsA(q,Query))cspark_pg_unsupported("only single-column scalar sublinks admitted");
        {PlanContext nested;List *relations=NIL,*seen=NIL;memset(&nested,0,sizeof(nested));nested.validating=true;
            scope_bindings(query_scope(q,context->scope,0),&nested);validate_scope(nested.scope,&nested);
            if(context->scope)scope_relations(context->scope,&relations,&seen);
        }
        if(link->subLinkType==EXISTS_SUBLINK || link->subLinkType==ANY_SUBLINK || link->subLinkType==ALL_SUBLINK)return owned_expr((Node *)makeNullConst(BOOLOID,-1,InvalidOid),NULL,context,depth+1);
        target=NULL;{ListCell *cell;foreach(cell,q->targetList){TargetEntry *entry=lfirst(cell);if(!entry->resjunk){if(target)cspark_pg_unsupported("scalar sublink must return one column");target=entry;}}}
        if(!target)cspark_pg_unsupported("scalar sublink has no output");
        if(owner)cspark_pg_unsupported("unplanned scalar sublink");
        return owned_expr((Node *)makeNullConst(exprType((Node *)target->expr),exprTypmod((Node *)target->expr),exprCollation((Node *)target->expr)),NULL,context,depth+1);
    }
    if(IsA(node,Param)){
        Param *param=(Param *)node;ParamExternData fetched,*value;int16 length;bool byval;
        if(param->paramkind==PARAM_EXEC && list_member_int(context->correlated_params,param->paramid)){
            {ListCell *cell;foreach(cell,context->group_capture_bindings){GroupCaptureBinding *binding=lfirst(cell);
                if(binding->scope==context->capture_scope && binding->parameter==param->paramid)cspark_pg_unsupported("group capture requires its complete bound operand");}}

            int position=1;ListCell *cell;foreach(cell,context->correlated_params){if(lfirst_int(cell)==param->paramid)break;++position;}
            out=palloc0(sizeof(*out));out->kind=CSPARK_PG_SCALAR;out->type=owned_type(param->paramtype);out->value="__cspark_bound_parameter";out->children=2;
            const CsparkPgExpr **args=palloc0(2*sizeof(*args));CsparkPgExpr *typed=palloc0(sizeof(*typed)),*identity=palloc0(sizeof(*identity));
            typed->kind=CSPARK_PG_NULL;typed->type=out->type;
            if(context->capture_args){const CsparkPgExpr *binding=context->capture_args[position-1];typed->type=out->type=binding->type;typed->precision=out->precision=binding->precision;typed->scale=out->scale=binding->scale;}
            identity->kind=CSPARK_PG_INTEGER;identity->type=0;identity->value=psprintf("%d",position);args[0]=typed;args[1]=identity;out->args=args;return out;
        }
        if(param->paramkind==PARAM_EXEC && list_member_int(context->mark_params,param->paramid)){ListCell *cell;unsigned slot=1;out=palloc0(sizeof(*out));out->kind=CSPARK_PG_SUBLINK_COLUMN;out->type=owned_type(param->paramtype);
            foreach(cell,context->mark_params){if(lfirst_int(cell)==param->paramid){out->slot=slot;break;}++slot;}return out;}
        if(context->native_composition && context->native_test_scope && param->paramkind==PARAM_SUBLINK){
            uint32 position=0;ListCell *cell;foreach(cell,context->native_test_scope->query->targetList){TargetEntry *target=lfirst(cell);if(target->resjunk)continue;++position;if(target->resno==param->paramid)break;}
            if(!cell)cspark_pg_unsupported("native subquery output identity");
            out=palloc0(sizeof(*out));out->kind=CSPARK_PG_SCALAR;out->value="__cspark_native_subquery_column";out->slot=position;TargetEntry *target=lfirst(cell);out->type=owned_type(exprType((Node *)target->expr));slot_numeric_typmod(out,exprType((Node *)target->expr),exprTypmod((Node *)target->expr));return out;
        }
        if(param->paramkind==PARAM_SUBLINK && owner){out=palloc0(sizeof(*out));out->kind=CSPARK_PG_SUBLINK_COLUMN;out->type=owned_type(param->paramtype);out->slot=param->paramid;return out;}
        if(param->paramkind==PARAM_EXEC && owner){out=palloc0(sizeof(*out));out->kind=CSPARK_PG_EXEC_PARAM;out->type=owned_type(param->paramtype);out->slot=owned_exec_identity(context,param->paramid);return out;}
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
            if(param->paramtype==NUMERICOID && !value->isnull &&
                (numeric_is_nan(DatumGetNumeric(value->value)) || numeric_is_inf(DatumGetNumeric(value->value))))
                cspark_pg_unsupported("nonfinite NUMERIC parameter has no bounded DECIMAL representation");
            if(param->paramtype==NUMERICOID && !value->isnull && !(context->native_query && param->paramtypmod>=VARHDRSZ)){
                char *literal=DatumGetCString(DirectFunctionCall1(numeric_out,value->value));char *dot=strchr(literal,'.');char *digit;
                if(dot)for(digit=dot+1;*digit;++digit)if(*digit!='0')cspark_pg_unsupported("fractional unconstrained NUMERIC parameter has no fixed result scale");
                integral_numeric_parameter=true;
            }
            get_typlenbyval(param->paramtype,&length,&byval);
            /* Only this Portal owns the Const and copied pass-by-reference Datum. */
            node=(Node *)makeConst(param->paramtype,param->paramtypmod,param->paramcollid,length,
                value->isnull?(Datum)0:datumCopy(value->value,byval,length),value->isnull,byval);
        }
    }
    if(context->native_query && IsA(node,CoerceViaIO)){
        CoerceViaIO *cast=(CoerceViaIO *)node;
        if(exprType((Node *)cast->arg)!=TEXTOID ||
            (cast->resulttype!=INT2OID && cast->resulttype!=INT4OID && cast->resulttype!=INT8OID))
            native_unsupported("unsupported_io_cast","native textual IO CAST requires a public signed integer target");
        out=palloc0(sizeof(*out));out->kind=CSPARK_PG_CAST;out->type=owned_type(cast->resulttype);
        children(out,list_make1(cast->arg),owner,context,depth);return out;
    }
    if(IsA(node,Var)){
        Var *v=(Var *)node;
        if(empty_result(owner)) {
            /* A dummy Result may retain Vars naming pruned RTE_SUBQUERYs.
             * Their values are never evaluated; retain only the PG signature. */
            out=palloc0(sizeof(*out));out->kind=CSPARK_PG_NULL;out->type=owned_type(v->vartype);
            if(v->vartype==NUMERICOID && v->vartypmod>=VARHDRSZ){int32 tm=v->vartypmod-VARHDRSZ;out->precision=(tm>>16)&65535;out->scale=tm&2047;}
            return out;
        }
        if(v->varlevelsup && context->native_composition){
            QueryScope *ancestor=context->scope;for(unsigned i=0;i<v->varlevelsup;++i){ancestor=ancestor->parent;if(!ancestor)cspark_pg_unsupported("native outer scope depth");}
            if(v->varno<=0 || v->varno>list_length(ancestor->query->rtable) || v->varattno<=0)cspark_pg_unsupported("native outer column identity");
            uint32 relation=0;ListCell *cell;int index=0;foreach(cell,ancestor->query->rtable){RangeTblEntry *r=lfirst(cell);++index;if(r->rtekind!=RTE_JOIN)++relation;if(index==v->varno)break;}
            if(rt_fetch(v->varno,ancestor->query->rtable)->rtekind==RTE_JOIN){
                Var *local=copyObject(v);local->varlevelsup=0;Node *expanded=flatten_join_alias_vars(NULL,ancestor->query,(Node *)local);IncrementVarSublevelsUp(expanded,v->varlevelsup,0);return owned_expr(expanded,NULL,context,depth+1);
            }
            CsparkPgExpr *column=palloc0(sizeof(*column));column->kind=CSPARK_PG_COLUMN;column->relation=relation;column->slot=v->varattno;column->type=owned_type(v->vartype);slot_numeric_typmod(column,v->vartype,v->vartypmod);
            out=palloc0(sizeof(*out));*out=*column;out->kind=CSPARK_PG_SCALAR;out->value="__cspark_native_outer_ref";out->slot=v->varlevelsup;out->relation=0;out->children=1;out->args=palloc0(sizeof(*out->args));out->args[0]=column;return out;
        }
        if(v->varlevelsup && context->validating)return owned_expr((Node *)makeNullConst(v->vartype,v->vartypmod,v->varcollid),NULL,context,depth+1);
        if(v->varlevelsup || v->varattno<=0)cspark_pg_unsupported("outer/system column reference");
        if(context->native_composition) {
            if(v->varno<=0 || v->varno>=257 || !context->relation_ids[v->varno])native_unsupported("unsupported_column_scope","native composition column scope");
            out=palloc0(sizeof(*out));out->kind=CSPARK_PG_COLUMN;out->type=owned_type(v->vartype);out->relation=context->relation_ids[v->varno];out->slot=v->varattno;slot_numeric_typmod(out,v->vartype,v->vartypmod);return out;
        }
        if(context->scope && context->scope->query->setOperations) {
            /* Set-operation outputs are positions of the common result, not
             * expressions to re-evaluate using the leftmost branch's inputs. */
            out=palloc0(sizeof(*out));out->kind=CSPARK_PG_NULL;out->type=owned_type(v->vartype);
            if(v->vartype==NUMERICOID && v->vartypmod>=VARHDRSZ){int32 tm=v->vartypmod-VARHDRSZ;out->precision=(tm>>16)&65535;out->scale=tm&2047;}
            return out;
        }
        if(owner && ((IsA(owner,ValuesScan) && v->varno==(int)((ValuesScan *)owner)->scan.scanrelid) ||
            (IsA(owner,FunctionScan) && v->varno==(int)((FunctionScan *)owner)->scan.scanrelid))){
            out=palloc0(sizeof(*out));out->kind=CSPARK_PG_CHILD_COLUMN;out->type=owned_type(v->vartype);out->slot=v->varattno;slot_numeric_typmod(out,v->vartype,v->vartypmod);return out;
        }
        if(context->validating && context->scope && v->varno>0 && v->varno<=list_length(context->scope->query->rtable) && (rt_fetch(v->varno,context->scope->query->rtable)->rtekind==RTE_VALUES || rt_fetch(v->varno,context->scope->query->rtable)->rtekind==RTE_FUNCTION))
            return owned_expr((Node *)makeNullConst(v->vartype,v->vartypmod,v->varcollid),NULL,context,depth+1);
        if(context->scope && v->varno>0 && v->varno<257 && context->scope->children[v->varno]) {
            QueryScope *saved=context->scope,*child=saved->children[v->varno];
            TargetEntry *target=get_tle_by_resno(child->query->targetList,v->varattno);
            CsparkPgExpr *result;
            if(!target || target->resjunk)cspark_pg_unsupported("invalid derived field identity");
            /* A checked child owns its expressions. Type validation must not
             * inline that whole relation again for every projected Var. */
            if(context->validating && (child->converted || child->validated))
                return owned_expr((Node *)makeNullConst(exprType((Node *)target->expr),exprTypmod((Node *)target->expr),exprCollation((Node *)target->expr)),NULL,context,depth+1);
            context->scope=child;result=owned_expr((Node *)target->expr,NULL,context,depth+1);context->scope=saved;
            return result;
        }
        if(owner && IsA(owner,CteScan) && v->varno==(int)((CteScan *)owner)->scan.scanrelid) {
            Plan *producer=cte_subplan(owner,context);
            TargetEntry *target=get_tle_by_resno(producer->targetlist,v->varattno);
            if(!target || target->resjunk || exprType((Node *)target->expr)!=v->vartype)cspark_pg_unsupported("invalid CTE output slot/type");
            out=palloc0(sizeof(*out));out->kind=CSPARK_PG_CHILD_COLUMN;out->type=owned_type(v->vartype);out->slot=v->varattno;slot_numeric_typmod(out,v->vartype,v->vartypmod>=VARHDRSZ?v->vartypmod:exprTypmod((Node *)target->expr));return out;
        }
        if(owner && IsA(owner,SubqueryScan) && v->varno==(int)((SubqueryScan *)owner)->scan.scanrelid) {
            Plan *child=((SubqueryScan *)owner)->subplan;
            TargetEntry *target=get_tle_by_resno(child->targetlist,v->varattno);if(!target)cspark_pg_unsupported("invalid subquery output slot");
            out=palloc0(sizeof(*out));out->kind=CSPARK_PG_CHILD_COLUMN;out->type=owned_type(v->vartype);out->slot=v->varattno;slot_numeric_typmod(out,v->vartype,v->vartypmod>=VARHDRSZ?v->vartypmod:exprTypmod((Node *)target->expr));return out;
        }
        if(v->varno==OUTER_VAR || v->varno==INNER_VAR){
            Plan *child=owner?(v->varno==OUTER_VAR?outerPlan(owner):innerPlan(owner)):NULL;TargetEntry *target;
            if(!child || v->varattno>list_length(child->targetlist))cspark_pg_unsupported("invalid planned child slot");
            target=list_nth(child->targetlist,v->varattno-1);if(exprType((Node *)target->expr)!=v->vartype)cspark_pg_unsupported("planned slot type mismatch");
            if(context->child_refs && (!IsA(target->expr,Const) || nullable_join_child(owner,v->varno))) {
                out=palloc0(sizeof(*out));out->kind=CSPARK_PG_CHILD_COLUMN;out->type=owned_type(v->vartype);
                out->relation=v->varno==OUTER_VAR?0:1;out->slot=v->varattno;slot_numeric_typmod(out,v->vartype,v->vartypmod>=VARHDRSZ?v->vartypmod:exprTypmod((Node *)target->expr));return out;
            }
            return owned_expr((Node *)target->expr,child,context,depth+1);
        }
    }
    if(IsA(node,CaseTestExpr)){if(!context->case_argument)cspark_pg_unsupported("CASE test without argument");return owned_expr(context->case_argument,owner,context,depth+1);}
    /* PG strips an unused result collation in a binary-compatible relabel
     * (e.g. text equality). Validate its actual input instead of interpreting
     * InvalidOid as a request for a different collation. */
    if(IsA(node,RelabelType) && exprType(node)==TEXTOID && !OidIsValid(exprCollation(node)) && exprType((Node *)((RelabelType *)node)->arg)==TEXTOID)
        return owned_expr((Node *)((RelabelType *)node)->arg,owner,context,depth+1);
    out=palloc0(sizeof(*out));out->type=owned_type(exprType(node));
    /* CASE/COALESCE can expose a fixed typmod after Binder-directed PG
     * boundary assembly even without an outer cast node. Preserve that
     * declaration just as for Vars and casts; do not infer a new type. */
    if(context->native_query)slot_numeric_typmod(out,exprType(node),exprTypmod(node));
    if(exprType(node)==TEXTOID && !lc_collate_is_c(exprCollation(node)))cspark_pg_unsupported("text requires C collation");
    if(IsA(node,Var)){
        Var *v=(Var *)node;int *ids=context->scope?context->scope->relation_ids:context->relation_ids;
        if(v->varno<=0 || v->varno>=257 || !ids[v->varno])cspark_pg_unsupported("unmapped relation reference");
        out->kind=CSPARK_PG_COLUMN;out->relation=ids[v->varno];out->slot=v->varattno;slot_numeric_typmod(out,v->vartype,v->vartypmod);
    }else if(IsA(node,Const)){
        Const *c=(Const *)node;
        if(c->constisnull){out->kind=CSPARK_PG_NULL;
            if(c->consttype==NUMERICOID && c->consttypmod>=VARHDRSZ){out->precision=((c->consttypmod-VARHDRSZ)>>16)&65535;out->scale=(c->consttypmod-VARHDRSZ)&2047;}
        }
        else {Oid output;bool var;
            if(c->consttype!=BYTEAOID && c->consttype!=TIMESTAMPOID && c->consttype!=TIMEOID && c->consttype!=TIMESTAMPTZOID){getTypeOutputInfo(c->consttype,&output,&var);out->value=OidOutputFunctionCall(output,c->constvalue);}
            if(c->consttype==INT2OID || c->consttype==INT4OID || c->consttype==INT8OID)out->kind=CSPARK_PG_INTEGER;
            else if(c->consttype==DATEOID){
                DateADT date=DatumGetDateADT(c->constvalue);int year,month,day;
                if(DATE_NOT_FINITE(date))cspark_pg_unsupported("infinite DATE literal unsupported");
                j2date(date+POSTGRES_EPOCH_JDATE,&year,&month,&day);if(year<1 || year>9999)cspark_pg_unsupported("DATE literal outside the admitted ISO range");
                out->kind=CSPARK_PG_DATE;out->value=psprintf("%04d-%02d-%02d",year,month,day);
            }
            else if((c->consttype==FLOAT4OID || c->consttype==FLOAT8OID))out->kind=CSPARK_PG_DOUBLE;
            else if(c->consttype==NUMERICOID){out->kind=CSPARK_PG_DECIMAL;if(integral_numeric_parameter){char *dot=strchr((char *)out->value,'.');if(dot)*dot='\0';}}
            else if(c->consttype==BOOLOID)out->kind=CSPARK_PG_BOOLEAN;
            else if(c->consttype==TIMEOID){
                struct pg_tm tm;fsec_t fsec;
                if(time2tm(DatumGetTimeADT(c->constvalue),&tm,&fsec)!=0)cspark_pg_unsupported("TIME literal outside range");
                out->kind=CSPARK_PG_TEXT;out->value=psprintf("%02d:%02d:%02d.%06d",tm.tm_hour,tm.tm_min,tm.tm_sec,(int)fsec);
            }
            else if(c->consttype==TIMESTAMPOID || c->consttype==TIMESTAMPTZOID){
                Timestamp value=DatumGetTimestamp(c->constvalue);struct pg_tm tm;fsec_t fsec;
                out->kind=CSPARK_PG_TEXT;
                if(TIMESTAMP_NOT_FINITE(value))out->value=value<0?"-infinity":"infinity";
                else {
                    if(timestamp2tm(value,NULL,&tm,&fsec,NULL,NULL)!=0)cspark_pg_unsupported("TIMESTAMP literal outside calendar range");
                    /* PG tm_year and DuckDB use astronomical years; avoid session DateStyle and BC suffix conventions. */
                    out->value=psprintf("%04d-%02d-%02d %02d:%02d:%02d.%06d",tm.tm_year,tm.tm_mon,tm.tm_mday,tm.tm_hour,tm.tm_min,tm.tm_sec,(int)fsec);
                    if(c->consttype==TIMESTAMPTZOID)out->value=psprintf("%s+00",out->value);
                }
            }
            else if(c->consttype==BYTEAOID){
                bytea *value=DatumGetByteaPP(c->constvalue);Size size=VARSIZE_ANY_EXHDR(value),i;
                const unsigned char *bytes=(const unsigned char *)VARDATA_ANY(value);static const char hex[]="0123456789abcdef";
                char *encoded;
                /* The existing literal wire permits 16 KiB; escape each byte independently for DuckDB. */
                if(size>4096)cspark_pg_unsupported("BYTEA literal/parameter exceeds 4096-byte plan limit");
                encoded=palloc(size*4+1);
                for(i=0;i<size;++i){encoded[4*i]='\\';encoded[4*i+1]='x';encoded[4*i+2]=hex[bytes[i]>>4];encoded[4*i+3]=hex[bytes[i]&15];}
                encoded[size*4]='\0';out->kind=CSPARK_PG_TEXT;out->value=encoded;
            }
            else if(c->consttype==TEXTOID || c->consttype==UUIDOID)out->kind=CSPARK_PG_TEXT;
            else cspark_pg_unsupported("unsupported literal semantics");}
    }else if(IsA(node,ScalarArrayOpExpr)){
        ScalarArrayOpExpr *a=(ScalarArrayOpExpr *)node;char *name=get_opname(a->opno);Node *array;List *args;bool negated;
        if(!name || list_length(a->args)!=2 || get_func_namespace(a->opfuncid)!=PG_CATALOG_NAMESPACE || !func_strict(a->opfuncid))cspark_pg_unsupported("unsupported scalar array operator");
        negated=!strcmp(name,"<>") && !a->useOr;
        if(!negated && (strcmp(name,"=") || !a->useOr))cspark_pg_unsupported("only IN and NOT IN scalar arrays supported");
        args=list_make1(linitial(a->args));array=lsecond(a->args);
        if(IsA(array,ArrayExpr)){
            ArrayExpr *values=(ArrayExpr *)array;if(values->multidims)cspark_pg_unsupported("multidimensional IN unsupported");
            args=list_concat(args,list_copy(values->elements));
        }else if(IsA(array,Const)){
            Const *c=(Const *)array;ArrayType *values;Datum *items;bool *nulls;int count,i;int16 length;bool byval;char align;Oid element;
            if(c->constisnull)cspark_pg_unsupported("NULL array unsupported");
            values=DatumGetArrayTypeP(c->constvalue);if(ARR_NDIM(values)>1)cspark_pg_unsupported("multidimensional IN unsupported");
            element=ARR_ELEMTYPE(values);get_typlenbyvalalign(element,&length,&byval,&align);
            deconstruct_array(values,element,length,byval,align,&items,&nulls,&count);
            if(count>9999)cspark_pg_unsupported("IN list too large");
            for(i=0;i<count;++i)args=lappend(args,makeConst(element,-1,a->inputcollid,length,items[i],nulls[i],byval));
        }else cspark_pg_unsupported("dynamic array IN unsupported");
        if(list_length(args)==1){out->kind=CSPARK_PG_BOOLEAN;out->value=negated?"t":"f";}
        else{out->kind=CSPARK_PG_SCALAR;out->value=negated?"not_in":"in";children(out,args,owner,context,depth);}
    }else if(IsA(node,DistinctExpr) || IsA(node,NullIfExpr)){
        DistinctExpr *d=(DistinctExpr *)node;char *name=get_opname(d->opno);
        if(!name || strcmp(name,"=") || list_length(d->args)!=2 || get_func_namespace(d->opfuncid)!=PG_CATALOG_NAMESPACE || !func_strict(d->opfuncid))
            cspark_pg_unsupported("unsupported conditional equality operator");
        out->kind=CSPARK_PG_SCALAR;out->value=IsA(node,NullIfExpr)?"null_if":"distinct_from";children(out,d->args,owner,context,depth);
    }else if(IsA(node,OpExpr)){
        OpExpr *o=(OpExpr *)node;char *name=get_opname(o->opno);
        if(name && (!strcmp(name,"~~") || !strcmp(name,"!~~")) && get_func_namespace(o->opfuncid)==PG_CATALOG_NAMESPACE && func_strict(o->opfuncid)){
            List *args=o->args;
            if(list_length(args)==2 && IsA(lsecond(args),FuncExpr)){
                FuncExpr *escape=lsecond(args);char *function=get_func_name(escape->funcid);
                if(function && !strcmp(function,"like_escape") && get_func_namespace(escape->funcid)==PG_CATALOG_NAMESPACE && list_length(escape->args)==2)
                    args=list_make3(linitial(args),linitial(escape->args),lsecond(escape->args));
            }
            out->kind=CSPARK_PG_SCALAR;out->value=!strcmp(name,"~~")?"like":"not_like";children(out,args,owner,context,depth);return out;
        }
        if(name && !strcmp(name,"%") && get_func_namespace(o->opfuncid)==PG_CATALOG_NAMESPACE && func_strict(o->opfuncid)){
            out->kind=CSPARK_PG_SCALAR;out->value="mod";children(out,o->args,owner,context,depth);return out;
        }
        if(get_func_namespace(o->opfuncid)!=PG_CATALOG_NAMESPACE || !func_strict(o->opfuncid) || !name ||
            (strcmp(name,"=") && strcmp(name,"<>") && strcmp(name,"<") && strcmp(name,">") && strcmp(name,"<=") && strcmp(name,">=") && strcmp(name,"+") && strcmp(name,"-") && strcmp(name,"*") && strcmp(name,"/")))cspark_pg_unsupported("unsupported comparison operator");
        out->kind=(!strcmp(name,"+") || !strcmp(name,"-") || !strcmp(name,"*") || !strcmp(name,"/"))?CSPARK_PG_ARITHMETIC:CSPARK_PG_COMPARE;out->value=name;children(out,o->args,owner,context,depth);
    }else if(IsA(node,BoolExpr)){
        BoolExpr *b=(BoolExpr *)node;
        if(b->boolop==NOT_EXPR){out->kind=CSPARK_PG_SCALAR;out->value="not";children(out,b->args,owner,context,depth);return out;}
        if(b->boolop!=AND_EXPR && b->boolop!=OR_EXPR)cspark_pg_unsupported("NOT expression unsupported");
        out->kind=b->boolop==AND_EXPR?CSPARK_PG_AND:CSPARK_PG_OR;children(out,b->args,owner,context,depth);
    }else if(IsA(node,BooleanTest)){
        BooleanTest *test=(BooleanTest *)node;bool saved_true_only=context->mark_true_only;
        context->mark_true_only=(test->booltesttype==IS_TRUE || test->booltesttype==IS_NOT_TRUE) && IsA(test->arg,SubPlan);
        if(exprType((Node *)test->arg)!=BOOLOID)cspark_pg_unsupported("boolean test requires BOOLEAN input");
        if(test->booltesttype==IS_UNKNOWN || test->booltesttype==IS_NOT_UNKNOWN){
            out->kind=test->booltesttype==IS_UNKNOWN?CSPARK_PG_IS_NULL:CSPARK_PG_IS_NOT_NULL;
            children(out,list_make1(test->arg),owner,context,depth);
        }else{
            bool positive=test->booltesttype==IS_TRUE || test->booltesttype==IS_FALSE;
            bool value=test->booltesttype==IS_TRUE || test->booltesttype==IS_NOT_TRUE;
            if(test->booltesttype!=IS_TRUE && test->booltesttype!=IS_NOT_TRUE && test->booltesttype!=IS_FALSE && test->booltesttype!=IS_NOT_FALSE)
                cspark_pg_unsupported("unsupported boolean test");
            out->kind=CSPARK_PG_SCALAR;out->value="distinct_from";
            children(out,list_make2(test->arg,makeBoolConst(value,false)),owner,context,depth);
            if(positive){CsparkPgExpr *comparison=palloc(sizeof(*comparison));*comparison=*out;
                out->value="not";out->children=1;out->args=palloc(sizeof(*out->args));out->args[0]=comparison;}
        }
        context->mark_true_only=saved_true_only;
    }else if(IsA(node,NullTest)){
        NullTest *n=(NullTest *)node;if(n->argisrow)cspark_pg_unsupported("row NULL test");out->kind=n->nulltesttype==IS_NULL?CSPARK_PG_IS_NULL:CSPARK_PG_IS_NOT_NULL;children(out,list_make1(n->arg),owner,context,depth);
    }else if(IsA(node,FuncExpr)){
        FuncExpr *f=(FuncExpr *)node;
        char *name=get_func_name(f->funcid);
        if(name && !strcmp(name,"cspark_deferred_error") && get_func_namespace(f->funcid)==PG_CATALOG_NAMESPACE){
            if(list_length(f->args)!=2 || exprType(lsecond(f->args))!=INT8OID)cspark_pg_unsupported("deferred error guard signature");
            out->kind=CSPARK_PG_SCALAR;out->value="__cspark_deferred_error";children(out,f->args,owner,context,depth);return out;
        }
        if(name && !strcmp(name,"cspark_slice_bounds") && get_func_namespace(f->funcid)==PG_CATALOG_NAMESPACE){
            if(list_length(f->args)!=3 || exprType(lsecond(f->args))!=INT8OID || exprType(lthird(f->args))!=INT8OID)cspark_pg_unsupported("slice bounds guard signature");
            out->kind=CSPARK_PG_SCALAR;out->value="__cspark_slice_bounds";children(out,f->args,owner,context,depth);return out;
        }
        if(name && !strcmp(name,"cspark_scalar_value") && get_func_namespace(f->funcid)==PG_CATALOG_NAMESPACE){
            if(list_length(f->args)!=2 || exprType(lsecond(f->args))!=INT8OID)cspark_pg_unsupported("scalar cardinality guard signature");
            out->kind=CSPARK_PG_SCALAR;out->value="__cspark_scalar_value";children(out,f->args,owner,context,depth);return out;
        }

        if(name && get_func_namespace(f->funcid)==PG_CATALOG_NAMESPACE && (f->funcformat==COERCE_EXPLICIT_CALL ||
             (f->funcformat==COERCE_SQL_SYNTAX && (!strcmp(name,"extract") ||
              (context->native_query && !strcmp(name,"substring") &&
               ((f->funcid==F_SUBSTRING_TEXT_INT4 && list_length(f->args)==2) ||
                (f->funcid==F_SUBSTRING_TEXT_INT4_INT4 && list_length(f->args)==3)))))) &&
            (!strcmp(name,"repeat") || !strcmp(name,"lpad") || !strcmp(name,"rpad") || !strcmp(name,"extract") || !strcmp(name,"abs") || !strcmp(name,"substring") || !strcmp(name,"concat") || !strcmp(name,"concat_ws") || !strcmp(name,"lower") || !strcmp(name,"round") || !strcmp(name,"upper") || !strcmp(name,"length") || !strcmp(name,"char_length") || !strcmp(name,"octet_length") || !strcmp(name,"btrim") || !strcmp(name,"ltrim") || !strcmp(name,"rtrim") || !strcmp(name,"replace") || !strcmp(name,"strpos") || !strcmp(name,"reverse") || !strcmp(name,"left") || !strcmp(name,"right") || !strcmp(name,"floor") || !strcmp(name,"ceil") || !strcmp(name,"ceiling") || !strcmp(name,"trunc") || !strcmp(name,"sign") || !strcmp(name,"mod"))){
            if(!strcmp(name,"extract")){
                if(list_length(f->args)!=2 || exprType(lsecond(f->args))!=DATEOID || !IsA(linitial(f->args),Const))cspark_pg_unsupported("DATE extraction requires fixed field literal and DATE input");
                name="date_extract";
            }
            if((!strcmp(name,"lower") || !strcmp(name,"upper")) && !lc_ctype_is_c(f->inputcollid))cspark_pg_unsupported("LOWER requires C character classification");
            if(!strcmp(name,"trunc") && f->funcresulttype==NUMERICOID && list_length(f->args)==2){
                Node *scale=lsecond(f->args);
                while(IsA(scale,RelabelType) || (IsA(scale,FuncExpr) && ((FuncExpr *)scale)->funcformat!=COERCE_EXPLICIT_CALL && list_length(((FuncExpr *)scale)->args)==1))
                    scale=IsA(scale,RelabelType)?(Node *)((RelabelType *)scale)->arg:linitial(((FuncExpr *)scale)->args);
                /* A validating Param is represented as NULL by owned_expr;
                 * never mistake that placeholder for a fixed NULL scale. */
                if(!IsA(scale,Const))cspark_pg_unsupported("DECIMAL TRUNC scale requires a fixed integer literal or NULL");
            }
            if(f->funcvariadic)cspark_pg_unsupported("variadic array function unsupported");
            List *args=NIL;ListCell *cell;
            foreach(cell,f->args){Node *arg=lfirst(cell);
                /* Variadic any text concatenation leaves literals UNKNOWN. */
                if((!strcmp(name,"concat") || !strcmp(name,"concat_ws")) && exprType(arg)==UNKNOWNOID){
                    arg=coerce_to_target_type(NULL,arg,UNKNOWNOID,TEXTOID,-1,COERCION_IMPLICIT,COERCE_IMPLICIT_CAST,-1);
                    if(!arg)cspark_pg_unsupported("CONCAT literal conversion failed");
                }
                args=lappend(args,arg);
            }
            out->kind=CSPARK_PG_SCALAR;out->value=(!strcmp(name,"round") && f->funcresulttype==FLOAT8OID && list_length(args)==1)?"round_even":name;children(out,args,owner,context,depth);return out;
        }
        if(!f->args)cspark_pg_unsupported("function call without cast argument unsupported");
        Oid source=exprType(linitial(f->args));int32 typmod=exprTypmod(node);
        if(list_length(f->args)==1 && ((f->funcid==F_TIMESTAMP_DATE && source==DATEOID && f->funcresulttype==TIMESTAMPOID) ||
            (f->funcid==F_DATE_TIMESTAMP && source==TIMESTAMPOID && f->funcresulttype==DATEOID))){
            out->kind=CSPARK_PG_CAST;children(out,f->args,owner,context,depth);return out;
        }
        if(f->funcformat==COERCE_EXPLICIT_CALL || get_func_namespace(f->funcid)!=PG_CATALOG_NAMESPACE ||
            (source!=INT2OID && source!=INT4OID && source!=INT8OID && source!=NUMERICOID && source!=FLOAT4OID && source!=FLOAT8OID) ||
            (f->funcresulttype!=INT2OID && f->funcresulttype!=INT4OID && f->funcresulttype!=INT8OID && f->funcresulttype!=NUMERICOID && f->funcresulttype!=FLOAT4OID && f->funcresulttype!=FLOAT8OID) ||
            (list_length(f->args)!=1 && !(f->funcresulttype==NUMERICOID && list_length(f->args)==2)))cspark_pg_unsupported(psprintf("function or explicit cast unsupported: %s source=%u target=%u args=%d form=%d",get_func_name(f->funcid),source,f->funcresulttype,list_length(f->args),f->funcformat));
        out->kind=(f->funcformat==COERCE_IMPLICIT_CAST && f->funcresulttype==NUMERICOID && typmod<0)?CSPARK_PG_NUMERIC_WIDEN:CSPARK_PG_CAST;
        if(f->funcresulttype==NUMERICOID && typmod>=VARHDRSZ){out->precision=((typmod-VARHDRSZ)>>16)&65535;out->scale=(typmod-VARHDRSZ)&2047;}
        if(context->native_query && f->funcresulttype==NUMERICOID && typmod>=VARHDRSZ &&
            IsA(linitial(f->args),Param) && ((Param *)linitial(f->args))->paramkind==PARAM_EXTERN && source==NUMERICOID){
            /* An explicit fixed numeric cast supplies this direct parameter's
             * public scale. Copy only the owned export node, never the cached Query. */
            Param *parameter=copyObject(linitial(f->args));parameter->paramtypmod=typmod;
            children(out,list_make1(parameter),owner,context,depth);
        }else children(out,list_make1(linitial(f->args)),owner,context,depth);
    }else if(IsA(node,Aggref)){
        Aggref *a=(Aggref *)node;char *name=get_func_name(a->aggfnoid);List *args=NIL;ListCell *cell;
        if(context->native_composition && context->native_aggregates)return native_aggregate_value(a,context);
        const bool regression_count=name && !strcmp(name,"regr_count");
        if(context->native_query && !owner && (a->aggdistinct || a->aggfilter || a->aggorder || a->aggkind!=AGGKIND_NORMAL || a->agglevelsup ||
            !name || (strcmp(name,"count") && strcmp(name,"sum") && strcmp(name,"min") && strcmp(name,"max") && strcmp(name,"avg"))))
            native_unsupported("unsupported_aggregate","native aggregates support plain COUNT/SUM/MIN/MAX/AVG");
        /* Spark BoolAnd/BoolOr are runtime-replaceable Min/Max. Keep PG's
         * binding identity through planning; only the owned description lowers. */
        if(name && !strcmp(name,"stddev"))name="stddev_samp";
        if(name && !strcmp(name,"variance"))name="var_samp";
        /* Spark RegrCount replaces itself with Count(left,right). Preserve
         * the original PG DOUBLE arguments and permission OID; lower only the
         * owned description, never the PG aggregate used for binding. */
        if(name && !strcmp(name,"regr_count")){
            if(a->aggstar || list_length(a->args)!=2)cspark_pg_unsupported("REGR_COUNT requires two arguments");
            name="count";
        }
        // PG has no MIN(uuid/bytea). ANY_VALUE supplies the polymorphic
        // candidate signature; native MIN is a valid non-NULL candidate.
        // Cardinality is independently counted before scalar consumption.
        const bool candidate_aggregate=name && !strcmp(name,"any_value") && (a->aggtype==UUIDOID || a->aggtype==BYTEAOID);
        if(candidate_aggregate)name="min";
        const bool boolean_aggregate=name && (!strcmp(name,"bool_and") || !strcmp(name,"every") || !strcmp(name,"bool_or"));
        if(boolean_aggregate)name=!strcmp(name,"bool_or")?"max":"min";
        if(get_func_namespace(a->aggfnoid)!=PG_CATALOG_NAMESPACE || !name ||
            (!pair_statistical_name(name) && strcmp(name,"stddev_samp") && strcmp(name,"var_samp") && strcmp(name,"var_pop") && strcmp(name,"stddev_pop") && strcmp(name,"avg") && strcmp(name,"sum") && strcmp(name,"count") && strcmp(name,"min") && strcmp(name,"max")) ||
            (a->aggdistinct && strcmp(name,"count") && !pair_statistical_name(name) && list_length(a->aggdistinct)!=1) || a->aggorder || a->aggsplit!=AGGSPLIT_SIMPLE)cspark_pg_unsupported("unsupported aggregate");
        foreach(cell,a->args)args=lappend(args,((TargetEntry *)lfirst(cell))->expr);
        if(a->aggstar){if(strcmp(name,"count") || args)cspark_pg_unsupported("invalid star aggregate");name="count_star";}
        else {Oid t;if(list_length(args)<1 || list_length(args)>10000 || (pair_statistical_name(name)?list_length(args)!=2:(strcmp(name,"count") && list_length(args)!=1)))cspark_pg_unsupported("aggregate requires supported expression arity");t=exprType(linitial(args));
            if((!strcmp(name,"sum") || !strcmp(name,"avg") || !strcmp(name,"stddev_samp") || !strcmp(name,"var_samp") || !strcmp(name,"var_pop") || !strcmp(name,"stddev_pop")) && t!=INT2OID && t!=INT4OID && t!=INT8OID && t!=NUMERICOID && t!=FLOAT4OID && t!=FLOAT8OID)cspark_pg_unsupported("SUM requires integer or DECIMAL input");
            if(boolean_aggregate && t!=BOOLOID)cspark_pg_unsupported("boolean aggregate requires BOOLEAN input");
            if((!strcmp(name,"min") || !strcmp(name,"max")) && !(boolean_aggregate && t==BOOLOID) && !(candidate_aggregate && (t==UUIDOID || t==BYTEAOID)) && t!=INT2OID && t!=INT4OID && t!=INT8OID && t!=NUMERICOID && t!=FLOAT4OID && t!=FLOAT8OID && t!=DATEOID && t!=TIMESTAMPOID && t!=TIMEOID && t!=TIMESTAMPTZOID && t!=TEXTOID)cspark_pg_unsupported("unsupported MIN/MAX type");}
        if(a->aggdistinct)name=psprintf("%s_distinct",name);
        if(a->aggfilter){name=psprintf("%s_filtered",name);args=lappend(args,a->aggfilter);}
        out->kind=CSPARK_PG_AGGREGATE;out->transition=a->aggtransno<0?0:(uint32)a->aggtransno+1;out->value=name;children(out,args,owner,context,depth);if(regression_count)regr_count_pair(out);
    }else if(IsA(node,CaseExpr)){
        CaseExpr *c=(CaseExpr *)node;List *args=NIL;ListCell *cell;Node *saved=context->case_argument;
        if(c->arg)context->case_argument=(Node *)c->arg;
        foreach(cell,c->args){CaseWhen *when=lfirst(cell);args=lappend(args,when->expr);args=lappend(args,when->result);}
        args=lappend(args,c->defresult);out->kind=CSPARK_PG_CASE;children(out,args,owner,context,depth);context->case_argument=saved;
    }else if(IsA(node,MinMaxExpr)){
        MinMaxExpr *m=(MinMaxExpr *)node;
        if(m->op!=IS_GREATEST && m->op!=IS_LEAST)cspark_pg_unsupported("unsupported extremum expression");
        if(m->minmaxtype==TEXTOID && !lc_collate_is_c(m->inputcollid))cspark_pg_unsupported("extremum text requires C collation");
        out->kind=CSPARK_PG_SCALAR;out->value=m->op==IS_GREATEST?"greatest":"least";children(out,m->args,owner,context,depth);
    }else if(IsA(node,CoalesceExpr)){out->kind=CSPARK_PG_COALESCE;children(out,((CoalesceExpr *)node)->args,owner,context,depth);
    }else if(IsA(node,RelabelType)){return owned_expr((Node *)((RelabelType *)node)->arg,owner,context,depth+1);
    }else if(IsA(node,WindowFunc)){
        if(context->native_composition)return native_window_value((WindowFunc *)node,context);
        WindowFunc *w=(WindowFunc *)node;char *name=get_func_name(w->winfnoid);List *arguments=w->args;
        const bool regression_count=w->winagg && name && !strcmp(name,"regr_count");
        if(name && !strcmp(name,"stddev"))name="stddev_samp";
        if(name && !strcmp(name,"variance"))name="var_samp";
        if(w->winagg && name && !strcmp(name,"regr_count")){
            if(w->winstar || list_length(w->args)!=2)cspark_pg_unsupported("window REGR_COUNT requires two arguments");
            name="count";
        }
        if(w->winagg && name && (!strcmp(name,"bool_and") || !strcmp(name,"every") || !strcmp(name,"bool_or"))){
            if(list_length(w->args)!=1 || exprType(linitial(w->args))!=BOOLOID)cspark_pg_unsupported("boolean window aggregate requires BOOLEAN input");
            name=!strcmp(name,"bool_or")?"max":"min";
        }
        if(!w->winagg && name && (!strcmp(name,"rank") || !strcmp(name,"dense_rank") || !strcmp(name,"row_number") || !strcmp(name,"percent_rank") || !strcmp(name,"cume_dist")) && get_func_namespace(w->winfnoid)==PG_CATALOG_NAMESPACE && !w->args && !w->aggfilter){
            out->kind=CSPARK_PG_WINDOW;out->relation=w->winref;out->value=name;return out;
        }
        if(!w->winagg && name && (!strcmp(name,"first_value") || !strcmp(name,"last_value") || !strcmp(name,"nth_value") || !strcmp(name,"ntile")) && get_func_namespace(w->winfnoid)==PG_CATALOG_NAMESPACE && !w->aggfilter && !w->runCondition && list_length(w->args)==(!strcmp(name,"nth_value")?2:1)){
            out->kind=CSPARK_PG_WINDOW;out->relation=w->winref;out->value=name;children(out,w->args,owner,context,depth);return out;
        }
        if(!w->winagg && name && (!strcmp(name,"lag") || !strcmp(name,"lead")) && get_func_namespace(w->winfnoid)==PG_CATALOG_NAMESPACE && !w->aggfilter && !w->runCondition && list_length(w->args)>=1 && list_length(w->args)<=3){
            out->kind=CSPARK_PG_WINDOW;out->relation=w->winref;out->value=name;children(out,w->args,owner,context,depth);return out;
        }
        if(!w->winagg || w->runCondition || get_func_namespace(w->winfnoid)!=PG_CATALOG_NAMESPACE || !name ||
            (!pair_statistical_name(name) && strcmp(name,"stddev_samp") && strcmp(name,"var_samp") && strcmp(name,"var_pop") && strcmp(name,"stddev_pop") && strcmp(name,"avg") && strcmp(name,"sum") && strcmp(name,"count") && strcmp(name,"min") && strcmp(name,"max")))cspark_pg_unsupported("unsupported whole-partition window function");
        if(w->winstar){if(strcmp(name,"count") || w->args)cspark_pg_unsupported("invalid star window aggregate");name="count_star";}
        else if(list_length(w->args)<1 || list_length(w->args)>10000 || (pair_statistical_name(name)?list_length(w->args)!=2:(strcmp(name,"count") && list_length(w->args)!=1)))cspark_pg_unsupported("window aggregate requires supported argument arity");
        if(w->aggfilter){
            ListCell *cell;List *guarded=NIL;
            if(exprType((Node *)w->aggfilter)!=BOOLOID)cspark_pg_unsupported("window FILTER requires BOOLEAN");
            if(w->winstar){
                name="count";
                arguments=list_make1(makeConst(INT4OID,-1,InvalidOid,sizeof(int32),Int32GetDatum(1),false,true));
            }
            /* Keep the original partition/frame. Only selected frame rows
             * evaluate this CASE; false/NULL predicates never evaluate the
             * argument. Fallible predicates use the existing deferred-frame
             * path even when the argument is a constant NULL. */
            foreach(cell,arguments){Node *value=lfirst(cell);
                CaseExpr *guard=makeNode(CaseExpr);CaseWhen *when=makeNode(CaseWhen);
                guard->casetype=exprType(value);guard->casecollid=exprCollation(value);guard->location=-1;
                when->expr=w->aggfilter;when->result=(Expr *)value;when->location=-1;
                guard->args=list_make1(when);guard->defresult=(Expr *)makeNullConst(exprType(value),exprTypmod(value),exprCollation(value));
                guarded=lappend(guarded,guard);
            }
            arguments=guarded;
        }
        out->kind=CSPARK_PG_WINDOW;out->relation=w->winref;out->value=name;children(out,arguments,owner,context,depth);if(regression_count)regr_count_pair(out);
    }
    else if(IsA(node,GroupingFunc)){
        GroupingFunc *g=(GroupingFunc *)node;StringInfoData keys;ListCell *cell;
        out->kind=CSPARK_PG_GROUPING;initStringInfo(&keys);
        foreach(cell,g->cols)appendStringInfo(&keys,"%d ",lfirst_int(cell));
        out->value=keys.data;
        if(!owner)children(out,g->args,owner,context,depth);
    }
    else cspark_pg_unsupported(psprintf("unsupported expression node tag=%d",(int)nodeTag(node)));
    /* PG can fold a typed inner projection to Const. Keep its declared
     * precision at that boundary, not just at the final RowDescription. */
    if(IsA(node,Const) && exprType(node)==NUMERICOID && exprTypmod(node)>=VARHDRSZ){
        int32 typmod=exprTypmod(node)-VARHDRSZ;CsparkPgExpr *cast=palloc0(sizeof(*cast));
        cast->kind=CSPARK_PG_CAST;cast->type=1;cast->precision=(typmod>>16)&65535;cast->scale=typmod&2047;
        cast->children=1;cast->args=palloc(sizeof(CsparkPgExpr *));cast->args[0]=out;return cast;
    }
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
                ((field.type==11 || field.type==12 || field.type==13) && attr->atttypmod!=-1 && attr->atttypmod!=6) ||
                (field.type==18 && attr->atttypmod!=(int32)((20<<16)+VARHDRSZ)) ||
                (field.type==1 && attr->atttypmod!=(int32)(((field.precision<<16)|field.scale)+VARHDRSZ)) ||
                strcmp(NameStr(attr->attname),field.name) || attr->attnotnull==field.nullable)cspark_pg_unsupported("foreign table mapping is stale or unsupported; refresh Schema before reprepare");
        }
    }PG_FINALLY();{if(relation)table_close(relation,AccessShareLock);cspark_pg_plan_free(binding);}PG_END_TRY();
}
static void get_bindings(List *rtable,List *seeds,PlanContext *context) {
    ListCell *cell;int index=0,count=0,i;const char *names[128],*unique_names[128];int unique_index[128],unique_count=0;Oid relids[128];
    void *volatile sources=NULL;uint64 phase_started;
    foreach(cell,rtable){RangeTblEntry *r=lfirst(cell);++index;
        if(index>=257)cspark_pg_unsupported("too many range table entries");
        if(r->rtekind==RTE_SUBQUERY || r->rtekind==RTE_CTE || r->rtekind==RTE_VALUES || r->rtekind==RTE_FUNCTION || r->rtekind==RTE_RESULT)continue;
        if(r->rtekind==RTE_JOIN){if(!supported_join(r->jointype))cspark_pg_unsupported("outer Join unsupported");continue;}
        if(r->rtekind!=RTE_RELATION || !cspark_pg_mapped(r->relid) || count>=128)cspark_pg_unsupported("business queries require only registered foreign sources");
        context->relation_ids[index]=count+1;context->aliases[count]=pstrdup(r->eref->aliasname);names[count]=cspark_pg_mapped_source(r->relid);relids[count++]=r->relid;
    }
    context->sources=count;if(!count){if(seeds)cspark_pg_unsupported("unexpected source bindings");return;}
    if(seeds){
        if(list_length(seeds)!=count)cspark_pg_unsupported("cached source description count mismatch");
        for(i=0;i<count;++i){Node *seed=list_nth(seeds,i);
            if(!IsA(seed,String))cspark_pg_unsupported("invalid cached source description");
            context->bindings[i]=strVal(seed);verify_mapping(relids[i],context->bindings[i]);
        }
        return;
    }
    for(i=0;i<count;++i){int j;for(j=0;j<unique_count;++j)if(!strcmp(names[i],unique_names[j]))break;
        if(j==unique_count)unique_names[unique_count++]=names[i];unique_index[i]=j;}
    phase_started=cspark_pg_phase_clock();sources=cspark_pg_read_sources(unique_names,unique_count);
    cspark_pg_phase_record("bindings_read_context",phase_started);phase_started=cspark_pg_phase_clock();
    PG_TRY();{
        if(cspark_pg_context_count(sources)!=(uint32_t)unique_count)cspark_pg_unsupported("read context source count mismatch");
        for(i=0;i<count;++i){const char *wire=cspark_pg_context_binding(sources,unique_index[i]);
            if(!wire)cspark_pg_unsupported("missing read context source");context->bindings[i]=pstrdup(wire);verify_mapping(relids[i],wire);
        }
        cspark_pg_phase_record("bindings_verify_mapping",phase_started);
    }PG_FINALLY();{cspark_pg_context_free(sources);}PG_END_TRY();
}
/* Query-local indexes never escape their scope. Only real relation bindings
 * enter the flat owned graph, in deterministic depth-first order. */
static QueryScope *cte_scope(QueryScope *scope,RangeTblEntry *r) {
    ListCell *cell;
    if(r->self_reference)cspark_pg_unsupported("recursive CTE reference unsupported");
    for(Index level=0;level<r->ctelevelsup;++level){scope=scope->parent;if(!scope)cspark_pg_unsupported("invalid CTE scope level");}
    foreach(cell,scope->ctes){QueryScope *body=lfirst(cell);if(!strcmp(body->cte_name,r->ctename))return body;}
    cspark_pg_unsupported(psprintf("unbound CTE scope: %s at level %u",r->ctename,r->ctelevelsup));return NULL;
}
static QueryScope *query_scope(Query *query,QueryScope *parent,int depth) {
    QueryScope *scope;ListCell *cell;int index=0;
    if(depth>=64 || list_length(query->rtable)>256 || list_length(query->cteList)>256)cspark_pg_unsupported("query scope limits");
    scope=palloc0(sizeof(*scope));scope->query=query;scope->parent=parent;
    foreach(cell,query->cteList){CommonTableExpr *cte=lfirst(cell);QueryScope *body;
        if(cte->cterecursive || !IsA(cte->ctequery,Query))cspark_pg_unsupported("invalid retained CTE");
        body=query_scope((Query *)cte->ctequery,scope,depth+1);body->cte_name=cte->ctename;body->native_materialized=cte->ctematerialized==CTEMaterializeAlways || (cte->ctematerialized==CTEMaterializeDefault && cte->cterefcount>1);scope->ctes=lappend(scope->ctes,body);
    }
    foreach(cell,query->rtable){RangeTblEntry *r=lfirst(cell);++index;
        if(r->rtekind==RTE_SUBQUERY)scope->children[index]=query_scope(r->subquery,scope,depth+1);
        else if(r->rtekind==RTE_CTE)scope->children[index]=cte_scope(scope,r);
        else if(r->rtekind==RTE_FUNCTION){
            if(list_length(r->functions)!=1)cspark_pg_unsupported("ROWS FROM zip requires owned multi-generator semantics");
            (void)integer_series_call(linitial_node(RangeTblFunction,r->functions));
        }else if(r->rtekind!=RTE_RELATION && r->rtekind!=RTE_JOIN && r->rtekind!=RTE_VALUES)cspark_pg_unsupported("unsupported query source kind");
    }
    return scope;
}
static void scope_relations(QueryScope *scope,List **relations,List **seen) {
    ListCell *cell;int index=0;
    check_stack_depth();if(list_member_ptr(*seen,scope))return;
    if(list_length(*seen)>=10000)cspark_pg_unsupported("query scope graph limit");*seen=lappend(*seen,scope);
    foreach(cell,scope->ctes)scope_relations(lfirst(cell),relations,seen);
    foreach(cell,scope->native_sublinks)scope_relations(((NativeSubLinkScope *)lfirst(cell))->scope,relations,seen);
    foreach(cell,scope->query->rtable){RangeTblEntry *r=lfirst(cell);++index;
        if(r->rtekind==RTE_RELATION){*relations=lappend(*relations,r);scope->relation_ids[index]=list_length(*relations);}
        else if(scope->children[index])scope_relations(scope->children[index],relations,seen);
    }
}
static void scope_bindings(QueryScope *scope,PlanContext *context) {
    List *relations=NIL,*seen=NIL;scope_relations(scope,&relations,&seen);
    get_bindings(relations,NIL,context);context->scope=scope;
}
static void query_bindings(Query *query,PlanContext *context) {scope_bindings(query_scope(query,NULL,0),context);}

/* Child result signatures are fixed first. Refresh outer Vars by position,
 * before re-resolving operators/casts, rather than by display names. */
typedef struct NativeOutputDeclaration {Oid type;int32 typmod;Oid collation;} NativeOutputDeclaration;
static NativeOutputDeclaration native_output_declaration(Query *query,TargetEntry *target){
    if(!target || target->resjunk)cspark_pg_unsupported("invalid derived field reference");
    if(query->setOperations){SetOperationStmt *set=(SetOperationStmt *)query->setOperations;int column=target->resno-1;
        if(column<0 || column>=list_length(set->colTypes))cspark_pg_unsupported("invalid derived set field reference");
        NativeOutputDeclaration result={list_nth_oid(set->colTypes,column),list_nth_int(set->colTypmods,column),list_nth_oid(set->colCollations,column)};return result;}
    NativeOutputDeclaration result={exprType((Node *)target->expr),exprTypmod((Node *)target->expr),exprCollation((Node *)target->expr)};return result;
}
static Node *refresh_derived_var(Node *node,void *opaque) {
    QueryScope *scope=opaque;Query *query=scope->query;
    if(!node || IsA(node,Query))return node;
    if(IsA(node,Var)){
        Var *v=copyObject((Var *)node);QueryScope *binding=scope;
        /* Correlated Vars keep their lexical identity, but use the converted
         * field type of that same ancestor binding. No expression is pulled
         * across a query boundary and varlevelsup/varno/attno remain unchanged. */
        for(unsigned level=0;level<v->varlevelsup;++level){if(!binding->parent)cspark_pg_unsupported("outer derived binding scope");binding=binding->parent;}
        query=binding->query;
        if(v->varno>0 && v->varno<=list_length(query->rtable)){
            RangeTblEntry *r=rt_fetch(v->varno,query->rtable);
            if(r->rtekind==RTE_VALUES){
                if(v->varattno<=0 || v->varattno>list_length(r->coltypes))cspark_pg_unsupported("invalid VALUES column");
                v->vartype=list_nth_oid(r->coltypes,v->varattno-1);v->vartypmod=list_nth_int(r->coltypmods,v->varattno-1);v->varcollid=list_nth_oid(r->colcollations,v->varattno-1);
            }else if(binding->children[v->varno]){Query *child=binding->children[v->varno]->query;
                NativeOutputDeclaration declaration=native_output_declaration(child,get_tle_by_resno(child->targetList,v->varattno));
                v->vartype=declaration.type;v->vartypmod=declaration.typmod;v->varcollid=declaration.collation;
            }
        }
        return (Node *)v;
    }
    return expression_tree_mutator(node,refresh_derived_var,opaque);
}
static CsparkPgExpr *combine(CsparkPgExpr *left,CsparkPgExpr *right) {
    CsparkPgExpr *result;if(!left)return right;if(!right)return left;result=palloc0(sizeof(*result));result->kind=CSPARK_PG_AND;result->type=2;result->children=2;
    result->args=palloc(sizeof(CsparkPgExpr *)*2);result->args[0]=left;result->args[1]=right;return result;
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
    planned->externalFunctionChecks=list_concat_unique_oid(planned->externalFunctionChecks,list_copy(q->externalFunctionChecks));
    add_function_dependencies(planned,planned->externalFunctionChecks);
    return planned;
}
typedef struct ExplicitCastMark {TypeCast *cast;NodeTag kind;int location;Node *group_expression;SelectStmt *select;int stmt_location,stmt_len;} ExplicitCastMark;
typedef struct ExplicitCastContext {List *casts;uint32 entries,select_depth;int stmt_location,stmt_len;} ExplicitCastContext;
static int explicit_cast_location(Node *node) {
    if(IsA(node,OpExpr) || IsA(node,DistinctExpr) || IsA(node,NullIfExpr))return ((OpExpr *)node)->location;
    if(IsA(node,FuncExpr))return ((FuncExpr *)node)->location;
    if(IsA(node,Aggref))return ((Aggref *)node)->location;
    if(IsA(node,WindowFunc))return ((WindowFunc *)node)->location;
    if(IsA(node,GroupingFunc))return ((GroupingFunc *)node)->location;
    if(IsA(node,Var))return ((Var *)node)->location;
    if(IsA(node,CaseExpr))return ((CaseExpr *)node)->location;
    if(IsA(node,CoalesceExpr))return ((CoalesceExpr *)node)->location;
    if(IsA(node,MinMaxExpr))return ((MinMaxExpr *)node)->location;
    return -1;
}
static void explicit_group_marks(Node *node,SelectStmt *select,ExplicitCastContext *context,unsigned depth) {
    ListCell *cell;if(!node)return;check_stack_depth();
    if(depth>=64 || ++context->entries>100000)cspark_pg_unsupported("explicit group source limits");
    if(IsA(node,GroupingSet)){foreach(cell,((GroupingSet *)node)->content)explicit_group_marks(lfirst(cell),select,context,depth+1);return;}
    if(IsA(node,List)){foreach(cell,(List *)node)explicit_group_marks(lfirst(cell),select,context,depth+1);return;}
    if(IsA(node,RowExpr) && ((RowExpr *)node)->row_format==COERCE_IMPLICIT_CAST){foreach(cell,((RowExpr *)node)->args)explicit_group_marks(lfirst(cell),select,context,depth+1);return;}
    ExplicitCastMark *mark=palloc0(sizeof(*mark));mark->kind=T_Invalid;mark->location=-1;mark->group_expression=node;mark->select=select;
    mark->stmt_location=context->stmt_location;mark->stmt_len=context->stmt_len;context->casts=lappend(context->casts,mark);
}
static bool explicit_integer_casts(Node *node,void *opaque) {
    ExplicitCastContext *context=opaque;
    if(!node)return false;check_stack_depth();
    if(++context->entries>100000)cspark_pg_unsupported("explicit cast source limits");
    if(IsA(node,SelectStmt)){
        ListCell *cell;bool result;++context->select_depth;
        foreach(cell,((SelectStmt *)node)->groupClause)explicit_group_marks(lfirst(cell),(SelectStmt *)node,context,0);
        result=raw_expression_tree_walker(node,explicit_integer_casts,opaque);--context->select_depth;return result;
    }
    if(IsA(node,PrepareStmt))return explicit_integer_casts(((PrepareStmt *)node)->query,opaque);
    if(IsA(node,DeclareCursorStmt))return explicit_integer_casts(((DeclareCursorStmt *)node)->query,opaque);
    if(IsA(node,ExplainStmt))return explicit_integer_casts(((ExplainStmt *)node)->query,opaque);
    if(IsA(node,TypeCast)){
        TypeCast *cast=(TypeCast *)node;int location=-1;NodeTag kind=T_Invalid;
        if(IsA(cast->arg,A_Expr) && ((A_Expr *)cast->arg)->kind==AEXPR_OP){location=((A_Expr *)cast->arg)->location;kind=T_OpExpr;}
        else if(IsA(cast->arg,ColumnRef)){location=((ColumnRef *)cast->arg)->location;kind=T_Var;}
        else if(IsA(cast->arg,FuncCall)){location=((FuncCall *)cast->arg)->location;kind=T_FuncExpr;}
        else if(IsA(cast->arg,CaseExpr)){location=((CaseExpr *)cast->arg)->location;kind=T_CaseExpr;}
        if(location>=0){ExplicitCastMark *mark=palloc0(sizeof(*mark));mark->cast=cast;mark->location=location;mark->kind=kind;context->casts=lappend(context->casts,mark);}
    }
    return raw_expression_tree_walker(node,explicit_integer_casts,opaque);
}
static List *query_explicit_integer_casts(ParseState *pstate) {
    ExplicitCastContext context={NIL,0,0,0,0};ListCell *cell;
    if(!pstate->p_sourcetext)return NIL;
    foreach(cell,raw_parser(pstate->p_sourcetext,RAW_PARSE_DEFAULT)){
        RawStmt *raw=lfirst(cell);Node *statement=raw->stmt;context.stmt_location=raw->stmt_location;context.stmt_len=raw->stmt_len;
        if(IsA(statement,SelectStmt) || IsA(statement,InsertStmt) || IsA(statement,PrepareStmt) || IsA(statement,DeclareCursorStmt) || IsA(statement,ExplainStmt))explicit_integer_casts(statement,&context);
    }
    return context.casts;
}
typedef struct NormalizeContext {ParseState *pstate;Query *query;Node *case_argument;QueryScope *scope;bool join_coercions;List *explicit_casts;List *value_rows;} NormalizeContext;
static Node *restore_explicit_integer_cast(Node *mapped,Node *original,NormalizeContext *context) {
    ListCell *cell;const int location=explicit_cast_location(original);Oid original_type;
    if(location<0)return mapped;original_type=exprType(original);
    if(original_type!=INT2OID && original_type!=INT4OID && original_type!=INT8OID)return mapped;
    foreach(cell,context->explicit_casts){ExplicitCastMark *mark=lfirst(cell);TypeCast *cast=mark->cast;Oid target;int32 typmod;
        if(!cast)continue;
        const bool function=IsA(original,FuncExpr) || IsA(original,Aggref) || IsA(original,WindowFunc) || IsA(original,CoalesceExpr) || IsA(original,MinMaxExpr) || IsA(original,NullIfExpr);
        if(mark->location!=location || (mark->kind!=nodeTag(original) && !(mark->kind==T_FuncExpr && function)))continue;
        typenameTypeIdAndMod(context->pstate,cast->typeName,&target,&typmod);
        if(target!=original_type || typmod!=-1)continue;
        /* Match token locations, never exprLocation's shared leftmost child.
         * An implicit NUMERIC bridge keeps an identity cast alive through PG
         * planning when the owned aggregate type changes only in the adapter. */
        Node *argument=mapped;
        if(exprType(argument)==target)argument=coerce_to_target_type(context->pstate,argument,target,NUMERICOID,-1,COERCION_IMPLICIT,COERCE_IMPLICIT_CAST,cast->location);
        if(!argument)cspark_pg_unsupported("cannot preserve explicit integer cast");
        Node *result=coerce_to_target_type(context->pstate,argument,exprType(argument),target,typmod,COERCION_EXPLICIT,COERCE_EXPLICIT_CAST,cast->location);
        if(!result)cspark_pg_unsupported("cannot restore explicit integer cast");return result;
    }
    return mapped;
}
static Node *normalize_numeric(Node *node,void *opaque) {
    NormalizeContext *context=opaque;ParseState *pstate=context->pstate;Node *result;ListCell *cell;
    if(!node)return NULL;
    if(list_member_ptr(context->value_rows,node))return copyObject(node);
    if(IsA(node,Query))return node; /* Each nested query is converted with its own binding scope. */
    if(cspark_pg_integer_series(node))return copyObject(node); /* Preserve the PG-bound INTEGER/BIGINT overload. */
    if(IsA(node,Var)){
        Var *var=(Var *)node;
        if(!var->varlevelsup && var->varno>0 && var->varno<=list_length(context->query->rtable) &&
           rt_fetch(var->varno,context->query->rtable)->rtekind==RTE_JOIN){
            /* PG's analyzed join aliases already own USING/NATURAL output
             * order, coercions and FULL JOIN COALESCE. Expand before owned
             * typing, just as PG does before planning. The PG helper also
             * preserves nullingrels across nested outer joins. */
            bool saved=context->join_coercions;Node *expanded;
            context->join_coercions=true;
            expanded=normalize_numeric(flatten_join_alias_vars(NULL,context->query,node),opaque);
            context->join_coercions=saved;return restore_explicit_integer_cast(expanded,node,context);
        }
        return restore_explicit_integer_cast(refresh_derived_var(node,context->scope),node,context);
    }
    if(IsA(node,JoinExpr) && ((JoinExpr *)node)->usingClause){
        JoinExpr *join=copyObject((JoinExpr *)node);bool saved=context->join_coercions;
        join->larg=normalize_numeric(join->larg,opaque);join->rarg=normalize_numeric(join->rarg,opaque);
        context->join_coercions=true;join->quals=normalize_numeric(join->quals,opaque);
        context->join_coercions=saved;return (Node *)join;
    }
    if(IsA(node,CaseTestExpr) && context->case_argument){
        CaseTestExpr *test=copyObject((CaseTestExpr *)node);
        test->typeId=exprType(context->case_argument);test->typeMod=exprTypmod(context->case_argument);test->collation=exprCollation(context->case_argument);
        return (Node *)test;
    }
    if(IsA(node,CaseExpr)){
        CaseExpr *c=copyObject((CaseExpr *)node);Node *saved=context->case_argument;
        c->arg=(Expr *)normalize_numeric((Node *)c->arg,opaque);context->case_argument=(Node *)c->arg;
        foreach(cell,c->args){CaseWhen *when=lfirst(cell);
            when->expr=(Expr *)normalize_numeric((Node *)when->expr,opaque);when->result=(Expr *)normalize_numeric((Node *)when->result,opaque);
        }
        c->defresult=(Expr *)normalize_numeric((Node *)c->defresult,opaque);context->case_argument=saved;result=(Node *)c;
    }else result=expression_tree_mutator(node,normalize_numeric,opaque);
    /* USING's implicit common-type coercions precede owned child typing.
     * A derived division/AVG may now be DOUBLE: let the equality/COALESCE
     * below choose the new common type instead of casting it back to integer.
     * Explicit user CASTs and ordinary ON expressions retain their targets. */
    if(context->join_coercions && IsA(result,RelabelType) &&
       ((RelabelType *)result)->relabelformat==COERCE_IMPLICIT_CAST &&
       exprType((Node *)((RelabelType *)result)->arg)!=exprType((Node *)((RelabelType *)node)->arg))
        return (Node *)((RelabelType *)result)->arg;
    if(context->join_coercions && IsA(result,FuncExpr) &&
       ((FuncExpr *)result)->funcformat==COERCE_IMPLICIT_CAST && list_length(((FuncExpr *)result)->args)==1 &&
       exprType(linitial(((FuncExpr *)result)->args))!=exprType(linitial(((FuncExpr *)node)->args)))
        return linitial(((FuncExpr *)result)->args);
    if(IsA(result,OpExpr) || IsA(result,DistinctExpr) || IsA(result,NullIfExpr)){
        OpExpr *op=(OpExpr *)result;char *name=get_opname(op->opno);List *args=op->args;
        if(get_func_namespace(op->opfuncid)!=PG_CATALOG_NAMESPACE)return result;
        if(name && !strcmp(name,"/") && list_length(args)==2){
            List *converted=NIL;foreach(cell,args){Node *arg=lfirst(cell);Oid t=exprType(arg);
                if(t!=INT2OID && t!=INT4OID && t!=INT8OID && t!=NUMERICOID && t!=FLOAT4OID && t!=FLOAT8OID)return result;
                converted=lappend(converted,coerce_to_target_type(pstate,arg,t,FLOAT8OID,-1,COERCION_IMPLICIT,COERCE_IMPLICIT_CAST,-1));}
            args=converted;
        }
        if(name && (list_length(args)==1 || list_length(args)==2)){
            Node *mapped=(Node *)make_op(pstate,list_make1(makeString(name)),list_length(args)==2?linitial(args):NULL,list_length(args)==2?lsecond(args):linitial(args),NULL,op->location);
            if(IsA(result,DistinctExpr))NodeSetTag(mapped,T_DistinctExpr);
            if(IsA(result,NullIfExpr)){NodeSetTag(mapped,T_NullIfExpr);((OpExpr *)mapped)->opresulttype=exprType(linitial(args));((OpExpr *)mapped)->opcollid=exprCollation(linitial(args));((OpExpr *)mapped)->inputcollid=op->inputcollid;}
            /* make_op leaves collation assignment to the parser caller. The
             * planner may fold text comparisons after CTE expansion. */
            assign_expr_collations(pstate,mapped);
            return restore_explicit_integer_cast(mapped,node,context);
        }
    }else if(IsA(result,Aggref)){
        Aggref *a=(Aggref *)result,*old=(Aggref *)node;List *args=NIL;bool changed=false;ListCell *before;
        forboth(cell,a->args,before,old->args){TargetEntry *entry=lfirst(cell),*original=lfirst(before);args=lappend(args,entry->expr);changed|=exprType((Node *)entry->expr)!=exprType((Node *)original->expr);}
        /* DISTINCT planning may project arguments below the aggregate. Put
         * the FILTER guard inside each multi-count/pair-statistical argument before that move.
         * The owned whitelist has no volatile/side-effecting predicates. */
        if(a->aggfilter && list_length(a->args)>=2 && get_func_namespace(a->aggfnoid)==PG_CATALOG_NAMESPACE && (!strcmp(get_func_name(a->aggfnoid),"count") || !strcmp(get_func_name(a->aggfnoid),"regr_count") || pair_statistical_name(get_func_name(a->aggfnoid)))){
            args=NIL;
            foreach(cell,a->args){TargetEntry *entry=lfirst_node(TargetEntry,cell);Node *value=(Node *)entry->expr;
                CaseExpr *guard=makeNode(CaseExpr);CaseWhen *when=makeNode(CaseWhen);
                guard->casetype=exprType(value);guard->casecollid=exprCollation(value);guard->location=-1;
                when->expr=copyObject(a->aggfilter);when->result=entry->expr;when->location=-1;
                guard->args=list_make1(when);guard->defresult=(Expr *)makeNullConst(exprType(value),exprTypmod(value),exprCollation(value));
                entry->expr=(Expr *)guard;args=lappend(args,guard);
            }
            a->aggfilter=NULL;
        }
        if(changed && !a->aggorder && !a->aggfilter && !a->aggstar){
            List *name=list_make2(makeString("pg_catalog"),makeString(get_func_name(a->aggfnoid)));
            FuncCall *call=makeFuncCall(name,NIL,COERCE_EXPLICIT_CALL,a->location);call->agg_distinct=old->aggdistinct!=NIL;
            return restore_explicit_integer_cast((Node *)ParseFuncOrColumn(pstate,name,args,NULL,call,false,a->location),node,context);
        }
    }else if(IsA(result,WindowFunc)){
        WindowFunc *w=(WindowFunc *)result,*old=(WindowFunc *)node;ListCell *before;bool changed=false;Oid types[1];
        forboth(cell,w->args,before,old->args)changed|=exprType(lfirst(cell))!=exprType(lfirst(before));
        if(changed && !w->winagg && w->winfnoid==F_NTILE){
            Node *argument=linitial(w->args);
            argument=coerce_to_target_type(pstate,argument,exprType(argument),INT4OID,-1,COERCION_EXPLICIT,COERCE_EXPLICIT_CAST,-1);
            if(!argument)cspark_pg_unsupported("NTILE bucket conversion to INTEGER");
            w->args=list_make1(argument);
        }
        if(changed && !w->winagg && get_func_namespace(w->winfnoid)==PG_CATALOG_NAMESPACE &&
           (!strcmp(get_func_name(w->winfnoid),"lag") || !strcmp(get_func_name(w->winfnoid),"lead"))){
            List *values=list_make1(linitial(w->args));Oid common;
            if(list_length(w->args)==3)values=lappend(values,lthird(w->args));
            common=select_common_type(pstate,values,"LAG/LEAD",NULL);
            linitial(w->args)=coerce_to_common_type(pstate,linitial(w->args),common,"LAG/LEAD");
            if(list_length(w->args)==3)lthird(w->args)=coerce_to_common_type(pstate,lthird(w->args),common,"LAG/LEAD");
            w->wintype=common;
        }
        if(changed && !w->winagg && get_func_namespace(w->winfnoid)==PG_CATALOG_NAMESPACE &&
           (!strcmp(get_func_name(w->winfnoid),"first_value") || !strcmp(get_func_name(w->winfnoid),"last_value") || !strcmp(get_func_name(w->winfnoid),"nth_value")))w->wintype=exprType(linitial(w->args));
        if(changed && list_length(w->args)==1 && w->winagg){
            types[0]=exprType(linitial(w->args));w->winfnoid=LookupFuncName(list_make2(makeString("pg_catalog"),makeString(get_func_name(old->winfnoid))),1,types,false);
            w->wintype=get_func_rettype(w->winfnoid);
        }
    }else if(IsA(result,FuncExpr)){
        FuncExpr *f=(FuncExpr *)result,*old=(FuncExpr *)node;
        /* Canonicalize only PG's built-in DATE overload. Original function
         * identity was captured before this rewrite for Portal ACL checks. */
        if(f->funcformat==COERCE_EXPLICIT_CALL && get_func_namespace(f->funcid)==PG_CATALOG_NAMESPACE &&
           !strcmp(get_func_name(f->funcid),"date_part") && list_length(f->args)==2 &&
           exprType(linitial(f->args))==TEXTOID && exprType(lsecond(f->args))==DATEOID){
            List *name=list_make2(makeString("pg_catalog"),makeString("extract"));
            FuncCall *call=makeFuncCall(name,NIL,COERCE_EXPLICIT_CALL,f->location);
            Node *extract=ParseFuncOrColumn(pstate,name,f->args,NULL,call,false,f->location);
            Node *mapped=coerce_to_target_type(pstate,extract,exprType(extract),FLOAT8OID,-1,COERCION_EXPLICIT,COERCE_EXPLICIT_CAST,-1);
            if(!mapped)cspark_pg_unsupported("cannot preserve DATE_PART result type");
            return mapped;
        }
        if(f->funcformat==COERCE_EXPLICIT_CALL && get_func_namespace(f->funcid)==PG_CATALOG_NAMESPACE &&
           !strcmp(get_func_name(f->funcid),"abs") && list_length(f->args)==1 && exprType(linitial(f->args))!=exprType(linitial(old->args))){
            Oid type=exprType(linitial(f->args));f->funcid=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("abs")),1,&type,false);
            f->funcresulttype=get_func_rettype(f->funcid);
        }
        /* ROUND(NUMERIC, INTEGER) has no PG DOUBLE overload. Keep its PG
         * signature valid when adopted division/AVG typing yields DOUBLE;
         * the existing NUMERIC_WIDEN descriptor removes this frontend-only
         * coercion when the owned converter infers the actual result. */
        if(f->funcformat==COERCE_EXPLICIT_CALL && get_func_namespace(f->funcid)==PG_CATALOG_NAMESPACE && !strcmp(get_func_name(f->funcid),"round")){
            ListCell *before;
            forboth(cell,f->args,before,old->args){Node *arg=lfirst(cell),*original=lfirst(before);
                if(exprType(arg)!=exprType(original)){
                    Node *mapped=coerce_to_target_type(pstate,arg,exprType(arg),exprType(original),exprTypmod(original),COERCION_EXPLICIT,COERCE_IMPLICIT_CAST,-1);
                    if(!mapped)cspark_pg_unsupported("cannot preserve ROUND frontend signature");lfirst(cell)=mapped;
                }
            }
        }
        /* Re-resolve a real cast when semantic conversion changes its input;
         * never keep the old cast function with an incompatible argument. */
        if(f->funcformat!=COERCE_EXPLICIT_CALL && f->args && exprType(linitial(f->args))!=exprType(linitial(old->args))){
            Node *arg=linitial(f->args);Node *mapped=coerce_to_target_type(pstate,arg,exprType(arg),f->funcresulttype,exprTypmod(result),COERCION_EXPLICIT,f->funcformat,-1);
            if(!mapped)cspark_pg_unsupported("cannot resolve converted cast argument");return mapped;
        }
    }else if(IsA(result,CaseExpr)){
        CaseExpr *c=(CaseExpr *)result;List *values=list_make1(c->defresult);
        foreach(cell,c->args)values=lappend(values,((CaseWhen *)lfirst(cell))->result);
        c->casetype=select_common_type(pstate,values,"CASE",NULL);
        foreach(cell,c->args){CaseWhen *w=lfirst(cell);w->result=(Expr *)coerce_to_common_type(pstate,(Node *)w->result,c->casetype,"CASE");}
        c->defresult=(Expr *)coerce_to_common_type(pstate,(Node *)c->defresult,c->casetype,"CASE");
    }else if(IsA(result,MinMaxExpr)){
        MinMaxExpr *m=(MinMaxExpr *)result;const char *name=m->op==IS_GREATEST?"GREATEST":"LEAST";
        m->minmaxtype=select_common_type(pstate,m->args,name,NULL);
        foreach(cell,m->args)lfirst(cell)=coerce_to_common_type(pstate,lfirst(cell),m->minmaxtype,name);
    }else if(IsA(result,CoalesceExpr)){
        CoalesceExpr *c=(CoalesceExpr *)result;c->coalescetype=select_common_type(pstate,c->args,"COALESCE",NULL);
        foreach(cell,c->args)lfirst(cell)=coerce_to_common_type(pstate,lfirst(cell),c->coalescetype,"COALESCE");
    }
    return restore_explicit_integer_cast(result,node,context);
}
/* Compare canonical grouping domains without frontend-only identity bridges. */
static Node *group_comparison_expression(Node *node,void *unused) {
    Node *result;if(!node)return NULL;(void)unused;
    result=expression_tree_mutator(node,group_comparison_expression,NULL);result=strip_implicit_coercions(result);
    if(IsA(result,FuncExpr)){FuncExpr *cast=(FuncExpr *)result;
        if(cast->funcformat==COERCE_EXPLICIT_CAST && list_length(cast->args)==1 &&
           (cast->funcresulttype==INT2OID || cast->funcresulttype==INT4OID || cast->funcresulttype==INT8OID)){
            Node *argument=strip_implicit_coercions(linitial(cast->args));
            if(exprType(argument)==cast->funcresulttype)return argument;
        }
    }
    return result;
}
static bool ungrouped_converted_var(Node *node,void *opaque) {
    List *groups=opaque;ListCell *cell;if(!node)return false;
    foreach(cell,groups)if(equal(node,lfirst(cell)))return false;
    if(IsA(node,Aggref))return false;
    if(IsA(node,GroupingFunc) && ((GroupingFunc *)node)->agglevelsup==0){
        ListCell *arg;foreach(arg,((GroupingFunc *)node)->args){bool matched=false;
            foreach(cell,groups)if(equal(lfirst(arg),lfirst(cell))){matched=true;break;}
            if(!matched)ereport(ERROR,(errcode(ERRCODE_GROUPING_ERROR),errmsg("GROUPING argument differs from converted grouping domain")));
        }
        return false;
    }
    if(IsA(node,Var))return ((Var *)node)->varlevelsup==0;
    if(IsA(node,Query))return false;
    return expression_tree_walker(node,ungrouped_converted_var,opaque);
}
static int raw_expression_location(Node *node) {
    if(!node)return -1;
    while(IsA(node,TypeCast))node=((TypeCast *)node)->arg;
    if(IsA(node,A_Expr))return ((A_Expr *)node)->location;
    if(IsA(node,ColumnRef))return ((ColumnRef *)node)->location;
    if(IsA(node,FuncCall))return ((FuncCall *)node)->location;
    if(IsA(node,CaseExpr))return ((CaseExpr *)node)->location;
    if(IsA(node,GroupingFunc))return ((GroupingFunc *)node)->location;
    return -1;
}
static bool raw_select_matches(SelectStmt *select,List *targets) {
    ListCell *raw_cell,*target_cell;
    foreach(raw_cell,select->targetList){ResTarget *raw=lfirst(raw_cell);int location=raw_expression_location(raw->val);
        if(location<0)continue;
        foreach(target_cell,targets){TargetEntry *target=lfirst(target_cell);
            if(explicit_cast_location((Node *)target->expr)==location)return true;
        }
    }
    return false;
}
static bool raw_group_integer_cast(Node *node,void *opaque) {
    NormalizeContext *context=opaque;if(!node)return false;
    if(IsA(node,TypeCast)){Oid target;int32 typmod;
        typenameTypeIdAndMod(context->pstate,((TypeCast *)node)->typeName,&target,&typmod);
        if(target==INT2OID || target==INT4OID || target==INT8OID)return true;
    }
    return raw_expression_tree_walker(node,raw_group_integer_cast,opaque);
}
/* Detect only casts whose grouping domain may have been deduplicated by PG. */
static bool group_casts_need_preservation(QueryScope *scope,List *targets,NormalizeContext *context) {
    ListCell *cell,*group_cell,*target_cell;bool changed=false;
    if(!scope->query->groupClause)return false;
    foreach(group_cell,scope->query->groupClause){SortGroupClause *group=lfirst(group_cell);
        foreach(target_cell,targets){TargetEntry *target=lfirst(target_cell);
            if(target->ressortgroupref==group->tleSortGroupRef &&
               !equal(group_comparison_expression((Node *)target->expr,NULL),group_comparison_expression(normalize_numeric((Node *)target->expr,context),NULL)))changed=true;
        }
    }
    if(!changed)return false;
    foreach(cell,context->explicit_casts){ExplicitCastMark *mark=lfirst(cell);
        if(mark->group_expression && raw_select_matches(mark->select,targets) &&
           raw_group_integer_cast(mark->group_expression,context))
            return true;
        if(!mark->cast)continue;
        foreach(group_cell,scope->query->groupClause){SortGroupClause *group=lfirst(group_cell);
            foreach(target_cell,targets){TargetEntry *target=lfirst(target_cell);
                if(target->ressortgroupref==group->tleSortGroupRef && explicit_cast_location((Node *)target->expr)==mark->location){
                    Oid type;int32 typmod;typenameTypeIdAndMod(context->pstate,mark->cast->typeName,&type,&typmod);
                    if(type==INT2OID || type==INT4OID || type==INT8OID)
                        return true;
                }
            }
        }
    }
    return false;
}
/* PG17.4 parse_clause.c::markRelsAsNulledBy records the nullable side
 * and every nested join output. The parser's Var builder consumes this map. */
static void group_mark_nulling(ParseState *state,Node *node,Index join,unsigned depth) {
    Index index;check_stack_depth();if(depth>=64)cspark_pg_unsupported("group join nulling depth");
    if(IsA(node,RangeTblRef))index=((RangeTblRef *)node)->rtindex;
    else if(IsA(node,JoinExpr)){JoinExpr *nested=(JoinExpr *)node;
        group_mark_nulling(state,nested->larg,join,depth+1);group_mark_nulling(state,nested->rarg,join,depth+1);index=nested->rtindex;
    }else{cspark_pg_unsupported("group join nulling shape");return;}
    if(!index || index>(Index)list_length(state->p_nullingrels))cspark_pg_unsupported("group join nulling identity");
    ListCell *slot=list_nth_cell(state->p_nullingrels,index-1);lfirst(slot)=bms_add_member(lfirst(slot),join);
}
static List *group_from_namespace(ParseState *state,Node *node,ParseNamespaceItem **items,unsigned depth) {
    ListCell *cell;List *names=NIL;check_stack_depth();if(!node || depth>=64)cspark_pg_unsupported("group FROM namespace depth");
    if(IsA(node,FromExpr)){foreach(cell,((FromExpr *)node)->fromlist)names=list_concat(names,group_from_namespace(state,lfirst(cell),items,depth+1));return names;}
    if(IsA(node,RangeTblRef)){Index index=((RangeTblRef *)node)->rtindex;
        if(!index || index>(Index)list_length(state->p_rtable) || !items[index])cspark_pg_unsupported("group range namespace identity");
        items[index]->p_rel_visible=true;items[index]->p_cols_visible=true;return list_make1(items[index]);
    }
    if(!IsA(node,JoinExpr))cspark_pg_unsupported("group FROM namespace shape");
    JoinExpr *join=(JoinExpr *)node;Index index=join->rtindex;
    if(!index || index>(Index)list_length(state->p_rtable) || !items[index])cspark_pg_unsupported("group join namespace identity");
    List *left_names=group_from_namespace(state,join->larg,items,depth+1),*right_names=group_from_namespace(state,join->rarg,items,depth+1);
    names=list_concat(list_copy(left_names),right_names);
    list_nth_cell(state->p_joinexprs,index-1)->ptr_value=join;
    if(join->jointype==JOIN_LEFT || join->jointype==JOIN_FULL)group_mark_nulling(state,join->rarg,index,0);
    if(join->jointype==JOIN_RIGHT || join->jointype==JOIN_FULL)group_mark_nulling(state,join->larg,index,0);
    /* Semantic correlation joins have no user-visible output namespace.
     * INNER here only combines the original comma-separated FROM inputs. */
    if(!join->alias && !items[index]->p_names->colnames && !strcmp(items[index]->p_names->aliasname,"__semantic_join"))
        return join->jointype==JOIN_LEFT?left_names:names;
    if(join->join_using_alias){ParseNamespaceItem *using=palloc(sizeof(*using));*using=*items[index];using->p_names=join->join_using_alias;
        using->p_rel_visible=true;using->p_cols_visible=true;names=lappend(names,using);
    }
    /* A JOIN alias hides its inputs; otherwise only their qualified names
     * remain visible. Merged columns are exposed once through the join. */
    if(join->alias)names=NIL;else foreach(cell,names)((ParseNamespaceItem *)lfirst(cell))->p_cols_visible=false;
    items[index]->p_rel_visible=join->alias!=NULL;items[index]->p_cols_visible=true;
    return lappend(names,items[index]);
}
/* Recreate only the local name binding for raw GROUP BY expressions. PG has
 * already bound/authorized the Query; no SQL is executed or relation replanned.
 * Match PG17.4 parse_relation.c namespace columns, including dropped slots.
 * JOIN output Vars are expanded by the existing PG flatten_join_alias_vars
 * normalization, retaining USING coercion/COALESCE and outer nulling sets. */
static ParseState *group_scope_parse_state(QueryScope *scope,NormalizeContext *context) {
    ParseState *state=make_parsestate(NULL);ListCell *cell;int index=0;ParseNamespaceItem *items[257]={0};
    state->p_sourcetext=context->pstate->p_sourcetext;
    state->p_paramref_hook=context->pstate->p_paramref_hook;state->p_coerce_param_hook=context->pstate->p_coerce_param_hook;state->p_ref_hook_state=context->pstate->p_ref_hook_state;
    state->p_rtable=scope->query->rtable;state->p_rteperminfos=scope->query->rteperminfos;
    for(int level=1;level<=64;++level)if(contain_vars_of_level((Node *)scope->query,level))cspark_pg_unsupported("correlated grouping casts require preserved outer namespace");
    foreach(cell,state->p_rtable){RangeTblEntry *r=lfirst(cell);List *names=NIL,*vars=NIL;ListCell *value;ParseNamespaceItem *item;int column=0;++index;
        state->p_nullingrels=lappend(state->p_nullingrels,NULL);state->p_joinexprs=lappend(state->p_joinexprs,NULL);
        if(!r->inFromCl)continue;
        expandRTE(r,index,0,-1,true,&names,&vars);
        if(list_length(names)!=list_length(r->eref->colnames) || list_length(vars)!=list_length(names))cspark_pg_unsupported("grouping scope column dimensions");
        item=palloc0(sizeof(*item));item->p_names=r->eref;item->p_rte=r;item->p_rtindex=index;
        if(r->perminfoindex)item->p_perminfo=getRTEPermissionInfo(state->p_rteperminfos,r);
        item->p_nscolumns=palloc0(sizeof(ParseNamespaceColumn)*list_length(vars));
        foreach(value,vars){Node *node=lfirst(value);ParseNamespaceColumn *field=&item->p_nscolumns[column++];
            if(!IsA(node,Var))continue;
            Var *var=(Var *)node;field->p_varno=var->varno;field->p_varattno=var->varattno;
            field->p_vartype=var->vartype;field->p_vartypmod=var->vartypmod;field->p_varcollid=var->varcollid;
            field->p_varnosyn=var->varnosyn;field->p_varattnosyn=var->varattnosyn;
        }
        item->p_rel_visible=true;item->p_cols_visible=true;item->p_lateral_ok=true;items[index]=item;
    }
    state->p_namespace=group_from_namespace(state,(Node *)scope->query->jointree,items,0);
    return state;
}
typedef struct GroupClauseBinding {NormalizeContext *context;ParseState *state;List *values;} GroupClauseBinding;
static Node *group_clause_proxy(ParseState *state,ParamRef *parameter) {
    GroupClauseBinding *binding=state->p_ref_hook_state;
    if(parameter->number<=0 || parameter->number>list_length(binding->values))cspark_pg_unsupported("group expression binding identity");
    return copyObject(list_nth(binding->values,parameter->number-1));
}
/* Let PG rebuild its own grouping-set structure from typed expression leaves.
 * Synthetic ParamRefs are parser-only references to already bound expressions;
 * they never become runtime parameters or cross the owned-plan boundary. */
static Node *bind_group_clause(Node *node,GroupClauseBinding *binding,unsigned depth) {
    ListCell *cell;if(!node)return NULL;check_stack_depth();
    if(depth>=64)cspark_pg_unsupported("group clause binding depth");
    if(IsA(node,List)){List *result=NIL;foreach(cell,(List *)node)result=lappend(result,bind_group_clause(lfirst(cell),binding,depth+1));return (Node *)result;}
    if(IsA(node,GroupingSet)){GroupingSet *result=(GroupingSet *)copyObject(node);result->content=(List *)bind_group_clause((Node *)result->content,binding,depth+1);return (Node *)result;}
    if(IsA(node,RowExpr) && ((RowExpr *)node)->row_format==COERCE_IMPLICIT_CAST){RowExpr *result=(RowExpr *)copyObject(node);result->args=(List *)bind_group_clause((Node *)result->args,binding,depth+1);return (Node *)result;}
    if(IsA(node,A_Const))return copyObject(node); /* PG retains SQL92 ordinals. */
    if(IsA(node,ColumnRef)){ColumnRef *column=(ColumnRef *)node;
        if(list_length(column->fields)==1 && IsA(linitial(column->fields),String) &&
           !colNameToVar(binding->state,strVal(linitial(column->fields)),true,column->location))return copyObject(node); /* output alias */
    }
    Node *bound=transformExpr(binding->state,copyObject(node),EXPR_KIND_GROUP_BY);
    binding->values=lappend(binding->values,normalize_numeric(bound,binding->context));
    if(list_length(binding->values)>10000)cspark_pg_unsupported("group expression binding budget");
    ParamRef *proxy=makeNode(ParamRef);proxy->number=list_length(binding->values);proxy->location=exprLocation(node);return (Node *)proxy;
}
static void retain_group_targets(Query *query) {
    Bitmapset *used=NULL;ListCell *cell,*key;List *targets=NIL;int resno=0;
    foreach(cell,query->groupClause)used=bms_add_member(used,((SortGroupClause *)lfirst(cell))->tleSortGroupRef);
    foreach(cell,query->sortClause)used=bms_add_member(used,((SortGroupClause *)lfirst(cell))->tleSortGroupRef);
    foreach(cell,query->distinctClause)used=bms_add_member(used,((SortGroupClause *)lfirst(cell))->tleSortGroupRef);
    foreach(cell,query->windowClause){WindowClause *window=lfirst(cell);
        foreach(key,window->partitionClause)used=bms_add_member(used,((SortGroupClause *)lfirst(key))->tleSortGroupRef);
        foreach(key,window->orderClause)used=bms_add_member(used,((SortGroupClause *)lfirst(key))->tleSortGroupRef);
    }
    foreach(cell,query->targetList){TargetEntry *target=lfirst(cell);
        if(target->resjunk && target->ressortgroupref && !bms_is_member(target->ressortgroupref,used))continue;
        target->resno=++resno;targets=lappend(targets,target);
    }
    query->targetList=targets;bms_free(used);
}
static bool validate_grouping_arguments(Node *node,void *opaque) {
    List *groups=opaque;ListCell *arg,*key;if(!node || IsA(node,Query))return false;
    if(IsA(node,GroupingFunc) && ((GroupingFunc *)node)->agglevelsup==0){
        List *refs=NIL;
        foreach(arg,((GroupingFunc *)node)->args){TargetEntry *matched=NULL;Node *value=group_comparison_expression(lfirst(arg),NULL);
            foreach(key,groups){TargetEntry *entry=lfirst(key);if(equal(value,entry->expr)){matched=entry;break;}}
            if(!matched)ereport(ERROR,(errcode(ERRCODE_GROUPING_ERROR),errmsg("GROUPING argument differs from converted grouping domain")));
            refs=lappend_int(refs,matched->ressortgroupref);
        }
        ((GroupingFunc *)node)->refs=refs;
    }
    return expression_tree_walker(node,validate_grouping_arguments,opaque);
}
static void validate_grouping_domains(Query *query) {
    List *groups=NIL;ListCell *group,*target;if(!query->groupClause)return;
    foreach(group,query->groupClause)foreach(target,query->targetList){TargetEntry *entry=lfirst(target);
        if(entry->ressortgroupref==((SortGroupClause *)lfirst(group))->tleSortGroupRef){TargetEntry *key=copyObject(entry);key->expr=(Expr *)group_comparison_expression((Node *)entry->expr,NULL);groups=lappend(groups,key);break;}
    }
    query_tree_walker(query,validate_grouping_arguments,groups,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES);
}
static Node *ordinary_grouping_zero(Node *node,void *unused) {
    if(!node || IsA(node,Query))return node;(void)unused;
    if(IsA(node,GroupingFunc) && ((GroupingFunc *)node)->agglevelsup==0)
        return (Node *)makeConst(INT4OID,-1,InvalidOid,sizeof(int32),Int32GetDatum(0),false,true);
    return expression_tree_mutator(node,ordinary_grouping_zero,NULL);
}
static bool raw_group_subquery(Node *node,void *unused) {
    if(!node)return false;(void)unused;
    if(IsA(node,SubLink) || IsA(node,Query))return true;
    return raw_expression_tree_walker(node,raw_group_subquery,NULL);
}
typedef struct GroupBindingWitness {List *groups;unsigned depth;} GroupBindingWitness;
static Node *group_binding_witness(Node *node,void *opaque){
    GroupBindingWitness *context=opaque;ListCell *cell;if(!node)return NULL;check_stack_depth();
    if(context->depth>64)cspark_pg_unsupported("group binding witness depth");
    if(IsA(node,Query)){Node *result;++context->depth;result=(Node *)query_tree_mutator((Query *)node,group_binding_witness,context,0);--context->depth;return result;}
    if(context->depth){
        Node *value=group_comparison_expression(node,NULL);
        foreach(cell,context->groups){Node *group=copyObject(lfirst(cell));IncrementVarSublevelsUp(group,context->depth,0);
            if(equal(value,group))return (Node *)makeNullConst(exprType(node),exprTypmod(node),exprCollation(node));
        }
    }
    return expression_tree_mutator(node,group_binding_witness,context);
}
/* PG can deduplicate an identity CAST with an uncast SELECT expression. Restore
 * the actual GROUP BY domain after owned typing, retaining output casts/aliases. */
static void reconcile_group_casts(QueryScope *scope,List *original_targets,NormalizeContext *context) {
    ListCell *source_cell,*group_cell,*target_cell;Query *query=scope->query;bool changed=false;
    if(!query->groupClause)return;
    const bool normalized_casts=group_casts_need_preservation(scope,original_targets,context);
    if(scope->parent && !normalized_casts)return;
    if(!normalized_casts)return;
    SelectStmt *source=NULL;
    foreach(source_cell,context->explicit_casts){ExplicitCastMark *mark=lfirst(source_cell);
        if(mark->group_expression && raw_select_matches(mark->select,original_targets)){
            if(source && source!=mark->select)cspark_pg_unsupported("ambiguous raw grouping scope");source=mark->select;
        }
    }
    if(!source)cspark_pg_unsupported("missing raw grouping scope");
    if(raw_group_subquery((Node *)source->groupClause,NULL))
        cspark_pg_unsupported("grouping casts with group subqueries require preserved binding");
    NormalizeContext local=*context;ParseState *binding=scope->parent?group_scope_parse_state(scope,context):context->pstate;
    local.pstate=binding;GroupClauseBinding leaves={&local,binding,NIL};
    List *raw=(List *)bind_group_clause((Node *)source->groupClause,&leaves,0);
    ParseState state=*binding;state.p_next_resno=list_length(query->targetList)+1;state.p_paramref_hook=group_clause_proxy;state.p_coerce_param_hook=NULL;state.p_ref_hook_state=&leaves;
    query->groupClause=transformGroupClause(&state,raw,&query->groupingSets,&query->targetList,query->sortClause,EXPR_KIND_GROUP_BY,false);
    retain_group_targets(query);changed=true;
    /* Raw grouping restoration can separate an identity output cast from its
     * input. Reuse PG's scope-aware grouping check, including correlated Vars
     * inside SubLinks, against those restored domains. */
    {GroupBindingWitness witness={NIL,0};ListCell *key;
        foreach(key,query->groupClause){TargetEntry *entry=get_sortgroupclause_tle(lfirst(key),query->targetList);witness.groups=lappend(witness.groups,group_comparison_expression((Node *)entry->expr,NULL));}
        Query *checked=query_tree_mutator(query,group_binding_witness,&witness,0);parseCheckAggregates(binding,checked);
    }
    if(changed || normalized_casts){List *groups=NIL;
        foreach(group_cell,query->groupClause){SortGroupClause *group=lfirst(group_cell);foreach(target_cell,query->targetList){TargetEntry *entry=lfirst(target_cell);if(entry->ressortgroupref==group->tleSortGroupRef){groups=lappend(groups,group_comparison_expression((Node *)entry->expr,NULL));break;}}}
        foreach(target_cell,query->targetList){TargetEntry *entry=lfirst(target_cell);if(ungrouped_converted_var(group_comparison_expression((Node *)entry->expr,NULL),groups))
            ereport(ERROR,(errcode(ERRCODE_GROUPING_ERROR),errmsg("selected expression differs from explicit grouped cast after numeric typing")));}
        if(ungrouped_converted_var(group_comparison_expression(query->havingQual,NULL),groups))
            ereport(ERROR,(errcode(ERRCODE_GROUPING_ERROR),errmsg("HAVING expression differs from converted grouping domain")));
    }
}
/* Reconcile PG's set-operation metadata after children have been typed by the
 * shared converter. Coercions remain above each branch (not below its LIMIT). */
static List *union_targets(Node *node,Query *query,int depth) {
    SetOperationStmt *set;List *left,*right,*outputs=NIL;ListCell *lc,*rc;
    if(depth>=64)cspark_pg_unsupported("UNION ALL nesting limit");
    if(IsA(node,RangeTblRef)) {
        RangeTblEntry *r=rt_fetch(((RangeTblRef *)node)->rtindex,query->rtable);ListCell *cell;
        if(r->rtekind!=RTE_SUBQUERY)cspark_pg_unsupported("UNION ALL branch source");
        foreach(cell,r->subquery->targetList){TargetEntry *target=lfirst(cell);if(!target->resjunk)outputs=lappend(outputs,target);}
        return outputs;
    }
    if(!IsA(node,SetOperationStmt))cspark_pg_unsupported("invalid set operation");set=(SetOperationStmt *)node;
    if((set->op!=SETOP_UNION && set->op!=SETOP_INTERSECT && set->op!=SETOP_EXCEPT) || (set->op==SETOP_UNION && set->all && set->groupClauses))cspark_pg_unsupported("unsupported set operation");
    left=union_targets(set->larg,query,depth+1);right=union_targets(set->rarg,query,depth+1);
    if(!left || list_length(left)!=list_length(right))cspark_pg_unsupported("UNION ALL branch width");
    if((!set->all || set->op!=SETOP_UNION) && list_length(set->groupClauses)!=list_length(left))cspark_pg_unsupported("UNION distinct key width");
    set->colTypes=NIL;set->colTypmods=NIL;set->colCollations=NIL;
    forboth(lc,left,rc,right) {
        TargetEntry *l=lfirst(lc),*r=lfirst(rc);CsparkPgField a={0},b={0},common={0};CsparkPgError error;Oid oid,collation=InvalidOid;int32 tm=-1;
        a.type=owned_type(exprType((Node *)l->expr));b.type=owned_type(exprType((Node *)r->expr));
        if(a.type==1){int32 mod=exprTypmod((Node *)l->expr)-VARHDRSZ;if(mod<0)cspark_pg_unsupported("UNION ALL branch lacks fixed NUMERIC type");a.precision=(mod>>16)&65535;a.scale=mod&2047;}
        if(b.type==1){int32 mod=exprTypmod((Node *)r->expr)-VARHDRSZ;if(mod<0)cspark_pg_unsupported("UNION ALL branch lacks fixed NUMERIC type");b.precision=(mod>>16)&65535;b.scale=mod&2047;}
        if(!cspark_pg_union_type(&a,&b,&common,&error))cspark_pg_abi_error(&error);
        oid=cspark_pg_output_type(common.type);if(common.type==1)tm=((common.precision<<16)|common.scale)+VARHDRSZ;
        if(common.type==3)collation=C_COLLATION_OID;
        if(!set->all || set->op!=SETOP_UNION){SortGroupClause *key=list_nth(set->groupClauses,list_length(outputs));Oid lt,eq;
            get_sort_group_operators(oid,true,true,false,&lt,&eq,NULL,&key->hashable);key->eqop=eq;key->sortop=lt;
        }
        set->colTypes=lappend_oid(set->colTypes,oid);set->colTypmods=lappend_int(set->colTypmods,tm);set->colCollations=lappend_oid(set->colCollations,collation);
        outputs=lappend(outputs,makeTargetEntry((Expr *)makeNullConst(oid,tm,collation),list_length(outputs)+1,l->resname,false));
    }
    return outputs;
}
/* Read-only lexical frames bind CTE ownership for source safety checks.
 * They generate no plan and follow the same ctelevelsup/name ownership as PG. */
typedef struct CorrelationScope {Query *query;const struct CorrelationScope *parent;unsigned depth;} CorrelationScope;
static bool correlation_cte(const CorrelationScope *scope,RangeTblEntry *r,CorrelationScope *body) {
    ListCell *cell;if(r->self_reference)return false;
    for(Index level=0;level<r->ctelevelsup;++level){scope=scope->parent;if(!scope)return false;}
    foreach(cell,scope->query->cteList){CommonTableExpr *cte=lfirst(cell);
        if(!strcmp(cte->ctename,r->ctename) && !cte->cterecursive && IsA(cte->ctequery,Query)){
            *body=(CorrelationScope){(Query *)cte->ctequery,scope,scope->depth+1};return body->depth<64;
        }
    }
    return false;
}
typedef struct CorrelationSafetyMemo {List *safe,*active;unsigned entries;} CorrelationSafetyMemo;
typedef struct CorrelationSafety {const CorrelationScope *scope;CorrelationSafetyMemo *memo;} CorrelationSafety;
/* Prove integer-leaf range widening or an exact finite NUMERIC literal
 * inside its DECIMAL grid, without executing a cast or catching errors. */
static bool exact_decimal_cast(FuncExpr *function) {
    if(function->funcid!=F_NUMERIC_NUMERIC_INT4 || function->funcformat==COERCE_EXPLICIT_CALL || list_length(function->args)!=2)return false;
    Node *argument=linitial(function->args),*target=lsecond(function->args);Oid source=NUMERICOID;
    if(IsA(argument,FuncExpr)){FuncExpr *widen=(FuncExpr *)argument;
        if(list_length(widen->args)!=1 || widen->funcformat==COERCE_EXPLICIT_CALL)return false;
        source=widen->funcid==F_NUMERIC_INT2?INT2OID:widen->funcid==F_NUMERIC_INT4?INT4OID:widen->funcid==F_NUMERIC_INT8?INT8OID:InvalidOid;
        if(!OidIsValid(source))return false;argument=linitial(widen->args);
    }
    if(!IsA(target,Const) || exprType(argument)!=source)return false;Const *modifier=(Const *)target;
    if(modifier->consttype!=INT4OID || modifier->constisnull)return false;
    int32 typmod=DatumGetInt32(modifier->constvalue);if(typmod<VARHDRSZ)return false;typmod-=VARHDRSZ;
    int precision=(typmod>>16)&65535,scale=typmod&2047;
    if(precision<1 || precision>38 || scale>precision || (typmod&65535)!=scale)return false;
    /* Integer fields and external parameters fit exactly when the decimal
     * integer domain covers their complete signed range. Do not skip a
     * possibly failing expression hidden beneath the integer conversion. */
    if(source!=NUMERICOID && (IsA(argument,Var) || (IsA(argument,Param) && ((Param *)argument)->paramkind==PARAM_EXTERN))){
        int digits=source==INT2OID?5:source==INT4OID?10:19;return precision-scale>=digits;
    }
    if(!IsA(argument,Const))return false;Const *value=(Const *)argument;
    if(value->constisnull)return true;
    Datum formatted=source==INT2OID?DirectFunctionCall1(int2out,value->constvalue):source==INT4OID?DirectFunctionCall1(int4out,value->constvalue):source==INT8OID?DirectFunctionCall1(int8out,value->constvalue):DirectFunctionCall1(numeric_out,value->constvalue);
    const char *text=DatumGetCString(formatted),*start=text,*dot=NULL,*end;
    if(*start=='-' || *start=='+')++start;end=start+strlen(start);if(start==end)return false;
    for(const char *c=start;c<end;++c){if(*c=='.'){if(dot)return false;dot=c;}else if(*c<'0' || *c>'9')return false;}
    const char *integer_end=dot?dot:end;while(start<integer_end && *start=='0')++start;
    if(integer_end-start>precision-scale)return false;
    if(dot){while(end>dot+1 && end[-1]=='0')--end;if(end-dot-1>scale)return false;}
    return true;
}
static bool exact_integer_literal_cast(FuncExpr *cast) {
    if(list_length(cast->args)!=1 || cast->funcformat==COERCE_EXPLICIT_CALL || !IsA(linitial(cast->args),Const))return false;
    Const *value=linitial_node(Const,cast->args);Oid from=value->consttype,to=cast->funcresulttype;
    bool builtin=(from==INT4OID && to==INT2OID && cast->funcid==F_INT2_INT4) ||
        (from==INT8OID && to==INT2OID && cast->funcid==F_INT2_INT8) ||
        (from==INT8OID && to==INT4OID && cast->funcid==F_INT4_INT8);
    if(!builtin)return false;if(value->constisnull)return true;
    int64 number=from==INT4OID?DatumGetInt32(value->constvalue):DatumGetInt64(value->constvalue);
    return to==INT2OID?(number>=PG_INT16_MIN && number<=PG_INT16_MAX):(number>=PG_INT32_MIN && number<=PG_INT32_MAX);
}
/* Exact integer-to-NUMERIC operands sum within 20 digits. */
static bool exact_integer_numeric_add(OpExpr *op) {
    if(op->opresulttype!=NUMERICOID || list_length(op->args)!=2 || get_func_namespace(get_opcode(op->opno))!=PG_CATALOG_NAMESPACE)return false;
    char *name=get_opname(op->opno);if(!name || strcmp(name,"+"))return false;ListCell *cell;
    foreach(cell,op->args){Node *arg=lfirst(cell);if(!IsA(arg,FuncExpr))return false;FuncExpr *cast=(FuncExpr *)arg;
        if(cast->funcformat==COERCE_EXPLICIT_CALL || list_length(cast->args)!=1)return false;
        Oid from=exprType(linitial(cast->args));if(!((from==INT2OID && cast->funcid==F_NUMERIC_INT2) || (from==INT4OID && cast->funcid==F_NUMERIC_INT4) || (from==INT8OID && cast->funcid==F_NUMERIC_INT8)))return false;
    }return true;
}
static bool unsafe_grouped_expression(Node *node,void *opaque) {
    CorrelationSafety *safety=opaque;ListCell *cell;if(!node)return false;check_stack_depth();
    if(++safety->memo->entries>100000)return true;
    if(IsA(node,Query)){Query *query=(Query *)node;
        if(list_member_ptr(safety->memo->safe,query))return false;
        if(list_member_ptr(safety->memo->active,query))return true;
        CorrelationScope frame={query,safety->scope->query==query?safety->scope->parent:safety->scope,0};frame.depth=frame.parent?frame.parent->depth+1:0;
        if(frame.depth>=64 || query->commandType!=CMD_SELECT || query->hasRecursive || query->hasModifyingCTE || query->rowMarks || query->setOperations || query->limitCount || query->limitOffset)return true;
        CorrelationSafety local={&frame,safety->memo};safety->memo->active=lappend(safety->memo->active,query);bool unsafe=false;
        foreach(cell,query->rtable){RangeTblEntry *r=lfirst(cell);
            if(r->rtekind==RTE_RELATION || r->rtekind==RTE_JOIN)continue;
            if(r->rtekind==RTE_SUBQUERY && !r->lateral && !r->security_barrier)continue;
            /* query_tree_walker checks every VALUES cell below. Lateral
             * sources still require a separate evaluation contract. */
            if(r->rtekind==RTE_VALUES && !r->lateral)continue;
            if(r->rtekind==RTE_CTE){CorrelationScope body;
                if(correlation_cte(&frame,r,&body)){CorrelationSafety cte={&body,safety->memo};if(!unsafe_grouped_expression((Node *)body.query,&cte))continue;}
            }
            unsafe=true;break;
        }
        if(!unsafe)unsafe=query_tree_walker(query,unsafe_grouped_expression,&local,0);
        safety->memo->active=list_delete_ptr(safety->memo->active,query);if(!unsafe)safety->memo->safe=lappend(safety->memo->safe,query);return unsafe;
    }
    if(IsA(node,CommonTableExpr)){CommonTableExpr *cte=(CommonTableExpr *)node;
        return cte->cterecursive || !IsA(cte->ctequery,Query) || unsafe_grouped_expression(cte->ctequery,safety);
    }
    if(IsA(node,WindowFunc)){WindowFunc *function=(WindowFunc *)node;char *name=get_func_name(function->winfnoid);bool frame=false;
        foreach(cell,safety->scope->query->windowClause){WindowClause *window=lfirst(cell);if(window->winref==function->winref && window->frameOptions==FRAMEOPTION_DEFAULTS && !window->startOffset && !window->endOffset)frame=true;}
        return !frame || function->winagg || function->args || function->aggfilter || function->runCondition || get_func_namespace(function->winfnoid)!=PG_CATALOG_NAMESPACE || !name || (strcmp(name,"row_number") && strcmp(name,"rank"));
    }
    if(IsA(node,WindowClause)){WindowClause *window=(WindowClause *)node;return window->frameOptions!=FRAMEOPTION_DEFAULTS || window->startOffset || window->endOffset;}
    if(IsA(node,Var) || IsA(node,Const) || IsA(node,CaseTestExpr) || IsA(node,SortGroupClause))return false;
    if(IsA(node,Param))return ((Param *)node)->paramkind!=PARAM_EXTERN;
    if(IsA(node,Aggref)){Aggref *agg=(Aggref *)node;char *name=get_func_name(agg->aggfnoid);
        if(agg->agglevelsup || get_func_namespace(agg->aggfnoid)!=PG_CATALOG_NAMESPACE || !name ||
           (strcmp(name,"count") && strcmp(name,"min") && strcmp(name,"max")))return true;
    }else if(IsA(node,OpExpr) || IsA(node,DistinctExpr) || IsA(node,NullIfExpr)){OpExpr *op=(OpExpr *)node;char *name=get_opname(op->opno);
        if(get_func_namespace(get_opcode(op->opno))!=PG_CATALOG_NAMESPACE || !name ||
           (strcmp(name,"=") && strcmp(name,"<>") && strcmp(name,"<") && strcmp(name,"<=") && strcmp(name,">") && strcmp(name,">=") && !exact_integer_numeric_add(op)))return true;
    }else if(IsA(node,FuncExpr)){FuncExpr *func=(FuncExpr *)node;Oid from;
        if(exact_decimal_cast(func) || exact_integer_literal_cast(func))return false;
        if(get_func_namespace(func->funcid)!=PG_CATALOG_NAMESPACE || list_length(func->args)!=1 || func->funcformat==COERCE_EXPLICIT_CALL)return true;
        from=exprType(linitial(func->args));
        const bool integer_numeric=func->funcresulttype==NUMERICOID &&
            ((from==INT2OID && func->funcid==F_NUMERIC_INT2) || (from==INT4OID && func->funcid==F_NUMERIC_INT4) || (from==INT8OID && func->funcid==F_NUMERIC_INT8));
        // Every public signed integer fits unconstrained NUMERIC exactly.
        // A following typmod/narrowing cast must prove its own safety.
        if(!integer_numeric && !((from==INT2OID && (func->funcresulttype==INT4OID || func->funcresulttype==INT8OID)) || (from==INT4OID && func->funcresulttype==INT8OID)))return true;
    }else if(IsA(node,RelabelType)){RelabelType *cast=(RelabelType *)node;
        if(exprType((Node *)cast->arg)!=cast->resulttype || exprTypmod((Node *)cast->arg)!=cast->resulttypmod)return true;
    }else if(IsA(node,GroupingFunc)){if(((GroupingFunc *)node)->agglevelsup)return true;
    }else if(!IsA(node,List) && !IsA(node,TargetEntry) && !IsA(node,BoolExpr) && !IsA(node,BooleanTest) &&
             !IsA(node,NullTest) && !IsA(node,CoalesceExpr) && !IsA(node,CaseExpr) && !IsA(node,CaseWhen) &&
             !IsA(node,MinMaxExpr) && !IsA(node,FromExpr) && !IsA(node,JoinExpr) && !IsA(node,RangeTblRef))return true;
    return expression_tree_walker(node,unsafe_grouped_expression,safety);
}
static bool unsafe_grouped_rhs(Node *node,const CorrelationScope *scope) {
    CorrelationSafetyMemo memo={NIL,NIL,0};CorrelationSafety safety={scope,&memo};return unsafe_grouped_expression(node,&safety);
}
typedef struct GroupCorrelationCheck {Query *query;List *keys;} GroupCorrelationCheck;
/* Remove structural barriers only in a private safety proof. Every original
 * expression remains subject to the existing totality/ACL/type checks. */
static Node *domain_safety_copy(Node *node,void *opaque) {
    bool *safe=opaque;if(!node)return NULL;check_stack_depth();
    if(IsA(node,Query)){Query *q=copyObject((Query *)node);
        if(q->groupingSets || q->hasSubLinks || q->hasTargetSRFs || q->hasRecursive || q->hasModifyingCTE || q->rowMarks || q->hasRowSecurity)*safe=false;
        if((q->limitCount && !integer_series_fixed_argument(q->limitCount)) || (q->limitOffset && !integer_series_fixed_argument(q->limitOffset)))*safe=false;
        q->limitCount=NULL;q->limitOffset=NULL;q->setOperations=NULL;
        return (Node *)query_tree_mutator(q,domain_safety_copy,safe,QTW_DONT_COPY_QUERY);
    }
    if(IsA(node,WindowFunc) && !((WindowFunc *)node)->winagg){
        WindowFunc *window=(WindowFunc *)node;char *name=get_func_name(window->winfnoid);
        if(!window->args && get_func_namespace(window->winfnoid)==PG_CATALOG_NAMESPACE && name &&
           (!strcmp(name,"row_number") || !strcmp(name,"rank") || !strcmp(name,"dense_rank") || !strcmp(name,"percent_rank") || !strcmp(name,"cume_dist")))
            return (Node *)makeNullConst(window->wintype,-1,window->wincollid);
        *safe=false;return (Node *)makeNullConst(window->wintype,-1,window->wincollid);
    }
    if(IsA(node,WindowFunc) && ((WindowFunc *)node)->winagg){
        WindowFunc *window=(WindowFunc *)node;Aggref *aggregate=makeNode(Aggref);
        aggregate->aggfnoid=window->winfnoid;aggregate->aggtype=window->wintype;aggregate->aggkind='n';aggregate->aggsplit=AGGSPLIT_SIMPLE;
        ListCell *cell;foreach(cell,window->args)aggregate->args=lappend(aggregate->args,makeTargetEntry((Expr *)domain_safety_copy(lfirst(cell),safe),list_length(aggregate->args)+1,NULL,false));
        aggregate->aggfilter=(Expr *)domain_safety_copy((Node *)window->aggfilter,safe);return (Node *)aggregate;
    }
    return expression_tree_mutator(node,domain_safety_copy,opaque);
}
static bool contains_scalar_guard(Node *node,void *unused) {
    (void)unused;if(!node)return false;
    if(IsA(node,FuncExpr)){FuncExpr *function=(FuncExpr *)node;char *name=get_func_name(function->funcid);
        if(name && (!strcmp(name,"cspark_scalar_value") || !strcmp(name,"cspark_slice_bounds") || !strcmp(name,"cspark_deferred_error")) && get_func_namespace(function->funcid)==PG_CATALOG_NAMESPACE)return true;
    }
    return expression_tree_walker(node,contains_scalar_guard,NULL);
}
/* Resolve every VALUES column before its Vars are rebound. PG owns the
 * original common type; the shared converter retains precision after numeric
 * operators change type. No inferred public type depends on one chosen row. */
static void normalize_values(NormalizeContext *normalization){
    QueryScope *scope=normalization->scope;ListCell *rte_cell,*row_cell;PlanContext context;CsparkPgGraph graph;CsparkPgOperator placeholder;
    memset(&context,0,sizeof(context));context.validating=true;scope_bindings(scope,&context);
    memset(&graph,0,sizeof(graph));memset(&placeholder,0,sizeof(placeholder));graph.sources=context.sources;graph.bindings=context.bindings;graph.aliases=context.aliases;graph.nodes=1;graph.operators=&placeholder;
    foreach(rte_cell,scope->query->rtable){RangeTblEntry *r=lfirst(rte_cell);uint32 width,column;
        if(r->rtekind!=RTE_VALUES)continue;
        if(r->lateral || !r->values_lists)cspark_pg_unsupported("lateral/empty VALUES unsupported");
        width=list_length(linitial(r->values_lists));if(!width || (uint64)width*list_length(r->values_lists)>10000)cspark_pg_unsupported("VALUES expression budget");
        foreach(row_cell,r->values_lists){List *row=lfirst(row_cell);if((uint32)list_length(row)!=width)cspark_pg_unsupported("VALUES row width");lfirst(row_cell)=normalize_numeric((Node *)row,normalization);}
        r->coltypes=NIL;r->coltypmods=NIL;r->colcollations=NIL;
        for(column=0;column<width;++column){CsparkPgField common={0};bool first=true;CsparkPgError error;Oid oid,collation;int32 typmod=-1;
            foreach(row_cell,r->values_lists){Node *value=list_nth((List *)lfirst(row_cell),column);CsparkPgField inferred={0},combined={0};
                CsparkPgExpr *owned=owned_expr(value,NULL,&context,0);
                if(owned->kind==CSPARK_PG_NULL && owned->type==1 && !owned->precision)continue;
                if(!cspark_pg_infer_expression(&graph,owned,&inferred,&error))cspark_pg_abi_error(&error);
                if(first){common=inferred;first=false;}else{if(!cspark_pg_union_type(&common,&inferred,&combined,&error))cspark_pg_abi_error(&error);common=combined;}
            }
            if(first){if(!cspark_pg_infer_expression(&graph,owned_expr(list_nth((List *)linitial(r->values_lists),column),NULL,&context,0),&common,&error))cspark_pg_abi_error(&error);}
            oid=cspark_pg_output_type(common.type);collation=common.type==3?C_COLLATION_OID:InvalidOid;
            if(common.type==1)typmod=((common.precision<<16)|common.scale)+VARHDRSZ;
            r->coltypes=lappend_oid(r->coltypes,oid);r->coltypmods=lappend_int(r->coltypmods,typmod);r->colcollations=lappend_oid(r->colcollations,collation);
            foreach(row_cell,r->values_lists){List *row=lfirst(row_cell);Node *value=list_nth(row,column),*mapped;
                mapped=coerce_to_target_type(normalization->pstate,value,exprType(value),oid,typmod,COERCION_EXPLICIT,COERCE_EXPLICIT_CAST,-1);
                if(!mapped)cspark_pg_unsupported("VALUES common-type coercion");list_nth_cell(row,column)->ptr_value=mapped;
            }
        }
        foreach(row_cell,r->values_lists)normalization->value_rows=lappend(normalization->value_rows,lfirst(row_cell));
    }
}
static void convert_scope(ParseState *pstate,QueryScope *scope,List *explicit_casts,List *group_checks);
typedef struct ConvertSublinks {ParseState *pstate;QueryScope *scope;List *explicit_casts;List *group_checks;} ConvertSublinks;
static bool query_has_sublink(Node *node,void *unused) {
    (void)unused;if(!node || IsA(node,Query))return false;
    if(IsA(node,SubLink))return true;
    return expression_tree_walker(node,query_has_sublink,NULL);
}
/* PG produces the bound relational shape. This walk only refreshes parser
 * bookkeeping after expression/type conversion; master owns all rewrites. */
static bool prepare_query(Node *node,void *opaque) {
    if(!node)return false;check_stack_depth();
    if(IsA(node,Query)){
        Query *query=(Query *)node;query_tree_walker(query,prepare_query,opaque,0);
        query->hasSubLinks=query_tree_walker(query,query_has_sublink,NULL,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES);return false;
    }
    return expression_tree_walker(node,prepare_query,opaque);
}

static bool convert_sublinks(Node *node,void *opaque){
    ConvertSublinks *conversion=opaque;
    if(!node)return false;
    if(IsA(node,SubLink)){
        SubLink *link=(SubLink *)node;
        if((link->subLinkType!=EXPR_SUBLINK && link->subLinkType!=EXISTS_SUBLINK && link->subLinkType!=ANY_SUBLINK && link->subLinkType!=ALL_SUBLINK) || !IsA(link->subselect,Query))cspark_pg_unsupported("only scalar expression subqueries admitted");
        if(volatile_computation(link->subselect))cspark_pg_unsupported("volatile scalar subquery unsupported");
        convert_scope(conversion->pstate,query_scope((Query *)link->subselect,conversion->scope,0),conversion->explicit_casts,conversion->group_checks);return false;
    }
    return expression_tree_walker(node,convert_sublinks,opaque);
}
/* Numeric typing can split an initial identity CAST from its input field.
 * Recheck the original group-constant premise after raw grouping restoration,
 * outside the generated MIN/BOOL_OR, which ordinary grouping checks skip. */
static void validate_group_correlations(QueryScope *scope,NormalizeContext *context,List *checks) {
    List *groups=NIL;ListCell *check_cell,*group,*target,*key;
    foreach(group,scope->query->groupClause)foreach(target,scope->query->targetList){TargetEntry *entry=lfirst(target);
        if(entry->ressortgroupref==((SortGroupClause *)lfirst(group))->tleSortGroupRef){groups=lappend(groups,group_comparison_expression((Node *)entry->expr,NULL));break;}
    }
    foreach(check_cell,checks){GroupCorrelationCheck *check=lfirst(check_cell);if(check->query!=scope->query)continue;
        foreach(key,check->keys){Node *value=group_comparison_expression(normalize_numeric(lfirst(key),context),NULL);bool matched=false;
            foreach(group,groups)if(equal(value,lfirst(group))){matched=true;break;}
            if(!matched)ereport(ERROR,(errcode(ERRCODE_GROUPING_ERROR),errmsg("correlated field differs from converted grouping domain")));
        }
    }
}
static void convert_scope(ParseState *pstate,QueryScope *scope,List *explicit_casts,List *group_checks) {
    Query *query=scope->query,*converted;PlanContext context;CsparkPgGraph graph;CsparkPgOperator placeholder;ListCell *cell;uint64 phase_started;
    NormalizeContext normalization={pstate,query,NULL,scope,false,explicit_casts,NIL};ConvertSublinks sublinks={pstate,scope,explicit_casts,group_checks};

    if(scope->converted)return;scope->converted=true;
    foreach(cell,scope->ctes)convert_scope(pstate,lfirst(cell),explicit_casts,group_checks);
    for(int index=1;index<=list_length(query->rtable);++index)if(scope->children[index]) {
        RangeTblEntry *r=rt_fetch(index,query->rtable);QueryScope *child=scope->children[index];
        if(r->rtekind==RTE_SUBQUERY && (r->lateral || r->security_barrier))cspark_pg_unsupported("lateral/security barrier subquery unsupported");
        convert_scope(pstate,child,explicit_casts,group_checks);
        if(r->rtekind==RTE_CTE){r->coltypes=NIL;r->coltypmods=NIL;r->colcollations=NIL;
            foreach(cell,child->query->targetList){TargetEntry *target=lfirst(cell);if(target->resjunk)continue;
                r->coltypes=lappend_oid(r->coltypes,exprType((Node *)target->expr));r->coltypmods=lappend_int(r->coltypmods,exprTypmod((Node *)target->expr));r->colcollations=lappend_oid(r->colcollations,exprCollation((Node *)target->expr));
            }
        }
    }
    foreach(cell,query->cteList){CommonTableExpr *cte=lfirst(cell);ListCell *target_cell;Query *body=(Query *)cte->ctequery;
        cte->ctecoltypes=NIL;cte->ctecoltypmods=NIL;cte->ctecolcollations=NIL;
        foreach(target_cell,body->targetList){TargetEntry *target=lfirst(target_cell);if(target->resjunk)continue;
            cte->ctecoltypes=lappend_oid(cte->ctecoltypes,exprType((Node *)target->expr));cte->ctecoltypmods=lappend_int(cte->ctecoltypmods,exprTypmod((Node *)target->expr));cte->ctecolcollations=lappend_oid(cte->ctecolcollations,exprCollation((Node *)target->expr));
        }
    }
    query_tree_walker(query,convert_sublinks,&sublinks,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES);
    phase_started=cspark_pg_phase_clock();
    ExecCheckPermissions(query->rtable,query->rteperminfos,true);
    normalize_values(&normalization);
    if(query->setOperations) {
        List *outputs=union_targets(query->setOperations,query,0);int i=0;
        foreach(cell,query->targetList){TargetEntry *target=lfirst(cell),*typed;
            if(target->resjunk)continue;
            if(!IsA(target->expr,Var) || i>=list_length(outputs))cspark_pg_unsupported("UNION ALL output identity");typed=list_nth(outputs,i++);
            ((Var *)target->expr)->vartype=exprType((Node *)typed->expr);
            ((Var *)target->expr)->vartypmod=exprTypmod((Node *)typed->expr);
            ((Var *)target->expr)->varcollid=exprCollation((Node *)typed->expr);
        }
        if(i!=list_length(outputs))cspark_pg_unsupported("UNION ALL result width");
    } else {List *original_targets=query->targetList;converted=query_tree_mutator(query,normalize_numeric,&normalization,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES);*query=*converted;reconcile_group_casts(scope,original_targets,&normalization);}
    validate_group_correlations(scope,&normalization,group_checks);
    validate_grouping_domains(query);
    if(!query->groupingSets){converted=query_tree_mutator(query,ordinary_grouping_zero,NULL,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES);*query=*converted;}
    cspark_pg_phase_record("convert_scope_normalize",phase_started);phase_started=cspark_pg_phase_clock();

    memset(&context,0,sizeof(context));context.validating=true;scope_bindings(scope,&context);
    cspark_pg_phase_record("convert_scope_sources",phase_started);phase_started=cspark_pg_phase_clock();
    memset(&graph,0,sizeof(graph));memset(&placeholder,0,sizeof(placeholder));graph.sources=context.sources;graph.bindings=context.bindings;graph.aliases=context.aliases;graph.nodes=1;graph.operators=&placeholder;
    {uint32 count=0,index=0;const CsparkPgExpr **expressions;CsparkPgField *fields;CsparkPgError error;
    foreach(cell,query->targetList)if(!((TargetEntry *)lfirst(cell))->resjunk)++count;
    if(count>10000)cspark_pg_unsupported("result expression limit");
    expressions=palloc0(sizeof(*expressions)*count);fields=palloc0(sizeof(*fields)*count);
    foreach(cell,query->targetList){TargetEntry *target=lfirst(cell);if(!target->resjunk)expressions[index++]=owned_expr((Node *)target->expr,NULL,&context,0);}
    if(count && !cspark_pg_infer_expressions(&graph,count,expressions,fields,&error))cspark_pg_abi_error(&error);
    index=0;
    foreach(cell,query->targetList){TargetEntry *target=lfirst(cell);CsparkPgField field;Oid oid;int32 typmod=-1;Node *mapped;
        if(target->resjunk)continue;field=fields[index++];
        oid=cspark_pg_output_type(field.type);if(field.type==1)typmod=((field.precision<<16)|field.scale)+VARHDRSZ;
        if(exprType((Node *)target->expr)==oid && exprTypmod((Node *)target->expr)==typmod)continue;
        mapped=coerce_to_target_type(pstate,(Node *)target->expr,exprType((Node *)target->expr),oid,typmod,COERCION_EXPLICIT,COERCE_EXPLICIT_CAST,-1);
        if(!mapped)cspark_pg_unsupported("converter cannot map public result type to PG");target->expr=(Expr *)mapped;
    }
    pfree(expressions);pfree(fields);}
    cspark_pg_phase_record("convert_scope_infer",phase_started);phase_started=cspark_pg_phase_clock();
    /* Sort/group metadata must follow a changed result OID as well. */
    {List *clauses=list_concat(list_concat(list_copy(query->sortClause),list_copy(query->groupClause)),list_copy(query->distinctClause));ListCell *key_cell;
        foreach(key_cell,clauses){SortGroupClause *key=lfirst(key_cell);TargetEntry *target=NULL;bool descending=false;Oid lt,eq,gt;
            foreach(cell,query->targetList){TargetEntry *entry=lfirst(cell);if(entry->ressortgroupref==key->tleSortGroupRef){target=entry;break;}}
            if(!target)cspark_pg_unsupported("missing converted sort/group target");
            if(OidIsValid(key->sortop))descending=!strcmp(get_opname(key->sortop),">");
            get_sort_group_operators(exprType((Node *)target->expr),true,true,true,&lt,&eq,&gt,&key->hashable);
            key->eqop=eq;if(OidIsValid(key->sortop))key->sortop=descending?gt:lt;
        }
    }
    cspark_pg_phase_record("convert_scope_keys",phase_started);
}
void cspark_pg_convert_query(ParseState *pstate,Query *query) {
    ListCell *cell;uint64 phase_started=cspark_pg_phase_clock();
    if(!query->externalFunctionChecksSet){List *functions=NIL;function_checks((Node *)query,&functions);if(list_length(functions)>10000)cspark_pg_unsupported("function permission identity limit");query->externalFunctionChecks=functions;query->externalFunctionChecksSet=true;}
    check_function_permissions(query->externalFunctionChecks);
    if(query->commandType==CMD_INSERT){foreach(cell,query->rtable){RangeTblEntry *r=lfirst(cell);if(r->rtekind==RTE_SUBQUERY)cspark_pg_convert_query(pstate,r->subquery);}return;}
    if(query->commandType!=CMD_SELECT)return;
    {SqlInlineContext expansion={&query->externalFunctionChecks,NIL,0};expand_sql_functions((Node *)query,&expansion);}
    {uint64 prepare_started=cspark_pg_phase_clock();List *group_checks=NIL;QueryScope *scope;
    prepare_query((Node *)query,NULL);scope=query_scope(query,NULL,0);
    cspark_pg_phase_record("query_convert_prepare",prepare_started);
    convert_scope(pstate,scope,query_explicit_integer_casts(pstate),group_checks);}

    cspark_pg_phase_record("query_convert",phase_started);
}
/* Existing public SUM is bounded DECIMAL(38,0) for integer input. Keep
 * HUGEINT opaque inside the kernel; only an actual HUGEINT public result
 * containing this SUM receives that checked boundary after Describe. */
static bool native_integer_sum(Node *node,void *unused){
    if(!node)return false;check_stack_depth();List *args=NIL;Oid function=InvalidOid;
    if(IsA(node,Aggref)){Aggref *sum=(Aggref *)node;function=sum->aggfnoid;if(list_length(sum->args)==1)args=list_make1(((TargetEntry *)linitial(sum->args))->expr);}
    else if(IsA(node,WindowFunc)){WindowFunc *sum=(WindowFunc *)node;if(sum->winagg){function=sum->winfnoid;args=sum->args;}}
    if(OidIsValid(function) && get_func_namespace(function)==PG_CATALOG_NAMESPACE && !strcmp(get_func_name(function),"sum") && list_length(args)==1){Oid type=exprType(linitial(args));if(type==INT2OID || type==INT4OID || type==INT8OID)return true;}
    if(IsA(node,Query))return query_tree_walker((Query *)node,native_integer_sum,NULL,QTW_EXAMINE_SORTGROUP);
    return expression_tree_walker(node,native_integer_sum,unused);
}
static void native_prepare_query_types(ParseState *pstate,Query *query);
void cspark_pg_prepare_native_query(ParseState *pstate,Query *query) {
    if(!query->externalFunctionChecksSet){List *functions=NIL;function_checks((Node *)query,&functions);
        if(list_length(functions)>10000)cspark_pg_unsupported("function permission identity limit");
        query->externalFunctionChecks=functions;query->externalFunctionChecksSet=true;}
    check_function_permissions(query->externalFunctionChecks);
    if(query->commandType==CMD_SELECT){
        SqlInlineContext expansion={&query->externalFunctionChecks,NIL,0};
        expand_sql_functions((Node *)query,&expansion);
        native_prepare_query_types(pstate,query);
    }
    else if(query->commandType==CMD_INSERT){ListCell *cell;foreach(cell,query->rtable){RangeTblEntry *r=lfirst(cell);if(r->rtekind==RTE_SUBQUERY)cspark_pg_prepare_native_query(pstate,r->subquery);}}
}
static void validate_from(Node *node,PlanContext *context) {
    ListCell *cell;
    if(IsA(node,FromExpr)){
        FromExpr *from=(FromExpr *)node;
        if(from->quals)owned_expr(from->quals,NULL,context,0);
        foreach(cell,from->fromlist)validate_from(lfirst(cell),context);
    }else if(IsA(node,JoinExpr)){
        JoinExpr *join=(JoinExpr *)node;
        if(!supported_join(join->jointype))cspark_pg_unsupported("unsupported Join kind");
        if(join->quals)owned_expr(join->quals,NULL,context,0);
        validate_from(join->larg,context);validate_from(join->rarg,context);
    }else if(!IsA(node,RangeTblRef))cspark_pg_unsupported("unsupported FROM node");
}
typedef struct WindowShape {Index ref;bool rank,other,sensitive;} WindowShape;
static bool window_shape(Node *node,void *opaque) {
    WindowShape *shape=opaque;
    if(!node || IsA(node,Query))return false;
    if(IsA(node,WindowFunc)){
        WindowFunc *w=(WindowFunc *)node;
        if(w->winref==shape->ref){char *name=get_func_name(w->winfnoid);
            if(!w->winagg && name && (!strcmp(name,"rank") || !strcmp(name,"dense_rank") || !strcmp(name,"row_number") || !strcmp(name,"percent_rank") || !strcmp(name,"cume_dist")))shape->rank=true;
            else {shape->other=true;if(w->winagg || !name || (strcmp(name,"lag") && strcmp(name,"lead") && strcmp(name,"ntile")))shape->sensitive=true;}}
        return false;
    }
    return expression_tree_walker(node,window_shape,opaque);
}
static bool rank_window(List *targets,Index ref) {
    WindowShape shape={ref,false,false,false};window_shape((Node *)targets,&shape);
    return shape.rank && !shape.other;
}
static uint32 aggregate_window_frame(int options,bool ordered,Node *start,Node *end) {
    if(options&FRAMEOPTION_GROUPS)return CSPARK_PG_OP_WINDOW_ROWS;
    if(options&FRAMEOPTION_ROWS){
        if((options&FRAMEOPTION_START_UNBOUNDED_PRECEDING) && (options&FRAMEOPTION_END_UNBOUNDED_FOLLOWING))return CSPARK_PG_OP_WINDOW_AGGREGATE;
        return CSPARK_PG_OP_WINDOW_ROWS;
    }
    if((options&FRAMEOPTION_RANGE) && (start || end || !(options&FRAMEOPTION_START_UNBOUNDED_PRECEDING)))return CSPARK_PG_OP_WINDOW_RANGE;
    if(options&FRAMEOPTION_END_UNBOUNDED_FOLLOWING)return CSPARK_PG_OP_WINDOW_AGGREGATE;
    if(options&FRAMEOPTION_END_CURRENT_ROW){
        if(options&FRAMEOPTION_ROWS)return CSPARK_PG_OP_WINDOW_ROWS;
        if(options&FRAMEOPTION_RANGE)return ordered?CSPARK_PG_OP_WINDOW_RANGE:CSPARK_PG_OP_WINDOW_AGGREGATE;
    }
    cspark_pg_unsupported("unsupported aggregate window frame");return 0;
}
/* INTERVAL belongs to frame metadata here, not to the public row types.
 * A Portal binds external values afresh; cached validation retains no value. */
static const CsparkPgCalendarOffset *calendar_offset_tree(Node *node,PlanContext *context,unsigned depth) {
    if(depth>=64)cspark_pg_unsupported("calendar frame expression depth");
    while(IsA(node,RelabelType))node=(Node *)((RelabelType *)node)->arg;
    CsparkPgCalendarOffset *result=palloc0(sizeof(*result));Datum datum=0;bool null=false;
    if(exprType(node)!=INTERVALOID)cspark_pg_unsupported("calendar frame offset type");
    if(IsA(node,Const)){Const *value=(Const *)node;null=value->constisnull;datum=value->constvalue;}
    else if(IsA(node,Param) && ((Param *)node)->paramkind==PARAM_EXTERN){Param *param=(Param *)node;ParamExternData fetched,*value;
        if(context->validating)return result;
        if(param->paramid<=0 || !context->params || param->paramid>context->params->numParams)ereport(ERROR,(errcode(ERRCODE_UNDEFINED_PARAMETER),errmsg("cspark: missing calendar frame parameter")));
        value=context->params->paramFetch?context->params->paramFetch(context->params,param->paramid,false,&fetched):&context->params->params[param->paramid-1];
        if(!value || value->ptype!=INTERVALOID)ereport(ERROR,(errcode(ERRCODE_DATATYPE_MISMATCH),errmsg("cspark: calendar frame parameter type mismatch")));
        null=value->isnull;datum=value->value;
    }else if(IsA(node,OpExpr)){
        OpExpr *op=(OpExpr *)node;Oid function=get_opcode(op->opno);unsigned arguments=list_length(op->args),factor=UINT_MAX;
        if(get_func_namespace(function)!=PG_CATALOG_NAMESPACE)cspark_pg_unsupported("calendar frame expression operator identity");
        if(function==F_INTERVAL_PL && arguments==2)result->operation=2;
        else if(function==F_INTERVAL_MI && arguments==2)result->operation=3;
        else if(function==F_INTERVAL_UM && arguments==1)result->operation=4;
        else if(function==F_INTERVAL_MUL && arguments==2){result->operation=5;factor=1;}
        else if(function==F_MUL_D_INTERVAL && arguments==2){result->operation=5;factor=0;}
        else if(function==F_INTERVAL_DIV && arguments==2){result->operation=6;factor=1;}
        else cspark_pg_unsupported("calendar RANGE expression requires interval arithmetic");
        result->arguments=factor==UINT_MAX?arguments:1;result->args=palloc(sizeof(*result->args)*result->arguments);
        if(factor!=UINT_MAX){
            result->factor=owned_expr(list_nth(op->args,factor),NULL,context,0);
            result->args[0]=calendar_offset_tree(list_nth(op->args,1-factor),context,depth+1);
        }else for(unsigned i=0;i<arguments;++i)result->args[i]=calendar_offset_tree(list_nth(op->args,i),context,depth+1);
        return result;
    }else cspark_pg_unsupported("calendar RANGE offset requires literal, external parameter or interval arithmetic");
    if(null){result->operation=1;return result;}
    Interval *value=DatumGetIntervalP(datum);
    if(INTERVAL_IS_NOEND(value))result->infinity=1;
    else if(INTERVAL_IS_NOBEGIN(value))result->infinity=-1;
    else {result->months=value->month;result->days=value->day;result->micros=value->time;}
    if(context->native_query && result->infinity)native_unsupported("unsupported_range_interval_infinity","DuckDB native RANGE does not represent infinite INTERVAL offsets");
    return result;
}
static const CsparkPgCalendarOffset *calendar_offset(Node *node,PlanContext *context) {
    return calendar_offset_tree(node,context,0);
}
static void validate_scope(QueryScope *scope,PlanContext *context) {
    Query *q=scope->query;ListCell *cell;QueryScope *saved=context->scope;
    check_stack_depth();if(scope->validated)return;scope->validated=true;
    foreach(cell,scope->ctes)validate_scope(lfirst(cell),context);
    if(q->commandType!=CMD_SELECT || q->hasModifyingCTE || q->rowMarks || q->resultRelation)
        cspark_pg_unsupported("unsupported business query scope");
    ExecCheckPermissions(q->rtable,q->rteperminfos,true);
    for(int i=1;i<=list_length(q->rtable);++i)if(scope->children[i])validate_scope(scope->children[i],context);
    context->scope=scope;
    foreach(cell,q->windowClause){WindowClause *window=lfirst(cell);
        /* PG's rank/dense_rank/row_number support functions prove these
         * results independent of the frame. Keep offset admission and PG
         * preprocessing (including errors), but require supported frames
         * whenever this spec also contains a frame-sensitive aggregate. */
        WindowShape shape={window->winref,false,false,false};window_shape((Node *)q->targetList,&shape);
        if(shape.sensitive)
            aggregate_window_frame(window->frameOptions,window->orderClause!=NIL,window->startOffset,window->endOffset);
        if(window->startOffset){if(exprType(window->startOffset)==INTERVALOID)calendar_offset(window->startOffset,context);else owned_expr(window->startOffset,NULL,context,0);}
        if(window->endOffset){if(exprType(window->endOffset)==INTERVALOID)calendar_offset(window->endOffset,context);else owned_expr(window->endOffset,NULL,context,0);}
    }
    foreach(cell,q->rtable){RangeTblEntry *r=lfirst(cell);
        if(r->rtekind==RTE_JOIN && !supported_join(r->jointype))cspark_pg_unsupported("outer Join unsupported");
    }
    foreach(cell,q->targetList)owned_expr((Node *)((TargetEntry *)lfirst(cell))->expr,NULL,context,0);
    validate_from((Node *)q->jointree,context);
    if(q->havingQual)owned_expr(q->havingQual,NULL,context,0);
    context->scope=saved;
}
/* Preserve explicit nested SQL ordering conservatively at all SubqueryScan
 * boundaries when any nested scope requests it. PG algorithm-only ordering
 * can be discarded only when this query-level proof is available. */
static bool nested_sql_order(Node *node,void *opaque) {
    if(!node)return false;check_stack_depth();
    if(IsA(node,Query)) {
        Query *query=(Query *)node;
        return query->sortClause!=NIL || query_tree_walker(query,nested_sql_order,opaque,0);
    }
    return expression_tree_walker(node,nested_sql_order,opaque);
}
static bool native_parameter(Node *node,void *opaque) {
    if(!node)return false;
    if(IsA(node,SubLink)){SubLink *link=(SubLink *)node;native_parameter(link->testexpr,(void *)1);native_parameter(link->subselect,NULL);return false;}
    if(IsA(node,WindowClause)){
        WindowClause *w=(WindowClause *)node;
        native_parameter((Node *)w->partitionClause,NULL);native_parameter((Node *)w->orderClause,NULL);
        native_parameter(w->startOffset,(w->frameOptions&FRAMEOPTION_RANGE)?w:NULL);
        native_parameter(w->endOffset,(w->frameOptions&FRAMEOPTION_RANGE)?w:NULL);return false;
    }
    if(IsA(node,Param)){Param *p=(Param *)node;
        if(p->paramkind==PARAM_SUBLINK && opaque==(void *)1 && p->paramid>0)return false;
        if(p->paramkind!=PARAM_EXTERN || p->paramid<=0 ||
            (p->paramtype!=INT8OID && p->paramtype!=INT4OID && p->paramtype!=INT2OID && p->paramtype!=BOOLOID && p->paramtype!=TEXTOID &&
             p->paramtype!=NUMERICOID && p->paramtype!=FLOAT4OID && p->paramtype!=FLOAT8OID && p->paramtype!=DATEOID &&
             p->paramtype!=UUIDOID && p->paramtype!=BYTEAOID && p->paramtype!=TIMESTAMPOID && p->paramtype!=TIMEOID && p->paramtype!=TIMESTAMPTZOID && !(opaque && opaque!=(void *)1 && p->paramtype==INTERVALOID)))
            native_unsupported("unsupported_parameter","native parameters require an admitted public PG type");
        return false;}
    /* With flags=0 PG visits only WindowClause offset children, bypassing
     * the clause node that establishes the narrow INTERVAL metadata scope. */
    if(IsA(node,Query))return query_tree_walker((Query *)node,native_parameter,NULL,QTW_EXAMINE_SORTGROUP);
    return expression_tree_walker(node,native_parameter,opaque);
}
/* PG binds LIMIT/OFFSET to int8; export only literals and current external
 * values, never evaluate a business expression through the PG Executor. */
static int64 native_slice_value(Node *node,PlanContext *context,bool *isnull) {
    check_stack_depth();
    while(IsA(node,RelabelType))node=(Node *)((RelabelType *)node)->arg;
    if(IsA(node,FuncExpr)) {
        FuncExpr *cast=(FuncExpr *)node;
        if(list_length(cast->args)==1 && (cast->funcid==F_INT8_INT4 || cast->funcid==F_INT8_INT2 || cast->funcid==F_INT4_INT2))
            return native_slice_value(linitial(cast->args),context,isnull);
    }
    if(IsA(node,OpExpr)) {
        OpExpr *op=(OpExpr *)node;Oid function=get_opcode(op->opno);
        if(list_length(op->args)==1 && (function==F_INT8UM || function==F_INT4UM || function==F_INT2UM)) {
            int64 value=native_slice_value(linitial(op->args),context,isnull);
            if(*isnull)return 0;
            if(value==PG_INT64_MIN || (exprType(node)==INT4OID && value==PG_INT32_MIN) ||
                (exprType(node)==INT2OID && value==PG_INT16_MIN))ereport(ERROR,(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),errmsg("bigint out of range")));
            return -value;
        }
    }
    Datum value=0;Oid type=exprType(node);
    if(IsA(node,Const)) {
        Const *literal=(Const *)node;*isnull=literal->constisnull;value=literal->constvalue;
    } else if(IsA(node,Param) && ((Param *)node)->paramkind==PARAM_EXTERN) {
        Param *parameter=(Param *)node;ParamExternData fetched,*bound;
        if(context->validating){*isnull=true;return 0;}
        if(parameter->paramid<=0 || !context->params || parameter->paramid>context->params->numParams)
            ereport(ERROR,(errcode(ERRCODE_UNDEFINED_PARAMETER),errmsg("cspark: missing slice parameter")));
        bound=context->params->paramFetch?context->params->paramFetch(context->params,parameter->paramid,false,&fetched):&context->params->params[parameter->paramid-1];
        if(!bound || bound->ptype!=type)ereport(ERROR,(errcode(ERRCODE_DATATYPE_MISMATCH),errmsg("cspark: slice parameter type mismatch")));
        *isnull=bound->isnull;value=bound->value;
    } else native_unsupported("unsupported_slice_expression","native LIMIT/OFFSET require integer literals or external parameters");
    if(type!=INT8OID && type!=INT4OID && type!=INT2OID)
        native_unsupported("unsupported_slice_expression","native LIMIT/OFFSET require integer values");
    /* The cached metadata template retains shape only. In particular, a
     * literal negative bound is checked when adapted for a Portal, not PREPARE. */
    if(context->validating){*isnull=true;return 0;}
    if(*isnull)return 0;
    return type==INT8OID?DatumGetInt64(value):type==INT4OID?DatumGetInt32(value):DatumGetInt16(value);
}
static uint64 native_window_offset(Node *node,PlanContext *context,bool start) {
    bool isnull=false;int64 value=native_slice_value(node,context,&isnull);
    if(context->validating)return 0;
    if(isnull)ereport(ERROR,(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),errmsg("frame %s offset must not be null",start?"starting":"ending")));
    if(value<0)ereport(ERROR,(errcode(ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE),errmsg("frame %s offset must not be negative",start?"starting":"ending")));
    return (uint64)value;
}
/* Keep the PG aggregate identity for ACL/cache dependencies; export one owned
 * call per scope and let the common native Binder own function resolution. */
static CsparkPgExpr *native_aggregate_value(Aggref *aggregate,PlanContext *context) {
    if(!context->scope || !context->native_aggregates)native_unsupported("unsupported_aggregate_scope","native aggregate requires SELECT scope");
    uint32 slot=1;ListCell *cell;foreach(cell,context->native_aggregate_nodes){if(equal(aggregate,lfirst(cell)))break;++slot;}
    CsparkPgExpr *out=palloc0(sizeof(*out));out->kind=CSPARK_PG_NATIVE_AGGREGATE;out->type=owned_type(aggregate->aggtype);out->slot=slot;
    if(out->type==1){out->precision=38;out->scale=0;}
    if(slot<=context->native_aggregate_count)return out;
    if(context->native_aggregate_count>=10000)native_unsupported("unsupported_aggregate_count","native aggregate call limit");
    const char *name=get_func_name(aggregate->aggfnoid);
    if(name && !strcmp(name,"stddev"))name="stddev_samp";
    if(name && !strcmp(name,"variance"))name="var_samp";
    if(name && !strcmp(name,"every"))name="bool_and";
    const bool pair=pair_statistical_name(name) || (name && !strcmp(name,"regr_count"));
    const bool single=name && (!strcmp(name,"count") || !strcmp(name,"sum") || !strcmp(name,"min") || !strcmp(name,"max") || !strcmp(name,"avg") ||
        !strcmp(name,"stddev_samp") || !strcmp(name,"stddev_pop") || !strcmp(name,"var_samp") || !strcmp(name,"var_pop") || !strcmp(name,"bool_and") || !strcmp(name,"bool_or"));
    if(get_func_namespace(aggregate->aggfnoid)!=PG_CATALOG_NAMESPACE || !name || (!pair && !single) ||
        aggregate->aggorder || aggregate->aggkind!=AGGKIND_NORMAL || aggregate->agglevelsup || aggregate->aggsplit!=AGGSPLIT_SIMPLE || aggregate->aggdirectargs)
        native_unsupported("unsupported_aggregate","native aggregate requires supported plain/distinct/filter pg_catalog call");
    List *args=NIL;foreach(cell,aggregate->args){TargetEntry *entry=lfirst_node(TargetEntry,cell);if(entry->resjunk)native_unsupported("unsupported_aggregate","native aggregate junk argument");args=lappend(args,entry->expr);}
    if(aggregate->aggstar){if(strcmp(name,"count") || args || aggregate->aggdistinct)native_unsupported("unsupported_aggregate","native star aggregate");name="count_star";}
    else if(!strcmp(name,"count")?(list_length(args)<1 || list_length(args)>100):list_length(args)!=(pair?2:1))native_unsupported("unsupported_aggregate","native aggregate argument arity");
    CsparkPgNativeAggregate *value=&context->native_aggregates[context->native_aggregate_count];
    value->function=pstrdup(name);value->type=out->type;value->precision=out->precision;value->scale=out->scale;
    value->arguments=list_length(args);value->distinct=aggregate->aggdistinct!=NIL;
    const CsparkPgExpr **arguments=palloc0(sizeof(*arguments)*value->arguments);uint32 index=0;
    foreach(cell,args)arguments[index++]=owned_expr(lfirst(cell),NULL,context,0);value->argument=arguments;
    if(aggregate->aggfilter)value->filter=owned_expr((Node *)aggregate->aggfilter,NULL,context,0);
    context->native_aggregate_nodes=lappend(context->native_aggregate_nodes,aggregate);++context->native_aggregate_count;
    return out;
}
/* New descriptors are needed only when a scope uses an extended aggregate;
 * old plain-five scopes retain their original value envelope. */
static CsparkPgExpr *native_window_value(WindowFunc *window,PlanContext *context) {
    if(!context->scope || !context->native_windows)native_unsupported("unsupported_window_scope","native window requires SELECT scope");
    uint32 slot=1;ListCell *cell;foreach(cell,context->native_window_nodes){if(equal(window,lfirst(cell)))break;++slot;}
    CsparkPgExpr *out=palloc0(sizeof(*out));out->kind=CSPARK_PG_WINDOW;out->type=owned_type(window->wintype);out->slot=slot;
    if(out->type==1){out->precision=38;out->scale=0;}
    const char *name=get_func_name(window->winfnoid);
    if(name && !strcmp(name,"stddev"))name="stddev_samp";
    if(name && !strcmp(name,"variance"))name="var_samp";
    if(name && !strcmp(name,"every"))name="bool_and";
    bool ranking=!window->winagg && name && (!strcmp(name,"row_number") || !strcmp(name,"rank") || !strcmp(name,"dense_rank") || !strcmp(name,"percent_rank") || !strcmp(name,"cume_dist"));
    bool lag_lead=!window->winagg && name && (!strcmp(name,"lag") || !strcmp(name,"lead"));
    bool value_window=!window->winagg && name && (!strcmp(name,"first_value") || !strcmp(name,"last_value") || !strcmp(name,"nth_value") || !strcmp(name,"ntile"));
    if(out->type==1 && (lag_lead || value_window) && window->args){
        int32 typmod=exprTypmod(linitial(window->args));
        if(typmod>=VARHDRSZ){typmod-=VARHDRSZ;out->precision=(typmod>>16)&65535;out->scale=typmod&2047;}
    }
    bool pair=window->winagg && name && (pair_statistical_name(name) || !strcmp(name,"regr_count"));
    bool single=window->winagg && name && (!strcmp(name,"count") || !strcmp(name,"sum") || !strcmp(name,"min") || !strcmp(name,"max") || !strcmp(name,"avg") || !strcmp(name,"stddev_samp") || !strcmp(name,"stddev_pop") || !strcmp(name,"var_samp") || !strcmp(name,"var_pop") || !strcmp(name,"bool_and") || !strcmp(name,"bool_or"));
    if(get_func_namespace(window->winfnoid)!=PG_CATALOG_NAMESPACE || !name || window->runCondition || (!ranking && !lag_lead && !value_window && !pair && !single) || (window->aggfilter && !window->winagg))
        native_unsupported("unsupported_window_function","native window requires supported pg_catalog window or aggregate call");
    int arity=list_length(window->args);
    if((ranking && arity) || (lag_lead && (arity<1 || arity>3)) || (value_window && arity!=(!strcmp(name,"nth_value")?2:1)) || (window->winagg && (window->winstar?arity!=0:!strcmp(name,"count")?(arity<1 || arity>100):arity!=(pair?2:1))) || (window->winstar && strcmp(name,"count")))
        native_unsupported("unsupported_window_function","native window argument count");
    if(slot<=context->native_window_count)return out;
    if(context->native_window_count>=10000)native_unsupported("unsupported_window_count","native window call limit");
    WindowClause *clause=NULL;foreach(cell,context->scope->query->windowClause){WindowClause *candidate=lfirst_node(WindowClause,cell);if(candidate->winref==window->winref){clause=candidate;break;}}
    if(!clause)native_unsupported("unsupported_window_scope","native window clause missing");
    CsparkPgNativeWindow *value=&context->native_windows[context->native_window_count];
    value->function=window->winstar?"count_star":pstrdup(name);value->type=out->type;value->precision=out->precision;value->scale=out->scale;
    value->arguments=list_length(window->args);value->argument=palloc0(sizeof(*value->argument)*value->arguments);uint32 index=0;
    foreach(cell,window->args)value->argument[index++]=owned_expr(lfirst(cell),NULL,context,0);
    if(window->aggfilter)value->filter=owned_expr((Node *)window->aggfilter,NULL,context,0);
    value->partitions=list_length(clause->partitionClause);value->partition=palloc0(sizeof(*value->partition)*value->partitions);index=0;
    foreach(cell,clause->partitionClause){Node *key=get_sortgroupclause_expr(lfirst_node(SortGroupClause,cell),context->scope->query->targetList);
        if(exprType(key)==TEXTOID && !lc_collate_is_c(exprCollation(key)))native_unsupported("unsupported_window_collation","native text window partition requires C collation");
        value->partition[index++]=owned_expr(key,NULL,context,0);}
    value->orders=list_length(clause->orderClause);CsparkPgOrder *orders=palloc0(sizeof(*orders)*value->orders);value->order=orders;index=0;
    foreach(cell,clause->orderClause){SortGroupClause *order=lfirst_node(SortGroupClause,cell);char *op=get_opname(order->sortop);Node *key=get_sortgroupclause_expr(order,context->scope->query->targetList);
        if(!op || get_func_namespace(get_opcode(order->sortop))!=PG_CATALOG_NAMESPACE || (strcmp(op,"<") && strcmp(op,">")))native_unsupported("unsupported_window_order","native window ORDER BY requires built-in direction");
        if(exprType(key)==TEXTOID && !lc_collate_is_c(exprCollation(key)))native_unsupported("unsupported_window_collation","native text window ORDER BY requires C collation");
        orders[index].expression=owned_expr(key,NULL,context,0);orders[index].descending=!strcmp(op,">");orders[index].nulls_first=order->nulls_first;++index;}
    value->start=0;value->end=2;
    if(!ranking && !lag_lead && strcmp(name,"ntile")){int options=clause->frameOptions;
        value->frame_unit=options&FRAMEOPTION_ROWS?0:options&FRAMEOPTION_GROUPS?2:1;
        value->exclusion=options&FRAMEOPTION_EXCLUDE_CURRENT_ROW?1:options&FRAMEOPTION_EXCLUDE_GROUP?2:options&FRAMEOPTION_EXCLUDE_TIES?3:0;

        value->start=options&FRAMEOPTION_START_UNBOUNDED_PRECEDING?0:options&FRAMEOPTION_START_OFFSET_PRECEDING?1:options&FRAMEOPTION_START_CURRENT_ROW?2:options&FRAMEOPTION_START_OFFSET_FOLLOWING?3:4;
        value->end=options&FRAMEOPTION_END_UNBOUNDED_FOLLOWING?4:options&FRAMEOPTION_END_OFFSET_FOLLOWING?3:options&FRAMEOPTION_END_CURRENT_ROW?2:options&FRAMEOPTION_END_OFFSET_PRECEDING?1:0;
        if(value->frame_unit==1){
            const bool saved=context->native_range_numeric;context->native_range_numeric=true;
            if(clause->startOffset){if(exprType(clause->startOffset)==INTERVALOID)value->start_calendar=calendar_offset(clause->startOffset,context);else value->start_expression=owned_expr(clause->startOffset,NULL,context,0);}
            if(clause->endOffset){if(exprType(clause->endOffset)==INTERVALOID)value->end_calendar=calendar_offset(clause->endOffset,context);else value->end_expression=owned_expr(clause->endOffset,NULL,context,0);}
            context->native_range_numeric=saved;
        }else {
            if(clause->startOffset)value->start_offset=native_window_offset(clause->startOffset,context,true);
            if(clause->endOffset)value->end_offset=native_window_offset(clause->endOffset,context,false);
        }
        // Preserve the old v10 carrier for the unordered default complete frame.
        if(value->frame_unit==1 && !value->exclusion && !clause->orderClause &&
            !(options&FRAMEOPTION_NONDEFAULT) && value->start==0 && value->end==2){value->frame_unit=0;value->end=4;}
    }
    context->native_window_nodes=lappend(context->native_window_nodes,window);++context->native_window_count;return out;
}
/* Export only the bound binary FROM topology; PG algorithm choices never
 * enter this tree. Leaves retain the stable owned source slot. */
static unsigned native_from_count(Node *node,unsigned depth) {
    check_stack_depth();if(!node || depth>=32)native_unsupported("unsupported_join","native Join tree depth limit");
    if(IsA(node,RangeTblRef))return 1;
    if(!IsA(node,JoinExpr))native_unsupported("unsupported_from","native Query requires direct sources or explicit JOIN ON");
    JoinExpr *join=(JoinExpr *)node;
    if((join->jointype!=JOIN_INNER && join->jointype!=JOIN_LEFT && join->jointype!=JOIN_RIGHT && join->jointype!=JOIN_FULL) || (!join->quals && join->jointype!=JOIN_INNER))
        native_unsupported("unsupported_join","native Query requires supported INNER/LEFT/RIGHT/FULL Join semantics");
    return native_from_count(join->larg,depth+1)+native_from_count(join->rarg,depth+1);
}
static uint32 native_from_value(Node *node,PlanContext *context,CsparkPgNativeJoin *nodes,uint32 *count) {
    check_stack_depth();CsparkPgNativeJoin value;memset(&value,0,sizeof(value));
    if(IsA(node,RangeTblRef)){RangeTblRef *source=(RangeTblRef *)node;
        if(source->rtindex<=0 || source->rtindex>=257 || !context->relation_ids[source->rtindex])native_unsupported("unsupported_source","native Join leaf must be a mapped base relation");
        value.source=context->relation_ids[source->rtindex];
    }else{JoinExpr *join=(JoinExpr *)node;
        value.left=native_from_value(join->larg,context,nodes,count);value.right=native_from_value(join->rarg,context,nodes,count);
        value.kind=join->jointype==JOIN_LEFT?1:join->jointype==JOIN_RIGHT?2:join->jointype==JOIN_FULL?3:0;
        if(join->quals)value.condition=owned_expr(join->quals,NULL,context,0);
        else {CsparkPgExpr *truth=palloc0(sizeof(*truth));truth->kind=CSPARK_PG_BOOLEAN;truth->type=2;truth->value="t";value.condition=truth;}
    }
    nodes[*count]=value;return ++*count;
}
/* Comma-separated FROM items retain their independent, already-bound scopes.
 * A CROSS product is represented by the existing INNER + TRUE contract. */
static uint32 native_from_list(FromExpr *from,PlanContext *context,CsparkPgNativeJoin *nodes,uint32 *count){
    uint32 root=0;ListCell *cell;
    foreach(cell,from->fromlist){uint32 next=native_from_value(lfirst(cell),context,nodes,count);if(!root){root=next;continue;}
        CsparkPgNativeJoin join;memset(&join,0,sizeof(join));join.left=root;join.right=next;
        CsparkPgExpr *truth=palloc0(sizeof(*truth));truth->kind=CSPARK_PG_BOOLEAN;truth->type=2;truth->value="t";join.condition=truth;nodes[*count]=join;root=++*count;
    }return root;
}
static bool native_relation_feature(Node *node,void *unused){
    (void)unused;if(!node)return false;check_stack_depth();
    if(IsA(node,Query)){Query *query=(Query *)node;if(query->hasDistinctOn || (query->jointree && list_length(query->jointree->fromlist)>1))return true;return query_tree_walker(query,native_relation_feature,NULL,0);}
    if(IsA(node,JoinExpr)){JoinExpr *join=(JoinExpr *)node;if(!join->quals || join->usingClause || join->isNatural || join->alias)return true;}
    return expression_tree_walker(node,native_relation_feature,NULL);
}
static void *native_query_value_impl(Query *q,PlanContext *context) {
    CsparkPgQuery query;CsparkPgOutput *outputs;ListCell *cell;unsigned count=0,index=0;
    Node *from=linitial(q->jointree->fromlist);JoinExpr *join=IsA(from,JoinExpr)?(JoinExpr *)from:NULL;
    context->native_query=true;
    foreach(cell,q->targetList)if(!((TargetEntry *)lfirst(cell))->resjunk)++count;
    outputs=palloc0(sizeof(*outputs)*count);
    foreach(cell,q->targetList){TargetEntry *entry=lfirst(cell);if(entry->resjunk)continue;
        if(exprType((Node *)entry->expr)==NUMERICOID && exprTypmod((Node *)entry->expr)<VARHDRSZ)
            native_unsupported("numeric_output_typmod","native NUMERIC output requires an explicit fixed typmod cast");
        outputs[index].name=psprintf("__pg_col_%u",index+1);outputs[index++].expression=owned_expr((Node *)entry->expr,NULL,context,0);}
    memset(&query,0,sizeof(query));query.sources=context->sources;query.native_join_kind=context->sources>2?0:join?(join->jointype==JOIN_LEFT?1:join->jointype==JOIN_RIGHT?2:join->jointype==JOIN_FULL?3:0):0;query.outputs=count;query.bindings=context->bindings;query.aliases=context->aliases;
    query.aggregation=q->hasAggs || q->groupClause || q->havingQual;
    query.native_groups=list_length(q->groupClause);query.native_group=palloc0(sizeof(*query.native_group)*query.native_groups);index=0;
    foreach(cell,q->groupClause)query.native_group[index++]=owned_expr(get_sortgroupclause_expr(lfirst_node(SortGroupClause,cell),q->targetList),NULL,context,0);
    query.having=q->havingQual?owned_expr(q->havingQual,NULL,context,0):NULL;
    query.native_orders=list_length(q->sortClause);CsparkPgOrder *orders=palloc0(sizeof(*orders)*query.native_orders);index=0;
    foreach(cell,q->sortClause) {
        SortGroupClause *order=lfirst_node(SortGroupClause,cell);Oid function=get_opcode(order->sortop);char *name=get_opname(order->sortop);
        if(!name || get_func_namespace(function)!=PG_CATALOG_NAMESPACE || (strcmp(name,"<") && strcmp(name,">")))
            native_unsupported("unsupported_order_operator","native ORDER BY requires a built-in ascending or descending operator");
        orders[index].expression=owned_expr(get_sortgroupclause_expr(order,q->targetList),NULL,context,0);
        orders[index].descending=!strcmp(name,">");orders[index].nulls_first=order->nulls_first;++index;
    }
    query.native_order=orders;query.native_has_slice=q->limitCount || q->limitOffset;
    /* OFFSET is checked before LIMIT, matching PG Limit's recompute_limits. */
    if(q->limitOffset){bool isnull=false;int64 value=native_slice_value(q->limitOffset,context,&isnull);
        if(!isnull && value<0)ereport(ERROR,(errcode(ERRCODE_INVALID_ROW_COUNT_IN_RESULT_OFFSET_CLAUSE),errmsg("OFFSET must not be negative")));
        query.native_offset=isnull?0:(uint64)value;}
    if(q->limitCount){bool isnull=false;int64 value=native_slice_value(q->limitCount,context,&isnull);
        if(!isnull && value<0)ereport(ERROR,(errcode(ERRCODE_INVALID_ROW_COUNT_IN_LIMIT_CLAUSE),errmsg("LIMIT must not be negative")));
        query.native_has_limit=!isnull;query.native_limit=isnull?0:(uint64)value;}

    if(context->sources>2){CsparkPgNativeJoin *nodes=palloc0(sizeof(*nodes)*(2*context->sources-1));
        query.native_join_root=native_from_value(from,context,nodes,&query.native_joins);query.native_join=nodes;}
    query.join=context->sources<=2 && join?owned_expr(join->quals,NULL,context,0):NULL;query.filter=q->jointree->quals?owned_expr(q->jointree->quals,NULL,context,0):NULL;query.target=outputs;
    CsparkPgError error;void *owned=cspark_pg_adapt_native_query(&query,&error);if(!owned)cspark_pg_abi_error(&error);return owned;
}
static void native_expression_context(void *arg) {
    (void)arg;errcontext("cspark native planning [frontend/expression_adapter]");
}
static void *native_query_value(Query *q,PlanContext *context) {
    void *volatile owned=NULL;ErrorContextCallback callback;
    callback.callback=native_expression_context;callback.arg=NULL;callback.previous=error_context_stack;
    /* PG_END_TRY restores the stack saved by PG_TRY. Register inside it so
     * normal return cannot reinstall a pointer to this function's stack. */
    PG_TRY();{error_context_stack=&callback;owned=native_query_value_impl(q,context);}
    PG_FINALLY();{error_context_stack=callback.previous;}PG_END_TRY();
    return owned;
}
typedef struct NativeComposeBuild {
    PlanContext *context;
    CsparkPgNativeBlock blocks[128];
    uint32 count;
} NativeComposeBuild;
static CsparkPgField native_field(Oid oid,int32 typmod,uint32 position,bool hint) {
    CsparkPgField field;memset(&field,0,sizeof(field));field.id=position;field.type=owned_type(oid);field.nullable=1;field.name=psprintf("__pg_col_%u",position);
    if(oid==NUMERICOID){if(typmod<VARHDRSZ){if(!hint)native_unsupported("numeric_output_typmod","native scoped NUMERIC output requires a fixed typmod");typmod=((38<<16)|0)+VARHDRSZ;}typmod-=VARHDRSZ;field.precision=(typmod>>16)&65535;field.scale=typmod&2047;}
    return field;
}
static CsparkPgField *native_target_fields(Query *query,uint32 *count,bool hint) {
    ListCell *cell;uint32 n=0;foreach(cell,query->targetList)if(!lfirst_node(TargetEntry,cell)->resjunk)++n;
    if(!n || n>10000)native_unsupported("unsupported_output","native scoped output dimensions");
    CsparkPgField *fields=palloc0(sizeof(*fields)*n);n=0;
    foreach(cell,query->targetList){TargetEntry *entry=lfirst_node(TargetEntry,cell);if(entry->resjunk)continue;fields[n]=native_field(exprType((Node *)entry->expr),exprTypmod((Node *)entry->expr),n+1,hint);++n;}
    *count=n;return fields;
}
static void native_values_input(RangeTblEntry *r,PlanContext *context,CsparkPgNativeInput *input){
    if(r->lateral || !r->values_lists)native_unsupported("unsupported_values","native VALUES requires nonlateral rows");
    uint32 width=list_length(r->coltypes),rows=list_length(r->values_lists),index=0;ListCell *rowcell;
    if(!width || !rows || (uint64)width*rows>10000)native_unsupported("unsupported_values","native VALUES expression budget");
    input->kind=1;input->fields=width;input->rows=rows;
    CsparkPgField *fields=palloc0(sizeof(*fields)*width);uint32 *infer=palloc0(sizeof(*infer)*width);bool *typed_null_columns=palloc0(sizeof(bool)*width);
    for(uint32 col=0;col<width;++col){Oid type=list_nth_oid(r->coltypes,col);int32 typmod=list_nth_int(r->coltypmods,col);fields[col]=native_field(type,typmod,col+1,context->native_analysis);
        if(context->native_analysis && type==NUMERICOID && typmod<VARHDRSZ){bool all_null=true;
            foreach(rowcell,r->values_lists){Node *v=list_nth((List *)lfirst(rowcell),col);if(!IsA(v,Const) || !((Const *)v)->constisnull){all_null=false;break;}}
            if(!all_null)infer[input->infer_numeric_columns++]=col;else typed_null_columns[col]=true;
        }
    }
    input->schema=fields;input->infer_numeric_column=infer;const CsparkPgExpr **values=palloc0(sizeof(*values)*width*rows);bool saved=context->native_values_cells;context->native_values_cells=true;
    foreach(rowcell,r->values_lists){List *row=lfirst(rowcell);ListCell *cell;if(list_length(row)!=(int)width)native_unsupported("unsupported_values","native VALUES width mismatch");uint32 col=0;foreach(cell,row){
            if(typed_null_columns[col]){CsparkPgExpr *typed=palloc0(sizeof(*typed));typed->kind=CSPARK_PG_NULL;typed->type=fields[col].type;typed->precision=fields[col].precision;typed->scale=fields[col].scale;values[index++]=typed;}
            else values[index++]=owned_expr(lfirst(cell),NULL,context,0);++col;
        }}
    context->native_values_cells=saved;input->values=values;
}
static bool native_series_reference(List *clauses,List *targets){
    ListCell *cell;foreach(cell,clauses)if(expression_returns_set(get_sortgroupclause_expr(lfirst_node(SortGroupClause,cell),targets)))return true;return false;
}
typedef struct NativeTargetSeries {FuncExpr *series;Index sortgroupref,current_ref;} NativeTargetSeries;
static bool native_collect_target_series(Node *node,void *opaque){
    NativeTargetSeries *context=opaque;if(!node || IsA(node,Query))return false;check_stack_depth();
    if(cspark_pg_integer_series(node)){
        RangeTblFunction entry={0};entry.funcexpr=node;entry.funccolcount=1;FuncExpr *series=integer_series_call(&entry);
        /* PG split_pathtarget_at_srfs interns equal SRFs only when their
         * sortgrouprefs agree or at least one side has no annotation. */
        if(context->series && (!equal(context->series,series) || (context->sortgroupref && context->current_ref && context->sortgroupref!=context->current_ref)))native_unsupported("unsupported_set_function","multiple target generators unsupported");
        context->series=series;if(context->current_ref)context->sortgroupref=context->current_ref;return false;
    }
    if(IsA(node,FuncExpr) && ((FuncExpr *)node)->funcretset)native_unsupported("unsupported_set_function","target generator requires integer series");
    Index saved=context->current_ref;context->current_ref=0;bool result=expression_tree_walker(node,native_collect_target_series,opaque);context->current_ref=saved;return result;
}
static FuncExpr *native_target_series(Query *query,uint32 *phase){
    NativeTargetSeries collected={0};ListCell *cell;*phase=3;
    foreach(cell,query->targetList){TargetEntry *target=lfirst(cell);collected.current_ref=target->ressortgroupref;native_collect_target_series((Node *)target->expr,&collected);}
    FuncExpr *series=collected.series;
    if(!series){if(query->hasTargetSRFs)native_unsupported("unsupported_set_function","target generator requires a single integer series");return NULL;}
    if(native_series_reference(query->groupClause,query->targetList)){*phase=0;return series;}
    foreach(cell,query->windowClause){WindowClause *window=lfirst(cell);if(native_series_reference(window->partitionClause,query->targetList) || native_series_reference(window->orderClause,query->targetList)){*phase=1;return series;}}
    if((query->distinctClause && (!query->hasDistinctOn || !query->sortClause)) || native_series_reference(query->distinctClause,query->targetList) || native_series_reference(query->sortClause,query->targetList))*phase=2;
    return series;
}
static CsparkPgNativeGenerator *native_generator_value(FuncExpr *function,PlanContext *context,bool ordinality){
    CsparkPgNativeGenerator *value=palloc0(sizeof(*value));value->type=owned_type(function->funcresulttype);value->ordinality=ordinality;
    bool saved=context->native_generator_args;context->native_generator_args=true;
    value->start=owned_expr(linitial(function->args),NULL,context,0);value->end=owned_expr(lsecond(function->args),NULL,context,0);
    value->step=owned_expr(list_length(function->args)==3?lthird(function->args):(Node *)makeConst(function->funcresulttype,-1,InvalidOid,function->funcresulttype==INT4OID?4:8,function->funcresulttype==INT4OID?Int32GetDatum(1):Int64GetDatum(1),false,true),NULL,context,0);
    context->native_generator_args=saved;return value;
}
static uint32 native_append_block(NativeComposeBuild *build,CsparkPgNativeBlock *block) {
    if(build->count>=128)native_unsupported("unsupported_query_depth","native scoped query block limit");
    build->blocks[build->count]=*block;return ++build->count;
}
static void native_scope_permissions(QueryScope *scope,List **seen) {
    ListCell *cell;if(list_member_ptr(*seen,scope))return;*seen=lappend(*seen,scope);
    Query *q=scope->query;
    if(q->commandType!=CMD_SELECT || q->hasModifyingCTE || q->hasRecursive || q->rowMarks || q->resultRelation)native_unsupported("unsupported_statement","native composition requires nonrecursive read-only SELECT scopes");
    {uint32 phase;(void)native_target_series(q,&phase);}
    if(q->hasRowSecurity)native_unsupported("unsupported_security","native row security is not supported");
    ExecCheckPermissions(q->rtable,q->rteperminfos,true);
    foreach(cell,q->rtable){RangeTblEntry *r=lfirst(cell);if(r->securityQuals || r->lateral || r->security_barrier)native_unsupported("unsupported_security","native composition security/lateral qualifiers unsupported");}
    foreach(cell,scope->ctes)native_scope_permissions(lfirst(cell),seen);
    foreach(cell,scope->native_sublinks)native_scope_permissions(((NativeSubLinkScope *)lfirst(cell))->scope,seen);
    for(int i=1;i<=list_length(q->rtable);++i)if(scope->children[i])native_scope_permissions(scope->children[i],seen);
}
static void native_block_terminal(Query *q,PlanContext *context,CsparkPgNativeBlock *b) {
    ListCell *cell;uint32 i=0;b->orders=list_length(q->sortClause);CsparkPgOrder *orders=palloc0(sizeof(*orders)*b->orders);
    foreach(cell,q->sortClause){SortGroupClause *order=lfirst_node(SortGroupClause,cell);Oid function=get_opcode(order->sortop);char *name=get_opname(order->sortop);
        if(!name || get_func_namespace(function)!=PG_CATALOG_NAMESPACE || (strcmp(name,"<") && strcmp(name,">")))native_unsupported("unsupported_order_operator","native ORDER BY requires built-in direction");
        orders[i].expression=owned_expr(get_sortgroupclause_expr(order,q->targetList),NULL,context,0);orders[i].descending=!strcmp(name,">");orders[i].nulls_first=order->nulls_first;++i;}
    b->order=orders;b->has_slice=q->limitOffset || q->limitCount;b->with_ties=q->limitOption==LIMIT_OPTION_WITH_TIES;
    if(q->limitOffset){bool null=false;int64 value=native_slice_value(q->limitOffset,context,&null);if(!null && value<0)ereport(ERROR,(errcode(ERRCODE_INVALID_ROW_COUNT_IN_RESULT_OFFSET_CLAUSE),errmsg("OFFSET must not be negative")));b->offset=null?0:value;}
    if(q->limitCount){bool null=false;int64 value=native_slice_value(q->limitCount,context,&null);if(!null && value<0)ereport(ERROR,(errcode(ERRCODE_INVALID_ROW_COUNT_IN_LIMIT_CLAUSE),errmsg("LIMIT must not be negative")));b->has_limit=!null;b->limit=null?0:value;}
}
/* Bind a VALUES column in its real lexical graph without adding public
 * result columns. IS NULL / IS NOT NULL is an analysis-only tautology; the
 * observer sees the Binder's common column type, not an individual cell. */
static const CsparkPgExpr *native_values_type_probes(QueryScope *scope,PlanContext *context,const CsparkPgNativeInput *inputs){
    const CsparkPgExpr *predicate=NULL;if(!context->native_analysis || context->native_values_probe_scope!=scope)return NULL;
    uint32 relation=0;int index=0;ListCell *cell;foreach(cell,scope->query->rtable){RangeTblEntry *r=lfirst(cell);++index;if(!context->relation_ids[index])continue;if(r==context->native_values_probe){relation=context->relation_ids[index];break;}}
    if(!relation)cspark_pg_unsupported("native VALUES analysis scope identity");const CsparkPgNativeInput *input=&inputs[relation-1];CsparkPgExpr **predicates=palloc0(sizeof(*predicates)*input->fields);
    for(uint32 i=0;i<input->fields;++i){
        CsparkPgExpr *column=palloc0(sizeof(*column));column->kind=CSPARK_PG_COLUMN;column->type=input->schema[i].type;column->precision=input->schema[i].precision;column->scale=input->schema[i].scale;column->relation=relation;column->slot=i+1;
        CsparkPgExpr *observer=palloc0(sizeof(*observer));*observer=*column;observer->kind=CSPARK_PG_SCALAR;observer->relation=0;observer->slot=++context->next_observation;observer->value="__cspark_native_analysis_expression";observer->children=1;observer->args=palloc(sizeof(*observer->args));observer->args[0]=column;context->native_values_probe_ids[i]=observer->slot;
        CsparkPgExpr *is_null=palloc0(sizeof(*is_null)),*is_not_null=palloc0(sizeof(*is_not_null)),*either=palloc0(sizeof(*either));is_null->kind=CSPARK_PG_IS_NULL;is_null->type=2;is_null->children=1;is_null->args=palloc(sizeof(*is_null->args));is_null->args[0]=observer;*is_not_null=*is_null;is_not_null->kind=CSPARK_PG_IS_NOT_NULL;
        either->kind=CSPARK_PG_OR;either->type=2;either->children=2;either->args=palloc(2*sizeof(*either->args));either->args[0]=is_null;either->args[1]=is_not_null;
        predicates[i]=either;
    }
    uint32 count=input->fields;while(count>1){uint32 next=0;for(uint32 i=0;i<count;i+=2)predicates[next++]=i+1<count?combine(predicates[i],predicates[i+1]):predicates[i];count=next;}
    predicate=count?predicates[0]:NULL;return predicate;
}
static bool native_refresh_sublink(Node *node,void *opaque);
static uint32 native_scope_value(QueryScope *scope,NativeComposeBuild *build);
static uint32 native_set_value(Node *node,QueryScope *scope,NativeComposeBuild *build) {
    check_stack_depth();
    if(IsA(node,RangeTblRef)){Index index=((RangeTblRef *)node)->rtindex;if(index<=0 || index>=257 || !scope->children[index])native_unsupported("unsupported_set_branch","native set operations require SELECT branches");return native_scope_value(scope->children[index],build);}
    if(!IsA(node,SetOperationStmt))native_unsupported("unsupported_set_operation","invalid native set node");
    SetOperationStmt *set=(SetOperationStmt *)node;
    if(set->op!=SETOP_UNION && set->op!=SETOP_INTERSECT && set->op!=SETOP_EXCEPT)native_unsupported("unsupported_set_operation","native composition requires UNION, INTERSECT or EXCEPT");
    CsparkPgNativeBlock block;memset(&block,0,sizeof(block));block.kind=set->op==SETOP_UNION?(set->all?1:2):set->op==SETOP_INTERSECT?(set->all?4:3):(set->all?6:5);
    block.left=native_set_value(set->larg,scope,build);block.right=native_set_value(set->rarg,scope,build);block.outputs=list_length(set->colTypes);
    if(!block.outputs || block.outputs>10000 || block.outputs!=build->blocks[block.left-1].outputs || block.outputs!=build->blocks[block.right-1].outputs)native_unsupported("unsupported_set_width","native set operation width");
    CsparkPgField *fields=palloc0(sizeof(*fields)*block.outputs);uint32 i=0;ListCell *cell;
    foreach(cell,set->colTypes){Oid oid=lfirst_oid(cell);int32 typmod=list_nth_int(set->colTypmods,i);
        if(oid==NUMERICOID && typmod<VARHDRSZ){const CsparkPgField *l=&build->blocks[block.left-1].schema[i],*r=&build->blocks[block.right-1].schema[i];if(l->type==1 && r->type==1 && l->precision==r->precision && l->scale==r->scale)typmod=((l->precision<<16)|l->scale)+VARHDRSZ;}
        fields[i]=native_field(oid,typmod,i+1,build->context->native_analysis);++i;}
    block.schema=fields;return native_append_block(build,&block);
}
static uint32 native_scope_value(QueryScope *scope,NativeComposeBuild *build) {
    check_stack_depth();if(scope->native_id)return scope->native_id;
    Query *q=scope->query;ListCell *cell;PlanContext *context=build->context;
    query_tree_walker(q,native_refresh_sublink,scope,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES|QTW_EXAMINE_SORTGROUP);
    foreach(cell,scope->ctes)native_scope_value(lfirst(cell),build);
    foreach(cell,scope->native_sublinks)native_scope_value(((NativeSubLinkScope *)lfirst(cell))->scope,build);
    for(int i=1;i<=list_length(q->rtable);++i)if(scope->children[i])native_scope_value(scope->children[i],build);
    CsparkPgNativeBlock block;memset(&block,0,sizeof(block));
    FuncExpr *saved_series=context->native_series_node;uint32 series_phase=3;context->native_series_node=native_target_series(q,&series_phase);
    int saved[257];memcpy(saved,context->relation_ids,sizeof(saved));QueryScope *saved_scope=context->scope;context->scope=scope;memset(context->relation_ids,0,sizeof(context->relation_ids));
    CsparkPgNativeWindow *saved_windows=context->native_windows;List *saved_window_nodes=context->native_window_nodes;uint32 saved_window_count=context->native_window_count;
    CsparkPgNativeAggregate *saved_aggregates=context->native_aggregates;List *saved_aggregate_nodes=context->native_aggregate_nodes;uint32 saved_aggregate_count=context->native_aggregate_count;
    context->native_aggregates=palloc0(sizeof(CsparkPgNativeAggregate)*10000);
    context->native_aggregate_nodes=NIL;context->native_aggregate_count=0;
    context->native_windows=q->hasWindowFuncs?palloc0(sizeof(CsparkPgNativeWindow)*10000):NULL;context->native_window_nodes=NIL;context->native_window_count=0;
    if(q->setOperations){
        uint32 root=native_set_value(q->setOperations,scope,build);block=build->blocks[root-1];
        for(int i=1;i<257;++i)context->relation_ids[i]=1;
        native_block_terminal(q,context,&block);block.materialized=scope->native_materialized;build->blocks[root-1]=block;scope->native_id=root;
        if(context->native_analysis && (context->native_set_probe_scope==scope || context->observation_scope==scope)){
            CsparkPgNativeBlock probe;memset(&probe,0,sizeof(probe));
            CsparkPgNativeInput *input=palloc0(sizeof(*input));input->query=root;input->alias="set_type_probe";input->fields=block.outputs;input->schema=block.schema;
            CsparkPgNativeJoin *leaf=palloc0(sizeof(*leaf));leaf->source=1;
            CsparkPgOutput *targets=palloc0(sizeof(*targets)*block.outputs);
            for(uint32 col=0;col<block.outputs;++col){
                if(context->next_observation>=100000)cspark_pg_unsupported("native observation budget");
                uint32 id=++context->next_observation;if(context->native_set_probe_scope==scope)context->native_set_probe_ids[col]=id;
                CsparkPgExpr *column=palloc0(sizeof(*column));column->kind=CSPARK_PG_COLUMN;column->relation=1;column->slot=col+1;column->type=block.schema[col].type;column->precision=block.schema[col].precision;column->scale=block.schema[col].scale;
                CsparkPgExpr *observe=palloc0(sizeof(*observe));observe->kind=CSPARK_PG_SCALAR;observe->value="__cspark_native_analysis_expression";observe->slot=id;observe->type=column->type;observe->precision=column->precision;observe->scale=column->scale;observe->children=1;observe->args=palloc(sizeof(*observe->args));observe->args[0]=column;
                if(context->observation_scope==scope){
                    TargetEntry *target=get_tle_by_resno(q->targetList,col+1);if(!target || target->resjunk)cspark_pg_unsupported("native set observation target identity");
                    NativeObservation *observation=palloc0(sizeof(*observation));observation->node=(Node *)target->expr;observation->semantic=column;observation->id=id;context->observations=lappend(context->observations,observation);
                }
                targets[col].name=block.schema[col].name;targets[col].expression=observe;
            }
            probe.inputs=1;probe.input=input;probe.joins=probe.join_root=1;probe.join=leaf;probe.outputs=block.outputs;probe.schema=block.schema;probe.target=targets;
            scope->native_id=native_append_block(build,&probe);
        }
    }else {
        if(!q->jointree)native_unsupported("unsupported_from","native composition requires a FROM scope");
        uint32 inputs=0;int index=0;foreach(cell,q->rtable){RangeTblEntry *r=lfirst(cell);++index;if(r->rtekind==RTE_RELATION || r->rtekind==RTE_SUBQUERY || r->rtekind==RTE_CTE || r->rtekind==RTE_VALUES || r->rtekind==RTE_FUNCTION)context->relation_ids[index]=++inputs;else if(r->rtekind!=RTE_JOIN)native_unsupported("unsupported_source","native composition input kind");}
        if(inputs>32)native_unsupported("unsupported_source_count","native scoped source limit");
        CsparkPgNativeInput *in=palloc0(sizeof(*in)*inputs);index=0;uint32 slot=0;
        foreach(cell,q->rtable){RangeTblEntry *r=lfirst(cell);++index;if(!context->relation_ids[index])continue;CsparkPgNativeInput *a=&in[slot];a->alias=psprintf("s%u",slot+1);
            if(r->rtekind==RTE_RELATION){a->source=scope->relation_ids[index];CsparkPgError error;void *binding=cspark_pg_binding(context->bindings[a->source-1],&error);if(!binding)cspark_pg_abi_error(&error);a->fields=cspark_pg_field_count(binding);CsparkPgField *fields=palloc0(sizeof(*fields)*a->fields);for(uint32 j=0;j<a->fields;++j){if(!cspark_pg_field(binding,j,&fields[j]))cspark_pg_unsupported("native source field");fields[j].name=pstrdup(fields[j].name);}cspark_pg_plan_free(binding);a->schema=fields;}
            else if(r->rtekind==RTE_VALUES)native_values_input(r,context,a);
            else if(r->rtekind==RTE_FUNCTION){if(list_length(r->functions)!=1)native_unsupported("unsupported_source","ROWS FROM zip unsupported");FuncExpr *function=integer_series_call(linitial_node(RangeTblFunction,r->functions));a->kind=2;a->generator=native_generator_value(function,context,r->funcordinality);a->fields=r->funcordinality?2:1;CsparkPgField *fields=palloc0(sizeof(*fields)*a->fields);fields[0]=native_field(function->funcresulttype,-1,1,false);fields[0].nullable=0;if(r->funcordinality){fields[1]=native_field(INT8OID,-1,2,false);fields[1].nullable=0;}a->schema=fields;}

            else {a->query=scope->children[index]->native_id;a->fields=build->blocks[a->query-1].outputs;a->schema=build->blocks[a->query-1].schema;}++slot;}
        block.inputs=inputs;block.input=in;block.schema=native_target_fields(q,&block.outputs,context->native_analysis);block.aggregation=q->hasAggs || q->groupClause || q->groupingSets || q->havingQual;block.distinct=q->distinctClause!=NIL && !q->hasDistinctOn;block.materialized=scope->native_materialized;
        if(context->native_series_node){CsparkPgNativeProjectSet *set=palloc0(sizeof(*set));set->generator=*native_generator_value(context->native_series_node,context,false);set->phase=series_phase;block.project_set=set;}
        CsparkPgOutput *targets=palloc0(sizeof(*targets)*block.outputs);slot=0;
        foreach(cell,q->targetList){TargetEntry *entry=lfirst_node(TargetEntry,cell);if(entry->resjunk)continue;targets[slot].name=psprintf("__pg_col_%u",slot+1);targets[slot++].expression=owned_expr((Node *)entry->expr,NULL,context,0);}block.target=targets;
        if(inputs){unsigned leaves=0;foreach(cell,q->jointree->fromlist)leaves+=native_from_count(lfirst(cell),0);if(leaves!=inputs)native_unsupported("unsupported_from","native scoped Join leaf coverage");CsparkPgNativeJoin *joins=palloc0(sizeof(*joins)*(2*inputs-1));block.join_root=native_from_list(q->jointree,context,joins,&block.joins);block.join=joins;}
        if(q->hasDistinctOn){block.distinct_on=list_length(q->distinctClause);const CsparkPgExpr **keys=palloc0(sizeof(*keys)*block.distinct_on);uint32 i=0;foreach(cell,q->distinctClause)keys[i++]=owned_expr(get_sortgroupclause_expr(lfirst_node(SortGroupClause,cell),q->targetList),NULL,context,0);block.distinct_on_expression=keys;}
        block.filter=q->jointree->quals?owned_expr(q->jointree->quals,NULL,context,0):NULL;block.filter=combine((CsparkPgExpr *)block.filter,(CsparkPgExpr *)native_values_type_probes(scope,context,in));block.having=q->havingQual?owned_expr(q->havingQual,NULL,context,0):NULL;
        block.groups=list_length(q->groupClause);const CsparkPgExpr **groups=palloc0(sizeof(*groups)*block.groups);slot=0;foreach(cell,q->groupClause)groups[slot++]=owned_expr(get_sortgroupclause_expr(lfirst_node(SortGroupClause,cell),q->targetList),NULL,context,0);block.group=groups;
        if(q->groupingSets){
            List *sets=expand_grouping_sets(q->groupingSets,q->groupDistinct,4096);ListCell *setcell;uint32 setindex=0;
            if(!sets)native_unsupported("unsupported_grouping_sets","native grouping sets exceed 4096 expansion limit");
            block.grouping_sets=list_length(sets);uint32 *sizes=palloc0(sizeof(*sizes)*block.grouping_sets);const uint32 **values=palloc0(sizeof(*values)*block.grouping_sets);
            foreach(setcell,sets){List *set=lfirst(setcell);ListCell *key;uint32 keyindex=0;sizes[setindex]=list_length(set);uint32 *indices=palloc0(sizeof(*indices)*sizes[setindex]);
                foreach(key,set){uint32 position=0;bool found=false;ListCell *groupcell;foreach(groupcell,q->groupClause){SortGroupClause *group=lfirst_node(SortGroupClause,groupcell);if(group->tleSortGroupRef==(Index)lfirst_int(key)){found=true;break;}++position;}
                    if(!found)native_unsupported("unsupported_grouping_sets","grouping set reference missing from group clause");indices[keyindex++]=position;}
                values[setindex++]=indices;}
            block.grouping_set_sizes=sizes;block.grouping_set=values;
        }
        block.subqueries=list_length(scope->native_sublinks);CsparkPgNativeSubquery *subqueries=palloc0(sizeof(*subqueries)*block.subqueries);uint32 subindex=0;
        foreach(cell,scope->native_sublinks){NativeSubLinkScope *item=lfirst(cell);CsparkPgNativeSubquery *sub=&subqueries[subindex++];sub->kind=item->link->subLinkType==EXPR_SUBLINK?0:item->link->subLinkType==EXISTS_SUBLINK?1:item->link->subLinkType==ANY_SUBLINK?2:3;sub->query=item->scope->native_id;
            QueryScope *saved_test=context->native_test_scope;context->native_test_scope=item->scope;sub->test=item->link->testexpr?owned_expr(item->link->testexpr,NULL,context,0):NULL;context->native_test_scope=saved_test;}
        block.subquery=subqueries;
        native_block_terminal(q,context,&block);block.windows=context->native_window_count;block.window=context->native_windows;block.aggregates=context->native_aggregate_count;block.aggregate=context->native_aggregates;scope->native_id=native_append_block(build,&block);
    }
    context->native_windows=saved_windows;context->native_window_nodes=saved_window_nodes;context->native_window_count=saved_window_count;
    context->native_aggregates=saved_aggregates;context->native_aggregate_nodes=saved_aggregate_nodes;context->native_aggregate_count=saved_aggregate_count;
    context->native_series_node=saved_series;context->scope=saved_scope;memcpy(context->relation_ids,saved,sizeof(saved));return scope->native_id;
}
static bool native_has_sublinks(QueryScope *scope,List **seen){
    if(list_member_ptr(*seen,scope))return false;*seen=lappend(*seen,scope);if(scope->native_sublinks)return true;ListCell *cell;
    foreach(cell,scope->ctes)if(native_has_sublinks(lfirst(cell),seen))return true;
    for(int i=1;i<=list_length(scope->query->rtable);++i)if(scope->children[i] && native_has_sublinks(scope->children[i],seen))return true;return false;
}
static bool native_has_binder_values(QueryScope *scope,List **seen){
    if(list_member_ptr(*seen,scope))return false;*seen=lappend(*seen,scope);ListCell *cell;
    foreach(cell,scope->query->rtable){RangeTblEntry *r=lfirst(cell);if(r->rtekind==RTE_VALUES)return true;}
    foreach(cell,scope->ctes)if(native_has_binder_values(lfirst(cell),seen))return true;
    for(int i=1;i<=list_length(scope->query->rtable);++i)if(scope->children[i] && native_has_binder_values(scope->children[i],seen))return true;
    foreach(cell,scope->native_sublinks)if(native_has_binder_values(((NativeSubLinkScope *)lfirst(cell))->scope,seen))return true;return false;
}
static bool native_refresh_sublink(Node *node,void *opaque){
    QueryScope *scope=opaque;if(!node || IsA(node,Query))return false;
    if(IsA(node,SubLink)){SubLink *link=(SubLink *)node;ListCell *cell;foreach(cell,scope->native_sublinks){NativeSubLinkScope *item=lfirst(cell);if(item->link->subselect==link->subselect){item->link=link;break;}}return native_refresh_sublink(link->testexpr,opaque);}
    return expression_tree_walker(node,native_refresh_sublink,opaque);
}
static void native_scope_parents(QueryScope *scope,NativeComposeBuild *build,List **seen){
    if(list_member_ptr(*seen,scope))return;*seen=lappend(*seen,scope);ListCell *cell;
    if(scope->parent && scope->native_id)build->blocks[scope->native_id-1].parent=scope->parent->native_id;
    foreach(cell,scope->ctes)native_scope_parents(lfirst(cell),build,seen);
    for(int i=1;i<=list_length(scope->query->rtable);++i)if(scope->children[i])native_scope_parents(scope->children[i],build,seen);
    foreach(cell,scope->native_sublinks)native_scope_parents(((NativeSubLinkScope *)lfirst(cell))->scope,build,seen);
}
static void *native_composition_value(Query *query,PlanContext *context,List *seeds) {
    QueryScope *scope=query_scope(query,NULL,0);List *relations=NIL,*seen=NIL;native_collect_sublinks(scope,&seen);seen=NIL;scope_relations(scope,&relations,&seen);get_bindings(relations,seeds,context);
    seen=NIL;native_scope_permissions(scope,&seen);native_parameter((Node *)query,NULL);
    context->native_query=true;context->native_composition=true;NativeComposeBuild build;memset(&build,0,sizeof(build));build.context=context;
    uint32 root=native_scope_value(scope,&build);seen=NIL;bool sublinks=native_has_sublinks(scope,&seen);seen=NIL;if(sublinks)native_scope_parents(scope,&build,&seen);CsparkPgQuery out;memset(&out,0,sizeof(out));out.sources=context->sources;out.bindings=context->bindings;out.aliases=context->aliases;out.outputs=build.blocks[root-1].outputs;out.native_blocks=build.count;out.native_root=root;out.native_block=build.blocks;out.native_relations=native_relation_feature((Node *)query,NULL);seen=NIL;out.native_binder_values=native_has_binder_values(scope,&seen);out.native_binder_types=1;
    for(uint32 i=0;i<build.count;++i)out.native_with_ties|=build.blocks[i].with_ties;
    CsparkPgError error;void *result=cspark_pg_adapt_native_query(&out,&error);if(!result)cspark_pg_abi_error(&error);return result;
}
/* Native preparation assembles PG metadata from the public Binder response.
 * It never executes a business expression or calls the legacy graph inferencer. */
typedef struct NativeApplyContext {ParseState *pstate;QueryScope *scope;List *observations;} NativeApplyContext;
static int32 native_field_typmod(const CsparkPgField *field){return field->type==1?((field->precision<<16)|field->scale)+VARHDRSZ:-1;}
static Node *native_declared_boundary(ParseState *pstate,Node *value,const CsparkPgField *field){
    Oid oid=cspark_pg_output_type(field->type);int32 typmod=native_field_typmod(field);
    if(exprType(value)==oid && exprTypmod(value)==typmod)return value;
    Node *mapped=coerce_to_target_type(pstate,value,exprType(value),oid,typmod,COERCION_EXPLICIT,COERCE_EXPLICIT_CAST,-1);
    if(!mapped)native_unsupported("unsupported_public_boundary","native Binder result cannot be represented by a PG declaration");assign_expr_collations(pstate,mapped);return mapped;
}
static bool native_sum_public_boundary(Node *value,const char *kernel,CsparkPgField *field){
    if(!kernel || strcmp(kernel,"HUGEINT") || !native_integer_sum(value,NULL))return false;
    field->type=1;field->precision=38;field->scale=0;return true;
}
static void native_read_scope_fields(void *result,Query *query,uint32 count,CsparkPgField *fields){
    if(cspark_pg_native_analysis_field_count(result)!=count)native_unsupported("analysis_result_width","native Binder result width changed");
    uint32 i=0;ListCell *cell;foreach(cell,query->targetList){TargetEntry *target=lfirst(cell);if(target->resjunk)continue;const char *kernel=NULL;int public_type=0;
        if(!cspark_pg_native_analysis_field(result,i,&fields[i],&kernel,&public_type))cspark_pg_unsupported("missing native analysis result field");
        if(!public_type && !native_sum_public_boundary((Node *)target->expr,kernel,&fields[i]))native_unsupported("unsupported_public_type",psprintf("native result type %s needs an explicit public CAST",kernel));
        fields[i].name=pstrdup(fields[i].name);++i;
    }
}
static void native_read_fields(void *result,uint32 count,CsparkPgField *fields){
    if(cspark_pg_native_analysis_field_count(result)!=count)native_unsupported("analysis_result_width","native Binder result width changed");
    for(uint32 i=0;i<count;++i){const char *kernel=NULL;int public_type=0;
        if(!cspark_pg_native_analysis_field(result,i,&fields[i],&kernel,&public_type))cspark_pg_unsupported("missing native analysis result field");
        if(!public_type)native_unsupported("unsupported_public_type",psprintf("native result type %s needs an explicit public CAST",kernel));fields[i].name=pstrdup(fields[i].name);
    }
}
/* Reinstall declarations only: no common-type inference or expression
 * evaluation. Keep RTE identity because a pending VALUES analysis owns one. */
typedef struct NativeScopeLinks {QueryScope *scope;uint32 next;} NativeScopeLinks;
static bool native_relink_sublinks(Node *node,void *opaque){
    NativeScopeLinks *links=opaque;if(!node || IsA(node,Query))return false;
    if(IsA(node,SubLink)){
        if(links->next>=list_length(links->scope->native_sublinks))cspark_pg_unsupported("native SubLink relink identity");
        NativeSubLinkScope *item=list_nth(links->scope->native_sublinks,links->next++);SubLink *link=(SubLink *)node;
        link->subselect=(Node *)item->scope->query;item->link=link;
        return native_relink_sublinks(link->testexpr,links);
    }
    return expression_tree_walker(node,native_relink_sublinks,links);
}
static void native_relink_scope_queries(QueryScope *scope){
    int index=0;ListCell *cell;foreach(cell,scope->query->rtable){RangeTblEntry *r=lfirst(cell);++index;
        if(r->rtekind==RTE_SUBQUERY){if(!scope->children[index])cspark_pg_unsupported("native derived relink identity");r->subquery=scope->children[index]->query;}}
    foreach(cell,scope->query->cteList){CommonTableExpr *cte=lfirst(cell);QueryScope *body=NULL;ListCell *candidate;
        foreach(candidate,scope->ctes){QueryScope *s=lfirst(candidate);if(s->cte_name && !strcmp(s->cte_name,cte->ctename)){body=s;break;}}
        if(!body)cspark_pg_unsupported("native CTE relink identity");cte->ctequery=(Node *)body->query;}
    NativeScopeLinks links={scope,0};query_tree_walker(scope->query,native_relink_sublinks,&links,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES|QTW_EXAMINE_SORTGROUP);
    if(links.next!=list_length(scope->native_sublinks))cspark_pg_unsupported("native SubLink relink coverage");
}
static void native_refresh_query_bindings(QueryScope *scope){
    Query *query=scope->query;List *rtable=query->rtable;
    Query *updated=query_tree_mutator(query,refresh_derived_var,scope,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES);
    ListCell *oldcell,*newcell;forboth(oldcell,rtable,newcell,updated->rtable){RangeTblEntry *old=lfirst(oldcell),*value=lfirst(newcell);*old=*value;}
    updated->rtable=rtable;*query=*updated;native_relink_scope_queries(scope);
}
static void native_refresh_cte_declarations(QueryScope *scope){
    Query *query=scope->query;ListCell *cell;
    foreach(cell,query->rtable){RangeTblEntry *r=lfirst(cell);if(r->rtekind==RTE_CTE){QueryScope *body=cte_scope(scope,r);r->coltypes=NIL;r->coltypmods=NIL;r->colcollations=NIL;ListCell *target;foreach(target,body->query->targetList){TargetEntry *entry=lfirst(target);if(entry->resjunk)continue;NativeOutputDeclaration d=native_output_declaration(body->query,entry);r->coltypes=lappend_oid(r->coltypes,d.type);r->coltypmods=lappend_int(r->coltypmods,d.typmod);r->colcollations=lappend_oid(r->colcollations,d.collation);}}}
    foreach(cell,query->cteList){CommonTableExpr *cte=lfirst(cell);QueryScope *body=NULL;ListCell *candidate;foreach(candidate,scope->ctes){QueryScope *s=lfirst(candidate);if(s->cte_name && !strcmp(s->cte_name,cte->ctename)){body=s;break;}}if(!body)continue;cte->ctecoltypes=NIL;cte->ctecoltypmods=NIL;cte->ctecolcollations=NIL;ListCell *target;foreach(target,body->query->targetList){TargetEntry *entry=lfirst(target);if(entry->resjunk)continue;NativeOutputDeclaration d=native_output_declaration(body->query,entry);cte->ctecoltypes=lappend_oid(cte->ctecoltypes,d.type);cte->ctecoltypmods=lappend_int(cte->ctecoltypmods,d.typmod);cte->ctecolcollations=lappend_oid(cte->ctecolcollations,d.collation);}}
}
static void native_refresh_scope_bindings(QueryScope *scope,List **seen){
    if(list_member_ptr(*seen,scope))return;*seen=lappend(*seen,scope);ListCell *cell;
    native_refresh_query_bindings(scope);
    foreach(cell,scope->ctes)native_refresh_scope_bindings(lfirst(cell),seen);
    for(int i=1;i<=list_length(scope->query->rtable);++i)if(scope->children[i])native_refresh_scope_bindings(scope->children[i],seen);
    foreach(cell,scope->native_sublinks)native_refresh_scope_bindings(((NativeSubLinkScope *)lfirst(cell))->scope,seen);
    native_refresh_cte_declarations(scope);native_refresh_query_bindings(scope);
}
static void *native_describe_scope(QueryScope *scope,PlanContext *context,bool observe);
static void native_prepare_values_rte(ParseState *pstate,QueryScope *scope,RangeTblEntry *r){
    if(query_has_sublink((Node *)r->values_lists,NULL)){
        uint32 width=list_length(r->coltypes);PlanContext context;memset(&context,0,sizeof(context));context.native_values_probe_scope=scope;context.native_values_probe=r;context.native_values_probe_ids=palloc0(sizeof(uint32)*width);
        CsparkPgField *fields=palloc0(sizeof(*fields)*width);bool *found=palloc0(sizeof(bool)*width);void *volatile result=native_describe_scope(scope,&context,false);
        PG_TRY();{
            for(uint32 i=0;i<cspark_pg_native_analysis_expression_count(result);++i){CsparkPgField field;const char *kernel=NULL;int public_type=0;
                if(!cspark_pg_native_analysis_expression(result,i,&field,&kernel,&public_type))cspark_pg_unsupported("native VALUES expression analysis response");
                for(uint32 col=0;col<width;++col)if(field.id==context.native_values_probe_ids[col]){if(!public_type)native_unsupported("unsupported_values_public_type",psprintf("native VALUES column type %s needs an explicit public CAST",kernel));fields[col]=field;found[col]=true;}
            }
            for(uint32 i=0;i<width;++i)if(!found[i])cspark_pg_unsupported("native VALUES column analysis response missing");
        }PG_FINALLY();{cspark_pg_native_analysis_result_free(result);}PG_END_TRY();
        r->coltypes=NIL;r->coltypmods=NIL;r->colcollations=NIL;
        for(uint32 i=0;i<width;++i){r->coltypes=lappend_oid(r->coltypes,cspark_pg_output_type(fields[i].type));r->coltypmods=lappend_int(r->coltypmods,native_field_typmod(&fields[i]));r->colcollations=lappend_oid(r->colcollations,fields[i].type==3?C_COLLATION_OID:InvalidOid);}
        ListCell *rowcell;foreach(rowcell,r->values_lists){List *row=lfirst(rowcell);for(uint32 i=0;i<width;++i)list_nth_cell(row,i)->ptr_value=native_declared_boundary(pstate,list_nth(row,i),&fields[i]);}
        return;
    }
    PlanContext context;memset(&context,0,sizeof(context));context.validating=true;context.native_query=true;context.native_composition=true;context.native_analysis=true;context.scope=scope;
    CsparkPgNativeInput input;memset(&input,0,sizeof(input));input.alias="s1";native_values_input(r,&context,&input);
    CsparkPgExpr *columns=palloc0(sizeof(*columns)*input.fields);CsparkPgOutput *targets=palloc0(sizeof(*targets)*input.fields);
    for(uint32 i=0;i<input.fields;++i){columns[i].kind=CSPARK_PG_COLUMN;columns[i].relation=1;columns[i].slot=i+1;columns[i].type=input.schema[i].type;columns[i].precision=input.schema[i].precision;columns[i].scale=input.schema[i].scale;targets[i].name=input.schema[i].name;targets[i].expression=&columns[i];}
    CsparkPgNativeJoin leaf;memset(&leaf,0,sizeof(leaf));leaf.source=1;
    CsparkPgNativeBlock block;memset(&block,0,sizeof(block));block.inputs=1;block.input=&input;block.joins=block.join_root=1;block.join=&leaf;block.outputs=input.fields;block.schema=input.schema;block.target=targets;
    CsparkPgQuery query;memset(&query,0,sizeof(query));query.outputs=input.fields;query.native_blocks=query.native_root=1;query.native_block=&block;query.native_binder_values=1;
    CsparkPgField *fields=palloc0(sizeof(*fields)*input.fields);void *volatile result=cspark_pg_describe_native(&query);
    PG_TRY();{native_read_fields(result,input.fields,fields);}PG_FINALLY();{cspark_pg_native_analysis_result_free(result);}PG_END_TRY();
    r->coltypes=NIL;r->coltypmods=NIL;r->colcollations=NIL;
    for(uint32 i=0;i<input.fields;++i){Oid oid=cspark_pg_output_type(fields[i].type);r->coltypes=lappend_oid(r->coltypes,oid);r->coltypmods=lappend_int(r->coltypmods,native_field_typmod(&fields[i]));r->colcollations=lappend_oid(r->colcollations,fields[i].type==3?C_COLLATION_OID:InvalidOid);}
    ListCell *rowcell;foreach(rowcell,r->values_lists){List *row=lfirst(rowcell);for(uint32 i=0;i<input.fields;++i)list_nth_cell(row,i)->ptr_value=native_declared_boundary(pstate,list_nth(row,i),&fields[i]);}
}
static void native_reset_scope_ids(QueryScope *scope,List **seen){
    if(list_member_ptr(*seen,scope))return;*seen=lappend(*seen,scope);scope->native_id=0;ListCell *cell;foreach(cell,scope->native_sublinks)native_reset_scope_ids(((NativeSubLinkScope *)lfirst(cell))->scope,seen);foreach(cell,scope->ctes)native_reset_scope_ids(lfirst(cell),seen);for(int i=1;i<=list_length(scope->query->rtable);++i)if(scope->children[i])native_reset_scope_ids(scope->children[i],seen);
}
static void *native_describe_scope(QueryScope *scope,PlanContext *context,bool observe){
    QueryScope *observed_scope=scope,*lexical_root=scope;while(lexical_root->parent)lexical_root=lexical_root->parent;List *lexical_seen=NIL;context->native_lexical_analysis=native_has_sublinks(lexical_root,&lexical_seen);if(context->native_lexical_analysis)scope=lexical_root;
    List *relations=NIL,*seen=NIL;native_refresh_scope_bindings(scope,&seen);seen=NIL;scope_relations(scope,&relations,&seen);get_bindings(relations,NIL,context);seen=NIL;native_scope_permissions(scope,&seen);native_parameter((Node *)scope->query,NULL);
    context->validating=true;context->native_query=true;context->native_composition=true;context->native_analysis=true;context->observation_scope=observe?observed_scope:NULL;
    seen=NIL;native_reset_scope_ids(scope,&seen);NativeComposeBuild build;memset(&build,0,sizeof(build));build.context=context;
    uint32 root=native_scope_value(scope,&build);seen=NIL;bool sublinks=native_has_sublinks(scope,&seen);seen=NIL;if(sublinks)native_scope_parents(scope,&build,&seen);CsparkPgQuery query;memset(&query,0,sizeof(query));query.sources=context->sources;query.bindings=context->bindings;query.aliases=context->aliases;query.outputs=build.blocks[root-1].outputs;query.native_blocks=build.count;query.native_root=root;query.native_block=build.blocks;query.native_relations=native_relation_feature((Node *)scope->query,NULL);seen=NIL;query.native_binder_values=native_has_binder_values(scope,&seen);query.native_binder_types=1;
    for(uint32 i=0;i<build.count;++i)query.native_with_ties|=build.blocks[i].with_ties;
    return cspark_pg_describe_native(&query);
}
static Node *native_apply_expression(Node *node,void *opaque){
    NativeApplyContext *context=opaque;if(!node || IsA(node,Query))return node;
    Node *value=expression_tree_mutator(node,native_apply_expression,opaque);NativeObservation *observed=NULL;ListCell *cell;
    foreach(cell,context->observations){NativeObservation *entry=lfirst(cell);if(entry->node==node){observed=entry;break;}}
    if(!observed || !observed->public_type)return value; // Opaque intermediates stay inside the native kernel.
    /* These nodes retain their original PG identity for syntax, ACL and
     * dependencies. Only the native Binder owns the post-adaptation signature;
     * externalExecution prevents evaluating this metadata tree in PG. */
    if(IsA(value,OpExpr) || IsA(value,DistinctExpr) || IsA(value,NullIfExpr)){
        ((OpExpr *)value)->opresulttype=cspark_pg_output_type(observed->field.type);
    }else if(IsA(value,FuncExpr)){
        FuncExpr *function=(FuncExpr *)value;
        /* Explicit/implicit CAST forms keep their declared destination. */
        if(function->funcformat==COERCE_EXPLICIT_CALL)
            function->funcresulttype=cspark_pg_output_type(observed->field.type);
    }else if(IsA(value,Aggref)){
        ((Aggref *)value)->aggtype=cspark_pg_output_type(observed->field.type);
    }else if(IsA(value,WindowFunc)){
        ((WindowFunc *)value)->wintype=cspark_pg_output_type(observed->field.type);
    }else if(IsA(value,CaseExpr)){
        CaseExpr *expression=(CaseExpr *)value;expression->casetype=cspark_pg_output_type(observed->field.type);foreach(cell,expression->args){CaseWhen *arm=lfirst(cell);arm->result=(Expr *)native_declared_boundary(context->pstate,(Node *)arm->result,&observed->field);}expression->defresult=(Expr *)native_declared_boundary(context->pstate,(Node *)expression->defresult,&observed->field);
    }else if(IsA(value,CoalesceExpr)){
        CoalesceExpr *expression=(CoalesceExpr *)value;expression->coalescetype=cspark_pg_output_type(observed->field.type);foreach(cell,expression->args)lfirst(cell)=native_declared_boundary(context->pstate,lfirst(cell),&observed->field);
    }else if(IsA(value,MinMaxExpr)){
        MinMaxExpr *expression=(MinMaxExpr *)value;expression->minmaxtype=cspark_pg_output_type(observed->field.type);foreach(cell,expression->args)lfirst(cell)=native_declared_boundary(context->pstate,lfirst(cell),&observed->field);
    }
    return native_declared_boundary(context->pstate,value,&observed->field);
}
typedef struct NativeSetClone {QueryScope *owner;Query *replacement,*observed;uint32 matches;} NativeSetClone;
typedef struct NativeSetCloneLinks {QueryScope *scope;NativeSetClone *clone;uint32 next;unsigned depth;} NativeSetCloneLinks;
static Query *native_clone_scope_probe(QueryScope *scope,NativeSetClone *clone,unsigned depth);
static Node *native_clone_scope_links(Node *node,void *opaque){
    NativeSetCloneLinks *links=opaque;if(!node || IsA(node,Query))return node;check_stack_depth();
    if(IsA(node,SubLink)){
        if(links->next>=list_length(links->scope->native_sublinks))cspark_pg_unsupported("native clone SubLink identity");
        NativeSubLinkScope *item=list_nth(links->scope->native_sublinks,links->next++);
        SubLink *result=copyObject((SubLink *)node);
        result->subselect=(Node *)native_clone_scope_probe(item->scope,links->clone,links->depth+1);
        result->testexpr=native_clone_scope_links(result->testexpr,links);return (Node *)result;
    }
    return expression_tree_mutator(node,native_clone_scope_links,links);
}
static Query *native_clone_scope_probe(QueryScope *scope,NativeSetClone *clone,unsigned depth){
    check_stack_depth();if(depth>=64)cspark_pg_unsupported("native clone scope depth");
    bool match=scope==clone->owner;Query *result=copyObject(match?clone->replacement:scope->query);
    NativeSetCloneLinks links={scope,clone,0,depth};
    result=query_tree_mutator(result,native_clone_scope_links,&links,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES);
    if(links.next!=list_length(scope->native_sublinks))cspark_pg_unsupported("native clone SubLink coverage");
    /* Scope edges are authoritative: metadata rewrites may have copied the
     * Query-owned child pointers, while RTE positions/CTE names stay stable. */
    int index=0;ListCell *cell;foreach(cell,result->rtable){RangeTblEntry *r=lfirst(cell);++index;
        if(r->rtekind==RTE_SUBQUERY){if(!scope->children[index] || scope->children[index]->parent!=scope)cspark_pg_unsupported("native clone derived scope identity");r->subquery=native_clone_scope_probe(scope->children[index],clone,depth+1);}}
    foreach(cell,result->cteList){CommonTableExpr *cte=lfirst(cell);QueryScope *body=NULL;ListCell *candidate;
        foreach(candidate,scope->ctes){QueryScope *s=lfirst(candidate);if(s->cte_name && !strcmp(s->cte_name,cte->ctename)){body=s;break;}}
        if(!body)cspark_pg_unsupported("native clone CTE identity");cte->ctequery=(Node *)native_clone_scope_probe(body,clone,depth+1);}
    if(match){clone->observed=result;++clone->matches;}return result;
}
static QueryScope *native_find_probe_scope(QueryScope *scope,Query *query,List **seen){
    if(list_member_ptr(*seen,scope))return NULL;*seen=lappend(*seen,scope);if(scope->query==query)return scope;
    ListCell *cell;QueryScope *found;
    foreach(cell,scope->ctes)if((found=native_find_probe_scope(lfirst(cell),query,seen)))return found;
    for(int i=1;i<=list_length(scope->query->rtable);++i)if(scope->children[i] && (found=native_find_probe_scope(scope->children[i],query,seen)))return found;
    foreach(cell,scope->native_sublinks)if((found=native_find_probe_scope(((NativeSubLinkScope *)lfirst(cell))->scope,query,seen)))return found;
    return NULL;
}
static void native_prepare_set_types(ParseState *pstate,QueryScope *owner,Node *node){
    if(!IsA(node,SetOperationStmt))return;SetOperationStmt *set=(SetOperationStmt *)node;
    native_prepare_set_types(pstate,owner,set->larg);native_prepare_set_types(pstate,owner,set->rarg);
    Query *probe=copyObject(owner->query);probe->setOperations=copyObject(node);probe->sortClause=NIL;probe->limitCount=NULL;probe->limitOffset=NULL;
    QueryScope *original_root=owner;while(original_root->parent)original_root=original_root->parent;
    NativeSetClone clone={owner,probe,NULL,0};Query *root_query=native_clone_scope_probe(original_root,&clone,0);
    if(clone.matches!=1 || !clone.observed)cspark_pg_unsupported("native set probe owner identity");
    QueryScope *root=query_scope(root_query,NULL,0);List *seen=NIL;native_collect_sublinks(root,&seen);seen=NIL;
    QueryScope *scope=native_find_probe_scope(root,clone.observed,&seen);if(!scope)cspark_pg_unsupported("native set probe scope identity");
    PlanContext context;memset(&context,0,sizeof(context));uint32 width=list_length(set->colTypes);
    context.native_set_probe_scope=scope;context.native_set_probe_ids=palloc0(sizeof(uint32)*width);
    CsparkPgField *fields=palloc0(sizeof(*fields)*width);bool *found=palloc0(sizeof(bool)*width);void *volatile result=native_describe_scope(scope,&context,false);
    PG_TRY();{
        for(uint32 i=0;i<cspark_pg_native_analysis_expression_count(result);++i){CsparkPgField field;const char *kernel=NULL;int public_type=0;
            if(!cspark_pg_native_analysis_expression(result,i,&field,&kernel,&public_type))cspark_pg_unsupported("native set probe analysis response");
            for(uint32 col=0;col<width;++col)if(field.id==context.native_set_probe_ids[col]){if(!public_type)native_unsupported("unsupported_set_public_type","native set result needs an explicit public CAST");fields[col]=field;found[col]=true;}
        }
        for(uint32 col=0;col<width;++col)if(!found[col])cspark_pg_unsupported("missing native set type observation");
    }PG_FINALLY();{cspark_pg_native_analysis_result_free(result);}PG_END_TRY();
    set->colTypes=NIL;set->colTypmods=NIL;set->colCollations=NIL;
    for(uint32 i=0;i<width;++i){set->colTypes=lappend_oid(set->colTypes,cspark_pg_output_type(fields[i].type));set->colTypmods=lappend_int(set->colTypmods,native_field_typmod(&fields[i]));set->colCollations=lappend_oid(set->colCollations,fields[i].type==3?C_COLLATION_OID:InvalidOid);}
}
static Node *native_expand_join_alias(Node *node,void *opaque){
    QueryScope *scope=opaque;if(!node || IsA(node,Query))return node;
    if(IsA(node,Var)){Var *var=(Var *)node;if(!var->varlevelsup && var->varno>0 && var->varno<=list_length(scope->query->rtable) && rt_fetch(var->varno,scope->query->rtable)->rtekind==RTE_JOIN)return flatten_join_alias_vars(NULL,scope->query,node);}
    return expression_tree_mutator(node,native_expand_join_alias,opaque);
}
/* Test original parameter provenance before Binder metadata can supply a
 * nominal DECIMAL typmod. This is admission, never result type inference. */
static bool native_unbounded_numeric_parameter(Node *node,void *unused){
    if(!node || IsA(node,Query))return false;check_stack_depth();
    if(IsA(node,Param)){Param *p=(Param *)node;return p->paramkind==PARAM_EXTERN && p->paramtype==NUMERICOID && p->paramtypmod<VARHDRSZ;}
    if(IsA(node,FuncExpr)){FuncExpr *cast=(FuncExpr *)node;if(cast->funcresulttype==NUMERICOID && exprTypmod(node)>=VARHDRSZ && cast->funcformat!=COERCE_EXPLICIT_CALL)return false;}
    return expression_tree_walker(node,native_unbounded_numeric_parameter,unused);
}
static void native_prepare_scope(ParseState *pstate,QueryScope *scope){
    if(scope->converted)return;List *seen=NIL;QueryScope *lexical_root=scope;while(lexical_root->parent)lexical_root=lexical_root->parent;bool sublinks=native_has_sublinks(lexical_root,&seen);seen=NIL;Query *query=scope->query;ListCell *cell;
    foreach(cell,scope->ctes)native_prepare_scope(pstate,lfirst(cell));for(int i=1;i<=list_length(query->rtable);++i)if(scope->children[i])native_prepare_scope(pstate,scope->children[i]);
    foreach(cell,query->rtable){RangeTblEntry *r=lfirst(cell);if(r->rtekind==RTE_VALUES)native_prepare_values_rte(pstate,scope,r);}
    foreach(cell,scope->native_sublinks)native_prepare_scope(pstate,((NativeSubLinkScope *)lfirst(cell))->scope);
    Query *updated=query_tree_mutator(query,refresh_derived_var,scope,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES);*query=*updated;native_relink_scope_queries(scope);
    updated=query_tree_mutator(query,native_expand_join_alias,scope,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES);*query=*updated;native_relink_scope_queries(scope);
    native_refresh_cte_declarations(scope);
    if(query->setOperations){native_prepare_set_types(pstate,scope,query->setOperations);SetOperationStmt *set=(SetOperationStmt *)query->setOperations;uint32 col=0;foreach(cell,query->targetList){TargetEntry *entry=lfirst(cell);if(entry->resjunk)continue;if(!IsA(entry->expr,Var))native_unsupported("analysis_set_output","native set output must be positional");Var *v=(Var *)entry->expr;v->vartype=list_nth_oid(set->colTypes,col);v->vartypmod=list_nth_int(set->colTypmods,col);v->varcollid=list_nth_oid(set->colCollations,col++);}}
    PlanContext context;memset(&context,0,sizeof(context));uint32 outputs=0;foreach(cell,query->targetList)if(!((TargetEntry *)lfirst(cell))->resjunk)++outputs;CsparkPgField *fields=palloc0(sizeof(*fields)*outputs);void *volatile result=native_describe_scope(scope,&context,true);
    PG_TRY();{
        if(!sublinks || scope==lexical_root)native_read_scope_fields(result,query,outputs,fields);
        for(uint32 i=0;i<cspark_pg_native_analysis_expression_count(result);++i){CsparkPgField field;const char *kernel=NULL;int public_type=0;if(!cspark_pg_native_analysis_expression(result,i,&field,&kernel,&public_type))cspark_pg_unsupported("native expression analysis response");ListCell *item;foreach(item,context.observations){NativeObservation *observation=lfirst(item);if(observation->id==field.id){observation->field=field;observation->public_type=public_type!=0;observation->kernel_type=pstrdup(kernel);}}}
    }PG_FINALLY();{cspark_pg_native_analysis_result_free(result);}PG_END_TRY();
    if(sublinks && scope!=lexical_root){uint32 position=0;foreach(cell,query->targetList){TargetEntry *target=lfirst(cell);if(target->resjunk)continue;NativeObservation *found=NULL;ListCell *item;foreach(item,context.observations){NativeObservation *candidate=lfirst(item);if(candidate->node==(Node *)target->expr){found=candidate;break;}}if(!found)native_unsupported("missing_subquery_observation",psprintf("native scoped output %u has no Binder observation",position+1));if(!found->public_type && !native_sum_public_boundary((Node *)target->expr,found->kernel_type,&found->field))native_unsupported("unsupported_subquery_public_type",psprintf("native scoped output %u type %s needs an explicit public CAST",position+1,found->kernel_type?found->kernel_type:"unknown"));fields[position++]=found->field;}}
    uint32 public_index=0;foreach(cell,query->targetList){TargetEntry *entry=lfirst(cell);if(entry->resjunk)continue;
        if(fields[public_index++].type==1 && native_unbounded_numeric_parameter((Node *)entry->expr,NULL))
            native_unsupported("numeric_output_typmod","native NUMERIC parameter output requires an explicit fixed typmod cast");}
    NativeApplyContext apply={pstate,scope,context.observations};updated=query_tree_mutator(query,native_apply_expression,&apply,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES);*query=*updated;native_relink_scope_queries(scope);
    uint32 position=0;foreach(cell,query->targetList){TargetEntry *entry=lfirst(cell);if(!entry->resjunk)entry->expr=(Expr *)native_declared_boundary(pstate,(Node *)entry->expr,&fields[position++]);}
    List *clauses=list_concat(list_concat(list_copy(query->sortClause),list_copy(query->groupClause)),list_copy(query->distinctClause));foreach(cell,clauses){SortGroupClause *key=lfirst(cell);TargetEntry *target=get_sortgroupclause_tle(key,query->targetList);bool descending=OidIsValid(key->sortop) && !strcmp(get_opname(key->sortop),">");Oid lt,eq,gt;get_sort_group_operators(exprType((Node *)target->expr),true,true,true,&lt,&eq,&gt,&key->hashable);key->eqop=eq;if(OidIsValid(key->sortop))key->sortop=descending?gt:lt;}
    scope->converted=true;
}
static void native_prepare_query_types(ParseState *pstate,Query *query){
    QueryScope *scope=query_scope(query,NULL,0);List *seen=NIL;native_collect_sublinks(scope,&seen);native_prepare_scope(pstate,scope);
}

static PlannedStmt *plan_native_query(Query *q) {
    PlanContext context;
    void *volatile owned=NULL;char *wire=NULL;PlannedStmt *planned;Result *result;bool rls=false;
    if(q->commandType!=CMD_SELECT || q->hasModifyingCTE || q->rowMarks || q->resultRelation)
        native_unsupported("unsupported_statement","native planning requires a read-only SELECT");
    {uint32 phase;(void)native_target_series(q,&phase);}
    if(q->hasRowSecurity)native_unsupported("unsupported_security","native row security is not supported");
    native_parameter((Node *)q,NULL);
    memset(&context,0,sizeof(context));context.validating=true;
    owned=native_composition_value(q,&context,NIL);
    PG_TRY();{wire=pstrdup(cspark_pg_plan_wire(owned));}PG_FINALLY();{cspark_pg_plan_free(owned);}PG_END_TRY();
    /* Metadata shell only. externalExecution prevents any business PG Executor entry. */
    planned=makeNode(PlannedStmt);result=makeNode(Result);result->plan.targetlist=copyObject(q->targetList);
    planned->commandType=CMD_SELECT;planned->queryId=q->queryId;planned->canSetTag=q->canSetTag;
    planned->planTree=(Plan *)result;planned->rtable=copyObject(q->rtable);planned->permInfos=copyObject(q->rteperminfos);
    planned->stmt_location=q->stmt_location;planned->stmt_len=q->stmt_len;planned->dependsOnRole=true;
    extract_query_dependencies((Node *)q,&planned->relationOids,&planned->invalItems,&rls);
    if(rls)native_unsupported("unsupported_security","native Query RLS unsupported");
    planned->externalExecution=true;planned->externalFunctionChecks=list_copy(q->externalFunctionChecks);
    add_function_dependencies(planned,planned->externalFunctionChecks);
    planned->externalBindings=list_make2(makeString(pstrdup("CSPARK_NATIVE_QUERY_4")),makeString(wire));
    for(int i=0;i<context.sources;++i)planned->externalBindings=lappend(planned->externalBindings,makeString(pstrdup(i<context.sources?context.bindings[i]:"")));
    planned->externalBindings=lappend(planned->externalBindings,copyObject(q));
    return planned;
}
PlannedStmt *cspark_pg_plan_business(Query *q,const char *text,int options,ParamListInfo params,planner_hook_type old_planner) {
    PlanContext context;PlannedStmt *planned;ListCell *cell;StringInfoData ordering;uint64 phase_started;
    if(!cspark_pg_business(q)){
        cspark_pg_local_guard((Node *)q,NULL);
        return old_planner?old_planner(q,text,options,params):standard_planner(q,text,options,params);
    }
    if(!q->externalFunctionChecksSet)cspark_pg_unsupported("business query lacks original function permission metadata");
    check_function_permissions(q->externalFunctionChecks);
    if(q->commandType==CMD_INSERT)return plan_insert(q,text,options,params,old_planner);
    if(cspark_native_planning) {
        if(XactIsoLevel!=XACT_READ_COMMITTED)cspark_pg_unsupported("native business reads require READ COMMITTED");
        if(IsTransactionBlock() && !XactReadOnly)
            ereport(ERROR,(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),errmsg("cspark business queries require autocommit or BEGIN READ ONLY; PG local transactions do not enlist business data")));
        ExecCheckPermissions(q->rtable,q->rteperminfos,true);
        return plan_native_query(q);
    }
    if(q->commandType!=CMD_SELECT || q->hasModifyingCTE ||
        q->rowMarks || q->resultRelation || list_length(q->rtable)>256)cspark_pg_unsupported("unsupported business query shape");
    phase_started=cspark_pg_phase_clock();
    if(XactIsoLevel!=XACT_READ_COMMITTED)cspark_pg_unsupported("business reads currently use statement-scoped fixed contexts at READ COMMITTED only");
    if(IsTransactionBlock() && !XactReadOnly)ereport(ERROR,(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),errmsg("cspark business queries require autocommit or BEGIN READ ONLY; PG local transactions do not enlist business data")));
    ExecCheckPermissions(q->rtable,q->rteperminfos,true);
    memset(&context,0,sizeof(context));context.validating=true;query_bindings(q,&context);validate_scope(context.scope,&context);
    initStringInfo(&ordering);appendStringInfo(&ordering,"CSPARK_ORDER 3 %d",list_length(q->sortClause));
    foreach(cell,q->sortClause){SortGroupClause *key=lfirst(cell);char *name=get_opname(key->sortop);
        if(!name || (strcmp(name,"<") && strcmp(name,">")))cspark_pg_unsupported("unsupported SQL ordering operator");
        appendStringInfo(&ordering," %u %d %d",key->tleSortGroupRef,!strcmp(name,">"),key->nulls_first);}
    /* Preserve the converter's pre-optimizer signature. Folded constants can
     * have a smaller inferred decimal width without changing the query type. */
    {unsigned count=0;foreach(cell,q->targetList)if(!((TargetEntry *)lfirst(cell))->resjunk)++count;
        appendStringInfo(&ordering," RESULT %u",count);
        foreach(cell,q->targetList){TargetEntry *target=lfirst(cell);uint32 kind,precision=0,scale=0;int32 typmod;
            if(target->resjunk)continue;kind=owned_type(exprType((Node *)target->expr));typmod=exprTypmod((Node *)target->expr);
            if(kind==1){if(typmod<VARHDRSZ)cspark_pg_unsupported("converter output lacks fixed NUMERIC typmod");precision=((typmod-VARHDRSZ)>>16)&65535;scale=(typmod-VARHDRSZ)&2047;}
            appendStringInfo(&ordering," %u %u %u",kind,precision,scale);
        }
    }
    appendStringInfo(&ordering," NESTED_ORDER %d",query_tree_walker(q,nested_sql_order,NULL,0)?1:0);
    /* Keep a value-independent PG plan even for custom-plan requests. PG must
     * not fold a NULL/false binding into Result or hide the admitted shape. */
    cspark_pg_phase_record("preplan_prepare",phase_started);phase_started=cspark_pg_phase_clock();
    /* Presorted DISTINCT can project an argument below its aggregate's
     * NULL/FILTER guard. C++ owns aggregate input evaluation and DISTINCT;
     * do not import this PG-only physical pre-evaluation into the owned DAG. */
    {const bool saved_presorted=enable_presorted_aggregate;
        PG_TRY();
        {
            enable_presorted_aggregate=false;
            planned=old_planner?old_planner(q,text,options,NULL):standard_planner(q,text,options,NULL);
        }
        PG_FINALLY();
        {
            enable_presorted_aggregate=saved_presorted;
        }
        PG_END_TRY();
    }
    cspark_pg_phase_record("pg_planner",phase_started);phase_started=cspark_pg_phase_clock();
    memset(&context,0,sizeof(context));get_bindings(planned->rtable,NIL,&context);
    planned->externalExecution=true;
    planned->externalFunctionChecks=list_copy(q->externalFunctionChecks);
    add_function_dependencies(planned,planned->externalFunctionChecks);
    planned->externalBindings=NIL;
    for(int i=0;i<context.sources;++i)planned->externalBindings=lappend(planned->externalBindings,makeString(pstrdup(context.bindings[i])));
    planned->externalBindings=lappend(planned->externalBindings,makeString(ordering.data));
    cspark_pg_phase_record("postplan_bindings",phase_started);
    return planned;
}
typedef struct ScopedCte {
    uint32 producer,scope,root;
    int rescan_parameter;
    List *captures;const CsparkPgExpr **capture_args;List *exec_bindings;
    bool building;
} ScopedCte;
typedef struct GraphBuild {
    PlanContext *context;
    CsparkPgOperator *nodes;
    uint32 count,result_fields,next_scope;
    CsparkPgField *result_schema;
    CsparkPgOperator ordering;
    bool order_applied,preserve_subquery_order;
    PlannedStmt *planned;
    List *scoped_ctes;
} GraphBuild;
static uint32 owned_exec_identity(PlanContext *context,int parameter) {
    ListCell *cell;
    foreach(cell,context->exec_bindings){ScopedExecBinding *entry=lfirst(cell);
        if(entry->parameter==parameter && (entry->scope==context->capture_scope || !entry->scope))return entry->identity;
    }
    cspark_pg_unsupported("unbound lexical execution parameter");return 0;
}
static List *subplan_captures(SubPlan *sub,Plan *rhs,Plan *owner,PlanContext *context,CsparkPgOperator *descriptor,int depth);

static Plan *cte_subplan(Plan *owner,PlanContext *context) {
    CteScan *scan=(CteScan *)owner;
    if(!context->build || scan->ctePlanId<1 || scan->ctePlanId>list_length(context->build->planned->subplans) || scan->ctePlanId>10000)cspark_pg_unsupported("invalid CTE producer identity");
    return list_nth(context->build->planned->subplans,scan->ctePlanId-1);
}
static void graph_targets(CsparkPgOperator *op,Plan *plan,PlanContext *context,bool visible) {
    ListCell *cell;CsparkPgOutput *targets;uint32 i=0;
    foreach(cell,plan->targetlist)if(!visible || !((TargetEntry *)lfirst(cell))->resjunk)++op->outputs;
    targets=palloc0(sizeof(*targets)*op->outputs);op->target=targets;
    foreach(cell,plan->targetlist){TargetEntry *t=lfirst(cell);if(visible && t->resjunk)continue;
        targets[i].name=t->resname?t->resname:"?column?";
        if(visible){CsparkPgExpr *slot=palloc0(sizeof(*slot));slot->kind=CSPARK_PG_CHILD_COLUMN;
            slot->type=owned_type(exprType((Node *)t->expr));slot->slot=t->resno;targets[i++].expression=slot;}
        else targets[i++].expression=owned_expr((Node *)t->expr,plan,context,0);}
}
static uint32 graph_append(GraphBuild *build,CsparkPgOperator *op) {
    if(build->count>=10000)cspark_pg_unsupported("operator count limit");
    op->id=build->count+1;build->nodes[build->count++]=*op;return op->id;
}
/* Preserve the SQL requirement independently of PG physical path ordering:
 * native DuckDB is free to replace PG MergeJoin/GroupAggregate algorithms. */
static uint32 graph_order(GraphBuild *build,uint32 child) {
    CsparkPgOperator op=build->ordering;uint32 *input;
    if(build->order_applied || !op.orders)return child;build->order_applied=true;
    input=palloc(sizeof(uint32));input[0]=child;op.kind=CSPARK_PG_OP_SORT;op.blocking_input=1;op.children=1;op.child_ids=input;
    return graph_append(build,&op);
}
static void graph_order_requirement(GraphBuild *build,const char *metadata,Plan *root) {
    unsigned count,i,version;int used;const char *cursor;CsparkPgOrder *orders;ListCell *cell;
    if(sscanf(metadata,"CSPARK_ORDER %u %u%n",&version,&count,&used)!=2 || (version!=2 && version!=3) || count>10000)cspark_pg_unsupported("cached operator ordering metadata");
    cursor=metadata+used;orders=palloc0(sizeof(*orders)*count);build->ordering.orders=count;build->ordering.order=orders;
    for(i=0;i<count;++i){unsigned ref;int desc,nulls;TargetEntry *target=NULL;
        if(sscanf(cursor," %u %d %d%n",&ref,&desc,&nulls,&used)!=3 || !ref || desc<0 || desc>1 || nulls<0 || nulls>1)cspark_pg_unsupported("cached ordering key");
        cursor+=used;foreach(cell,root->targetlist){TargetEntry *entry=lfirst(cell);if(entry->ressortgroupref==ref){target=entry;break;}}
        if(!target)cspark_pg_unsupported("required ordering expression missing from PG target");
        {CsparkPgExpr *key=palloc0(sizeof(*key));key->kind=CSPARK_PG_CHILD_COLUMN;key->type=owned_type(exprType((Node *)target->expr));key->slot=target->resno;orders[i].expression=key;}
        orders[i].descending=desc;orders[i].nulls_first=nulls;
    }
    if(sscanf(cursor," RESULT %u%n",&count,&used)!=1 || !count || count>10000)cspark_pg_unsupported("cached result signature");
    cursor+=used;build->result_fields=count;build->result_schema=palloc0(sizeof(CsparkPgField)*count);
    for(i=0;i<count;++i){CsparkPgField *field=&build->result_schema[i];
        if(sscanf(cursor," %u %u %u%n",&field->type,&field->precision,&field->scale,&used)!=3)cspark_pg_unsupported("cached result field");
        cursor+=used;(void)cspark_pg_output_type(field->type);
        if((field->type==1 && (!field->precision || field->precision>38 || field->scale>field->precision)) || (field->type!=1 && (field->precision || field->scale)))cspark_pg_unsupported("cached result type");
    }
    build->preserve_subquery_order=true; // Old cached descriptions lack the proof.
    if(version==3) {
        unsigned nested;
        if(sscanf(cursor," NESTED_ORDER %u%n",&nested,&used)!=1 || nested>1)cspark_pg_unsupported("cached nested ordering metadata");
        cursor+=used;build->preserve_subquery_order=nested!=0;
    }
    if(*cursor)cspark_pg_unsupported("trailing ordering metadata");
}
/* A removed physical Sort is harmless when every surviving key is one
 * constant. Follow represented outer slots only; do not infer from Join or
 * an unrepresented planner equivalence class. */
static bool fixed_window_key(Plan *plan,Node *key,Oid equality,Oid collation,int depth) {
    ListCell *cell;
    if(!key || !plan || depth>=64)return false;
    if(IsA(key,Const))return true;
    if(!IsA(key,Var))return false;
    {Var *var=(Var *)key;
        if(var->varno==OUTER_VAR && outerPlan(plan)){
            TargetEntry *target=get_tle_by_resno(outerPlan(plan)->targetlist,var->varattno);
            return target && fixed_window_key(outerPlan(plan),(Node *)target->expr,equality,collation,depth+1);
        }
    }
    foreach(cell,plan->qual){Node *qual=lfirst(cell);
        if(IsA(qual,OpExpr)){OpExpr *op=(OpExpr *)qual;char *name=get_opname(op->opno);Node *other=NULL;
            if(list_length(op->args)!=2 || !name || strcmp(name,"=") || op->inputcollid!=collation ||
               get_func_namespace(get_opcode(op->opno))!=PG_CATALOG_NAMESPACE)continue;
            if(equal(key,linitial(op->args)))other=lsecond(op->args);
            else if(equal(key,lsecond(op->args)))other=linitial(op->args);
            if(other && IsA(other,Const)){
                Oid type=exprType(key),literal=exprType(other);
                if(op->opno==equality || ((type==INT2OID || type==INT4OID || type==INT8OID) && (literal==INT2OID || literal==INT4OID || literal==INT8OID)))return true;
            }
        }
    }
    return false;
}
static uint32 rows_boundary(int options,bool start) {
    if(options&(start?FRAMEOPTION_START_UNBOUNDED_PRECEDING:FRAMEOPTION_END_UNBOUNDED_PRECEDING))return 0;
    if(options&(start?FRAMEOPTION_START_OFFSET_PRECEDING:FRAMEOPTION_END_OFFSET_PRECEDING))return 1;
    if(options&(start?FRAMEOPTION_START_CURRENT_ROW:FRAMEOPTION_END_CURRENT_ROW))return 2;
    if(options&(start?FRAMEOPTION_START_OFFSET_FOLLOWING:FRAMEOPTION_END_OFFSET_FOLLOWING))return 3;
    if(options&(start?FRAMEOPTION_START_UNBOUNDED_FOLLOWING:FRAMEOPTION_END_UNBOUNDED_FOLLOWING))return 4;
    cspark_pg_unsupported("unknown ROWS boundary");return 0;
}
static const CsparkPgExpr *rows_offset(Node *node,PlanContext *context,uint64_t *literal) {
    CsparkPgExpr *original=owned_expr(node,NULL,context,0),*value=original;
    while(value->kind==CSPARK_PG_CAST && value->children==1 &&
          ((value->type==0 && (value->args[0]->type==0 || value->args[0]->type==5 || value->args[0]->type==7)) ||
           (value->type==5 && (value->args[0]->type==5 || value->args[0]->type==7))))value=(CsparkPgExpr *)value->args[0];
    if(value->kind==CSPARK_PG_INTEGER){int64 offset=pg_strtoint64(value->value);if(offset>=0){*literal=(uint64_t)offset;return NULL;}}
    /* NULL, negative and arithmetic offsets initialize with the window, not
     * while the Portal is compiling a potentially unrequested subtree. */
    return original;
}
/* A subgraph result carries positional output identity and the ordering PG
 * relied on. Re-establish this property before LIMIT: C++ joins/aggregates
 * may choose different algorithms. It is not a choice of physical strategy. */
typedef struct SubgraphResult {
    uint32 id,orders;
    CsparkPgOrder *order;
} SubgraphResult;
static CsparkPgExpr *child_slot(Plan *plan,int slot) {
    TargetEntry *target=get_tle_by_resno(plan->targetlist,slot);CsparkPgExpr *key;
    if(!target)cspark_pg_unsupported("missing subgraph ordering field");
    key=palloc0(sizeof(*key));key->kind=CSPARK_PG_CHILD_COLUMN;
    key->type=owned_type(exprType((Node *)target->expr));key->slot=slot;return key;
}
static uint32 restore_order(GraphBuild *build,SubgraphResult child) {
    CsparkPgOperator op;uint32 *input;
    if(!child.orders)return child.id;
    memset(&op,0,sizeof(op));op.kind=CSPARK_PG_OP_SORT;op.blocking_input=1;op.children=1;
    input=palloc(sizeof(uint32));input[0]=child.id;op.child_ids=input;op.orders=child.orders;op.order=child.order;
    return graph_append(build,&op);
}
static SubgraphResult output_order(Plan *plan,SubgraphResult child,uint32 id) {
    SubgraphResult result={id,0,NULL};ListCell *cell;
    if((IsA(plan,HashJoin) || IsA(plan,MergeJoin) || IsA(plan,NestLoop)) &&
       (((Join *)plan)->jointype==JOIN_RIGHT || ((Join *)plan)->jointype==JOIN_FULL || ((Join *)plan)->jointype==JOIN_RIGHT_ANTI))return result;
    if(!child.orders)return result;result.order=palloc0(sizeof(CsparkPgOrder)*child.orders);
    for(uint32 i=0;i<child.orders;++i){TargetEntry *matched=NULL;
        foreach(cell,plan->targetlist){TargetEntry *t=lfirst(cell);
            if(IsA(t->expr,Var)){Var *v=(Var *)t->expr;
                bool outer=v->varno==OUTER_VAR || (IsA(plan,SubqueryScan) && v->varno==(int)((SubqueryScan *)plan)->scan.scanrelid);
                if(outer && v->varattno==(int)child.order[i].expression->slot){matched=t;break;}
            }
        }
        /* Only a represented prefix is useful to a consumer. */
        if(!matched)break;
        result.order[result.orders]=child.order[i];result.order[result.orders++].expression=child_slot(plan,matched->resno);
    }
    return result;
}
static SubgraphResult graph_plan(Plan *plan,GraphBuild *build,int depth);
/* PG 17 SetOp consumes a flagged Append, possibly under an implementation
 * Sort. Recover semantic left/right here; the public set domain excludes the flag. */
static int setop_flag(Plan *plan,int slot,int depth) {
    TargetEntry *target;Node *value;
    if(!plan || depth>=128)cspark_pg_unsupported("missing/deep set-operation flag");
    target=get_tle_by_resno(plan->targetlist,slot);
    if(!target)cspark_pg_unsupported("missing set-operation flag slot");value=(Node *)target->expr;
    if(IsA(value,Const)) {
        Const *c=(Const *)value;
        if(c->consttype==INT4OID && !c->constisnull){int flag=DatumGetInt32(c->constvalue);if(flag==0 || flag==1)return flag;}
    }else if(IsA(value,Var)) {
        Var *v=(Var *)value;
        if(v->varno==(int)OUTER_VAR)return setop_flag(outerPlan(plan),v->varattno,depth+1);
        if(v->varno==(int)INNER_VAR)return setop_flag(innerPlan(plan),v->varattno,depth+1);
    }
    cspark_pg_unsupported("nonconstant set-operation source flag");return -1;
}
static SubgraphResult graph_setop(SetOp *set,GraphBuild *build,int depth) {
    Plan *plan=&set->plan,*input=outerPlan(plan);ListCell *cell;uint32 *branches=palloc0(sizeof(uint32)*2);
    CsparkPgOperator op={0},output={0};CsparkPgOutput *targets;bool seen[2]={false,false};
    if(plan->qual || innerPlan(plan) || set->numCols<1 || set->flagColIdx!=set->numCols+1 || list_length(plan->targetlist)!=set->numCols+1)
        cspark_pg_unsupported("unsupported set-operation slots");
    while(input && (IsA(input,Sort) || IsA(input,IncrementalSort)) && !input->qual)input=outerPlan(input);
    if(!input || !IsA(input,Append) || list_length(((Append *)input)->appendplans)!=2 || input->qual)
        cspark_pg_unsupported("set operation requires two flagged branches");
    for(int i=0;i<set->numCols;++i)if(set->dupColIdx[i]!=i+1)cspark_pg_unsupported("set-operation key mapping");
    foreach(cell,((Append *)input)->appendplans) {
        Plan *branch=lfirst(cell);int flag=setop_flag(branch,set->flagColIdx,0);CsparkPgOperator project={0};uint32 *child=palloc(sizeof(uint32));
        if(seen[flag])cspark_pg_unsupported("duplicate set-operation source flag");seen[flag]=true;
        child[0]=graph_plan(branch,build,depth+1).id;project.kind=CSPARK_PG_OP_PROJECT;project.children=1;project.child_ids=child;
        project.outputs=set->numCols;targets=palloc0(sizeof(*targets)*project.outputs);project.target=targets;
        for(uint32 i=0;i<project.outputs;++i){targets[i].name="set_field";targets[i].expression=child_slot(branch,i+1);}
        branches[flag]=graph_append(build,&project);
    }
    op.kind=set->cmd==SETOPCMD_INTERSECT?CSPARK_PG_OP_INTERSECT:set->cmd==SETOPCMD_INTERSECT_ALL?CSPARK_PG_OP_INTERSECT_ALL:
        set->cmd==SETOPCMD_EXCEPT?CSPARK_PG_OP_EXCEPT:set->cmd==SETOPCMD_EXCEPT_ALL?CSPARK_PG_OP_EXCEPT_ALL:UINT32_MAX;
    if(op.kind==UINT32_MAX)cspark_pg_unsupported("unknown set-operation command");
    op.children=2;op.child_ids=branches;op.outputs=set->numCols;targets=palloc0(sizeof(*targets)*op.outputs);op.target=targets;
    for(uint32 i=0;i<op.outputs;++i){targets[i].name="set_field";targets[i].expression=child_slot(plan,i+1);}
    /* Preserve PG's positional shape for parents, replacing the private junk
     * flag with a typed NULL. SetOp itself does not promise input ordering. */
    output.kind=CSPARK_PG_OP_PROJECT;output.children=1;output.child_ids=palloc(sizeof(uint32));((uint32 *)output.child_ids)[0]=graph_append(build,&op);
    output.outputs=set->numCols+1;targets=palloc0(sizeof(*targets)*output.outputs);output.target=targets;
    for(uint32 i=0;i<output.outputs;++i){targets[i].name="set_field";
        targets[i].expression=i<(uint32)set->numCols?child_slot(plan,i+1):owned_expr((Node *)makeNullConst(INT4OID,-1,InvalidOid),NULL,build->context,0);}
    {SubgraphResult result={graph_append(build,&output),0,NULL};return result;}
}

static SubgraphResult graph_plan(Plan *plan,GraphBuild *build,int depth) {
    CsparkPgOperator op;uint32 *children;PlanContext *context=build->context;SubgraphResult left={0,0,NULL};
    if(!plan || depth>=128)cspark_pg_unsupported("missing/deep PG operator");memset(&op,0,sizeof(op));
    children=palloc0(sizeof(uint32)*2);op.child_ids=children;
    {ListCell *cell;foreach(cell,plan->initPlan){SubPlan *sub=lfirst(cell);CsparkPgOperator scalar;uint32 *input;
        if(sub->subLinkType==CTE_SUBLINK){
            if(sub->parParam || sub->args || sub->plan_id<1 || sub->plan_id>list_length(build->planned->subplans) || list_length(sub->setParam)!=1)cspark_pg_unsupported("CTE producer binding contract");
            ScopedCte *definition=palloc0(sizeof(*definition));definition->producer=sub->plan_id;definition->scope=context->capture_scope;definition->captures=context->correlated_params;definition->capture_args=context->capture_args;definition->exec_bindings=context->exec_bindings;definition->rescan_parameter=linitial_int(sub->setParam);build->scoped_ctes=lcons(definition,build->scoped_ctes);continue;
        }
        if((sub->subLinkType!=EXPR_SUBLINK && sub->subLinkType!=EXISTS_SUBLINK) || sub->parParam || sub->args || list_length(sub->setParam)!=1 || sub->plan_id<1 || sub->plan_id>list_length(build->planned->subplans))cspark_pg_unsupported("unsupported InitPlan parameter contract");
        memset(&scalar,0,sizeof(scalar));scalar.kind=CSPARK_PG_OP_SCALAR_SUBQUERY;scalar.scope=++build->next_scope;scalar.exec_param=300000u+scalar.scope;scalar.subquery_kind=sub->subLinkType==EXISTS_SUBLINK?1:0;
        ScopedExecBinding *binding=palloc0(sizeof(*binding));binding->parameter=linitial_int(sub->setParam);binding->scope=context->capture_scope;binding->identity=scalar.exec_param;context->exec_bindings=lcons(binding,context->exec_bindings);
        Plan *producer=list_nth(build->planned->subplans,sub->plan_id-1);List *captures=subplan_captures(sub,producer,plan,context,&scalar,depth);List *saved_captures=context->correlated_params;uint32 saved_scope=context->capture_scope;
        const CsparkPgExpr **saved_args=context->capture_args;context->correlated_params=captures;context->capture_args=scalar.parameter_args;context->capture_scope=scalar.scope;
        if(sub->subLinkType==EXISTS_SUBLINK){
            scalar.kind=CSPARK_PG_OP_EXISTS_SUBQUERY;scalar.children=1;input=palloc(sizeof(uint32));
            input[0]=graph_plan(list_nth(build->planned->subplans,sub->plan_id-1),build,depth+1).id;scalar.child_ids=input;
            context->correlated_params=saved_captures;context->capture_args=saved_args;context->capture_scope=saved_scope;graph_append(build,&scalar);continue;
        }
        {Plan *subplan=list_nth(build->planned->subplans,sub->plan_id-1);CsparkPgOperator visible;CsparkPgOutput *target;ListCell *cell;
            memset(&visible,0,sizeof(visible));visible.kind=CSPARK_PG_OP_PROJECT;visible.children=1;input=palloc(sizeof(uint32));SubgraphResult produced=graph_plan(subplan,build,depth+1);input[0]=build->preserve_subquery_order?restore_order(build,produced):produced.id;visible.child_ids=input;
            target=palloc0(sizeof(*target));visible.target=target;
            foreach(cell,subplan->targetlist){TargetEntry *entry=lfirst(cell);if(!entry->resjunk){if(visible.outputs)cspark_pg_unsupported("scalar plan output width");visible.outputs=1;target->name="scalar";target->expression=child_slot(subplan,entry->resno);}}
            input=palloc(sizeof(uint32));input[0]=graph_append(build,&visible);scalar.children=1;scalar.child_ids=input;
        }
        context->correlated_params=saved_captures;context->capture_args=saved_args;context->capture_scope=saved_scope;graph_append(build,&scalar);
    }}
    if(IsA(plan,CteScan)) {
        CteScan *scan=(CteScan *)plan;Plan *producer=cte_subplan(plan,context);uint32 key=scan->ctePlanId;
        /* CTE identity includes its lexical capture owner. A materialized
         * producer may be shared within a scope, never across unrelated
         * parameter instantiations merely because PG reused a plan index. */
        ScopedCte *cached=NULL;ListCell *cached_cell;
        foreach(cached_cell,build->scoped_ctes){ScopedCte *entry=lfirst(cached_cell);if(entry->producer==key){cached=entry;break;}}
        if(!cached)cspark_pg_unsupported("CTE definition owner missing");
        uint32 capture_scope=cached->scope;
        if(cached->building)cspark_pg_unsupported("cyclic CTE producer graph");
        if(!cached->root) {
            CsparkPgOperator visible={0},shared={0};ListCell *cell;uint32 *input=palloc(sizeof(uint32));
            List *saved_captures=context->correlated_params,*saved_exec=context->exec_bindings;const CsparkPgExpr **saved_args=context->capture_args;uint32 saved_scope=context->capture_scope;
            context->correlated_params=cached->captures;context->capture_args=cached->capture_args;context->capture_scope=cached->scope;context->exec_bindings=cached->exec_bindings;
            cached->building=true;input[0]=graph_plan(producer,build,depth+1).id;
            context->correlated_params=saved_captures;context->capture_args=saved_args;context->capture_scope=saved_scope;context->exec_bindings=saved_exec;
            visible.kind=CSPARK_PG_OP_PROJECT;visible.children=1;visible.child_ids=input;
            foreach(cell,producer->targetlist)if(!((TargetEntry *)lfirst(cell))->resjunk)++visible.outputs;
            visible.target=palloc0(sizeof(CsparkPgOutput)*visible.outputs);
            {uint32 index=0;foreach(cell,producer->targetlist){TargetEntry *target=lfirst(cell);if(target->resjunk)continue;
                ((CsparkPgOutput *)visible.target)[index].name=target->resname?target->resname:"cte_field";
                ((CsparkPgOutput *)visible.target)[index++].expression=child_slot(producer,target->resno);
            }}
            input=palloc(sizeof(uint32));input[0]=graph_append(build,&visible);
            shared.kind=CSPARK_PG_OP_SHARED_ROOT;shared.children=1;shared.child_ids=input;
            shared.scope=capture_scope;cached->root=graph_append(build,&shared);cached->building=false;
        }
        children[0]=cached->root;op.children=1;op.kind=CSPARK_PG_OP_PROJECT;
        op.predicate=predicate(plan->qual,plan,context);graph_targets(&op,plan,context,false);
        {SubgraphResult result={graph_append(build,&op),0,NULL};return result;}
    }
    if(IsA(plan,FunctionScan)){
        FunctionScan *scan=(FunctionScan *)plan;CsparkPgOperator series={0};CsparkPgOutput *targets;
        if(op.children || list_length(scan->functions)!=1)cspark_pg_unsupported("integer series scan dimensions");
        FuncExpr *function=integer_series_call(linitial_node(RangeTblFunction,scan->functions));
        series.kind=CSPARK_PG_OP_INTEGER_SERIES;series.outputs=scan->funcordinality?2:1;
        targets=palloc0(sizeof(*targets)*series.outputs);series.target=targets;
        targets[0].name="value";targets[0].expression=owned_expr((Node *)makeNullConst(function->funcresulttype,-1,InvalidOid),NULL,context,0);
        if(scan->funcordinality){targets[1].name="ordinality";targets[1].expression=owned_expr((Node *)makeNullConst(INT8OID,-1,InvalidOid),NULL,context,0);}
        series.series_start=owned_expr(linitial(function->args),plan,context,0);series.series_end=owned_expr(lsecond(function->args),plan,context,0);
        series.series_step=owned_expr(list_length(function->args)==3?lthird(function->args):(Node *)makeConst(function->funcresulttype,-1,InvalidOid,function->funcresulttype==INT4OID?4:8,function->funcresulttype==INT4OID?Int32GetDatum(1):Int64GetDatum(1),false,true),plan,context,0);
        children=palloc(sizeof(uint32));children[0]=graph_append(build,&series);op.children=1;op.child_ids=children;op.kind=CSPARK_PG_OP_PROJECT;
        op.predicate=predicate(plan->qual,plan,context);graph_targets(&op,plan,context,false);
        {SubgraphResult result={graph_append(build,&op),0,NULL};return result;}
    }
    if(IsA(plan,ValuesScan)){
        ValuesScan *scan=(ValuesScan *)plan;ListCell *row_cell,*value_cell;uint32 width=0,index=0;CsparkPgOperator literal={0};
        if(op.children || !scan->values_lists)cspark_pg_unsupported("invalid VALUES scan");
        width=list_length(linitial(scan->values_lists));literal.kind=CSPARK_PG_OP_VALUES;literal.outputs=width;literal.value_rows=list_length(scan->values_lists);
        if(!width || (uint64)width*literal.value_rows>10000)cspark_pg_unsupported("VALUES expression budget");
        literal.target=palloc0(sizeof(CsparkPgOutput)*width);literal.values=palloc0(sizeof(CsparkPgExpr *)*width*literal.value_rows);
        foreach(row_cell,scan->values_lists){List *row=lfirst(row_cell);if((uint32)list_length(row)!=width)cspark_pg_unsupported("VALUES row width");
            foreach(value_cell,row){Node *value=lfirst(value_cell);literal.values[index]=owned_expr(value,plan,context,0);
                if(index<width){ValuesField field={scan->scan.scanrelid,index+1,NULL};
                    values_field((Node *)plan->targetlist,&field);if(!field.found)values_field((Node *)plan->qual,&field);
                    ((CsparkPgOutput *)literal.target)[index].name="value";
                    if(field.found)((CsparkPgOutput *)literal.target)[index].expression=owned_expr((Node *)makeNullConst(field.found->vartype,field.found->vartypmod,field.found->varcollid),NULL,context,0);
                }
                ++index;
            }
        }
        children=palloc(sizeof(uint32));children[0]=graph_append(build,&literal);op.children=1;op.child_ids=children;op.kind=CSPARK_PG_OP_PROJECT;
        op.predicate=predicate(plan->qual,plan,context);graph_targets(&op,plan,context,false);
        {SubgraphResult result={graph_append(build,&op),0,NULL};return result;}
    }
    if(IsA(plan,Result) && !outerPlan(plan)) {
        if(empty_result(plan)){op.kind=CSPARK_PG_OP_EMPTY;graph_targets(&op,plan,context,false);}
        else{
            CsparkPgOperator literal={0};CsparkPgOutput target={0};const CsparkPgExpr **cells=palloc(sizeof(*cells));
            cells[0]=owned_expr((Node *)makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(1),false,true),NULL,context,0);
            target.name="__one";target.expression=cells[0];literal.kind=CSPARK_PG_OP_VALUES;literal.outputs=1;literal.value_rows=1;literal.target=&target;literal.values=cells;
            /* graph_append copies the descriptor; its target must outlive this stack. */
            literal.target=palloc(sizeof(target));memcpy((void *)literal.target,&target,sizeof(target));
            children=palloc(sizeof(uint32));children[0]=graph_append(build,&literal);op.children=1;op.child_ids=children;op.kind=CSPARK_PG_OP_PROJECT;
            op.predicate=combine(predicate(plan->qual,plan,context),predicate((List *)((Result *)plan)->resconstantqual,plan,context));graph_targets(&op,plan,context,false);
        }
        {SubgraphResult result={graph_append(build,&op),0,NULL};return result;}
    }
    if(IsA(plan,SetOp))return graph_setop((SetOp *)plan,build,depth);
    if(IsA(plan,Append) || IsA(plan,MergeAppend)) {
        List *plans=IsA(plan,Append)?((Append *)plan)->appendplans:((MergeAppend *)plan)->mergeplans;
        ListCell *cell;uint32 i=0;
        if(!plans || list_length(plans)>128 || plan->qual)cspark_pg_unsupported("UNION ALL Append dimensions");
        children=palloc(sizeof(uint32)*list_length(plans));op.child_ids=children;
        foreach(cell,plans)children[op.children++]=graph_plan(lfirst(cell),build,depth+1).id;
        op.kind=CSPARK_PG_OP_UNION_ALL;
        foreach(cell,plan->targetlist)if(!((TargetEntry *)lfirst(cell))->resjunk)++op.outputs;
        op.target=palloc0(sizeof(CsparkPgOutput)*op.outputs);
        foreach(cell,plan->targetlist){TargetEntry *target=lfirst(cell);CsparkPgExpr *slot;if(target->resjunk)continue;
            slot=palloc0(sizeof(*slot));slot->kind=CSPARK_PG_CHILD_COLUMN;slot->slot=i+1;slot->type=owned_type(exprType((Node *)target->expr));
            ((CsparkPgOutput *)op.target)[i].expression=slot;((CsparkPgOutput *)op.target)[i++].name=target->resname?target->resname:"?column?";
        }
        {SubgraphResult result={graph_append(build,&op),0,NULL};
            if(IsA(plan,MergeAppend)) {
                MergeAppend *merge=(MergeAppend *)plan;result.orders=merge->numCols;result.order=palloc0(sizeof(CsparkPgOrder)*result.orders);
                for(uint32 j=0;j<result.orders;++j){char *name=get_opname(merge->sortOperators[j]);
                    if(!name || (strcmp(name,"<") && strcmp(name,">")))cspark_pg_unsupported("UNION ALL merge ordering operator");
                    result.order[j].expression=child_slot(plan,merge->sortColIdx[j]);result.order[j].descending=!strcmp(name,">");result.order[j].nulls_first=merge->nullsFirst[j];
                }
            }
            return result;
        }
    }
    if(IsA(plan,SubqueryScan))left=graph_plan(((SubqueryScan *)plan)->subplan,build,depth+1);
    else if(outerPlan(plan))left=graph_plan(outerPlan(plan),build,depth+1);
    if(left.id)children[op.children++]=left.id;
    if(innerPlan(plan))children[op.children++]=graph_plan(innerPlan(plan),build,depth+1).id;
    op.predicate=predicate(plan->qual,plan,context);graph_targets(&op,plan,context,false);
    if(IsA(plan,ProjectSet)){
        FuncExpr *function=NULL;ListCell *cell;
        foreach(cell,plan->targetlist){TargetEntry *target=lfirst(cell);
            if(cspark_pg_integer_series((Node *)target->expr)){if(function)cspark_pg_unsupported("multiple target generators unsupported");function=(FuncExpr *)target->expr;}
            else if(expression_returns_set((Node *)target->expr))cspark_pg_unsupported("target generator must be a direct integer series");
        }
        if(!function || op.children!=1 || plan->qual)cspark_pg_unsupported("ProjectSet generator contract");
        op.kind=CSPARK_PG_OP_PROJECT_SET;
        op.series_start=owned_expr(linitial(function->args),plan,context,0);op.series_end=owned_expr(lsecond(function->args),plan,context,0);
        op.series_step=owned_expr(list_length(function->args)==3?lthird(function->args):(Node *)makeConst(function->funcresulttype,-1,InvalidOid,function->funcresulttype==INT4OID?4:8,function->funcresulttype==INT4OID?Int32GetDatum(1):Int64GetDatum(1),false,true),plan,context,0);
    }else if(IsA(plan,ForeignScan)) {
        ForeignScan *scan=(ForeignScan *)plan;
        if(op.children || scan->scan.scanrelid>=257 || !context->relation_ids[scan->scan.scanrelid] || scan->fdw_scan_tlist || scan->fdw_exprs)cspark_pg_unsupported("unsupported foreign scan operator");
        op.kind=CSPARK_PG_OP_INPUT;op.source=context->relation_ids[scan->scan.scanrelid];
    }else if(IsA(plan,HashJoin) || IsA(plan,MergeJoin) || IsA(plan,NestLoop)) {
        Join *join=(Join *)plan;CsparkPgExpr *condition=NULL;
        if(!supported_join(join->jointype) || (IsA(plan,NestLoop) && ((NestLoop *)plan)->nestParams))cspark_pg_unsupported("only unparameterized inner/outer Join operators are supported");
        if(IsA(plan,HashJoin))condition=predicate(((HashJoin *)plan)->hashclauses,plan,context);
        if(IsA(plan,MergeJoin))condition=predicate(((MergeJoin *)plan)->mergeclauses,plan,context);
        condition=combine(condition,predicate(join->joinqual,plan,context));
        if(join->jointype==JOIN_INNER){op.predicate=combine(condition,(CsparkPgExpr *)op.predicate);op.kind=CSPARK_PG_OP_INNER_JOIN;}
        else {
            op.post_predicate=op.predicate;op.predicate=condition;
            op.kind=join->jointype==JOIN_SEMI?CSPARK_PG_OP_SEMI_JOIN:join->jointype==JOIN_ANTI?CSPARK_PG_OP_ANTI_JOIN:join->jointype==JOIN_RIGHT_ANTI?CSPARK_PG_OP_RIGHT_ANTI_JOIN:join->jointype==JOIN_LEFT?CSPARK_PG_OP_LEFT_JOIN:join->jointype==JOIN_RIGHT?CSPARK_PG_OP_RIGHT_JOIN:CSPARK_PG_OP_FULL_JOIN;
        }
    }else if(IsA(plan,WindowAgg)) {
        WindowAgg frame=*(WindowAgg *)plan;WindowAgg *window=&frame;const CsparkPgExpr **groups;
        /* PG support functions can rewrite frameOptions while retaining the
         * original offset expressions. Only active boundaries initialize them. */
        if(!(window->frameOptions&FRAMEOPTION_START_OFFSET))window->startOffset=NULL;
        if(!(window->frameOptions&FRAMEOPTION_END_OFFSET))window->endOffset=NULL;
        const bool rank=rank_window(plan->targetlist,window->winref);WindowShape shape={window->winref,false,false,false};
        window_shape((Node *)plan->targetlist,&shape);
        bool pure_post=false;
        if(!shape.rank && plan->qual && !window->runCondition){
            bool safe=true;Node *proof=domain_safety_copy((Node *)plan->targetlist,&safe);
            CorrelationScope scope={context->scope?context->scope->query:NULL,NULL,0};
            pure_post=safe && !unsafe_grouped_rhs(proof,&scope) && !unsafe_grouped_rhs((Node *)plan->qual,&scope);
        }
        if(op.children!=1 || (!shape.rank && (plan->qual || window->runCondition) && !pure_post) || window->partNumCols>10000 || window->ordNumCols>10000)cspark_pg_unsupported("unsupported window operator conditions");
        op.kind=rank?CSPARK_PG_OP_WINDOW_RANK:shape.sensitive?aggregate_window_frame(window->frameOptions,window->ordNumCols!=0,window->startOffset,window->endOffset):CSPARK_PG_OP_WINDOW_AGGREGATE;op.window_ref=window->winref;op.groups=window->partNumCols;
        /* Support functions may canonicalize NTILE's frame while retaining
         * old offset pointers. The executor initializes only active offsets. */
        op.frame_initialization_only=!rank && !shape.sensitive && (window->frameOptions&(FRAMEOPTION_START_OFFSET|FRAMEOPTION_END_OFFSET));
        if((op.kind==CSPARK_PG_OP_WINDOW_ROWS || (op.frame_initialization_only && (window->frameOptions&(FRAMEOPTION_ROWS|FRAMEOPTION_GROUPS)))) && ((window->frameOptions&FRAMEOPTION_GROUPS) || !(window->frameOptions&FRAMEOPTION_START_UNBOUNDED_PRECEDING) || !(window->frameOptions&FRAMEOPTION_END_CURRENT_ROW))){
            op.has_rows_frame=1;op.frame_groups=(window->frameOptions&FRAMEOPTION_GROUPS)!=0;op.frame_start=rows_boundary(window->frameOptions,true);op.frame_end=rows_boundary(window->frameOptions,false);
            if(window->startOffset)op.range_start_offset=rows_offset(window->startOffset,context,&op.frame_start_offset);
            if(window->endOffset)op.range_end_offset=rows_offset(window->endOffset,context,&op.frame_end_offset);
        }
        if((op.kind==CSPARK_PG_OP_WINDOW_RANGE || (op.frame_initialization_only && (window->frameOptions&FRAMEOPTION_RANGE))) && (window->startOffset || window->endOffset || !(window->frameOptions&FRAMEOPTION_START_UNBOUNDED_PRECEDING))){
            if((window->startOffset || window->endOffset) && window->ordNumCols!=1)cspark_pg_unsupported("RANGE offsets require one order key");
            op.has_range_frame=1;op.frame_start=rows_boundary(window->frameOptions,true);op.frame_end=rows_boundary(window->frameOptions,false);
            if(window->startOffset){if(exprType(window->startOffset)==INTERVALOID)op.range_start_calendar=calendar_offset(window->startOffset,context);else op.range_start_offset=owned_expr(window->startOffset,NULL,context,0);}
            if(window->endOffset){if(exprType(window->endOffset)==INTERVALOID)op.range_end_calendar=calendar_offset(window->endOffset,context);else op.range_end_offset=owned_expr(window->endOffset,NULL,context,0);}
        }
        if(!rank && shape.sensitive){
            op.frame_exclusion=(window->frameOptions&FRAMEOPTION_EXCLUDE_CURRENT_ROW)?1:
                (window->frameOptions&FRAMEOPTION_EXCLUDE_GROUP)?2:(window->frameOptions&FRAMEOPTION_EXCLUDE_TIES)?3:0;
        }
        {
            CsparkPgOrder *keys=palloc0(sizeof(*keys)*window->ordNumCols);op.orders=window->ordNumCols;op.order=keys;
            for(uint32 i=0;i<op.orders;++i){bool found=false;
                for(uint32 j=0;j<left.orders;++j){const CsparkPgExpr *e=left.order[j].expression;
                    if(e->kind==CSPARK_PG_CHILD_COLUMN && e->slot==(uint32)window->ordColIdx[i]){
                        keys[i]=left.order[j];found=true;break;
                    }
                }
                if(!found){TargetEntry *key=get_tle_by_resno(outerPlan(plan)->targetlist,window->ordColIdx[i]);
                    if(!key || !fixed_window_key(outerPlan(plan),(Node *)key->expr,window->ordOperators[i],window->ordCollations[i],0))
                        cspark_pg_unsupported("window lacks PG ordering property");
                }
                keys[i].expression=child_slot(outerPlan(plan),window->ordColIdx[i]);
            }

        }
        if(shape.rank || pure_post){
            /* Lower WindowAgg run conditions are execution optimizations.
             * PG preserves them in topWindow qual. Compute all ranks first. */
            op.post_predicate=op.predicate;op.predicate=NULL;
            if(window->topWindow)op.post_predicate=combine((CsparkPgExpr *)op.post_predicate,predicate(window->runConditionOrig,plan,context));
        }
        groups=palloc0(sizeof(*groups)*op.groups);op.group=groups;
        for(uint32 i=0;i<op.groups;++i)groups[i]=child_slot(outerPlan(plan),window->partColIdx[i]);
    }else if(IsA(plan,Group)) {
        Group *group=(Group *)plan;const CsparkPgExpr **keys;
        if(op.children!=1 || group->numCols<0 || group->numCols>10000)cspark_pg_unsupported("unsupported grouping operator");
        op.kind=CSPARK_PG_OP_AGGREGATE;op.groups=group->numCols?group->numCols:1;keys=palloc0(sizeof(*keys)*op.groups);op.group=keys;
        for(int i=0;i<group->numCols;++i){if(group->grpColIdx[i]<1 || group->grpColIdx[i]>list_length(outerPlan(plan)->targetlist))cspark_pg_unsupported("invalid grouping slot");keys[i]=child_slot(outerPlan(plan),group->grpColIdx[i]);}
        if(!group->numCols){
            // A constant-key Group still has zero rows on empty input;
            // it is not an ungrouped aggregate's synthetic empty total.
            CsparkPgExpr *constant=palloc0(sizeof(*constant));constant->kind=CSPARK_PG_INTEGER;constant->type=5;constant->value="1";keys[0]=constant;
        }
    }else if(IsA(plan,Agg)) {
        Agg *agg=(Agg *)plan;op.aggregate_global=agg->aggstrategy==AGG_PLAIN;op.blocking_input=agg->aggstrategy==AGG_SORTED?1:2;const CsparkPgExpr **groups;Plan *child=outerPlan(plan);uint32 i;
        List *all=list_concat(list_make1(agg),list_copy(agg->chain));ListCell *part,*setcell;
        // Keep aggregate scratch storage in the query context: this function
        // recurses through every plan node, including non-aggregate nodes.
        int *slots=palloc(sizeof(*slots)*10000);CsparkPgGroupingSet *sets=palloc0(sizeof(*sets)*10000);
        if(agg->aggsplit!=AGGSPLIT_SIMPLE || agg->numCols<0 || agg->numCols>10000)cspark_pg_unsupported("unsupported aggregate operator");
        op.kind=CSPARK_PG_OP_AGGREGATE;groups=palloc0(sizeof(*groups)*10000);op.group=groups;
        foreach(part,all){Agg *a=lfirst(part);uint32 *map;
            if(!IsA(a,Agg) || a->aggsplit!=AGGSPLIT_SIMPLE || a->numCols<0 || a->numCols>10000)cspark_pg_unsupported("invalid aggregate chain");
            map=palloc(sizeof(*map)*a->numCols);
            for(i=0;i<(uint32)a->numCols;++i){uint32 k;int slot=a->grpColIdx[i];
                if(slot<1 || slot>list_length(child->targetlist))cspark_pg_unsupported("invalid grouping slot");
                for(k=0;k<op.groups;++k)if(slots[k]==slot)break;
                if(k==op.groups){if(op.groups==10000)cspark_pg_unsupported("grouping key limit");slots[k]=slot;groups[k]=child_slot(child,slot);++op.groups;}
                map[i]=k;
            }
            foreach(setcell,a->groupingSets){List *set=lfirst(setcell);ListCell *key;uint32 j=0;uint32 *indices;
                if(op.grouping_sets==10000)cspark_pg_unsupported("grouping set limit");
                sets[op.grouping_sets].count=list_length(set);indices=palloc0(sizeof(uint32)*list_length(set));
                foreach(key,set){int index=lfirst_int(key);if(index<0 || index>=a->numCols)cspark_pg_unsupported("invalid grouping set index");indices[j++]=map[index];}
                sets[op.grouping_sets++].keys=indices;
            }
        }
        op.sets=sets;
    }else if(IsA(plan,Unique)) {
        Unique *unique=(Unique *)plan;const CsparkPgExpr **groups;
        if(unique->numCols<1 || unique->numCols>10000 || op.children!=1 || plan->qual)cspark_pg_unsupported("unsupported distinct operator");
        /* Translate Unique's keys, complete input order and output only.
         * Complete-row selection and grouping are master lowering decisions. */
        op.kind=CSPARK_PG_OP_UNIQUE;op.groups=unique->numCols;groups=palloc0(sizeof(*groups)*op.groups);op.group=groups;
        for(uint32 i=0;i<op.groups;++i)groups[i]=child_slot(outerPlan(plan),unique->uniqColIdx[i]);
        op.orders=left.orders;op.order=left.order;
    }else if(IsA(plan,Sort) || IsA(plan,IncrementalSort)) {
        Sort *sort=IsA(plan,IncrementalSort)?&((IncrementalSort *)plan)->sort:(Sort *)plan;CsparkPgOrder *keys=palloc0(sizeof(*keys)*sort->numCols);
        /* Record the property rather than retaining PG implementation sorts.
         * Only semantic consumers (query boundaries/LIMIT) demand a real Sort. */
        op.kind=CSPARK_PG_OP_PROJECT;op.blocking_input=IsA(plan,Sort)?2:0;op.orders=sort->numCols;op.order=keys;
        for(int i=0;i<sort->numCols;++i){char *name=get_opname(sort->sortOperators[i]);
            if(!name || (strcmp(name,"<") && strcmp(name,">")))cspark_pg_unsupported("unsupported subgraph ordering operator");
            keys[i].expression=child_slot(outerPlan(plan),sort->sortColIdx[i]);keys[i].descending=!strcmp(name,">");keys[i].nulls_first=sort->nullsFirst[i];
        }
    }else if(IsA(plan,Limit)) {
        Limit *limit=(Limit *)plan;
        op.with_ties=limit->limitOption==LIMIT_OPTION_WITH_TIES;
        if(op.children!=1)cspark_pg_unsupported("LIMIT child arity");children[0]=depth==0 && build->ordering.orders?graph_order(build,children[0]):restore_order(build,left);
        op.kind=CSPARK_PG_OP_LIMIT;
        if(limit->limitCount)op.limit_expression=owned_expr(limit->limitCount,plan,context,0);
        if(limit->limitOffset)op.offset_expression=owned_expr(limit->limitOffset,plan,context,0);
    }else if(IsA(plan,Hash) || IsA(plan,Material) || IsA(plan,Result) || IsA(plan,SubqueryScan)) {
        op.kind=CSPARK_PG_OP_PROJECT;
        /* LIMIT always restores the property independently. Explicit nested
         * SQL ordering keeps the conservative query-boundary behavior. */
        if(IsA(plan,SubqueryScan) && build->preserve_subquery_order)children[0]=restore_order(build,left);
        if(IsA(plan,Result) && left.orders && contains_scalar_guard((Node *)plan->targetlist,NULL))children[0]=restore_order(build,left);
        if(IsA(plan,Result) && ((Result *)plan)->resconstantqual)op.predicate=combine((CsparkPgExpr *)op.predicate,predicate((List *)((Result *)plan)->resconstantqual,plan,context));
    }else cspark_pg_unsupported(psprintf("unsupported initial PG operator tag %d",(int)nodeTag(plan)));
    {
        uint32 id=graph_append(build,&op);SubgraphResult result={id,0,NULL};
        if(IsA(plan,Sort) || IsA(plan,IncrementalSort)){result.orders=op.orders;result.order=(CsparkPgOrder *)op.order;}
        else if(IsA(plan,Limit)){result.orders=left.orders;result.order=left.order;}
        else if(!IsA(plan,HashJoin) && (!IsA(plan,Agg) || ((Agg *)plan)->aggstrategy==AGG_SORTED))result=output_order(plan,left,id);
        return result;
    }
}
/* PG's parParam only names values supplied by this immediate caller. extParam
 * also contains inherited ancestor captures. Normalize the complete set into
 * this producer's own positional scope; parent scopes remain explicit in args. */
/* PG's correlation parameters are allocated for Vars before their enclosing
 * casts. When adopted typing separates a former identity cast from its Var,
 * the grouped caller owns the complete cast slot, not an arbitrary raw value
 * from that group. Preserve that existing PG group-slot binding in the owned
 * capture; the producer's already-bound cast becomes an identity operation. */
typedef struct GroupOperandScope {Plan *owner;unsigned depth;} GroupOperandScope;
static Node *group_operand(Node *node,void *opaque){
    GroupOperandScope *scope=opaque;if(!node)return NULL;check_stack_depth();
    if(scope->depth>=64)cspark_pg_unsupported("group capture projection depth");
    /* Follow only PG's transparent one-input projection coordinate changes.
     * A join or aggregate remains an indivisible binding plane. */
    if(IsA(node,Var) && scope->owner &&
       (IsA(scope->owner,Result) || IsA(scope->owner,Sort) || IsA(scope->owner,IncrementalSort) || IsA(scope->owner,Material) || IsA(scope->owner,Limit))){
        Var *var=(Var *)node;Plan *child=outerPlan(scope->owner);
        if(var->varno==OUTER_VAR && child){TargetEntry *target=get_tle_by_resno(child->targetlist,var->varattno);
            if(target){GroupOperandScope nested={child,scope->depth+1};return group_operand((Node *)target->expr,&nested);}}
    }
    GroupOperandScope nested={scope->owner,scope->depth+1};return expression_tree_mutator(node,group_operand,&nested);
}
typedef struct GroupCaptureTemplate {Node *source;Param *parameter;Node *pattern;} GroupCaptureTemplate;
static Node *group_capture_template(Node *node,void *opaque){
    GroupCaptureTemplate *context=opaque;if(!node)return NULL;check_stack_depth();
    if(equal(node,context->source))return (Node *)copyObject(context->parameter);
    return expression_tree_mutator(node,group_capture_template,opaque);
}
static bool group_capture_occurs(Node *node,void *opaque){
    GroupCaptureTemplate *context=opaque;if(!node)return false;check_stack_depth();
    if(equal(node,context->pattern))return true;
    return expression_tree_walker(node,group_capture_occurs,opaque);
}
static bool group_capture_plan(Plan *plan,GroupCaptureTemplate *context){
    ListCell *cell;if(!plan)return false;check_stack_depth();
    if(group_capture_occurs((Node *)plan->targetlist,context) || group_capture_occurs((Node *)plan->qual,context))return true;
    if((IsA(plan,NestLoop) || IsA(plan,HashJoin) || IsA(plan,MergeJoin)) && group_capture_occurs((Node *)((Join *)plan)->joinqual,context))return true;
    if(IsA(plan,Limit) && (group_capture_occurs(((Limit *)plan)->limitCount,context) || group_capture_occurs(((Limit *)plan)->limitOffset,context)))return true;
    if(IsA(plan,Append) || IsA(plan,MergeAppend)){
        List *children=IsA(plan,Append)?((Append *)plan)->appendplans:((MergeAppend *)plan)->mergeplans;
        foreach(cell,children)if(group_capture_plan(lfirst(cell),context))return true;
    }
    if(IsA(plan,SubqueryScan) && group_capture_plan(((SubqueryScan *)plan)->subplan,context))return true;
    return group_capture_plan(outerPlan(plan),context) || group_capture_plan(innerPlan(plan),context);
}
static CsparkPgExpr *grouped_capture_argument(Node *argument,Plan *owner,Plan *rhs,int parameter,uint32 position,List **extra,CsparkPgOperator *descriptor,PlanContext *context,int depth){
    if(IsA(owner,Agg) && IsA(argument,Var) && ((Var *)argument)->varno==OUTER_VAR){
        Agg *aggregate=(Agg *)owner;Plan *child=outerPlan(owner);Var *var=(Var *)argument;
        TargetEntry *source=child?get_tle_by_resno(child->targetlist,var->varattno):NULL;int matched=0;CsparkPgExpr *first=NULL;
        GroupOperandScope plane={child,0};Node *source_operand=source?group_operand((Node *)source->expr,&plane):NULL;
        /* PG's grouping-set phases share the input tuple descriptor; later
         * phases can bind grouping operands absent from the first subset. */
        List *group_slots=NIL;ListCell *phase,*slot;
        for(int i=0;i<aggregate->numCols;++i)group_slots=list_append_unique_int(group_slots,aggregate->grpColIdx[i]);
        foreach(phase,aggregate->chain){Agg *other=lfirst(phase);for(int i=0;i<other->numCols;++i)group_slots=list_append_unique_int(group_slots,other->grpColIdx[i]);}
        if(source)foreach(slot,group_slots){
            const int group_slot=lfirst_int(slot);
            TargetEntry *target=get_tle_by_resno(child->targetlist,group_slot);Node *node=target?group_operand((Node *)target->expr,&plane):NULL;
            if(!node || equal(node,source_operand))continue;
            Param *param=makeNode(Param);param->paramkind=PARAM_EXEC;param->paramid=parameter;param->paramtype=exprType(argument);param->paramtypmod=exprTypmod(argument);param->paramcollid=exprCollation(argument);param->location=-1;
            GroupCaptureTemplate candidate={source_operand,param,NULL};candidate.pattern=group_capture_template(node,&candidate);
            if(equal(candidate.pattern,node) || !group_capture_plan(rhs,&candidate))continue;
            /* A native Param can participate in several distinct grouped
             * operands. Each has its own owned positional capture. */
            bool duplicate=false;ListCell *entry;foreach(entry,context->group_capture_bindings){GroupCaptureBinding *existing=lfirst(entry);
                if(existing->scope==descriptor->scope && equal(existing->expression,candidate.pattern)){duplicate=true;break;}}
            if(duplicate)continue;
            CsparkPgExpr *value=(CsparkPgExpr *)child_slot(child,group_slot);
            uint32 owned_position=position;
            if(matched){owned_position=descriptor->parameters+list_length(*extra)+1;if(owned_position>32)cspark_pg_unsupported("subquery capture budget");*extra=lappend_int(*extra,parameter);descriptor->parameter_args[owned_position-1]=value;}
            else first=value;
            GroupCaptureBinding *binding=palloc0(sizeof(*binding));binding->scope=descriptor->scope;binding->parameter=parameter;binding->position=owned_position;binding->expression=candidate.pattern;context->group_capture_bindings=lcons(binding,context->group_capture_bindings);++matched;
        }
        if(matched)return first;
    }
    return owned_expr(argument,owner,context,depth);
}
static List *subplan_captures(SubPlan *sub,Plan *rhs,Plan *owner,PlanContext *context,CsparkPgOperator *descriptor,int depth) {
    List *captures=NIL,*extra=NIL;int key=-1;ListCell *cell;
    while((key=bms_next_member(rhs->extParam,key))>=0){
        if(key>=list_length(context->build->planned->paramExecTypes))cspark_pg_unsupported("subquery capture identity");
        /* InvalidOid slots carry PG CTE rescan signals, never SQL values.
         * The owned shared-producer edge represents that dependency. */
        if(OidIsValid(list_nth_oid(context->build->planned->paramExecTypes,key))){if(!list_member_int(captures,key))captures=lappend_int(captures,key);}
        else {ListCell *definition;foreach(definition,context->build->scoped_ctes){ScopedCte *cte=lfirst(definition);if(cte->rescan_parameter==key){ListCell *capture;foreach(capture,cte->captures)if(!list_member_int(captures,lfirst_int(capture)))captures=lappend_int(captures,lfirst_int(capture));break;}}}
    }
    foreach(cell,sub->parParam)if(!list_member_int(captures,lfirst_int(cell)))captures=lappend_int(captures,lfirst_int(cell));
    if(list_length(captures)>32)cspark_pg_unsupported("subquery capture budget");
    descriptor->parameters=list_length(captures);descriptor->parameter_args=palloc0(sizeof(*descriptor->parameter_args)*32);
    uint32 position=0;
    foreach(cell,captures){int param=lfirst_int(cell),direct=0;ListCell *binding;Node *argument=NULL;
        foreach(binding,sub->parParam){if(lfirst_int(binding)==param){argument=list_nth(sub->args,direct);break;}++direct;}
        if(!argument){
            if(param<0 || param>=list_length(context->build->planned->paramExecTypes))cspark_pg_unsupported("subquery inherited capture type");
            Param *value=makeNode(Param);value->paramkind=PARAM_EXEC;value->paramid=param;value->paramtype=list_nth_oid(context->build->planned->paramExecTypes,param);value->paramtypmod=-1;value->paramcollid=get_typcollation(value->paramtype);value->location=-1;argument=(Node *)value;
        }
        descriptor->parameter_args[position]=grouped_capture_argument(argument,owner,rhs,param,position+1,&extra,descriptor,context,depth+1);++position;
    }
    captures=list_concat(captures,extra);descriptor->parameters=list_length(captures);
    return captures;
}
static uint32 register_correlated_scalar(SubPlan *sub,Plan *owner,PlanContext *context,int depth) {
    GraphBuild *build=context->build;CsparkPgOperator scalar={0};ListCell *cell;uint32 *input;
    if(!build || !owner || depth>=64 || (sub->subLinkType!=EXPR_SUBLINK && sub->subLinkType!=EXISTS_SUBLINK) || list_length(sub->parParam)!=list_length(sub->args) || list_length(sub->args)>32 || sub->plan_id<1 || sub->plan_id>list_length(build->planned->subplans))cspark_pg_unsupported("correlated scalar descriptor");
    const uint32 identity=200000u+build->next_scope+1;
    scalar.kind=CSPARK_PG_OP_CORRELATED_SCALAR;scalar.exec_param=identity;scalar.scope=++build->next_scope;scalar.subquery_kind=sub->subLinkType==EXISTS_SUBLINK?1:0;
    Plan *rhs=list_nth(build->planned->subplans,sub->plan_id-1);List *captures=subplan_captures(sub,rhs,owner,context,&scalar,depth);List *saved=context->correlated_params;uint32 saved_scope=context->capture_scope;const CsparkPgExpr **saved_args=context->capture_args;context->correlated_params=captures;context->capture_args=scalar.parameter_args;context->capture_scope=scalar.scope;
    SubgraphResult produced=graph_plan(rhs,build,depth+1);uint32 root=build->preserve_subquery_order?restore_order(build,produced):produced.id;context->correlated_params=saved;context->capture_args=saved_args;context->capture_scope=saved_scope;
    if(sub->subLinkType==EXISTS_SUBLINK){input=palloc(sizeof(uint32));input[0]=root;scalar.children=1;scalar.child_ids=input;graph_append(build,&scalar);return identity;}
    CsparkPgOperator visible={0};visible.kind=CSPARK_PG_OP_PROJECT;visible.children=1;visible.child_ids=palloc(sizeof(uint32));((uint32 *)visible.child_ids)[0]=root;
    foreach(cell,rhs->targetlist){TargetEntry *t=lfirst(cell);if(!t->resjunk)++visible.outputs;}
    if(visible.outputs!=1)cspark_pg_unsupported("correlated scalar output width");
    CsparkPgOutput *target=palloc0(sizeof(*target));foreach(cell,rhs->targetlist){TargetEntry *t=lfirst(cell);if(!t->resjunk){target->name="scalar";target->expression=child_slot(rhs,t->resno);}}
    visible.target=target;root=graph_append(build,&visible);input=palloc(sizeof(uint32));input[0]=root;scalar.children=1;scalar.child_ids=input;
    graph_append(build,&scalar);return identity;
}
static uint32 register_mark_subplan(SubPlan *sub,Plan *owner,PlanContext *context,int depth){
    GraphBuild *build=context->build;Plan *plan;CsparkPgOperator visible={0},mark={0};CsparkPgOutput *target;ListCell *cell;uint32 *input;
    if(!build || !owner || depth>=64 || (sub->subLinkType!=ANY_SUBLINK && sub->subLinkType!=ALL_SUBLINK) || list_length(sub->parParam)!=list_length(sub->args) || sub->plan_id<1 || sub->plan_id>list_length(build->planned->subplans) || !sub->testexpr)cspark_pg_unsupported("unsupported predicate SubPlan contract");
    plan=list_nth(build->planned->subplans,sub->plan_id-1);mark.scope=++build->next_scope;mark.exec_param=100000u+mark.scope;
    List *captures=subplan_captures(sub,plan,owner,context,&mark,depth),*saved=context->correlated_params;uint32 saved_scope=context->capture_scope;
    bool saved_truth=context->mark_true_only;const CsparkPgExpr **saved_args=context->capture_args;context->mark_true_only=false;context->correlated_params=captures;context->capture_args=mark.parameter_args;context->capture_scope=mark.scope;
    visible.kind=CSPARK_PG_OP_PROJECT;visible.children=1;input=palloc(sizeof(uint32));SubgraphResult produced=graph_plan(plan,build,depth+1);input[0]=build->preserve_subquery_order?restore_order(build,produced):produced.id;visible.child_ids=input;
    context->mark_true_only=saved_truth;context->correlated_params=saved;context->capture_args=saved_args;context->capture_scope=saved_scope;
    foreach(cell,plan->targetlist)if(!((TargetEntry *)lfirst(cell))->resjunk)++visible.outputs;
    if(!visible.outputs || visible.outputs>10000)cspark_pg_unsupported("IN plan output width");
    target=palloc0(sizeof(*target)*visible.outputs);visible.target=target;
    {unsigned slot=0;foreach(cell,plan->targetlist){TargetEntry *entry=lfirst(cell);if(!entry->resjunk){target[slot].name=psprintf("in_value_%u",slot+1);target[slot].expression=child_slot(plan,entry->resno);++slot;}}}
    mark.kind=CSPARK_PG_OP_MARK_SUBQUERY;mark.children=1;input=palloc(sizeof(uint32));input[0]=graph_append(build,&visible);mark.child_ids=input;
    mark.mark_true_only=sub->subLinkType==ANY_SUBLINK && (sub->unknownEqFalse || (saved_truth && (visible.outputs>1 || IsA(sub->testexpr,BoolExpr))));
    mark.subquery_kind=mark.mark_true_only?4:sub->subLinkType==ALL_SUBLINK?3:2;
    {List *saved_params=context->mark_params;if(list_length(sub->paramIds)!=(int)visible.outputs)cspark_pg_unsupported("IN parameter arity");context->mark_params=sub->paramIds;
        mark.predicate=owned_expr(sub->testexpr,owner,context,depth+1);context->mark_params=saved_params;}
    graph_append(build,&mark);return mark.exec_param;
}
void *cspark_pg_adapt_owned_plan(PlannedStmt *planned,ParamListInfo params) {
    PlanContext context;GraphBuild build;CsparkPgGraph graph;CsparkPgOperator output;
    void *volatile owned=NULL;CsparkPgError error;char *wire=NULL;uint32 *child;
    if(!planned->externalExecution || !planned->externalBindings)cspark_pg_unsupported("plan lacks Portal ownership");
    check_function_permissions(planned->externalFunctionChecks);
    ExecCheckPermissions(planned->rtable,planned->permInfos,true);memset(&context,0,sizeof(context));context.params=params;context.child_refs=true;
    if(planned->commandType==CMD_INSERT && IsA(linitial(planned->externalBindings),String) &&
       !strncmp(strVal(linitial(planned->externalBindings)),"CSPARK_NATIVE_QUERY",strlen("CSPARK_NATIVE_QUERY"))){
        /* The fixed target is an INSERT envelope trailer, never a source
         * seed or cached Query. Rebind the unchanged SELECT envelope first. */
        int size=list_length(planned->externalBindings);
        if(size<2 || !IsA(llast(planned->externalBindings),String) || !planned->rtable || !planned->permInfos)cspark_pg_unsupported("invalid native INSERT target envelope");
        const char *target=strVal(llast(planned->externalBindings));PlannedStmt source=*planned;source.commandType=CMD_SELECT;
        source.externalBindings=list_truncate(list_copy(planned->externalBindings),size-1);
        source.rtable=list_truncate(list_copy(planned->rtable),list_length(planned->rtable)-1);
        source.permInfos=list_truncate(list_copy(planned->permInfos),list_length(planned->permInfos)-1);
        void *volatile input=NULL;
        PG_TRY();{input=cspark_pg_adapt_owned_plan(&source,params);wire=pstrdup(cspark_pg_plan_wire(input));}
        PG_FINALLY();{cspark_pg_plan_free(input);}PG_END_TRY();
        owned=cspark_pg_insert_plan(wire,target,&error);if(!owned)cspark_pg_abi_error(&error);return owned;
    }
    if(IsA(linitial(planned->externalBindings),String) && !strcmp(strVal(linitial(planned->externalBindings)),"CSPARK_NATIVE_QUERY_4")) {
        int size=list_length(planned->externalBindings);
        if(size<3 || size>131 || !IsA(llast(planned->externalBindings),Query))cspark_pg_unsupported("invalid native scoped cached Query");
        List *seeds=list_truncate(list_copy_tail(planned->externalBindings,2),size-3);
        owned=native_composition_value((Query *)llast(planned->externalBindings),&context,seeds);
        if(!cspark_pg_native_signature(strVal(list_nth(planned->externalBindings,1)),owned,&error)){cspark_pg_plan_free(owned);cspark_pg_abi_error(&error);}return owned;
    }
    if(IsA(linitial(planned->externalBindings),String) && (!strcmp(strVal(linitial(planned->externalBindings)),"CSPARK_NATIVE_QUERY_2") || !strcmp(strVal(linitial(planned->externalBindings)),"CSPARK_NATIVE_QUERY_3"))) {
        bool tree=!strcmp(strVal(linitial(planned->externalBindings)),"CSPARK_NATIVE_QUERY_3");
        int size=list_length(planned->externalBindings),query_index=tree?size-1:4;
        if((tree?(size<6 || size>35):size!=5) || !IsA(list_nth(planned->externalBindings,query_index),Query))cspark_pg_unsupported("invalid native cached Query");
        Query *cached=(Query *)list_nth(planned->externalBindings,query_index);List *seeds;
        if(!cached->jointree || list_length(cached->jointree->fromlist)!=1)cspark_pg_unsupported("invalid native cached FROM shape");
        if(tree && native_from_count(linitial(cached->jointree->fromlist),0)!=(unsigned)(size-3))cspark_pg_unsupported("invalid native cached source count");
        context.child_refs=false;
        /* Preserve the existing cache envelope's two slots and Query index.
         * A direct single source leaves the second seed slot empty. */
        seeds=list_truncate(list_copy_tail(planned->externalBindings,2),tree?size-3:IsA(linitial(cached->jointree->fromlist),RangeTblRef)?1:2);
        get_bindings(planned->rtable,seeds,&context);
        owned=native_query_value(cached,&context);
        if(!cspark_pg_native_signature(strVal(list_nth(planned->externalBindings,1)),owned,&error)){
            cspark_pg_plan_free(owned);cspark_pg_abi_error(&error);}
        return owned;
    }
    if(IsA(linitial(planned->externalBindings),String) && !strcmp(strVal(linitial(planned->externalBindings)),"CSPARK_NATIVE_QUERY")) {
        if(list_length(planned->externalBindings)!=4 || (params && params->numParams))cspark_pg_unsupported("invalid native cached Query/parameters");
        get_bindings(planned->rtable,list_copy_tail(planned->externalBindings,2),&context);
        owned=cspark_pg_decode_plan(strVal(list_nth(planned->externalBindings,1)),&error);
        if(!owned)cspark_pg_abi_error(&error);return owned;
    }
    {
        int trailing=planned->commandType==CMD_INSERT?2:1;
        List *bindings=list_truncate(list_copy(planned->externalBindings),list_length(planned->externalBindings)-trailing);
        List *relations=planned->commandType==CMD_INSERT?list_truncate(list_copy(planned->rtable),list_length(planned->rtable)-1):planned->rtable;
        get_bindings(relations,bindings,&context);
    }
    memset(&build,0,sizeof(build));build.context=&context;build.planned=planned;context.build=&build;build.nodes=palloc0(sizeof(CsparkPgOperator)*10000);
    graph_order_requirement(&build,strVal(list_nth(planned->externalBindings,list_length(planned->externalBindings)-(planned->commandType==CMD_INSERT?2:1))),planned->planTree);
    memset(&output,0,sizeof(output));output.kind=CSPARK_PG_OP_PROJECT;output.children=1;child=palloc(sizeof(uint32));child[0]=graph_order(&build,graph_plan(planned->planTree,&build,0).id);output.child_ids=child;output.final_output=1;
    graph_targets(&output,planned->planTree,&context,true);
    if(output.outputs!=build.result_fields)cspark_pg_unsupported("converted result width changed during PG planning");
    for(uint32 i=0;i<output.outputs;++i){CsparkPgOutput *target=&((CsparkPgOutput *)output.target)[i];CsparkPgExpr *cast=palloc0(sizeof(*cast));const CsparkPgExpr **args=palloc(sizeof(*args));
        args[0]=target->expression;cast->kind=CSPARK_PG_CAST;cast->type=build.result_schema[i].type;cast->precision=build.result_schema[i].precision;cast->scale=build.result_schema[i].scale;cast->children=1;cast->args=args;target->expression=cast;
    }
    memset(&graph,0,sizeof(graph));graph.result=graph_append(&build,&output);
    graph.sources=context.sources;graph.bindings=context.bindings;graph.aliases=context.aliases;graph.nodes=build.count;graph.operators=build.nodes;
    owned=cspark_pg_adapt_graph(&graph,&error);if(!owned)cspark_pg_abi_error(&error);
    if(planned->commandType==CMD_INSERT){
        PG_TRY();{wire=pstrdup(cspark_pg_plan_wire(owned));}PG_FINALLY();{cspark_pg_plan_free(owned);}PG_END_TRY();
        owned=cspark_pg_insert_plan(wire,strVal(llast(planned->externalBindings)),&error);if(!owned)cspark_pg_abi_error(&error);
    }
    return owned;
}
char *cspark_pg_adapt_plan(PlannedStmt *planned,ParamListInfo params) {
    void *volatile owned=cspark_pg_adapt_owned_plan(planned,params);char *wire=NULL;
    PG_TRY();{wire=pstrdup(cspark_pg_plan_wire(owned));}PG_FINALLY();{cspark_pg_plan_free(owned);}PG_END_TRY();
    return wire;
}
