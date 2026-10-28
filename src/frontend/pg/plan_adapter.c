#include "internal.h"
#include <utils/timestamp.h>
#include <common/int.h>
#include <utils/fmgroids.h>
#include <parser/parsetree.h>
#include <parser/parse_coerce.h>
#include <parser/parse_clause.h>
#include <parser/parse_oper.h>
#include <parser/parse_func.h>
#include <parser/parse_collate.h>
#include <parser/parser.h>
#include <parser/parse_type.h>
#include <parser/parse_expr.h>
#include <parser/parse_relation.h>
#include <catalog/pg_collation_d.h>
#include <utils/array.h>
#include <utils/syscache.h>
#include <utils/acl.h>
#include <catalog/pg_proc_d.h>
#include <optimizer/optimizer.h>
#include <optimizer/clauses.h>
#if !defined(PG_EXTERNAL_SQL_INLINE_ABI) || PG_EXTERNAL_SQL_INLINE_ABI != 1
#error "cspark requires the PG inline-only SQL expression binding API"
#endif
#include <optimizer/cost.h>
#include <rewrite/rewriteManip.h>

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
    const char *cte_name;
    bool converted,validated;
    int relation_ids[257];
    struct QueryScope *children[257];
} QueryScope;

typedef struct GraphBuild GraphBuild;
typedef struct PlanContext {
    int relation_ids[257],sources,entries;
    QueryScope *scope;
    GraphBuild *build;
    List *mark_params,*correlated_params;
    ParamListInfo params;
    bool validating,mark_true_only;
    bool child_refs;
    Node *case_argument;
    const char *bindings[128],*aliases[128];
} PlanContext;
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
static void scope_relations(QueryScope *scope,List **relations,List **seen);
static void validate_scope(QueryScope *scope,PlanContext *context);
static Plan *cte_subplan(Plan *owner,PlanContext *context);
static bool empty_null_any(SubPlan *sub,PlanContext *context);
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
static bool sort_binding_node(Node *node) {
    if(!node || !IsA(node,FuncExpr))return false;FuncExpr *f=(FuncExpr *)node;char *name=get_func_name(f->funcid);
    if(!name || strcmp(name,"cspark_sort_demand") || get_func_namespace(f->funcid)!=PG_CATALOG_NAMESPACE || f->funcresulttype!=INT8OID || list_length(f->args)!=2)return false;
    ListCell *cell;foreach(cell,f->args){Node *arg=lfirst(cell);if(!IsA(arg,Const) || ((Const *)arg)->consttype!=TEXTOID || ((Const *)arg)->constisnull)return false;}return true;
}
static bool contains_sort_binding(Node *node,void *unused) {
    (void)unused;if(!node)return false;check_stack_depth();if(sort_binding_node(node))return true;
    if(IsA(node,Query))return query_tree_walker((Query *)node,contains_sort_binding,NULL,0);
    return expression_tree_walker(node,contains_sort_binding,NULL);
}
static Node *without_sort_binding(Node *node,void *unused) {
    (void)unused;if(!node)return NULL;check_stack_depth();
    if(sort_binding_node(node))return (Node *)makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(0),false,true);
    if(IsA(node,Query))return (Node *)query_tree_mutator((Query *)node,without_sort_binding,NULL,0);
    return expression_tree_mutator(node,without_sort_binding,NULL);
}
static bool volatile_computation(Node *node) {
    return contain_volatile_functions(contains_sort_binding(node,NULL)?without_sort_binding(node,NULL):node);
}
static CsparkPgExpr *owned_expr(Node *node,Plan *owner,PlanContext *context,int depth) {
    CsparkPgExpr *out;bool integral_numeric_parameter=false;
    if(!node || depth>=64 || ++context->entries>100000)cspark_pg_unsupported("expression limits");
    if(IsA(node,SubPlan)){
        SubPlan *sub=(SubPlan *)node;
        if(sub->subLinkType==EXPR_SUBLINK && sub->parParam){
            out=palloc0(sizeof(*out));out->kind=CSPARK_PG_EXEC_PARAM;out->type=owned_type(sub->firstColType);out->slot=register_correlated_scalar(sub,owner,context,depth);return out;
        }
        if(empty_null_any(sub,context)){out=palloc0(sizeof(*out));out->kind=CSPARK_PG_BOOLEAN;out->type=2;out->value=sub->subLinkType==ALL_SUBLINK?"t":"f";return out;}
        out=palloc0(sizeof(*out));out->kind=CSPARK_PG_EXEC_PARAM;out->type=2;out->slot=register_mark_subplan(sub,owner,context,depth);
        if(sub->subLinkType==ALL_SUBLINK){CsparkPgExpr *negated=palloc0(sizeof(*negated));const CsparkPgExpr **args=palloc(sizeof(*args));args[0]=out;negated->kind=CSPARK_PG_SCALAR;negated->type=2;negated->value="not";negated->children=1;negated->args=args;return negated;}
        return out;
    }
    if(IsA(node,SubLink)){
        SubLink *link=(SubLink *)node;Query *q=(Query *)link->subselect;TargetEntry *target;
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
            int position=1;ListCell *cell;foreach(cell,context->correlated_params){if(lfirst_int(cell)==param->paramid)break;++position;}
            out=palloc0(sizeof(*out));out->kind=CSPARK_PG_SCALAR;out->type=owned_type(param->paramtype);out->value="__cspark_bound_parameter";out->children=2;
            const CsparkPgExpr **args=palloc0(2*sizeof(*args));CsparkPgExpr *typed=palloc0(sizeof(*typed)),*identity=palloc0(sizeof(*identity));
            typed->kind=CSPARK_PG_NULL;typed->type=out->type;identity->kind=CSPARK_PG_INTEGER;identity->type=0;identity->value=psprintf("%d",position);args[0]=typed;args[1]=identity;out->args=args;return out;
        }
        if(param->paramkind==PARAM_EXEC && list_member_int(context->mark_params,param->paramid)){ListCell *cell;unsigned slot=1;out=palloc0(sizeof(*out));out->kind=CSPARK_PG_SUBLINK_COLUMN;out->type=owned_type(param->paramtype);
            foreach(cell,context->mark_params){if(lfirst_int(cell)==param->paramid){out->slot=slot;break;}++slot;}return out;}
        if(param->paramkind==PARAM_SUBLINK && owner){out=palloc0(sizeof(*out));out->kind=CSPARK_PG_SUBLINK_COLUMN;out->type=owned_type(param->paramtype);out->slot=param->paramid;return out;}
        if(param->paramkind==PARAM_EXEC && owner){out=palloc0(sizeof(*out));out->kind=CSPARK_PG_EXEC_PARAM;out->type=owned_type(param->paramtype);out->slot=param->paramid;return out;}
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
            if(param->paramtype==NUMERICOID && !value->isnull){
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
    if(IsA(node,Var)){
        Var *v=(Var *)node;
        if(empty_result(owner)) {
            /* A dummy Result may retain Vars naming pruned RTE_SUBQUERYs.
             * Their values are never evaluated; retain only the PG signature. */
            out=palloc0(sizeof(*out));out->kind=CSPARK_PG_NULL;out->type=owned_type(v->vartype);
            if(v->vartype==NUMERICOID && v->vartypmod>=VARHDRSZ){int32 tm=v->vartypmod-VARHDRSZ;out->precision=(tm>>16)&65535;out->scale=tm&2047;}
            return out;
        }
        if(v->varlevelsup && context->validating)return owned_expr((Node *)makeNullConst(v->vartype,v->vartypmod,v->varcollid),NULL,context,depth+1);
        if(v->varlevelsup || v->varattno<=0)cspark_pg_unsupported("outer/system column reference");
        if(context->scope && context->scope->query->setOperations) {
            /* Set-operation outputs are positions of the common result, not
             * expressions to re-evaluate using the leftmost branch's inputs. */
            out=palloc0(sizeof(*out));out->kind=CSPARK_PG_NULL;out->type=owned_type(v->vartype);
            if(v->vartype==NUMERICOID && v->vartypmod>=VARHDRSZ){int32 tm=v->vartypmod-VARHDRSZ;out->precision=(tm>>16)&65535;out->scale=tm&2047;}
            return out;
        }
        if(owner && ((IsA(owner,ValuesScan) && v->varno==(int)((ValuesScan *)owner)->scan.scanrelid) ||
            (IsA(owner,FunctionScan) && v->varno==(int)((FunctionScan *)owner)->scan.scanrelid))){
            out=palloc0(sizeof(*out));out->kind=CSPARK_PG_CHILD_COLUMN;out->type=owned_type(v->vartype);out->slot=v->varattno;return out;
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
            out=palloc0(sizeof(*out));out->kind=CSPARK_PG_CHILD_COLUMN;out->type=owned_type(v->vartype);out->slot=v->varattno;return out;
        }
        if(owner && IsA(owner,SubqueryScan) && v->varno==(int)((SubqueryScan *)owner)->scan.scanrelid) {
            Plan *child=((SubqueryScan *)owner)->subplan;
            if(!get_tle_by_resno(child->targetlist,v->varattno))cspark_pg_unsupported("invalid subquery output slot");
            out=palloc0(sizeof(*out));out->kind=CSPARK_PG_CHILD_COLUMN;out->type=owned_type(v->vartype);out->slot=v->varattno;return out;
        }
        if(v->varno==OUTER_VAR || v->varno==INNER_VAR){
            Plan *child=owner?(v->varno==OUTER_VAR?outerPlan(owner):innerPlan(owner)):NULL;TargetEntry *target;
            if(!child || v->varattno>list_length(child->targetlist))cspark_pg_unsupported("invalid planned child slot");
            target=list_nth(child->targetlist,v->varattno-1);if(exprType((Node *)target->expr)!=v->vartype)cspark_pg_unsupported("planned slot type mismatch");
            if(context->child_refs && (!IsA(target->expr,Const) || nullable_join_child(owner,v->varno))) {
                out=palloc0(sizeof(*out));out->kind=CSPARK_PG_CHILD_COLUMN;out->type=owned_type(v->vartype);
                out->relation=v->varno==OUTER_VAR?0:1;out->slot=v->varattno;return out;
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
    if(exprType(node)==TEXTOID && !lc_collate_is_c(exprCollation(node)))cspark_pg_unsupported("text requires C collation");
    if(IsA(node,Var)){
        Var *v=(Var *)node;int *ids=context->scope?context->scope->relation_ids:context->relation_ids;
        if(v->varno<=0 || v->varno>=257 || !ids[v->varno])cspark_pg_unsupported("unmapped relation reference");
        out->kind=CSPARK_PG_COLUMN;out->relation=ids[v->varno];out->slot=v->varattno;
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
        if(sort_binding_node(node)){
            if(!context->validating)cspark_pg_unsupported("unbound sort demand metadata");
            return owned_expr((Node *)makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(0),false,true),NULL,context,depth+1);
        }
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

        if(name && get_func_namespace(f->funcid)==PG_CATALOG_NAMESPACE && (f->funcformat==COERCE_EXPLICIT_CALL || (!strcmp(name,"extract") && f->funcformat==COERCE_SQL_SYNTAX)) &&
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
        children(out,list_make1(linitial(f->args)),owner,context,depth);
    }else if(IsA(node,Aggref)){
        Aggref *a=(Aggref *)node;char *name=get_func_name(a->aggfnoid);List *args=NIL;ListCell *cell;
        const bool regression_count=name && !strcmp(name,"regr_count");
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
        out->kind=CSPARK_PG_AGGREGATE;out->value=name;children(out,args,owner,context,depth);if(regression_count)regr_count_pair(out);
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
        body=query_scope((Query *)cte->ctequery,scope,depth+1);body->cte_name=cte->ctename;scope->ctes=lappend(scope->ctes,body);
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

typedef struct InlineCte {CommonTableExpr *cte;int levels;} InlineCte;
/* Mirrors PG 17.4 inline_cte's scope adjustment. Deterministic multi-reference
 * SELECTs follow Spark InlineCTE; explicit materialization is a separate path. */
static bool inline_cte_reference(Node *node,InlineCte *context) {
    if(!node)return false;
    if(IsA(node,Query)){
        ++context->levels;query_tree_walker((Query *)node,inline_cte_reference,context,QTW_EXAMINE_RTES_AFTER);--context->levels;return false;
    }
    if(IsA(node,RangeTblEntry)){
        RangeTblEntry *r=(RangeTblEntry *)node;
        if(r->rtekind==RTE_CTE && r->ctelevelsup==(Index)context->levels && !strcmp(r->ctename,context->cte->ctename)){
            Query *copy=(Query *)copyObject(context->cte->ctequery);
            if(context->levels)IncrementVarSublevelsUp((Node *)copy,context->levels,1);
            r->rtekind=RTE_SUBQUERY;r->subquery=copy;r->security_barrier=false;
            r->ctename=NULL;r->ctelevelsup=0;r->self_reference=false;r->coltypes=NIL;r->coltypmods=NIL;r->colcollations=NIL;
        }
        return false;
    }
    return expression_tree_walker(node,inline_cte_reference,context);
}
static bool projection_sublink(Node *node,void *unused) {
    (void)unused;if(!node)return false;check_stack_depth();if(IsA(node,SubLink))return true;
    if(IsA(node,Query))return query_tree_walker((Query *)node,projection_sublink,NULL,0);
    return expression_tree_walker(node,projection_sublink,NULL);
}
/* Expand a single-reference projection before owned checks add artificial
 * volatility. Keep grouping, ordering, joins and security boundaries intact. */
static bool inline_control_projection(Query *query,int index) {
    if(query->groupClause || query->groupingSets || query->havingQual || query->hasAggs || query->hasWindowFuncs || query->hasRowSecurity || list_length(query->jointree->fromlist)!=1)return false;
    Node *source=linitial(query->jointree->fromlist);if(!IsA(source,RangeTblRef) || ((RangeTblRef *)source)->rtindex!=index)return false;
    RangeTblEntry *rte=list_nth(query->rtable,index-1);if(rte->rtekind!=RTE_SUBQUERY || rte->lateral || rte->security_barrier)return false;
    Query *body=rte->subquery;
    if(!body || !projection_sublink((Node *)body,NULL) || body->hasAggs || body->groupClause || body->groupingSets || body->havingQual || body->windowClause || body->hasTargetSRFs || body->distinctClause || body->sortClause || body->limitCount || body->limitOffset || body->setOperations || body->cteList || body->rowMarks || body->hasRowSecurity || volatile_computation((Node *)body))return false;
    if(list_length(body->jointree->fromlist)>1 || (body->jointree->fromlist && !IsA(linitial(body->jointree->fromlist),RangeTblRef)))return false;
    body=copyObject(body);OffsetVarNodes((Node *)body,list_length(query->rtable),0);IncrementVarSublevelsUp((Node *)body,-1,1);
    bool sublinks=query->hasSubLinks;Query *rewritten=(Query *)ReplaceVarsFromTargetList((Node *)query,index,0,rte,body->targetList,REPLACEVARS_REPORT_ERROR,0,&sublinks);
    rewritten->hasSubLinks|=sublinks || body->hasSubLinks;rewritten->hasRowSecurity|=body->hasRowSecurity;
    rewritten->jointree->fromlist=body->jointree->fromlist;rewritten->jointree->quals=(Node *)make_and_qual(rewritten->jointree->quals,body->jointree->quals);
    CombineRangeTables(&rewritten->rtable,&rewritten->rteperminfos,body->rtable,body->rteperminfos);
    rewritten->rtable=list_delete_nth_cell(rewritten->rtable,index-1);
    for(int old=index+1;old<=list_length(rewritten->rtable)+1;++old)ChangeVarNodes((Node *)rewritten,old,old-1,0);
    *query=*rewritten;return true;
}
static void inline_safe_ctes(Query *query) {
    ListCell *cell;List *retained=NIL;
    if(query->hasRecursive || query->hasModifyingCTE)cspark_pg_unsupported("recursive/modifying CTE unsupported");
    foreach(cell,query->cteList){CommonTableExpr *cte=lfirst(cell);Query *body;InlineCte context;
        if(!IsA(cte->ctequery,Query))cspark_pg_unsupported("invalid CTE query");body=(Query *)cte->ctequery;
        if(cte->cterecursive ||
           (cte->cterefcount>1 && cte->ctematerialized!=CTEMaterializeNever && contain_mutable_functions((Node *)body)) ||
           body->commandType!=CMD_SELECT || body->rowMarks || volatile_computation((Node *)body))
            cspark_pg_unsupported("CTE requires nonvolatile SELECT and immutable default multi-reference body");
        if(cte->ctematerialized==CTEMaterializeAlways) {
            if(contain_mutable_functions((Node *)body))cspark_pg_unsupported("materialized CTE requires immutable SELECT");
            retained=lappend(retained,cte);continue;
        }
        int projection=0;
        if(cte->cterefcount==1 && body->hasSubLinks && list_length(query->jointree->fromlist)==1 && IsA(linitial(query->jointree->fromlist),RangeTblRef)){
            int index=((RangeTblRef *)linitial(query->jointree->fromlist))->rtindex;RangeTblEntry *r=list_nth(query->rtable,index-1);
            if(r->rtekind==RTE_CTE && r->ctelevelsup==0 && !strcmp(r->ctename,cte->ctename))projection=index;
        }
        context.cte=cte;context.levels=-1;inline_cte_reference((Node *)query,&context);
        if(projection)inline_control_projection(query,projection);
    }
    query->cteList=retained;
}
/* Child result signatures are fixed first. Refresh outer Vars by position,
 * before re-resolving operators/casts, rather than by display names. */
static Node *refresh_derived_var(Node *node,void *opaque) {
    QueryScope *scope=opaque;Query *query=scope->query;
    if(!node)return NULL;
    if(IsA(node,Var)){
        Var *v=copyObject((Var *)node);
        if(v->varlevelsup)return (Node *)v;
        if(v->varno>0 && v->varno<=list_length(query->rtable)){
            RangeTblEntry *r=rt_fetch(v->varno,query->rtable);
            if(r->rtekind==RTE_VALUES){
                if(v->varattno<=0 || v->varattno>list_length(r->coltypes))cspark_pg_unsupported("invalid VALUES column");
                v->vartype=list_nth_oid(r->coltypes,v->varattno-1);v->vartypmod=list_nth_int(r->coltypmods,v->varattno-1);v->varcollid=list_nth_oid(r->colcollations,v->varattno-1);
            }else if(scope->children[v->varno]){TargetEntry *target=get_tle_by_resno(scope->children[v->varno]->query->targetList,v->varattno);
                if(!target || target->resjunk)cspark_pg_unsupported("invalid derived field reference");
                v->vartype=exprType((Node *)target->expr);v->vartypmod=exprTypmod((Node *)target->expr);v->varcollid=exprCollation((Node *)target->expr);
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
static bool correlated_group_consumer(Node *node,void *unused) {
    if(!node || IsA(node,Query))return false;(void)unused;
    if(IsA(node,SubLink)){SubLink *link=(SubLink *)node;
        if(!IsA(link->subselect,Query))return true;
        for(int level=1;level<=64;++level)if(contain_vars_of_level(link->subselect,level))return true;
        return false;
    }
    return expression_tree_walker(node,correlated_group_consumer,NULL);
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
    if(raw_group_subquery((Node *)source->groupClause,NULL) || (query->hasSubLinks && query_tree_walker(query,correlated_group_consumer,NULL,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES)))
        cspark_pg_unsupported("grouping casts with correlated consumers or group subqueries require preserved binding");
    NormalizeContext local=*context;ParseState *binding=scope->parent?group_scope_parse_state(scope,context):context->pstate;
    local.pstate=binding;GroupClauseBinding leaves={&local,binding,NIL};
    List *raw=(List *)bind_group_clause((Node *)source->groupClause,&leaves,0);
    ParseState state=*binding;state.p_next_resno=list_length(query->targetList)+1;state.p_paramref_hook=group_clause_proxy;state.p_coerce_param_hook=NULL;state.p_ref_hook_state=&leaves;
    query->groupClause=transformGroupClause(&state,raw,&query->groupingSets,&query->targetList,query->sortClause,EXPR_KIND_GROUP_BY,false);
    retain_group_targets(query);changed=true;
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
/* Semantic decorrelation only: equality-correlated scalar global aggregates
 * become grouped relations and a left join, with an explicit empty-input arm.
 * No Join order, distribution or runtime strategy is selected here. */
static Node *empty_aggregate_value(Node *node,void *unused) {
    (void)unused;if(!node)return NULL;
    if(IsA(node,Aggref)){
        Aggref *agg=(Aggref *)node;char *name=get_func_name(agg->aggfnoid);
        if(name && (!strcmp(name,"count") || (get_func_namespace(agg->aggfnoid)==PG_CATALOG_NAMESPACE && !strcmp(name,"regr_count"))))return (Node *)makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(0),false,true);
        return (Node *)makeNullConst(agg->aggtype,-1,agg->aggcollid);
    }
    return expression_tree_mutator(node,empty_aggregate_value,NULL);
}
static Node *append_semantic_join(Query *query,Node *left,Node *right,JoinType type,Node *quals) {
    RangeTblEntry *rte=makeNode(RangeTblEntry);JoinExpr *join=makeNode(JoinExpr);
    rte->rtekind=RTE_JOIN;rte->jointype=type;rte->inFromCl=true;rte->eref=makeAlias("__semantic_join",NIL);
    query->rtable=lappend(query->rtable,rte);join->jointype=type;join->larg=left;join->rarg=right;join->quals=quals;join->rtindex=list_length(query->rtable);return (Node *)join;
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
/* A new grouped decorrelation must not pre-evaluate failing expressions in
 * unrelated key groups. Admit a pure RHS; existing global-aggregate behavior
 * remains separate. All ordinary owned-plan checks still run afterwards. */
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
        if(sort_binding_node(node))return false;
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
static bool grouped_correlation_keys(Query *query,List *locals,const CorrelationScope *scope) {
    ListCell *cell,*target,*local;
    foreach(cell,locals){Node *key=lfirst(cell);
        /* Equality fixes the entire local expression, not just a physical
         * column. Every actual grouping expression must match such a key. */
        if(IsA(key,Var)){Var *field=(Var *)key;
            if(field->varlevelsup || field->varno<=0 || field->varno>list_length(query->rtable) || field->varattno<=0)return false;
        }else if(unsafe_grouped_rhs(key,scope))return false;
    }
    foreach(cell,query->groupClause){SortGroupClause *group=lfirst(cell);bool matched=false;
        foreach(target,query->targetList){TargetEntry *entry=lfirst(target);
            if(entry->ressortgroupref!=group->tleSortGroupRef)continue;
            Node *key=strip_implicit_coercions((Node *)entry->expr);
            foreach(local,locals)if(equal(key,lfirst(local))){matched=true;break;}
            break;
        }
        if(!matched)return false;
    }
    return !unsafe_grouped_rhs((Node *)query,scope);
}
static Node *correlated_condition(Node *test,Node *yes,Node *no) {
    CaseExpr *result=makeNode(CaseExpr);CaseWhen *when=makeNode(CaseWhen);
    result->casetype=exprType(yes);result->casecollid=exprCollation(yes);result->location=-1;
    when->expr=(Expr *)test;when->result=(Expr *)yes;result->args=list_make1(when);result->defresult=(Expr *)no;return (Node *)result;
}
static Node *having_is_true(Node *value) {
    BooleanTest *test=makeNode(BooleanTest);test->arg=(Expr *)value;test->booltesttype=IS_TRUE;test->location=-1;return (Node *)test;
}
typedef struct GroupCorrelationCheck {Query *query;List *keys;} GroupCorrelationCheck;
typedef struct SortDemand {Query *query;char *label,*original_name;Node *binding;int aggregate_location,original_location;} SortDemand;
/* 1: complete blocking input; 2: ordered streaming/post-Sort.
 * Unknown and incremental frontiers are deliberately not guessed. */
static bool sorted_scalar_queries(Node *node,void *opaque) {
    List **queries=opaque;if(!node)return false;check_stack_depth();
    if(IsA(node,SubLink)){SubLink *link=(SubLink *)node;
        if(link->subLinkType==EXPR_SUBLINK && IsA(link->subselect,Query)){
            Query *q=(Query *)link->subselect;
            if((q->sortClause || (q->distinctClause && !q->hasDistinctOn)) && !q->limitCount && !q->limitOffset && !q->hasAggs && !q->groupClause && !q->havingQual && !q->windowClause && !q->setOperations && projection_sublink((Node *)q,NULL))*queries=lappend(*queries,q);
        }
    }
    if(IsA(node,Query))return query_tree_walker((Query *)node,sorted_scalar_queries,opaque,0);
    return expression_tree_walker(node,sorted_scalar_queries,opaque);
}
typedef struct SortProof {List *children;bool *safe;} SortProof;
static Node *sort_proof_node(Node *node,void *opaque);
static Query *sort_proof_query(Query *query,bool *safe) {
    if(query->commandType!=CMD_SELECT || list_length(query->rtable)>256 || query->hasRecursive || query->hasModifyingCTE || query->hasRowSecurity || query->rowMarks ||
       (query->limitCount && !integer_series_fixed_argument(query->limitCount)) || (query->limitOffset && !integer_series_fixed_argument(query->limitOffset)))*safe=false;
    ListCell *cell;foreach(cell,query->rtable){RangeTblEntry *r=lfirst(cell);if(r->rtekind==RTE_RELATION && !cspark_pg_mapped(r->relid))*safe=false;}
    SortProof proof={NIL,safe};Query *copy=query_tree_mutator(query,sort_proof_node,&proof,0);
    copy->limitCount=NULL;copy->limitOffset=NULL;copy->hasSubLinks=false;
    foreach(cell,proof.children){RangeTblEntry *r=palloc0(sizeof(*r));r->type=T_RangeTblEntry;r->rtekind=RTE_SUBQUERY;r->subquery=lfirst(cell);r->eref=makeAlias("__sort_proof",NIL);copy->rtable=lappend(copy->rtable,r);}
    return copy;
}
static Node *sort_proof_node(Node *node,void *opaque) {
    SortProof *proof=opaque;if(!node)return NULL;check_stack_depth();
    if(IsA(node,Query))return (Node *)sort_proof_query((Query *)node,proof->safe);
    if(IsA(node,SubLink)){SubLink *link=(SubLink *)node;
        if(link->subLinkType!=EXPR_SUBLINK || !IsA(link->subselect,Query)){*proof->safe=false;return copyObject(node);}
        proof->children=lappend(proof->children,sort_proof_query((Query *)link->subselect,proof->safe));
        return (Node *)makeNullConst(exprType(node),exprTypmod(node),exprCollation(node));
    }
    return expression_tree_mutator(node,sort_proof_node,opaque);
}
static bool expression_subplan(Node *node,void *unused) {
    (void)unused;if(!node)return false;check_stack_depth();if(IsA(node,SubPlan))return true;
    return expression_tree_walker(node,expression_subplan,NULL);
}
static bool expression_exec_param(Node *node,void *unused) {
    (void)unused;if(!node)return false;check_stack_depth();if(IsA(node,Param) && ((Param *)node)->paramkind==PARAM_EXEC)return true;
    return expression_tree_walker(node,expression_exec_param,NULL);
}
static int sort_plan_demand(Plan *plan) {
    bool postponed=false;unsigned depth=0;
    while(plan && depth++<128){
        if(IsA(plan,IncrementalSort))return 0;
        if(IsA(plan,Sort))return postponed?2:1;
        if(IsA(plan,Result)){if(empty_result(plan))return 2;if(expression_exec_param((Node *)plan->targetlist,NULL))return 0;postponed|=expression_subplan((Node *)plan->targetlist,NULL);plan=outerPlan(plan);continue;}
        if(IsA(plan,Material)){plan=outerPlan(plan);continue;}
        /* These streams do not buffer a complete upper relation. */
        if(IsA(plan,ValuesScan) || IsA(plan,ForeignScan) || IsA(plan,SeqScan) || IsA(plan,IndexScan) || IsA(plan,IndexOnlyScan) || IsA(plan,CteScan) || IsA(plan,SubqueryScan) || IsA(plan,NestLoop) || IsA(plan,HashJoin) || IsA(plan,MergeJoin))return 2;
        return 0;
    }
    return 0;
}
/* Ordinary DISTINCT must evaluate its input keys before a blocking hash
 * aggregate or complete sort can produce even the first distinct row. A
 * streaming Unique has a different duplicate-dependent demand; reject it. */
static int distinct_plan_demand(Plan *plan) {
    unsigned depth=0;
    while(plan && depth++<128){
        if(IsA(plan,Result)){
            if(empty_result(plan))return 3;
            if(expression_subplan((Node *)plan->targetlist,NULL) || expression_exec_param((Node *)plan->targetlist,NULL))return 0;
            plan=outerPlan(plan);continue;
        }
        if(IsA(plan,Material)){plan=outerPlan(plan);continue;}
        /* ORDER BY above a hash/streaming DISTINCT consumes its complete
         * output too; its keys are the ordinary DISTINCT value itself. */
        if(IsA(plan,Sort))return 1;
        if(IsA(plan,Agg)){
            Agg *aggregate=(Agg *)plan;
            if(aggregate->aggstrategy==AGG_HASHED)return 1;
            if(aggregate->aggstrategy==AGG_SORTED && outerPlan(plan) && IsA(outerPlan(plan),Sort))return 1;
        }
        if(IsA(plan,Unique) && outerPlan(plan) && IsA(outerPlan(plan),Sort))return 1;
        return 0;
    }
    return 0;
}
static bool aggregate_references(Node *node,void *opaque) {
    List **references=opaque;if(!node)return false;check_stack_depth();
    if(IsA(node,Aggref) && !((Aggref *)node)->agglevelsup)*references=lappend(*references,node);
    if(IsA(node,Query))return query_tree_walker((Query *)node,aggregate_references,opaque,0);
    return expression_tree_walker(node,aggregate_references,opaque);
}
static bool nested_aggregate_query(Node *node,void *unused) {
    (void)unused;if(!node)return false;check_stack_depth();
    if(IsA(node,Query)){Query *q=(Query *)node;
        if(q->hasAggs && (projection_sublink((Node *)q->targetList,NULL) || projection_sublink(q->havingQual,NULL)))return true;
        return query_tree_walker(q,nested_aggregate_query,NULL,0);
    }
    return expression_tree_walker(node,nested_aggregate_query,NULL);
}
static List *capture_sort_demands(Query *query) {
    List *originals=NIL,*copies=NIL,*demands=NIL;ListCell *a,*b,*p;bool safe=true;
    List *aggregates=NIL,*aggregate_copies=NIL;if(nested_aggregate_query((Node *)query,NULL))aggregate_references((Node *)query,&aggregates);
    sorted_scalar_queries((Node *)query,&originals);if(!originals && !aggregates)return NIL;
    Query *proof=sort_proof_query(query,&safe);CorrelationScope scope={proof,NULL,0};
    if(!safe || unsafe_grouped_rhs((Node *)proof,&scope))return NIL;
    Query *copy=copyObject(query);sorted_scalar_queries((Node *)copy,&copies);if(aggregates)aggregate_references((Node *)copy,&aggregate_copies);
    if(list_length(originals)!=list_length(copies))cspark_pg_unsupported("sort demand snapshot identity");
    /* SQL identifiers are shorter than NAMEDATALEN. These planner-only
     * labels cannot collide with user aliases. Temporary live-query labels
     * survive preparation copies and are restored before owned conversion. */
    char marker[NAMEDATALEN+1];memset(marker,'_',NAMEDATALEN);marker[NAMEDATALEN]='\0';
    unsigned ordinal=0;forboth(a,originals,b,copies){Query *q=lfirst(b);TargetEntry *output=NULL;
        foreach(p,q->targetList){TargetEntry *t=lfirst(p);if(!t->resjunk){if(output){output=NULL;break;}output=t;}}
        if(!output)continue;SortDemand *d=palloc0(sizeof(*d));d->query=lfirst(a);d->label=psprintf("%ssort_demand_%u",marker,++ordinal);output->resname=d->label;
        foreach(p,d->query->targetList){TargetEntry *live=lfirst(p);if(!live->resjunk){d->original_name=live->resname;live->resname=d->label;break;}}
        demands=lappend(demands,d);
    }
    if(list_length(aggregates)!=list_length(aggregate_copies))cspark_pg_unsupported("aggregate snapshot identity");
    int identity=-1000000;forboth(a,aggregates,b,aggregate_copies){Aggref *live=lfirst(a),*saved=lfirst(b);SortDemand *d=palloc0(sizeof(*d));
        d->aggregate_location=--identity;d->original_location=live->location;live->location=d->aggregate_location;saved->location=d->aggregate_location;
        d->label=psprintf("@aggregate-transition:%d",d->aggregate_location);demands=lappend(demands,d);
    }
    if(!demands)return NIL;
    char *payload=nodeToString(copy);Oid types[2]={TEXTOID,TEXTOID};Oid function=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("cspark_sort_demand")),2,types,false);
    foreach(p,demands){SortDemand *d=lfirst(p);Node *tree=(Node *)makeConst(TEXTOID,-1,DEFAULT_COLLATION_OID,-1,CStringGetTextDatum(payload),false,false);
        Node *label=(Node *)makeConst(TEXTOID,-1,DEFAULT_COLLATION_OID,-1,CStringGetTextDatum(d->label),false,false);
        d->binding=(Node *)makeFuncExpr(function,INT8OID,list_make2(tree,label),InvalidOid,InvalidOid,COERCE_EXPLICIT_CALL);
    }
    return demands;
}
static Node *query_sort_demand(Query *query,List *demands) {
    ListCell *cell,*target;foreach(target,query->targetList){TargetEntry *t=lfirst(target);if(t->resjunk)continue;
        foreach(cell,demands){SortDemand *d=lfirst(cell);if(!d->aggregate_location && t->resname && !strcmp(t->resname,d->label)){t->resname=d->original_name;return copyObject(d->binding);}}
        break;
    }return NULL;
}
static Node *aggregate_transition_binding(Aggref *aggregate,List *demands) {
    ListCell *cell;foreach(cell,demands){SortDemand *d=lfirst(cell);if(d->aggregate_location && d->aggregate_location==aggregate->location)return copyObject(d->binding);}return NULL;
}
static bool restore_sort_labels(Node *node,void *opaque) {
    if(!node)return false;check_stack_depth();
    if(IsA(node,Query)){query_sort_demand((Query *)node,(List *)opaque);return query_tree_walker((Query *)node,restore_sort_labels,opaque,0);}
    if(IsA(node,Aggref)){ListCell *cell;foreach(cell,(List *)opaque){SortDemand *d=lfirst(cell);if(d->aggregate_location && d->aggregate_location==((Aggref *)node)->location){((Aggref *)node)->location=d->original_location;break;}}}
    return expression_tree_walker(node,restore_sort_labels,opaque);
}
typedef struct SortBoundPlan {char *payload;PlannedStmt *planned;List *distinct_labels,*erased_aggregates;} SortBoundPlan;
typedef struct SortBindContext {ParamListInfo params;const char *text;int options;List *plans;} SortBindContext;
static Node *fold_aggregate_control(Node *node,void *opaque) {
    ParamListInfo params=opaque;if(!node)return NULL;check_stack_depth();
    if(IsA(node,Query)){
        Query *copy=copyObject((Query *)node);PlannerGlobal global;PlannerInfo root;
        memset(&global,0,sizeof(global));memset(&root,0,sizeof(root));global.type=T_PlannerGlobal;root.type=T_PlannerInfo;global.boundParams=params;root.glob=&global;root.parse=copy;
        copy->targetList=(List *)eval_const_expressions(&root,(Node *)copy->targetList);
        copy->havingQual=eval_const_expressions(&root,copy->havingQual);
        if(!copy->groupingSets){List *gates=list_copy(make_ands_implicit((Expr *)copy->havingQual));ListCell *cell;
            if(copy->groupClause && copy->jointree){
                /* Ordinary explicit grouping has no result group on empty
                 * input. A global aggregate still has a row and may demand
                 * target/HAVING subqueries, so do not apply this there. */
                copy->jointree->quals=eval_const_expressions(&root,copy->jointree->quals);
                gates=list_concat(gates,list_copy(make_ands_implicit((Expr *)copy->jointree->quals)));
            }
            foreach(cell,gates){Node *clause=lfirst(cell);
                if(IsA(clause,Const) && ((Const *)clause)->consttype==BOOLOID && (((Const *)clause)->constisnull || !DatumGetBool(((Const *)clause)->constvalue))){
                    /* A never-TRUE HAVING gate closes input and output;
                     * an explicit group's WHERE gate also leaves no group. */
                    copy->targetList=NIL;copy->havingQual=NULL;break;
                }
            }
        }
        return (Node *)query_tree_mutator(copy,fold_aggregate_control,opaque,0);
    }
    return expression_tree_mutator(node,fold_aggregate_control,opaque);
}

/* Only an actual constant-false/NULL one-time input gate proves no rows.
 * A false aggregate output qual does not suppress transition evaluation. */
static bool aggregate_input_empty(Plan *plan) {
    if(!plan || !IsA(plan,Result))return false;
    Node *qual=((Result *)plan)->resconstantqual;if(!qual || !IsA(qual,List))return false;
    ListCell *cell;foreach(cell,(List *)qual){Node *clause=lfirst(cell);
        if(IsA(clause,Const)){Const *c=(Const *)clause;
            if(c->consttype==BOOLOID && (c->constisnull || !DatumGetBool(c->constvalue)))return true;
        }
    }
    return false;
}
typedef struct AggregateTransitionSearch {int identity,rank;bool found,input_empty;} AggregateTransitionSearch;
static bool find_aggregate_transition(Node *node,void *opaque) {
    AggregateTransitionSearch *search=opaque;if(!node)return false;check_stack_depth();
    if(IsA(node,Aggref)){Aggref *a=(Aggref *)node;if(a->location==search->identity){
        int rank=search->input_empty?0:a->aggtransno+1;
        if(a->aggtransno<0 || (search->found && search->rank!=rank))cspark_pg_unsupported("ambiguous aggregate transition identity");search->found=true;search->rank=rank;
    }}
    return expression_tree_walker(node,find_aggregate_transition,opaque);
}
static void search_aggregate_plan(Plan *plan,AggregateTransitionSearch *search) {
    if(!plan)return;check_stack_depth();
    search->input_empty=IsA(plan,Agg) && aggregate_input_empty(outerPlan(plan));
    find_aggregate_transition((Node *)plan->targetlist,search);find_aggregate_transition((Node *)plan->qual,search);
    search->input_empty=false;
    search_aggregate_plan(outerPlan(plan),search);search_aggregate_plan(innerPlan(plan),search);ListCell *cell;
    if(IsA(plan,SubqueryScan))search_aggregate_plan(((SubqueryScan *)plan)->subplan,search);
    else if(IsA(plan,Append)){foreach(cell,((Append *)plan)->appendplans)search_aggregate_plan(lfirst(cell),search);}
    else if(IsA(plan,MergeAppend)){foreach(cell,((MergeAppend *)plan)->mergeplans)search_aggregate_plan(lfirst(cell),search);}
}
static Node *bind_sort_demand(Node *node,void *opaque) {
    SortBindContext *context=opaque;if(!node)return NULL;check_stack_depth();
    if(IsA(node,Query))return (Node *)query_tree_mutator((Query *)node,bind_sort_demand,opaque,0);
    if(sort_binding_node(node)){
        FuncExpr *function=(FuncExpr *)node;char *payload=TextDatumGetCString(((Const *)linitial(function->args))->constvalue);
        char *label=TextDatumGetCString(((Const *)lsecond(function->args))->constvalue);ListCell *cell;SortBoundPlan *binding=NULL;
        foreach(cell,context->plans){SortBoundPlan *prior=lfirst(cell);if(!strcmp(prior->payload,payload)){binding=prior;break;}}
        if(!binding){
            Node *tree=stringToNode(payload);if(!IsA(tree,Query))cspark_pg_unsupported("sort demand snapshot kind");
            bool safe=true;Query *proof=sort_proof_query((Query *)tree,&safe);CorrelationScope scope={proof,NULL,0};
            if(!safe || unsafe_grouped_rhs((Node *)proof,&scope))cspark_pg_unsupported("sort demand snapshot proof");
            /* nodeToString/stringToNode deliberately discard source locations.
             * Reapply compiler identities to the untouched decoded snapshot
             * in the same Query traversal order, before native planning. */
            List *references=NIL;aggregate_references(tree,&references);int aggregate_identity=-1000000;
            foreach(cell,references)((Aggref *)lfirst(cell))->location=--aggregate_identity;
            binding=palloc0(sizeof(*binding));binding->payload=payload;
            if(references){
                Node *folded=fold_aggregate_control(tree,context->params);List *retained=NIL,*identities=NIL;aggregate_references(folded,&retained);
                foreach(cell,retained){int id=((Aggref *)lfirst(cell))->location;if(id>=-1000000 || id<aggregate_identity)cspark_pg_unsupported("aggregate erasure proof lost identity");identities=lappend_int(identities,id);}
                foreach(cell,references){int id=((Aggref *)lfirst(cell))->location;if(!list_member_int(identities,id))binding->erased_aggregates=lappend_int(binding->erased_aggregates,id);}
            }
            List *queries=NIL;sorted_scalar_queries(tree,&queries);
            foreach(cell,queries){Query *q=lfirst(cell);ListCell *entry;if(!q->distinctClause || q->hasDistinctOn)continue;
                foreach(entry,q->targetList){TargetEntry *t=lfirst(entry);if(!t->resjunk){if(t->resname)binding->distinct_labels=lappend(binding->distinct_labels,pstrdup(t->resname));break;}}
            }
            /* The real planning call supplies bound params for a custom plan,
             * and NULL for a generic plan. Do not freeze that choice at PREPARE. */
            binding->planned=standard_planner((Query *)tree,context->text,context->options,context->params);context->plans=lappend(context->plans,binding);
        }
        int identity=0,used=0;
        if(sscanf(label,"@aggregate-transition:%d%n",&identity,&used)==1 && used>0 && !label[used]){
            AggregateTransitionSearch search={identity,0,false,false};search_aggregate_plan(binding->planned->planTree,&search);
            foreach(cell,binding->planned->subplans)search_aggregate_plan(lfirst(cell),&search);
            if((!search.found || !search.rank) && !list_member_int(binding->erased_aggregates,identity))cspark_pg_unsupported("aggregate transition identity not preserved");
            return (Node *)makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(search.rank),false,true);
        }
        bool distinct=false;foreach(cell,binding->distinct_labels)if(!strcmp(label,(char *)lfirst(cell)))distinct=true;
        int mode=0;bool found=false;List *plans=lcons(binding->planned->planTree,list_copy(binding->planned->subplans));
        foreach(cell,plans){Plan *plan=lfirst(cell);ListCell *target;
            foreach(target,plan->targetlist){TargetEntry *t=lfirst(target);if(!t->resjunk && t->resname && !strcmp(label,t->resname)){
                    int current=distinct?distinct_plan_demand(plan):sort_plan_demand(plan);if(found && mode!=current)cspark_pg_unsupported("ambiguous copied sort frontier");found=true;mode=current;
                }}
        }
        /* An EXPR subplan omitted by the native planner is not demanded
         * (for example a constant-unselected CASE arm). Keep its RTE checks. */
        if(!found)mode=3;
        if(mode!=1 && mode!=2 && mode!=3)cspark_pg_unsupported("unproved sort evaluation frontier");
        return (Node *)makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(mode),false,true);
    }
    return expression_tree_mutator(node,bind_sort_demand,opaque);
}
typedef struct DecorrelateContext {Query *outer;bool after_group;const CorrelationScope *scope;List **group_checks;List *sort_demands;bool require_pure_rhs;Query *domain_input;bool projection;} DecorrelateContext;
/* EXISTS over a pure comparison can use the existing quantified mark path:
 * outer OP ANY(inner) IS TRUE discards UNKNOWN exactly like EXISTS's WHERE.
 * The subquery retains its relational source and local filters. */
typedef struct CorrelationExpressionSide {unsigned levels;bool grouped;} CorrelationExpressionSide;
static bool correlation_expression_side(Node *node,void *opaque) {
    CorrelationExpressionSide *side=opaque;if(!node)return false;check_stack_depth();
    if(side->grouped && IsA(node,Aggref) && !((Aggref *)node)->agglevelsup)return expression_tree_walker(node,correlation_expression_side,opaque);
    if(IsA(node,Query) || IsA(node,SubLink) || IsA(node,SubPlan) || IsA(node,Aggref) || IsA(node,WindowFunc) || IsA(node,GroupingFunc)){side->levels|=4;return true;}
    if(IsA(node,Var)){Var *value=(Var *)node;side->levels|=value->varlevelsup==0?1:value->varlevelsup==1?2:4;return false;}
    return expression_tree_walker(node,correlation_expression_side,opaque);
}
static unsigned correlation_operand_side(Node *node) {
    CorrelationExpressionSide side={0,false};correlation_expression_side(node,&side);return side.levels;
}
static Node *decorrelate_comparison_exists(SubLink *link,const DecorrelateContext *context,bool allow_equal) {
    Query *sub=(Query *)link->subselect;List *remaining=NIL,*tests=NIL,*targets=NIL;ListCell *cell;bool unequal=false,computed=false;
    if(context->after_group || link->subLinkType!=EXISTS_SUBLINK || sub->hasAggs || sub->groupClause || sub->havingQual)return NULL;
    sub=copyObject(sub);
    foreach(cell,make_ands_implicit(canonicalize_qual((Expr *)sub->jointree->quals,false))){Node *clause=lfirst(cell);
        if(!contain_vars_of_level(clause,1)){remaining=lappend(remaining,clause);continue;}
        if(!IsA(clause,OpExpr))return NULL;
        OpExpr *comparison=(OpExpr *)clause;const char *name=get_opname(comparison->opno);
        if(!name || (strcmp(name,"=") && strcmp(name,"<") && strcmp(name,"<=") && strcmp(name,">") && strcmp(name,">=") && strcmp(name,"<>")) ||
           get_func_namespace(get_opcode(comparison->opno))!=PG_CATALOG_NAMESPACE || list_length(comparison->args)!=2)return NULL;
        Node *a=linitial(comparison->args),*b=lsecond(comparison->args),*local,*outer;bool swapped=false;
        const unsigned a_side=correlation_operand_side(a),b_side=correlation_operand_side(b);
        if(a_side<=1 && b_side==2){local=a;outer=copyObject(b);swapped=true;}
        else if(a_side==2 && b_side<=1){outer=copyObject(a);local=b;}
        else return NULL;
        /* Moving expressions across EXISTS is safe only for the existing
         * total/pure whitelist. Do not precompute overflow/division/cast errors. */
        if(unsafe_grouped_rhs(a,context->scope) || unsafe_grouped_rhs(b,context->scope))return NULL;
        computed|=!IsA(a,Var) || !IsA(b,Var);IncrementVarSublevelsUp(outer,-1,0);unequal|=strcmp(name,"=")!=0;
        TargetEntry *target=NULL;ListCell *entry;
        foreach(entry,targets)if(equal(((TargetEntry *)lfirst(entry))->expr,local)){target=lfirst(entry);break;}
        if(!target){if(list_length(targets)>=10000)return NULL;target=makeTargetEntry((Expr *)copyObject(local),list_length(targets)+1,pstrdup("__exists_comparison"),false);targets=lappend(targets,target);}
        OpExpr *test=copyObject(comparison);if(swapped){test->opno=get_commutator(test->opno);if(!OidIsValid(test->opno))return NULL;}
        test->opfuncid=get_opcode(test->opno);Param *parameter=makeNode(Param);parameter->paramkind=PARAM_SUBLINK;parameter->paramid=target->resno;
        parameter->paramtype=exprType(local);parameter->paramtypmod=exprTypmod(local);parameter->paramcollid=exprCollation(local);parameter->location=-1;
        test->args=list_make2(outer,parameter);tests=lappend(tests,test);
    }
    if(!tests || (!unequal && !allow_equal && !computed))return NULL; // Preserve the ordinary equality path.
    sub->jointree->quals=(Node *)make_ands_explicit(remaining);sub->targetList=targets;sub->sortClause=NIL;
    CorrelationScope right={sub,context->scope,context->scope->depth+1};
    if(contain_vars_of_level((Node *)sub,1) || unsafe_grouped_rhs((Node *)sub,&right))return NULL;
    SubLink *quantified=copyObject(link);quantified->subLinkType=ANY_SUBLINK;quantified->subselect=(Node *)sub;quantified->testexpr=(Node *)make_ands_explicit(tests);quantified->operName=NIL;
    return having_is_true((Node *)quantified);
}
/* Pure EXISTS distributes over OR, including AND products. Build branches
 * without changing the outer relation; an unsupported branch leaves the
 * original query untouched. This is semantic lowering, not another planner. */
static List *exists_boolean_branches(Node *node,unsigned depth,bool *overflow) {
    if(depth>=64){*overflow=true;return NIL;}
    if(!contain_vars_of_level(node,1) || !IsA(node,BoolExpr) || ((BoolExpr *)node)->boolop==NOT_EXPR)return list_make1(list_make1(node));
    BoolExpr *boolean=(BoolExpr *)node;List *result=boolean->boolop==AND_EXPR?list_make1(NIL):NIL;ListCell *cell;
    foreach(cell,boolean->args){List *part=exists_boolean_branches(lfirst(cell),depth+1,overflow);if(*overflow)return NIL;
        if(boolean->boolop==OR_EXPR){if(list_length(result)+list_length(part)>64){*overflow=true;return NIL;}result=list_concat(result,part);}
        else {List *product=NIL;ListCell *left,*right;
            if(list_length(result)*list_length(part)>64){*overflow=true;return NIL;}
            foreach(left,result)foreach(right,part)product=lappend(product,list_concat_copy(lfirst(left),lfirst(right)));result=product;
        }
    }
    return result;
}
static Node *decorrelate_boolean_exists(SubLink *link,const DecorrelateContext *context) {
    Query *sub=(Query *)link->subselect;bool overflow=false;List *results=NIL;ListCell *cell;
    if(context->after_group || link->subLinkType!=EXISTS_SUBLINK || sub->hasAggs || sub->groupClause || sub->havingQual)return NULL;
    for(int level=2;level<=64;++level)if(contain_vars_of_level((Node *)sub,level))return NULL;
    List *branches=exists_boolean_branches((Node *)canonicalize_qual((Expr *)sub->jointree->quals,false),0,&overflow);
    if(overflow)cspark_pg_unsupported("correlated EXISTS Boolean expansion exceeds 64 branches or depth");
    if(list_length(branches)<=1)return NULL;
    Query *proof=copyObject(sub);proof->targetList=NIL;proof->sortClause=NIL;
    CorrelationScope right={proof,context->scope,context->scope->depth+1};
    if(unsafe_grouped_rhs((Node *)proof,&right))return NULL;
    foreach(cell,branches){SubLink *branch=copyObject(link);Query *body=(Query *)branch->subselect;
        body->jointree->quals=(Node *)make_ands_explicit(copyObject(lfirst(cell)));
        if(!contain_vars_of_level((Node *)body,1)){results=lappend(results,branch);continue;}
        Node *converted=decorrelate_comparison_exists(branch,context,true);if(!converted)return NULL;results=lappend(results,converted);
    }
    return (Node *)make_orclause(results);
}
/* Every field's NULL must propagate to the root. This is deliberately
 * structural: COALESCE/CASE and NULL tests cannot inherit this proof. */
static bool strict_correlation_key(Node *node) {
    List *args=NIL;ListCell *cell;if(!node)return false;check_stack_depth();
    if(IsA(node,Var) || IsA(node,Const))return true;
    if(IsA(node,RelabelType))return strict_correlation_key((Node *)((RelabelType *)node)->arg);
    if(IsA(node,FuncExpr)){FuncExpr *call=(FuncExpr *)node;if(!func_strict(call->funcid))return false;args=call->args;}
    else if(IsA(node,OpExpr)){OpExpr *call=(OpExpr *)node;if(!func_strict(get_opcode(call->opno)))return false;args=call->args;}
    else if(IsA(node,BoolExpr) && ((BoolExpr *)node)->boolop==NOT_EXPR)args=((BoolExpr *)node)->args;
    else return false;
    foreach(cell,args)if(!strict_correlation_key(lfirst(cell)))return false;return args!=NIL;
}
/* For ordinary groups a total expression is fixed when each referenced
 * input field is fixed. Grouping sets need a separate omitted-key contract. */
static List *outer_correlation_fields(List *keys) {
    List *fields=NIL;ListCell *cell;
    foreach(cell,keys){Node *key=lfirst(cell);
        if(IsA(key,Var))fields=lappend(fields,key);
        else fields=list_concat(fields,pull_var_clause(key,0));
    }
    return fields;
}
static bool fixed_outer_group_keys(Query *outer,List *keys,List **refs) {
    ListCell *cell,*group,*target;
    foreach(cell,outer_correlation_fields(keys)){Var *key=lfirst(cell);Index matched=0;
        /* A field selected from the outer input is fixed by its grouping
         * identity even if that input computed it. Both the grouping target
         * and generated join operand are refreshed from the same QueryScope
         * after child conversion; do not require a physical-column lineage. */
        if(key->varlevelsup || key->varno<=0 || key->varno>list_length(outer->rtable) || key->varattno<=0)return false;
        foreach(group,outer->groupClause)foreach(target,outer->targetList){TargetEntry *entry=lfirst(target);
            if(entry->ressortgroupref==((SortGroupClause *)lfirst(group))->tleSortGroupRef && equal(strip_implicit_coercions((Node *)entry->expr),key)){matched=entry->ressortgroupref;break;}
        }
        if(!matched)return false;*refs=lappend_int(*refs,matched);
    }
    return true;
}
/* Proven correlation keys are fixed within an outer group: MIN/BOOL_OR
 * preserve that constant value. Rollup-omitted keys instead see SQL NULL,
 * so their correlated scalar/EXISTS result must use the missing-row arm. */
static Node *group_constant_result(Query *outer,Node *value,Node *missing,List *keys,List *refs,Oid function) {
    Aggref *aggregate=makeNode(Aggref);Oid type=exprType(value);Oid collation=exprCollation(value);
    aggregate->aggfnoid=function;aggregate->aggtype=type;aggregate->aggcollid=collation;aggregate->inputcollid=collation;
    aggregate->aggargtypes=list_make1_oid(type);aggregate->args=list_make1(makeTargetEntry((Expr *)value,1,NULL,false));
    aggregate->aggkind='n';aggregate->aggsplit=AGGSPLIT_SIMPLE;aggregate->aggno=-1;aggregate->aggtransno=-1;aggregate->location=-1;
    outer->hasAggs=true;
    if(!outer->groupingSets)return (Node *)aggregate;
    GroupingFunc *grouping=makeNode(GroupingFunc);grouping->args=copyObject(outer_correlation_fields(keys));grouping->refs=refs;grouping->location=-1;
    Oid eq;get_sort_group_operators(INT4OID,false,true,false,NULL,&eq,NULL,NULL);
    OpExpr *condition=(OpExpr *)make_opclause(eq,BOOLOID,false,(Expr *)grouping,(Expr *)makeConst(INT4OID,-1,InvalidOid,4,Int32GetDatum(0),false,true),InvalidOid,InvalidOid);condition->opfuncid=get_opcode(eq);
    CaseExpr *result=makeNode(CaseExpr);CaseWhen *present=makeNode(CaseWhen);
    result->casetype=type;result->casecollid=collation;result->location=-1;present->expr=(Expr *)condition;present->result=(Expr *)aggregate;
    result->args=list_make1(present);result->defresult=(Expr *)missing;return (Node *)result;
}
static Aggref *scalar_count(Node *value,bool distinct) {
    Aggref *count=makeNode(Aggref);Oid argument=ANYOID;
    count->aggfnoid=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("count")),value?1:0,value?&argument:NULL,false);
    count->aggtype=INT8OID;count->aggstar=!value;count->aggkind='n';count->aggsplit=AGGSPLIT_SIMPLE;count->aggno=-1;count->aggtransno=-1;count->location=-1;
    if(value){TargetEntry *entry=makeTargetEntry((Expr *)copyObject(value),1,NULL,false);count->args=list_make1(entry);count->aggargtypes=list_make1_oid(exprType(value));count->inputcollid=exprCollation(value);
        if(distinct){SortGroupClause *key=makeNode(SortGroupClause);Oid lt,eq;
            get_sort_group_operators(exprType(value),true,true,false,&lt,&eq,NULL,&key->hashable);key->tleSortGroupRef=1;key->sortop=lt;key->eqop=eq;
            entry->ressortgroupref=1;count->aggdistinct=list_make1(key);
        }
    }
    return count;
}
static Node *scalar_count_greater(Node *left,Node *right) {
    Oid greater;get_sort_group_operators(INT8OID,false,false,true,NULL,NULL,&greater,NULL);
    OpExpr *test=(OpExpr *)make_opclause(greater,BOOLOID,false,(Expr *)left,(Expr *)right,InvalidOid,InvalidOid);test->opfuncid=get_opcode(greater);return (Node *)test;
}
/* A strict comparison ANY is true if a qualifying comparison is true,
 * unknown if none is true but a qualifying operand is NULL, otherwise false.
 * ALL is NOT ANY of the comparison negator. Keep correlation in each EXISTS
 * input so NULLs outside the current key never affect the result. */
static Param *quantified_output_param(Node *value,int position) {
    Param *parameter=makeNode(Param);parameter->paramkind=PARAM_SUBLINK;parameter->paramid=position;
    parameter->paramtype=exprType(value);parameter->paramtypmod=exprTypmod(value);parameter->paramcollid=exprCollation(value);parameter->location=-1;return parameter;
}
/* Each equality correlation key is fixed for one outer row. Adding those
 * keys to a pure explicit grouping preserves its per-row grouped relation.
 * Plain relations retain their rows and only expose the correlation keys.
 * Both use one uncorrelated RHS and truth-only tuple marks. */
static Node *decorrelate_relation_quantified(SubLink *link,const DecorrelateContext *context,Node *left,Oid operation) {
    Query *body=copyObject((Query *)link->subselect);List *remaining=NIL,*locals=NIL,*outers=NIL,*tests=NIL;ListCell *cell,*other;
    if(body->hasDistinctOn)return NULL;bool grouped_relation=body->groupClause!=NIL;
    foreach(cell,make_ands_implicit(canonicalize_qual((Expr *)body->jointree->quals,false))){Node *clause=lfirst(cell);
        if(!contain_vars_of_level(clause,1)){remaining=lappend(remaining,clause);continue;}
        if(!IsA(clause,OpExpr))return NULL;OpExpr *comparison=(OpExpr *)clause;char *name=get_opname(comparison->opno);
        if(!name || strcmp(name,"=") || list_length(comparison->args)!=2 || get_func_namespace(get_opcode(comparison->opno))!=PG_CATALOG_NAMESPACE)return NULL;
        Node *local=linitial(comparison->args),*outer=lsecond(comparison->args);unsigned a=correlation_operand_side(local),b=correlation_operand_side(outer);
        if(a==2 && b<=1){Node *swap=local;local=outer;outer=swap;}
        else if(!(a<=1 && b==2))return NULL;
        locals=lappend(locals,copyObject(local));outer=copyObject(outer);IncrementVarSublevelsUp(outer,-1,0);outers=lappend(outers,outer);
    }
    if(!locals)return NULL;body->jointree->quals=(Node *)make_ands_explicit(remaining);body->sortClause=NIL;body->distinctClause=NIL;body->hasDistinctOn=false;
    if(contain_vars_of_level((Node *)body,1))return NULL;
    CorrelationScope right={body,context->scope,context->scope->depth+1};if(unsafe_grouped_rhs((Node *)body,&right))return NULL;
    List *refs=NIL;if(context->after_group && !fixed_outer_group_keys(context->outer,outers,&refs))return NULL;
    TargetEntry *output=NULL;unsigned next_ref=0;
    foreach(cell,body->targetList){TargetEntry *entry=lfirst(cell);if(entry->ressortgroupref>next_ref)next_ref=entry->ressortgroupref;if(!entry->resjunk){if(output)return NULL;output=entry;}}
    if(!output)return NULL;Param *value=quantified_output_param((Node *)output->expr,1);int position=2;
    forboth(cell,locals,other,outers){Node *local=lfirst(cell),*outer=lfirst(other);bool grouped=false;ListCell *group,*target;
        foreach(group,body->groupClause)foreach(target,body->targetList){TargetEntry *entry=lfirst(target);
            if(entry->ressortgroupref==((SortGroupClause *)lfirst(group))->tleSortGroupRef && equal(entry->expr,local))grouped=true;}
        TargetEntry *entry=makeTargetEntry((Expr *)copyObject(local),list_length(body->targetList)+1,psprintf("__quantified_key_%d",position),false);
        if(grouped_relation && !grouped){SortGroupClause *group=makeNode(SortGroupClause);Oid lt,eq;entry->ressortgroupref=++next_ref;
            get_sort_group_operators(exprType(local),true,true,false,&lt,&eq,NULL,&group->hashable);group->tleSortGroupRef=entry->ressortgroupref;group->eqop=eq;group->sortop=lt;body->groupClause=lappend(body->groupClause,group);}
        body->targetList=lappend(body->targetList,entry);Oid equality;get_sort_group_operators(exprType(local),false,true,false,NULL,&equality,NULL,NULL);
        OpExpr *test=(OpExpr *)make_opclause(equality,BOOLOID,false,(Expr *)copyObject(outer),(Expr *)quantified_output_param(local,position++),InvalidOid,exprCollation(local));test->opfuncid=get_opcode(equality);tests=lappend(tests,test);
    }
    OpExpr *comparison=copyObject((OpExpr *)link->testexpr);comparison->opno=operation;comparison->opfuncid=get_opcode(operation);comparison->args=list_make2(copyObject(left),copyObject(value));
    NullTest *left_null=makeNode(NullTest),*right_null=makeNode(NullTest);left_null->arg=(Expr *)copyObject(left);left_null->nulltesttype=IS_NULL;left_null->location=-1;
    right_null->arg=(Expr *)copyObject(value);right_null->nulltesttype=IS_NULL;right_null->location=-1;
    Oid boolean_equal;get_sort_group_operators(BOOLOID,false,true,false,NULL,&boolean_equal,NULL,NULL);
    OpExpr *null_comparison=(OpExpr *)make_opclause(boolean_equal,BOOLOID,false,(Expr *)makeBoolConst(true,false),(Expr *)right_null,InvalidOid,InvalidOid);null_comparison->opfuncid=get_opcode(boolean_equal);
    Node *predicates[3]={(Node *)comparison,(Node *)null_comparison,NULL},*exists[3];
    for(int i=0;i<3;++i){SubLink *mark=copyObject(link);mark->subLinkType=ANY_SUBLINK;mark->operName=NIL;mark->subselect=(Node *)copyObject(body);
        List *conditions=copyObject(tests);if(predicates[i])conditions=lappend(conditions,predicates[i]);
        mark->testexpr=(Node *)make_ands_explicit(conditions);exists[i]=having_is_true((Node *)mark);}
    if(context->after_group){GroupCorrelationCheck *check=palloc(sizeof(*check));check->query=context->outer;check->keys=copyObject(outer_correlation_fields(outers));*context->group_checks=lappend(*context->group_checks,check);}
    Node *result=correlated_condition((Node *)left_null,correlated_condition(exists[2],(Node *)makeBoolConst(false,true),(Node *)makeBoolConst(false,false)),
        correlated_condition(exists[0],(Node *)makeBoolConst(true,false),correlated_condition(exists[1],(Node *)makeBoolConst(false,true),(Node *)makeBoolConst(false,false))));
    return link->subLinkType==ALL_SUBLINK?(Node *)make_notclause((Expr *)result):result;
}
static Node *decorrelate_quantified(SubLink *link,const DecorrelateContext *context) {
    Query *sub=(Query *)link->subselect;ListCell *cell;TargetEntry *output=NULL;
    if(sub->hasDistinctOn)return NULL;
    if((link->subLinkType!=ANY_SUBLINK && link->subLinkType!=ALL_SUBLINK) ||
       !contain_vars_of_level((Node *)sub,1) || !IsA(link->testexpr,OpExpr) ||
       sub->setOperations || sub->groupingSets || sub->windowClause || sub->limitCount || sub->limitOffset || sub->hasSubLinks || sub->hasTargetSRFs)return NULL;
    OpExpr *test=(OpExpr *)link->testexpr;if(list_length(test->args)!=2)return NULL;
    Node *left=linitial(test->args),*parameter=lsecond(test->args);
    CorrelationExpressionSide left_side={0,context->after_group};correlation_expression_side(left,&left_side);
    if(!IsA(parameter,Param) || ((Param *)parameter)->paramkind!=PARAM_SUBLINK || ((Param *)parameter)->paramid!=1 || left_side.levels>1)return NULL;
    Oid operation=link->subLinkType==ALL_SUBLINK?get_negator(test->opno):test->opno;char *name=get_opname(operation);
    if(!OidIsValid(operation) || !name || (strcmp(name,"=") && strcmp(name,"<>") && strcmp(name,"<") && strcmp(name,">") && strcmp(name,"<=") && strcmp(name,">=")) ||
       get_func_namespace(get_opcode(operation))!=PG_CATALOG_NAMESPACE || !func_strict(get_opcode(operation)))return NULL;
    foreach(cell,sub->targetList){TargetEntry *entry=lfirst(cell);if(!entry->resjunk){if(output)return NULL;output=entry;}}
    if(!output || contain_vars_of_level((Node *)output->expr,1))return NULL;
    CorrelationScope right={sub,context->scope,context->scope->depth+1};
    if(unsafe_grouped_rhs(left,context->scope) || unsafe_grouped_rhs((Node *)sub,&right))return NULL;
    if(sub->groupClause)return decorrelate_relation_quantified(link,context,left,operation);
    if(sub->hasAggs || sub->havingQual){
        // An ungrouped aggregate without HAVING or row slicing has exactly
        // one result even on empty input. ANY and ALL both reduce to the
        // original comparison against that scalar result (not empty ANY).
        SubLink *scalar=copyObject(link);scalar->subLinkType=EXPR_SUBLINK;scalar->testexpr=NULL;scalar->operName=NIL;
        OpExpr *comparison=copyObject(test);comparison->args=list_make2(copyObject(left),scalar);
        if(sub->havingQual){
            // HAVING can remove that row. Distinguish absence from a present
            // aggregate NULL, including a NULL left operand.
            SubLink *present=copyObject(link);present->subLinkType=EXISTS_SUBLINK;present->testexpr=NULL;present->operName=NIL;
            return correlated_condition((Node *)present,(Node *)comparison,(Node *)makeBoolConst(link->subLinkType==ALL_SUBLINK,false));
        }
        return (Node *)comparison;
    }
    if(context->after_group)return decorrelate_relation_quantified(link,context,left,operation);
    Node *outer=copyObject(left);IncrementVarSublevelsUp(outer,1,0);
    OpExpr *comparison=copyObject(test);comparison->opno=operation;comparison->opfuncid=get_opcode(operation);comparison->args=list_make2(outer,copyObject(output->expr));
    NullTest *right_null=makeNode(NullTest);right_null->arg=copyObject(output->expr);right_null->nulltesttype=IS_NULL;right_null->location=-1;
    NullTest *left_null=makeNode(NullTest);left_null->arg=(Expr *)copyObject(left);left_null->nulltesttype=IS_NULL;left_null->location=-1;
    Node *existence[3];Node *extra[3]={(Node *)comparison,(Node *)right_null,NULL};
    for(int i=0;i<3;++i){SubLink *exists=makeNode(SubLink);Query *body=copyObject(sub);
        body->sortClause=NIL;body->distinctClause=NIL;body->hasDistinctOn=false;
        body->targetList=list_make1(makeTargetEntry((Expr *)makeConst(INT4OID,-1,InvalidOid,4,Int32GetDatum(1),false,true),1,NULL,false));
        if(extra[i])body->jointree->quals=(Node *)make_and_qual(body->jointree->quals,copyObject(extra[i]));
        exists->subLinkType=EXISTS_SUBLINK;exists->subselect=(Node *)body;exists->location=-1;existence[i]=(Node *)exists;
    }
    Node *unknown=(Node *)makeBoolConst(false,true),*no=(Node *)makeBoolConst(false,false);
    Node *result=correlated_condition((Node *)left_null,correlated_condition(existence[2],copyObject(unknown),copyObject(no)),
        correlated_condition(existence[0],(Node *)makeBoolConst(true,false),correlated_condition(existence[1],unknown,no)));
    return link->subLinkType==ALL_SUBLINK?(Node *)make_notclause((Expr *)result):result;
}
static Oid scalar_candidate_aggregate(Oid type) {
    Oid function=LookupFuncName(list_make2(makeString("pg_catalog"),makeString(type==BOOLOID?"bool_or":"min")),1,&type,true);
    if(!OidIsValid(function) && (type==UUIDOID || type==BYTEAOID)){
        Oid argument=ANYELEMENTOID;function=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("any_value")),1,&argument,false);
    }
    return function;
}
/* Only generated nonnegative cardinality states may cross a containing
 * scalar producer. Arbitrary private-function calls keep normal validation. */
static bool nonnegative_cardinality(Node *node) {
    ListCell *cell;if(!node)return false;check_stack_depth();
    if(IsA(node,Const)){Const *value=(Const *)node;return value->consttype==INT8OID && !value->constisnull && DatumGetInt64(value->constvalue)>=0;}
    if(IsA(node,Aggref)){Aggref *aggregate=(Aggref *)node;char *name=get_func_name(aggregate->aggfnoid);
        return get_func_namespace(aggregate->aggfnoid)==PG_CATALOG_NAMESPACE && name && !strcmp(name,"count") && aggregate->aggtype==INT8OID;}
    if(IsA(node,CoalesceExpr)){foreach(cell,((CoalesceExpr *)node)->args)if(!nonnegative_cardinality(lfirst(cell)))return false;return true;}
    if(IsA(node,CaseExpr)){CaseExpr *value=(CaseExpr *)node;if(!nonnegative_cardinality((Node *)value->defresult))return false;
        foreach(cell,value->args)if(!nonnegative_cardinality((Node *)((CaseWhen *)lfirst(cell))->result))return false;return true;}
    return false;
}
static bool nested_scalar_cardinality(Query *query,FuncExpr *guard) {
    char *name=get_func_name(guard->funcid);if(!name || strcmp(name,"cspark_scalar_value") || get_func_namespace(guard->funcid)!=PG_CATALOG_NAMESPACE || list_length(guard->args)!=2)return false;
    Node *count=lsecond(guard->args);if(!IsA(count,CoalesceExpr) || list_length(((CoalesceExpr *)count)->args)!=2)return false;
    Node *first=linitial(((CoalesceExpr *)count)->args),*zero=lsecond(((CoalesceExpr *)count)->args);
    if(!IsA(first,Var) || !IsA(zero,Const) || ((Const *)zero)->consttype!=INT8OID || ((Const *)zero)->constisnull || DatumGetInt64(((Const *)zero)->constvalue)!=0)return false;
    Var *field=(Var *)first;if(field->varlevelsup || field->vartype!=INT8OID || field->varno<=0 || field->varno>list_length(query->rtable) || field->varattno<=0)return false;
    RangeTblEntry *relation=rt_fetch(field->varno,query->rtable);if(relation->rtekind!=RTE_SUBQUERY)return false;
    TargetEntry *target=get_tle_by_resno(relation->subquery->targetList,field->varattno);
    return target && target->resname && !strcmp(target->resname,"__scalar_cardinality") && nonnegative_cardinality((Node *)target->expr);
}
static Node *nested_error_code(int64 code) {
    return (Node *)makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(code),false,true);
}
static Node *nested_error_present(Node *state) {
    return scalar_count_greater(state,nested_error_code(0));
}
typedef struct AggregateInputLift {Node *ordinal;List *originals,*errors;bool inputs,unsupported;List *demands,*positions,*ranks;bool require_binding;} AggregateInputLift;
typedef struct NestedScalarLift {Query *query;Node *error;bool found;AggregateInputLift *aggregate;} NestedScalarLift;
/* Prove the generated state domain independently of error precedence. */
static bool bounded_error_state(Node *node,Query *owner,int64 maximum) {
    ListCell *cell;if(!node)return false;check_stack_depth();
    if(IsA(node,Var)){
        Var *field=(Var *)node;if(!owner || field->varlevelsup || field->vartype!=INT8OID || field->varno<=0 || field->varno>list_length(owner->rtable) || field->varattno<=0)return false;
        RangeTblEntry *rte=rt_fetch(field->varno,owner->rtable);if(rte->rtekind!=RTE_SUBQUERY)return false;
        TargetEntry *target=get_tle_by_resno(rte->subquery->targetList,field->varattno);
        return target && target->resname && !strcmp(target->resname,"__scalar_error") && bounded_error_state((Node *)target->expr,rte->subquery,maximum);
    }
    if(IsA(node,Const)){Const *c=(Const *)node;return c->consttype==INT8OID && !c->constisnull && (DatumGetInt64(c->constvalue)>=0 && DatumGetInt64(c->constvalue)<=maximum);}
    if(IsA(node,CaseExpr)){CaseExpr *c=(CaseExpr *)node;if(!bounded_error_state((Node *)c->defresult,owner,maximum))return false;foreach(cell,c->args)if(!bounded_error_state((Node *)((CaseWhen *)lfirst(cell))->result,owner,maximum))return false;return true;}
    if(IsA(node,CoalesceExpr)){foreach(cell,((CoalesceExpr *)node)->args)if(!bounded_error_state(lfirst(cell),owner,maximum))return false;return true;}
    if(IsA(node,Aggref)){Aggref *a=(Aggref *)node;char *name=get_func_name(a->aggfnoid);return get_func_namespace(a->aggfnoid)==PG_CATALOG_NAMESPACE && name && !strcmp(name,"max") && list_length(a->args)==1 && bounded_error_state((Node *)((TargetEntry *)linitial(a->args))->expr,owner,maximum);}
    return false;
}
static bool nested_deferred_error(Query *query,FuncExpr *guard) {
    char *name=get_func_name(guard->funcid);if(!name || strcmp(name,"cspark_deferred_error") || get_func_namespace(guard->funcid)!=PG_CATALOG_NAMESPACE || list_length(guard->args)!=2)return false;
    Node *state=lsecond(guard->args);if(!IsA(state,CoalesceExpr) || list_length(((CoalesceExpr *)state)->args)!=2)return false;
    Node *first=linitial(((CoalesceExpr *)state)->args),*zero=lsecond(((CoalesceExpr *)state)->args);
    if(!IsA(first,Var) || !IsA(zero,Const) || !bounded_error_state(zero,query,3) || DatumGetInt64(((Const *)zero)->constvalue)!=0)return false;
    Var *field=(Var *)first;if(field->varlevelsup || field->vartype!=INT8OID || field->varno<=0 || field->varno>list_length(query->rtable) || field->varattno<=0)return false;
    RangeTblEntry *rte=rt_fetch(field->varno,query->rtable);if(rte->rtekind!=RTE_SUBQUERY)return false;
    TargetEntry *target=get_tle_by_resno(rte->subquery->targetList,field->varattno);
    return target && target->resname && !strcmp(target->resname,"__scalar_error") && bounded_error_state((Node *)target->expr,rte->subquery,3);
}
static Node *lift_nested_scalar(Node *node,void *opaque);
static Node *lift_nested_child(Node *node,NestedScalarLift *parent,Node **failure) {
    NestedScalarLift child={parent->query,nested_error_code(0),false,parent->aggregate};
    Node *value=lift_nested_scalar(node,&child);parent->found|=child.found;*failure=child.error;return value;
}
static bool nested_no_error(Node *node) {
    return IsA(node,Const) && ((Const *)node)->consttype==INT8OID && !((Const *)node)->constisnull && DatumGetInt64(((Const *)node)->constvalue)==0;
}
static Node *nested_error_first(Node *left,Node *right) {
    if(nested_no_error(left))return right;
    if(nested_no_error(right))return left;
    return correlated_condition(nested_error_present(copyObject(left)),left,right);
}
/* Failure states follow the same conditional domain as their candidates.
 * All rewritten candidates remain subject to the ordinary pure-RHS proof. */
static Node *lift_aggregate_input(Aggref *original,NestedScalarLift *state);
static Node *lift_nested_scalar(Node *node,void *opaque) {
    NestedScalarLift *state=opaque;ListCell *cell;if(!node)return NULL;check_stack_depth();
    if(IsA(node,Query) || IsA(node,SubLink))return copyObject(node);
    if(IsA(node,Aggref) && state->aggregate)return lift_aggregate_input((Aggref *)node,state);
    if(IsA(node,FuncExpr) && state->aggregate && !state->aggregate->inputs){
        FuncExpr *f=(FuncExpr *)node;char *name=get_func_name(f->funcid);
        if(get_func_namespace(f->funcid)==PG_CATALOG_NAMESPACE && name && (!strcmp(name,"cspark_scalar_value") || !strcmp(name,"cspark_slice_bounds") || !strcmp(name,"cspark_deferred_error"))){state->aggregate->unsupported=true;return copyObject(node);}
    }
    if(IsA(node,FuncExpr)){
        FuncExpr *guard=(FuncExpr *)node;char *name=get_func_name(guard->funcid);
        if(name && !strcmp(name,"cspark_slice_bounds") && get_func_namespace(guard->funcid)==PG_CATALOG_NAMESPACE && list_length(guard->args)==3 && exprType(lsecond(guard->args))==INT8OID && exprType(lthird(guard->args))==INT8OID && integer_series_fixed_argument(lsecond(guard->args)) && integer_series_fixed_argument(lthird(guard->args))){
            Node *child_error;Node *candidate=lift_nested_child(linitial(guard->args),state,&child_error);state->found=true;
            Node *offset=scalar_count_greater(nested_error_code(0),copyObject(lthird(guard->args)));
            Node *limit=scalar_count_greater(nested_error_code(0),copyObject(lsecond(guard->args)));
            Node *error=correlated_condition(offset,nested_error_code(2),correlated_condition(limit,nested_error_code(3),child_error));
            state->error=nested_error_first(state->error,error);return candidate;
        }
    }
    if(IsA(node,FuncExpr) && nested_deferred_error(state->query,(FuncExpr *)node)){
        FuncExpr *guard=(FuncExpr *)node;state->found=true;
        state->error=nested_error_first(state->error,copyObject(lsecond(guard->args)));
        return copyObject(linitial(guard->args));
    }
    if(IsA(node,FuncExpr) && nested_scalar_cardinality(state->query,(FuncExpr *)node)){
        FuncExpr *guard=(FuncExpr *)node;Node *count=copyObject(lsecond(guard->args));state->found=true;
        Node *zero=(Node *)makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(0),false,true);
        Node *one=(Node *)makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(1),false,true);
        state->error=nested_error_first(state->error,correlated_condition(scalar_count_greater(copyObject(count),one),nested_error_code(1),nested_error_code(0)));
        return correlated_condition(scalar_count_greater(count,zero),copyObject(linitial(guard->args)),(Node *)makeNullConst(guard->funcresulttype,-1,guard->funccollid));
    }
    if(IsA(node,CaseExpr)){
        CaseExpr *original=(CaseExpr *)node;
        if(original->arg){
            CaseExpr *value=copyObject(original),*failure=makeNode(CaseExpr);Node *argument_failure,*default_failure;
            value->arg=(Expr *)lift_nested_child((Node *)original->arg,state,&argument_failure);value->args=NIL;
            value->defresult=(Expr *)lift_nested_child((Node *)original->defresult,state,&default_failure);
            failure->casetype=INT8OID;failure->casecollid=InvalidOid;failure->arg=copyObject(value->arg);failure->defresult=(Expr *)default_failure;failure->location=-1;
            foreach(cell,original->args){CaseWhen *when=lfirst(cell),*copy=copyObject(when),*failed=makeNode(CaseWhen);Node *test_failure,*value_failure;
                copy->expr=(Expr *)lift_nested_child((Node *)when->expr,state,&test_failure);copy->result=(Expr *)lift_nested_child((Node *)when->result,state,&value_failure);value->args=lappend(value->args,copy);
                // Keep CaseTestExpr inside the CASE owning its argument. A
                // failed WHEN expression selects an error state regardless of
                // the placeholder candidate's comparison result.
                failed->expr=(Expr *)make_orclause(list_make2(nested_error_present(copyObject(test_failure)),copyObject((Node *)copy->expr)));
                failed->result=(Expr *)nested_error_first(test_failure,value_failure);failed->location=-1;failure->args=lappend(failure->args,failed);
            }
            state->error=nested_error_first(state->error,nested_error_first(argument_failure,(Node *)failure));return (Node *)value;
        }
        CaseExpr *value=copyObject(original);List *tests=NIL,*results=NIL;Node *failure;
        value->defresult=(Expr *)lift_nested_child((Node *)original->defresult,state,&failure);value->args=NIL;
        foreach(cell,original->args){CaseWhen *when=lfirst(cell),*copy=copyObject(when);Node *test_failure,*value_failure;
            copy->expr=(Expr *)lift_nested_child((Node *)when->expr,state,&test_failure);copy->result=(Expr *)lift_nested_child((Node *)when->result,state,&value_failure);
            value->args=lappend(value->args,copy);tests=lappend(tests,test_failure);results=lappend(results,value_failure);
        }
        for(int i=list_length(value->args)-1;i>=0;--i){CaseWhen *when=list_nth(value->args,i);
            failure=nested_error_first(list_nth(tests,i),correlated_condition(copyObject((Node *)when->expr),list_nth(results,i),failure));}
        state->error=nested_error_first(state->error,failure);return (Node *)value;
    }
    if(IsA(node,CoalesceExpr) || (IsA(node,BoolExpr) && ((BoolExpr *)node)->boolop!=NOT_EXPR)){
        bool coalesce=IsA(node,CoalesceExpr);List *args=coalesce?((CoalesceExpr *)node)->args:((BoolExpr *)node)->args;List *values=NIL,*failures=NIL;
        foreach(cell,args){Node *failure;values=lappend(values,lift_nested_child(lfirst(cell),state,&failure));failures=lappend(failures,failure);}
        Node *failure=nested_error_code(0);
        for(int i=list_length(values)-1;i>=0;--i){Node *skip;
            if(coalesce){NullTest *test=makeNode(NullTest);test->arg=(Expr *)copyObject(list_nth(values,i));test->nulltesttype=IS_NOT_NULL;test->location=-1;skip=(Node *)test;}
            else {BooleanTest *test=makeNode(BooleanTest);test->arg=(Expr *)copyObject(list_nth(values,i));test->booltesttype=((BoolExpr *)node)->boolop==AND_EXPR?IS_FALSE:IS_TRUE;test->location=-1;skip=(Node *)test;}
            failure=nested_error_first(list_nth(failures,i),correlated_condition(skip,nested_error_code(0),failure));
        }
        state->error=nested_error_first(state->error,failure);
        if(coalesce){CoalesceExpr *value=copyObject(node);value->args=values;return (Node *)value;}
        BoolExpr *value=copyObject(node);value->args=values;return (Node *)value;
    }
    return expression_tree_mutator(node,lift_nested_scalar,opaque);
}
/* FILTER/argument demand is row-major. Multiple fallible aggregates use
 * native transition identities to resolve errors on the same input row;
 * identical references in SELECT/HAVING share the same lifted state. */
static Node *lift_aggregate_input(Aggref *original,NestedScalarLift *state) {
    AggregateInputLift *context=state->aggregate;
    if(context->inputs || original->agglevelsup || original->aggkind!='n' || original->aggorder || original->aggdistinct){context->unsupported=true;return (Node *)copyObject(original);}
    Aggref *value=copyObject(original);NestedScalarLift input={state->query,nested_error_code(0),false,context};
    Node *filter_error=nested_error_code(0),*argument_error=nested_error_code(0);ListCell *cell;
    context->inputs=true;
    if(original->aggfilter)value->aggfilter=(Expr *)lift_nested_child((Node *)original->aggfilter,&input,&filter_error);
    foreach(cell,value->args){TargetEntry *entry=lfirst(cell);Node *error;entry->expr=(Expr *)lift_nested_child((Node *)entry->expr,&input,&error);argument_error=nested_error_first(argument_error,error);}
    context->inputs=false;
    if(!input.found)return (Node *)value;
    state->found=true;
    Node *error=argument_error;
    if(value->aggfilter)error=correlated_condition(having_is_true(copyObject((Node *)value->aggfilter)),error,nested_error_code(0));
    error=nested_error_first(filter_error,error);
    if(!bounded_error_state(error,state->query,3)){context->unsupported=true;return (Node *)value;}
    Node *rank=aggregate_transition_binding(original,context->demands);
    if(context->require_binding && !rank){context->unsupported=true;return (Node *)value;}
    foreach(cell,context->originals){Aggref *prior=lfirst(cell);if(equal(original,prior) && (!rank || original->location==prior->location))return (Node *)value;}
    if(context->originals && (!rank || !linitial(context->ranks))){context->unsupported=true;return (Node *)value;}
    context->originals=lappend(context->originals,copyObject(original));context->ranks=lappend(context->ranks,rank);
    Node *selected_row=correlated_condition(nested_error_present(copyObject(error)),copyObject(context->ordinal),(Node *)makeNullConst(INT8OID,-1,InvalidOid));
    Oid row_type=INT8OID;Aggref *first_row=scalar_count(selected_row,false);first_row->aggfnoid=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("min")),1,&row_type,false);first_row->aggargtypes=list_make1_oid(row_type);context->positions=lappend(context->positions,first_row);
    Node *first[3];Oid type=INT8OID;
    for(int category=1;category<=3;++category){
        Node *matched=(Node *)make_andclause(list_make2(scalar_count_greater(copyObject(error),nested_error_code(category-1)),makeBoolExpr(NOT_EXPR,list_make1(scalar_count_greater(copyObject(error),nested_error_code(category))),-1)));
        Node *selected=correlated_condition(matched,copyObject(context->ordinal),(Node *)makeNullConst(INT8OID,-1,InvalidOid));
        Aggref *minimum=scalar_count(selected,false);minimum->aggfnoid=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("min")),1,&type,false);minimum->aggargtypes=list_make1_oid(type);first[category-1]=(Node *)minimum;
    }
    Node *code=nested_error_code(0);
    for(int category=0;category<3;++category){
        NullTest *present=makeNode(NullTest);present->arg=(Expr *)copyObject(first[category]);present->nulltesttype=IS_NOT_NULL;List *conditions=list_make1(present);
        for(int other=0;other<3;++other)if(other!=category){
            NullTest *missing=makeNode(NullTest);missing->arg=(Expr *)copyObject(first[other]);missing->nulltesttype=IS_NULL;
            conditions=lappend(conditions,make_orclause(list_make2(missing,scalar_count_greater(copyObject(first[other]),copyObject(first[category])))));
        }
        code=correlated_condition((Node *)make_ands_explicit(conditions),nested_error_code(category+1),code);
    }
    context->errors=lappend(context->errors,code);return (Node *)value;
}
/* Outside aggregate input, parameter/constant Boolean control can erase a
 * whole aggregate during custom planning. Do not assume it is demanded. */
typedef struct AggregateControl {bool requires_binding;List *group_keys;} AggregateControl;
static bool unsafe_aggregate_control(Node *node,void *opaque) {
    AggregateControl *control=opaque;if(!node)return false;check_stack_depth();
    ListCell *key;foreach(key,control->group_keys)if(equal(node,lfirst(key)) && correlation_operand_side(node)==1){control->requires_binding=true;return false;}
    if(IsA(node,Aggref))return false;
    if(IsA(node,Query) || IsA(node,SubLink) || IsA(node,Var))return true;
    if(IsA(node,Param) || (IsA(node,Const) && ((Const *)node)->consttype==BOOLOID)){control->requires_binding=true;return false;}
    if(IsA(node,CaseExpr)){CaseExpr *c=(CaseExpr *)node;ListCell *cell;
        if(c->arg){if(!contain_agg_clause((Node *)c->arg))control->requires_binding=true;}
        else{foreach(cell,c->args)if(!contain_agg_clause((Node *)((CaseWhen *)lfirst(cell))->expr))control->requires_binding=true;}
    }
    if(IsA(node,CoalesceExpr)){List *args=((CoalesceExpr *)node)->args;ListCell *cell;foreach(cell,args){if(!lnext(args,cell))break;Node *arg=lfirst(cell);if(!contain_agg_clause(arg) && !(IsA(arg,Const) && ((Const *)arg)->constisnull))control->requires_binding=true;}}
    if(IsA(node,OpExpr) || IsA(node,FuncExpr)){List *args=IsA(node,OpExpr)?((OpExpr *)node)->args:((FuncExpr *)node)->args;ListCell *cell;foreach(cell,args)if(IsA(lfirst(cell),Const) && ((Const *)lfirst(cell))->constisnull)control->requires_binding=true;}
    return expression_tree_walker(node,unsafe_aggregate_control,opaque);
}
typedef struct AggregateProjection {List *fields;int ordinal;bool invalid;int depth;bool subqueries;} AggregateProjection;
static bool aggregate_projection_fields(Node *node,void *opaque) {
    AggregateProjection *context=opaque;if(!node)return false;check_stack_depth();
    if(IsA(node,Query)){
        if(!context->subqueries){context->invalid=true;return false;}
        ++context->depth;query_tree_walker((Query *)node,aggregate_projection_fields,opaque,0);--context->depth;return false;
    }
    if(IsA(node,SubLink) && !context->subqueries){context->invalid=true;return false;}
    if(IsA(node,Var)){Var *v=(Var *)node;
        if(v->varno==OUTER_VAR && !v->varattno)return false;
        if(v->varlevelsup==(unsigned)context->depth){Var *field=copyObject(v);field->varlevelsup=0;if(!list_member(context->fields,field))context->fields=lappend(context->fields,field);}return false;
    }
    return expression_tree_walker(node,aggregate_projection_fields,opaque);
}
static Node *aggregate_projection_map(Node *node,void *opaque) {
    AggregateProjection *context=opaque;if(!node)return NULL;check_stack_depth();
    if(IsA(node,Query)){++context->depth;Query *copy=query_tree_mutator((Query *)node,aggregate_projection_map,opaque,0);--context->depth;return (Node *)copy;}
    if(IsA(node,Var)){Var *v=(Var *)node;if(v->varlevelsup!=(unsigned)context->depth)return copyObject(node);int position=0;ListCell *cell;Var *field=copyObject(v);field->varlevelsup=0;
        if(v->varno==OUTER_VAR && !v->varattno)return (Node *)makeVar(1,context->ordinal,INT8OID,-1,InvalidOid,context->depth);
        foreach(cell,context->fields){++position;if(equal(field,lfirst(cell)))return (Node *)makeVar(1,position,v->vartype,v->vartypmod,v->varcollid,context->depth);}
        cspark_pg_unsupported("aggregate input field mapping");
    }
    return expression_tree_mutator(node,aggregate_projection_map,opaque);
}
/* Stamp the original producer before scalar decorrelation introduces joins.
 * Those joins may reorder rows; the ordinal must travel as data through them. */
static bool independent_having_input(Node *clause,const CorrelationScope *scope) {
    /* PG copies variable-free, nonaggregate, nonvolatile, subplan-free
     * HAVING conjuncts into the input. Require our total-expression proof
     * too: evaluating it once per input row must not introduce failures. */
    return clause && !contain_agg_clause(clause) && !correlation_operand_side(clause) &&
        !volatile_computation(clause) && !unsafe_grouped_rhs(clause,scope);
}
/* PG17 moves independent local HAVING conjuncts into WHERE for ordinary
 * explicit grouping. Do this before child scalar conversion and producer
 * numbering, so discarded groups never consume aggregate argument errors. */
static void move_grouped_local_having(Query *query,const CorrelationScope *scope) {
    if(!query->groupClause || query->groupingSets || !query->havingQual)return;
    List *input=list_copy(make_ands_implicit((Expr *)query->jointree->quals)),*retained=NIL;ListCell *cell;bool moved=false;
    foreach(cell,make_ands_implicit((Expr *)query->havingQual)){Node *clause=lfirst(cell);
        if(correlation_operand_side(clause)==1 && !volatile_computation(clause) && !unsafe_grouped_rhs(clause,scope)){
            input=lappend(input,clause);moved=true;
        }else retained=lappend(retained,clause);
    }
    if(!moved)return;
    query->jointree->quals=(Node *)make_ands_explicit(input);query->havingQual=retained?(Node *)make_ands_explicit(retained):NULL;
}
static void stamp_aggregate_producer(Query *query,const CorrelationScope *scope) {
    if(!query->hasAggs || !query->hasSubLinks || query->groupingSets || query->windowClause || query->sortClause || query->distinctClause || query->setOperations || query->limitCount || query->limitOffset || query->hasTargetSRFs || query->cteList)return;
    AggregateProjection projection={NIL,0,false,0,true};List *correlation=NIL,*remaining=NIL;ListCell *cell;
    foreach(cell,make_ands_implicit((Expr *)query->jointree->quals)){Node *clause=lfirst(cell);if(contain_vars_of_level(clause,1))correlation=lappend(correlation,clause);else remaining=lappend(remaining,clause);}
    if(!correlation)return;
    foreach(cell,make_ands_implicit((Expr *)query->havingQual)){Node *clause=lfirst(cell);
        if(independent_having_input(clause,scope))remaining=lappend(remaining,copyObject(clause));
    }
    aggregate_projection_fields((Node *)query->targetList,&projection);aggregate_projection_fields(query->havingQual,&projection);aggregate_projection_fields((Node *)correlation,&projection);
    if(projection.invalid || list_length(projection.fields)>=10000)return;
    Query *input=copyObject(query);input->targetList=NIL;input->hasAggs=false;input->groupClause=NIL;input->havingQual=NULL;input->jointree->quals=(Node *)make_ands_explicit(copyObject(remaining));
    List *names=NIL;int position=0;
    foreach(cell,projection.fields){++position;TargetEntry *target=makeTargetEntry((Expr *)copyObject(lfirst(cell)),position,psprintf("__producer_input_%d",position),false);input->targetList=lappend(input->targetList,target);names=lappend(names,makeString(pstrdup(target->resname)));}
    WindowClause *window=makeNode(WindowClause);window->winref=1;window->frameOptions=FRAMEOPTION_DEFAULTS;input->windowClause=list_make1(window);input->hasWindowFuncs=true;
    WindowFunc *number=makeNode(WindowFunc);number->winfnoid=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("row_number")),0,NULL,false);number->wintype=INT8OID;number->winref=1;number->location=-1;
    input->targetList=lappend(input->targetList,makeTargetEntry((Expr *)number,++position,pstrdup("__producer_row"),false));names=lappend(names,makeString("__producer_row"));input->hasSubLinks=false;
    CorrelationScope proof={input,scope->parent,scope->depth};if(unsafe_grouped_rhs((Node *)input,&proof))return;
    IncrementVarSublevelsUp((Node *)input,1,1);
    query->targetList=(List *)aggregate_projection_map((Node *)query->targetList,&projection);query->havingQual=aggregate_projection_map(query->havingQual,&projection);
    RangeTblEntry *rte=makeNode(RangeTblEntry);rte->rtekind=RTE_SUBQUERY;rte->subquery=input;rte->inFromCl=true;rte->eref=makeAlias("__aggregate_producer",names);query->rtable=list_make1(rte);query->rteperminfos=NIL;
    RangeTblRef *source=makeNode(RangeTblRef);source->rtindex=1;query->jointree=makeFromExpr(list_make1(source),aggregate_projection_map((Node *)make_ands_explicit(correlation),&projection));
}
static Query *nested_aggregate_relation(Query *original,Node **error,const CorrelationScope *parent,List *demands) {
    if(!original->hasAggs || original->groupingSets || original->windowClause || original->sortClause || original->distinctClause || original->setOperations || original->limitCount || original->limitOffset || original->hasSubLinks || original->hasTargetSRFs || original->cteList)return NULL;
    List *group_keys=NIL;ListCell *group,*output;
    foreach(group,original->groupClause)foreach(output,original->targetList){TargetEntry *target=lfirst(output);
        if(target->ressortgroupref==((SortGroupClause *)lfirst(group))->tleSortGroupRef){group_keys=lappend(group_keys,target->expr);break;}
    }
    AggregateControl output_control={false,group_keys};
    foreach(output,original->targetList){TargetEntry *target=lfirst(output);if(!target->resjunk && unsafe_aggregate_control((Node *)target->expr,&output_control))return NULL;}
    bool requires_binding=output_control.requires_binding;
    if(!original->rtable)return NULL;RangeTblEntry *producer=linitial(original->rtable);
    if(producer->rtekind!=RTE_SUBQUERY || !producer->eref || strcmp(producer->eref->aliasname,"__aggregate_producer") || !producer->subquery->targetList)return NULL;
    TargetEntry *ordinal=llast(producer->subquery->targetList);
    if(!IsA(ordinal->expr,WindowFunc) || ((WindowFunc *)ordinal->expr)->wintype!=INT8OID || !ordinal->resname || strcmp(ordinal->resname,"__producer_row"))return NULL;
    WindowFunc *number=(WindowFunc *)ordinal->expr;Query *stream=producer->subquery;
    if(number->winfnoid!=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("row_number")),0,NULL,false) || number->args || number->aggfilter || list_length(stream->windowClause)!=1 || stream->hasAggs || stream->sortClause || stream->distinctClause || stream->limitCount || stream->limitOffset)return NULL;
    WindowClause *frontier=linitial(stream->windowClause);
    if(frontier->winref!=number->winref || frontier->partitionClause || frontier->orderClause || frontier->frameOptions!=FRAMEOPTION_DEFAULTS || frontier->startOffset || frontier->endOffset)return NULL;
    CorrelationScope having_scope={original,parent,parent?parent->depth+1:0};ListCell *having_cell;
    foreach(having_cell,make_ands_implicit((Expr *)original->havingQual)){Node *clause=lfirst(having_cell);AggregateControl control={false,group_keys};
        if(independent_having_input(clause,&having_scope)){
            if(!list_member(make_ands_implicit((Expr *)stream->jointree->quals),clause))return NULL;
            continue;
        }
        if(unsafe_aggregate_control(clause,&control))return NULL;
        /* A folded mixed predicate can create a new input gate. Demand
         * requires both the fold proof and an absent transition or a native
         * constant-false input Result, never a false output qual alone. */
        requires_binding|=control.requires_binding;
    }
    Query *result=copyObject(original);AggregateInputLift aggregate={(Node *)makeVar(OUTER_VAR,0,INT8OID,-1,InvalidOid,0),NIL,NIL,false,false,demands,NIL,NIL,requires_binding};
    NestedScalarLift rewrite={original,nested_error_code(0),false,&aggregate};ListCell *cell;
    foreach(cell,result->targetList){TargetEntry *target=lfirst(cell);target->expr=(Expr *)lift_nested_scalar((Node *)target->expr,&rewrite);}
    result->havingQual=lift_nested_scalar(result->havingQual,&rewrite);
    if(!rewrite.found || aggregate.unsupported || !aggregate.errors)return NULL;
    if(requires_binding || list_length(aggregate.errors)>1){
        for(int index=0;index<list_length(aggregate.errors);++index){Node *rank=list_nth(aggregate.ranks,index);if(!rank)return NULL;
            lfirst(list_nth_cell(aggregate.errors,index))=correlated_condition(nested_error_present(copyObject(rank)),list_nth(aggregate.errors,index),nested_error_code(0));
            lfirst(list_nth_cell(aggregate.positions,index))=correlated_condition(nested_error_present(copyObject(rank)),list_nth(aggregate.positions,index),(Node *)makeNullConst(INT8OID,-1,InvalidOid));
        }
    }
    Node *state=linitial(aggregate.errors);
    if(list_length(aggregate.errors)>1){
        Node *row=linitial(aggregate.positions),*rank=linitial(aggregate.ranks);
        for(int index=1;index<list_length(aggregate.errors);++index){Node *next_row=list_nth(aggregate.positions,index),*next_rank=list_nth(aggregate.ranks,index);
            NullTest *present=makeNode(NullTest);present->arg=(Expr *)copyObject(next_row);present->nulltesttype=IS_NOT_NULL;
            NullTest *missing=makeNode(NullTest);missing->arg=(Expr *)copyObject(row);missing->nulltesttype=IS_NULL;
            Node *same_row=(Node *)makeBoolExpr(NOT_EXPR,list_make1(make_orclause(list_make2(scalar_count_greater(copyObject(row),copyObject(next_row)),scalar_count_greater(copyObject(next_row),copyObject(row))))),-1);
            Node *earlier=(Node *)make_orclause(list_make3(missing,scalar_count_greater(copyObject(row),copyObject(next_row)),make_andclause(list_make2(same_row,scalar_count_greater(copyObject(rank),copyObject(next_rank))))));
            Node *choose=(Node *)make_andclause(list_make2(present,earlier));
            state=correlated_condition(copyObject(choose),copyObject(list_nth(aggregate.errors,index)),state);
            row=correlated_condition(copyObject(choose),copyObject(next_row),row);rank=correlated_condition(choose,copyObject(next_rank),rank);
        }
    }
    List *correlation=NIL,*remaining=NIL;
    foreach(cell,make_ands_implicit((Expr *)result->jointree->quals)){Node *clause=lfirst(cell);if(contain_vars_of_level(clause,1))correlation=lappend(correlation,clause);else remaining=lappend(remaining,clause);}
    if(!correlation)return NULL;
    AggregateProjection projection={NIL,0,false,0,false};
    aggregate_projection_fields((Node *)result->targetList,&projection);aggregate_projection_fields(result->havingQual,&projection);aggregate_projection_fields((Node *)correlation,&projection);aggregate_projection_fields(state,&projection);
    if(projection.invalid || list_length(projection.fields)>=10000)return NULL;
    Query *input=copyObject(original);input->targetList=NIL;input->hasAggs=false;input->groupClause=NIL;input->havingQual=NULL;input->jointree->quals=(Node *)make_ands_explicit(remaining);
    List *names=NIL;int position=0;
    foreach(cell,projection.fields){Var *field=lfirst(cell);++position;TargetEntry *target=makeTargetEntry((Expr *)copyObject(field),position,psprintf("__aggregate_input_%d",position),false);input->targetList=lappend(input->targetList,target);names=lappend(names,makeString(pstrdup(target->resname)));}
    projection.ordinal=++position;input->targetList=lappend(input->targetList,makeTargetEntry((Expr *)makeVar(1,ordinal->resno,INT8OID,-1,InvalidOid,0),position,pstrdup("__aggregate_row"),false));names=lappend(names,makeString("__aggregate_row"));
    IncrementVarSublevelsUp((Node *)input,1,1);
    result->targetList=(List *)aggregate_projection_map((Node *)result->targetList,&projection);result->havingQual=aggregate_projection_map(result->havingQual,&projection);*error=aggregate_projection_map(state,&projection);
    RangeTblEntry *rte=makeNode(RangeTblEntry);rte->rtekind=RTE_SUBQUERY;rte->subquery=input;rte->inFromCl=true;rte->eref=makeAlias("__aggregate_input",names);
    result->rtable=list_make1(rte);result->rteperminfos=NIL;result->cteList=NIL;
    RangeTblRef *source=makeNode(RangeTblRef);source->rtindex=1;result->jointree=makeFromExpr(list_make1(source),aggregate_projection_map((Node *)make_ands_explicit(correlation),&projection));
    CorrelationScope frame={result,parent,parent?parent->depth+1:0};
    if(unsafe_grouped_rhs((Node *)result,&frame) || unsafe_grouped_rhs(*error,&frame))return NULL;
    return result;
}
/* Normalize only exact domains: signed integer widening, or integer to
 * NUMERIC. Floating and narrowing coercions need their own equivalence proof. */
static bool exact_correlation_keys(Node **local,Node **outer) {
    Oid a=exprType(*local),b=exprType(*outer),common;
    if(a==b)return true;
    bool ai=a==INT2OID || a==INT4OID || a==INT8OID,bi=b==INT2OID || b==INT4OID || b==INT8OID;
    if(ai && bi)common=a==INT8OID || b==INT8OID?INT8OID:INT4OID;
    else if((ai && b==NUMERICOID) || (a==NUMERICOID && bi))common=NUMERICOID;
    else return false;
    *local=coerce_to_common_type(NULL,copyObject(*local),common,"correlation key");
    *outer=coerce_to_common_type(NULL,copyObject(*outer),common,"correlation key");
    return true;
}
/* Preserve DISTINCT/grouped row sets and optional ordered slicing inside
 * each fixed key domain. Cardinality checks consume the resulting relation. */
static Node *slice_comparison(Node *left,Node *right,const char *name) {
    Oid op=OpernameGetOprid(list_make2(makeString("pg_catalog"),makeString(pstrdup(name))),exprType(left),exprType(right));
    OpExpr *result=(OpExpr *)make_opclause(op,BOOLOID,false,(Expr *)left,(Expr *)right,InvalidOid,InvalidOid);result->opfuncid=get_opcode(op);return (Node *)result;
}
static Node *slice_numeric(Node *value) {
    return (Node *)makeFuncExpr(F_NUMERIC_INT8,NUMERICOID,list_make1(value),InvalidOid,InvalidOid,COERCE_EXPLICIT_CAST);
}
static Node *slice_bound_or_null(Node *value) {return value?copyObject(value):(Node *)makeNullConst(INT8OID,-1,InvalidOid);}
static Node *slice_offset(Node *value) {
    CoalesceExpr *offset=makeNode(CoalesceExpr);offset->coalescetype=INT8OID;offset->args=list_make2(slice_bound_or_null(value),makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(0),false,true));return (Node *)offset;
}
/* A streaming scalar consumer asks for at most two producer rows; a
 * proven blocking frontier consumes the complete input instead. Number
 * the pure producer stream before choosing the demanded error state. MIN
 * selects the row position, never an error category priority. */
static Query *nested_error_relation(Query *original,List **keys,Node **error,Node *demand,Node **ordinal) {
    if(((original->sortClause || original->distinctClause) && !demand) || original->hasDistinctOn || original->hasAggs || original->groupClause || original->havingQual || original->windowClause || original->setOperations)return NULL;
    Query *inner=copyObject(original);inner->distinctClause=NIL;List *names=NIL,*partitions=NIL,*mapped=NIL;ListCell *cell;int ref=0,position=0,output=0;
    foreach(cell,inner->targetList){TargetEntry *entry=lfirst(cell);if(!entry->resjunk){if(output)return NULL;output=position+1;}entry->resno=++position;entry->resjunk=false;
        if((int)entry->ressortgroupref>ref)ref=entry->ressortgroupref;entry->resname=psprintf("__nested_input_%d",position);names=lappend(names,makeString(pstrdup(entry->resname)));}
    if(!output)return NULL;
    foreach(cell,*keys){Node *key=lfirst(cell);++position;TargetEntry *entry=makeTargetEntry((Expr *)copyObject(key),position,psprintf("__nested_key_%d",position),false);SortGroupClause *partition=makeNode(SortGroupClause);Oid lt,eq;
        entry->ressortgroupref=++ref;get_sort_group_operators(exprType(key),true,true,false,&lt,&eq,NULL,&partition->hashable);partition->tleSortGroupRef=ref;partition->eqop=eq;partition->sortop=lt;
        partitions=lappend(partitions,partition);inner->targetList=lappend(inner->targetList,entry);names=lappend(names,makeString(pstrdup(entry->resname)));
        mapped=lappend(mapped,makeVar(1,position,exprType(key),exprTypmod(key),exprCollation(key),0));}
    int error_slot=++position;inner->targetList=lappend(inner->targetList,makeTargetEntry((Expr *)copyObject(*error),error_slot,pstrdup("__nested_error"),false));names=lappend(names,makeString("__nested_error"));
    List *ordering=NIL;
    if(demand){foreach(cell,inner->sortClause){SortGroupClause *source=lfirst(cell),*order=copyObject(source);TargetEntry *key=get_sortgroupclause_tle(source,inner->targetList);Node *value=(Node *)key->expr;
        Node *bound=correlated_condition(slice_comparison(copyObject(demand),nested_error_code(2),"="),copyObject(value),(Node *)makeNullConst(exprType(value),exprTypmod(value),exprCollation(value)));
        TargetEntry *entry=makeTargetEntry((Expr *)bound,++position,psprintf("__nested_order_%d",ref+1),false);entry->ressortgroupref=++ref;order->tleSortGroupRef=ref;
        inner->targetList=lappend(inner->targetList,entry);names=lappend(names,makeString(pstrdup(entry->resname)));ordering=lappend(ordering,order);
    }}
    WindowClause *window=makeNode(WindowClause);window->winref=1;window->partitionClause=partitions;window->orderClause=ordering;window->frameOptions=FRAMEOPTION_DEFAULTS;
    inner->windowClause=list_make1(window);inner->hasWindowFuncs=true;inner->sortClause=NIL;
    WindowFunc *number=makeNode(WindowFunc);number->winfnoid=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("row_number")),0,NULL,false);number->wintype=INT8OID;number->winref=1;number->location=-1;
    int row_slot=++position;inner->targetList=lappend(inner->targetList,makeTargetEntry((Expr *)number,row_slot,pstrdup("__nested_row"),false));names=lappend(names,makeString("__nested_row"));
    IncrementVarSublevelsUp((Node *)inner,1,1);
    Query *wrapper=makeNode(Query);wrapper->commandType=CMD_SELECT;wrapper->querySource=original->querySource;
    wrapper->externalFunctionChecks=list_copy(original->externalFunctionChecks);wrapper->externalFunctionChecksSet=original->externalFunctionChecksSet;
    RangeTblEntry *rte=makeNode(RangeTblEntry);rte->rtekind=RTE_SUBQUERY;rte->subquery=inner;rte->inFromCl=true;rte->eref=makeAlias("__nested_numbered",names);wrapper->rtable=list_make1(rte);
    TargetEntry *target=get_tle_by_resno(inner->targetList,output);wrapper->targetList=list_make1(makeTargetEntry((Expr *)makeVar(1,output,exprType((Node *)target->expr),exprTypmod((Node *)target->expr),exprCollation((Node *)target->expr),0),1,pstrdup("__nested_value"),false));
    RangeTblRef *source=makeNode(RangeTblRef);source->rtindex=1;wrapper->jointree=makeFromExpr(list_make1(source),NULL);
    Node *state=(Node *)makeVar(1,error_slot,INT8OID,-1,InvalidOid,0),*row=(Node *)makeVar(1,row_slot,INT8OID,-1,InvalidOid,0);
    if(demand){
        Node *complete=slice_comparison(copyObject(demand),nested_error_code(1),"=");
        Node *prefix=slice_comparison(copyObject(row),nested_error_code(2),"<=");
        Node *streaming=(Node *)make_andclause(list_make2(slice_comparison(copyObject(demand),nested_error_code(2),"="),prefix));
        *error=correlated_condition((Node *)make_orclause(list_make2(complete,streaming)),state,(Node *)makeNullConst(INT8OID,-1,InvalidOid));
        *ordinal=row;*keys=mapped;return wrapper;
    }
    Node *absent=(Node *)makeNullConst(INT8OID,-1,InvalidOid),*second=copyObject(absent);
    for(int code=1;code<=3;++code)second=correlated_condition(slice_comparison(copyObject(state),nested_error_code(code),"="),nested_error_code(4+code),second);
    Node *first=correlated_condition(nested_error_present(copyObject(state)),state,copyObject(absent));
    *error=correlated_condition(scalar_count_greater(copyObject(row),nested_error_code(2)),absent,correlated_condition(scalar_count_greater(row,nested_error_code(1)),second,first));
    *keys=mapped;return wrapper;
}
static Query *correlated_ordered_relation(Query *original,const DecorrelateContext *context,bool sliced,int64 skip,bool finite,int64 take,bool ties,Query *dynamic) {
    if((!sliced && !original->hasDistinctOn) || ((original->hasAggs || original->havingQual) && !original->groupClause) || original->groupingSets || original->setOperations || original->windowClause || original->limitCount || original->limitOffset || original->hasSubLinks || original->hasTargetSRFs)return NULL;
    CorrelationScope scope={original,context->scope,context->scope->depth+1};if(unsafe_grouped_rhs((Node *)original,&scope))return NULL;
    Query *inner=copyObject(original);List *locals=NIL,*outers=NIL,*remaining=NIL,*prefix=NIL;ListCell *cell,*other;TargetEntry *output=NULL;unsigned reference=0;
    foreach(cell,inner->targetList){TargetEntry *entry=lfirst(cell);if(entry->ressortgroupref>reference)reference=entry->ressortgroupref;if(!entry->resjunk){if(output)return NULL;output=entry;}}
    if(!output)return NULL;Oid result_type=exprType((Node *)output->expr),result_collation=exprCollation((Node *)output->expr);int32 result_modifier=exprTypmod((Node *)output->expr);int result_slot=output->resno;
    foreach(cell,make_ands_implicit(canonicalize_qual((Expr *)inner->jointree->quals,false))){Node *clause=lfirst(cell);
        if(!contain_vars_of_level(clause,1)){remaining=lappend(remaining,clause);continue;}
        if(!IsA(clause,OpExpr))return NULL;OpExpr *comparison=(OpExpr *)clause;char *name=get_opname(comparison->opno);
        if(!name || strcmp(name,"=") || list_length(comparison->args)!=2 || get_func_namespace(get_opcode(comparison->opno))!=PG_CATALOG_NAMESPACE)return NULL;
        Node *local=linitial(comparison->args),*outer=lsecond(comparison->args);unsigned a=correlation_operand_side(local),b=correlation_operand_side(outer);
        if(a==2 && b<=1){Node *swap=local;local=outer;outer=swap;}else if(!(a<=1 && b==2))return NULL;
        if(!exact_correlation_keys(&local,&outer))return NULL;
        locals=lappend(locals,copyObject(local));outers=lappend(outers,copyObject(outer));
    }
    if(!locals)return NULL;inner->jointree->quals=(Node *)make_ands_explicit(remaining);if(contain_vars_of_level((Node *)inner,1))return NULL;
    if(sliced && finite && take==0)inner->jointree->quals=(Node *)makeBoolConst(false,false);
    int original_width=list_length(inner->targetList);List *names=NIL;int position=1;
    foreach(cell,inner->targetList){TargetEntry *entry=lfirst(cell);if(entry==output)result_slot=position;entry->resno=position++;entry->resjunk=false;entry->resname=psprintf("__distinct_input_%d",entry->resno);names=lappend(names,makeString(pstrdup(entry->resname)));}
    foreach(cell,locals){Node *key=lfirst(cell);int slot=position++;TargetEntry *entry=makeTargetEntry((Expr *)copyObject(key),slot,psprintf("__distinct_key_%d",slot),false);SortGroupClause *group=makeNode(SortGroupClause);Oid lt,eq;
        entry->ressortgroupref=++reference;get_sort_group_operators(exprType(key),true,true,false,&lt,&eq,NULL,&group->hashable);
        group->tleSortGroupRef=entry->ressortgroupref;group->eqop=eq;group->sortop=lt;prefix=lappend(prefix,group);if(original->groupClause)inner->groupClause=lappend(inner->groupClause,copyObject(group));inner->targetList=lappend(inner->targetList,entry);names=lappend(names,makeString(pstrdup(entry->resname)));
    }
    if(!sliced || inner->distinctClause)inner->distinctClause=list_concat(copyObject(prefix),inner->distinctClause);
    inner->sortClause=list_concat(copyObject(prefix),inner->sortClause);
    // Local CTEs stay local; ancestor references cross the added wrapper
    // and, for slicing, the numbering query as well.
    IncrementVarSublevelsUp((Node *)inner,sliced?2:1,1);
    Query *wrapper=makeNode(Query);wrapper->commandType=CMD_SELECT;wrapper->querySource=original->querySource;
    wrapper->externalFunctionChecks=list_copy(original->externalFunctionChecks);wrapper->externalFunctionChecksSet=original->externalFunctionChecksSet;
    RangeTblEntry *relation=makeNode(RangeTblEntry);relation->rtekind=RTE_SUBQUERY;relation->subquery=inner;relation->inFromCl=true;relation->eref=makeAlias("__distinct_selected",names);wrapper->rtable=list_make1(relation);
    int row_slot=0,rank_slot=0;
    if(sliced){
        if(list_length(inner->targetList)>10000-(ties?2:1))return NULL;
        names=list_copy(names);
        Query *numbered=makeNode(Query);numbered->commandType=CMD_SELECT;numbered->querySource=original->querySource;
        numbered->externalFunctionChecks=list_copy(original->externalFunctionChecks);numbered->externalFunctionChecksSet=original->externalFunctionChecksSet;
        numbered->rtable=list_make1(relation);RangeTblRef *source=makeNode(RangeTblRef);source->rtindex=1;numbered->jointree=makeFromExpr(list_make1(source),NULL);
        foreach(cell,inner->targetList){TargetEntry *entry=lfirst(cell);TargetEntry *pass=copyObject(entry);
            pass->expr=(Expr *)makeVar(1,entry->resno,exprType((Node *)entry->expr),exprTypmod((Node *)entry->expr),exprCollation((Node *)entry->expr),0);numbered->targetList=lappend(numbered->targetList,pass);}
        WindowClause *window=makeNode(WindowClause);window->winref=1;window->partitionClause=copyObject(prefix);window->orderClause=copyObject(original->sortClause);window->frameOptions=FRAMEOPTION_DEFAULTS;
        numbered->windowClause=list_make1(window);numbered->hasWindowFuncs=true;
        for(int i=0;i<(ties?2:1);++i){
            WindowFunc *function=makeNode(WindowFunc);function->winfnoid=LookupFuncName(list_make2(makeString("pg_catalog"),makeString(i?"rank":"row_number")),0,NULL,false);
            function->wintype=INT8OID;function->winref=1;function->location=-1;
            int slot=list_length(numbered->targetList)+1;char *name=i?"__correlation_peer":"__correlation_row";
            numbered->targetList=lappend(numbered->targetList,makeTargetEntry((Expr *)function,slot,pstrdup(name),false));names=lappend(names,makeString(pstrdup(name)));
            if(i)rank_slot=slot;else row_slot=slot;
        }
        RangeTblEntry *ranked=makeNode(RangeTblEntry);ranked->rtekind=RTE_SUBQUERY;ranked->subquery=numbered;ranked->inFromCl=true;ranked->eref=makeAlias("__correlation_numbered",names);
        wrapper->rtable=list_make1(ranked);
    }

    wrapper->targetList=list_make1(makeTargetEntry((Expr *)makeVar(1,result_slot,result_type,result_modifier,result_collation,0),1,pstrdup("__distinct_value"),false));
    List *conditions=NIL;position=original_width+1;
    forboth(cell,locals,other,outers){Node *local=lfirst(cell);Oid equality;get_sort_group_operators(exprType(local),false,true,false,NULL,&equality,NULL,NULL);
        OpExpr *test=(OpExpr *)make_opclause(equality,BOOLOID,false,(Expr *)makeVar(1,position++,exprType(local),exprTypmod(local),exprCollation(local),0),(Expr *)lfirst(other),InvalidOid,exprCollation(local));test->opfuncid=get_opcode(equality);conditions=lappend(conditions,test);
    }
    if(sliced && dynamic){
        Node *offset=slice_offset(dynamic->limitOffset),*limit=slice_bound_or_null(dynamic->limitCount);
        Node *zero=(Node *)makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(0),false,true);
        NullTest *unbounded=makeNode(NullTest);unbounded->arg=(Expr *)copyObject(limit);unbounded->nulltesttype=IS_NULL;
        conditions=lappend(conditions,slice_comparison(copyObject(offset),copyObject(zero),">="));
        conditions=lappend(conditions,makeBoolExpr(OR_EXPR,list_make2(copyObject(unbounded),slice_comparison(copyObject(limit),copyObject(zero),">")),-1));
        conditions=lappend(conditions,slice_comparison((Node *)makeVar(1,row_slot,INT8OID,-1,InvalidOid,0),copyObject(offset),">"));
        Oid plus=OpernameGetOprid(list_make2(makeString("pg_catalog"),makeString("+")),NUMERICOID,NUMERICOID);
        OpExpr *end=(OpExpr *)make_opclause(plus,NUMERICOID,false,(Expr *)slice_numeric(offset),(Expr *)slice_numeric(limit),InvalidOid,InvalidOid);end->opfuncid=get_opcode(plus);
        Node *before=slice_comparison(slice_numeric((Node *)makeVar(1,ties?rank_slot:row_slot,INT8OID,-1,InvalidOid,0)),(Node *)end,"<=");
        conditions=lappend(conditions,makeBoolExpr(OR_EXPR,list_make2(unbounded,before),-1));
    }
    if(sliced && !dynamic){
        Oid gt;get_sort_group_operators(INT8OID,false,false,true,NULL,NULL,&gt,NULL);
        Expr *row=(Expr *)makeVar(1,row_slot,INT8OID,-1,InvalidOid,0);
        OpExpr *after=(OpExpr *)make_opclause(gt,BOOLOID,false,row,(Expr *)makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(skip),false,true),InvalidOid,InvalidOid);after->opfuncid=get_opcode(gt);conditions=lappend(conditions,after);
        if(finite){
            if(take>0){int64 end=take>PG_INT64_MAX-skip?PG_INT64_MAX:skip+take;Oid le=get_negator(gt);
                Expr *last=(Expr *)makeVar(1,ties?rank_slot:row_slot,INT8OID,-1,InvalidOid,0);
                OpExpr *before=(OpExpr *)make_opclause(le,BOOLOID,false,last,(Expr *)makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(end),false,true),InvalidOid,InvalidOid);before->opfuncid=get_opcode(le);conditions=lappend(conditions,before);}
        }
    }
    RangeTblRef *input=makeNode(RangeTblRef);input->rtindex=1;wrapper->jointree=makeFromExpr(list_make1(input),(Node *)make_ands_explicit(conditions));return wrapper;
}
static Query *correlated_distinct_relation(Query *original,const DecorrelateContext *context) {
    return correlated_ordered_relation(original,context,false,0,false,0,false,NULL);
}
/* Fixed slicing is evaluated after the original DISTINCT/grouped relation.
 * Row numbers skip input rows; peer ranks retain WITH TIES at the end. */
/* Prove closed integer arithmetic without executing a cast/function or
 * catching SQL errors. Respect the PG operator's result width, not just int64. */
static Const *fixed_slice_integer(Node *node) {
    if(!node)return NULL;check_stack_depth();Oid type=exprType(node);
    if(type!=INT2OID && type!=INT4OID && type!=INT8OID)return NULL;
    if(IsA(node,Const))return (Const *)node;
    int64 result=0;bool null=false;
    if(IsA(node,FuncExpr)){
        FuncExpr *cast=(FuncExpr *)node;if(list_length(cast->args)!=1 || cast->funcformat==COERCE_EXPLICIT_CALL)return NULL;
        Const *value=fixed_slice_integer(linitial(cast->args));if(!value)return NULL;
        if(!((value->consttype==INT2OID && ((type==INT4OID && cast->funcid==F_INT4_INT2) || (type==INT8OID && cast->funcid==F_INT8_INT2))) || (value->consttype==INT4OID && type==INT8OID && cast->funcid==F_INT8_INT4)))return NULL;
        null=value->constisnull;result=null?0:value->consttype==INT2OID?DatumGetInt16(value->constvalue):DatumGetInt32(value->constvalue);
    }else if(IsA(node,OpExpr)){
        OpExpr *op=(OpExpr *)node;char *name=get_opname(op->opno);int count=list_length(op->args);
        if(!name || get_func_namespace(get_opcode(op->opno))!=PG_CATALOG_NAMESPACE || !func_strict(get_opcode(op->opno)) || (count!=1 && count!=2))return NULL;
        if(strcmp(name,"+") && strcmp(name,"-") && strcmp(name,"*") && strcmp(name,"/") && strcmp(name,"%"))return NULL;
        if(count==1 && strcmp(name,"+") && strcmp(name,"-"))return NULL;
        Const *a=fixed_slice_integer(linitial(op->args)),*b=count==2?fixed_slice_integer(lsecond(op->args)):NULL;if(!a || (count==2 && !b))return NULL;
        null=a->constisnull || (b && b->constisnull);
        if(!null){int64 left=a->consttype==INT2OID?DatumGetInt16(a->constvalue):a->consttype==INT4OID?DatumGetInt32(a->constvalue):DatumGetInt64(a->constvalue);
            int64 right=!b?0:b->consttype==INT2OID?DatumGetInt16(b->constvalue):b->consttype==INT4OID?DatumGetInt32(b->constvalue):DatumGetInt64(b->constvalue);
            if(count==1){if(!strcmp(name,"-")){if(pg_sub_s64_overflow(0,left,&result))return NULL;}else result=left;}
            else if(!strcmp(name,"+")){if(pg_add_s64_overflow(left,right,&result))return NULL;}
            else if(!strcmp(name,"-")){if(pg_sub_s64_overflow(left,right,&result))return NULL;}
            else if(!strcmp(name,"*")){if(pg_mul_s64_overflow(left,right,&result))return NULL;}
            else {if(right==0)return NULL;if(left==PG_INT64_MIN && right==-1){if(!strcmp(name,"/"))return NULL;result=0;}else result=!strcmp(name,"/")?left/right:left%right;}
        }
    }else return NULL;
    if(!null && ((type==INT2OID && (result<PG_INT16_MIN || result>PG_INT16_MAX)) || (type==INT4OID && (result<PG_INT32_MIN || result>PG_INT32_MAX))))return NULL;
    if(null)return makeNullConst(type,-1,InvalidOid);
    return makeConst(type,-1,InvalidOid,type==INT2OID?2:type==INT4OID?4:8,type==INT2OID?Int16GetDatum((int16)result):type==INT4OID?Int32GetDatum((int32)result):Int64GetDatum(result),false,true);
}
static bool fixed_slice_bounds(Query *query,int64 *skip,bool *finite,int64 *take) {
    *skip=0;*take=0;*finite=false;Node *bounds[2]={query->limitOffset,query->limitCount};
    for(int i=0;i<2;++i){if(!bounds[i])continue;Node *bound=(Node *)fixed_slice_integer(bounds[i]);
        if(!bound){if(!integer_series_fixed_argument(bounds[i]))return false;bound=eval_const_expressions(NULL,bounds[i]);}if(!IsA(bound,Const) || ((Const *)bound)->consttype!=INT8OID)return false;
        Const *value=(Const *)bound;if(value->constisnull)continue;int64 number=DatumGetInt64(value->constvalue);if(number<0)return false;
        if(i){*take=number;*finite=true;}else *skip=number;
    }return true;
}
static Query *correlated_slice_relation(Query *original,const DecorrelateContext *context) {
    if(!original->limitCount && !original->limitOffset)return NULL;
    int64 skip,take;bool finite;if(!fixed_slice_bounds(original,&skip,&finite,&take))return NULL;
    Query *selection=copyObject(original);selection->limitCount=NULL;selection->limitOffset=NULL;
    return correlated_ordered_relation(selection,context,true,skip,finite,take,original->limitOption==LIMIT_OPTION_WITH_TIES,NULL);
}
/* A global aggregate has at most one row after HAVING, including empty
 * input. Slicing removes that result row, never its aggregate input. */
static Query *correlated_global_slice(Query *original,const DecorrelateContext *context) {
    if(original->groupClause || original->groupingSets || (!original->hasAggs && !original->havingQual) || original->setOperations || original->windowClause || original->hasSubLinks || original->hasTargetSRFs)return NULL;
    int64 skip,take;bool finite;if(!fixed_slice_bounds(original,&skip,&finite,&take))return NULL;
    Query *result=copyObject(original);result->limitCount=NULL;result->limitOffset=NULL;
    CorrelationScope scope={result,context->scope,context->scope->depth+1};if(unsafe_grouped_rhs((Node *)result,&scope))return NULL;
    if(skip>0 || (finite && take==0))result->havingQual=(Node *)makeBoolConst(false,false);
    return result;
}
/* A CTE belongs to its declaration scope, not the scope referring to it.
 * Independently prove each external definition closed, retaining that owner
 * for peer dependencies and shadowed names. Cycles and row bindings fail. */
typedef struct CandidateCteBinding {Query *query,*owner;} CandidateCteBinding;
typedef struct CandidateBindingMemo {List *safe,*active;unsigned entries;} CandidateBindingMemo;
typedef struct CandidateBindingContext {const CorrelationScope *scope;int depth;CandidateBindingMemo *memo;} CandidateBindingContext;
static bool candidate_cte_seen(List *entries,const CorrelationScope *body) {
    ListCell *cell;foreach(cell,entries){CandidateCteBinding *entry=lfirst(cell);
        if(entry->query==body->query && entry->owner==body->parent->query)return true;
    }return false;
}
static bool external_candidate_binding(Node *node,void *opaque) {
    CandidateBindingContext *context=opaque;if(!node)return false;check_stack_depth();
    if(++context->memo->entries>100000)return true;
    if(IsA(node,Query)){
        Query *query=(Query *)node;ListCell *cell;
        CorrelationScope frame={query,context->scope->query==query?context->scope->parent:context->scope,0};frame.depth=frame.parent?frame.parent->depth+1:0;
        CandidateBindingContext local={&frame,context->depth+1,context->memo};
        foreach(cell,query->rtable){RangeTblEntry *r=lfirst(cell);
            if(r->rtekind!=RTE_CTE || r->ctelevelsup<=(unsigned)local.depth)continue;
            CorrelationScope body;if(!correlation_cte(&frame,r,&body) || candidate_cte_seen(context->memo->active,&body))return true;
            if(candidate_cte_seen(context->memo->safe,&body))continue;
            CandidateCteBinding *entry=palloc(sizeof(*entry));entry->query=body.query;entry->owner=body.parent->query;
            context->memo->active=lappend(context->memo->active,entry);CandidateBindingContext definition={&body,-1,context->memo};
            bool external=external_candidate_binding((Node *)body.query,&definition);context->memo->active=list_delete_ptr(context->memo->active,entry);
            if(external)return true;context->memo->safe=lappend(context->memo->safe,entry);
        }
        return query_tree_walker(query,external_candidate_binding,&local,0);
    }
    if(IsA(node,Var))return ((Var *)node)->varlevelsup>(unsigned)context->depth;
    if(IsA(node,Aggref) && ((Aggref *)node)->agglevelsup>(unsigned)context->depth)return true;
    return expression_tree_walker(node,external_candidate_binding,opaque);
}
/* Compile-time parameter domains, adapted from Spark 4.0.1
 * DecorrelateInnerQuery and DuckDB 1.4.3 FlattenDependentJoins. The output
 * is ordinary bound relations, not a second planner or a runtime Apply. */
typedef struct DomainReferences {List *fields;unsigned depth;bool invalid;} DomainReferences;
static bool domain_references(Node *node,void *opaque) {
    DomainReferences *refs=opaque;if(!node)return false;check_stack_depth();
    if(IsA(node,Query)){++refs->depth;query_tree_walker((Query *)node,domain_references,refs,0);--refs->depth;return false;}
    if(IsA(node,Var)){Var *v=(Var *)node;
        if(v->varlevelsup>refs->depth)refs->invalid=true;
        if(v->varlevelsup==refs->depth){
            if(v->varattno<=0 || v->varno<=0){refs->invalid=true;return false;}
            Var *field=copyObject(v);field->varlevelsup=0;
            if(!list_member(refs->fields,field))refs->fields=lappend(refs->fields,field);
        }return false;
    }
    return expression_tree_walker(node,domain_references,refs);
}
static TargetEntry *domain_target(Query *query,Node *value,const char *name) {
    TargetEntry *entry=makeTargetEntry((Expr *)value,list_length(query->targetList)+1,pstrdup(name),false);
    query->targetList=lappend(query->targetList,entry);return entry;
}
static SortGroupClause *domain_group(Query *query,TargetEntry *entry) {
    unsigned reference=0;ListCell *cell;foreach(cell,query->targetList){TargetEntry *target=lfirst(cell);if(target->ressortgroupref>reference)reference=target->ressortgroupref;}
    if(!entry->ressortgroupref)entry->ressortgroupref=reference+1;
    SortGroupClause *key=makeNode(SortGroupClause);Oid lt,eq;
    get_sort_group_operators(exprType((Node *)entry->expr),true,true,false,&lt,&eq,NULL,&key->hashable);
    key->tleSortGroupRef=entry->ressortgroupref;key->eqop=eq;key->sortop=lt;return key;
}
static Index domain_source(Query *query,Query *source,const char *name) {
    RangeTblEntry *r=makeNode(RangeTblEntry);List *names=NIL;ListCell *cell;
    foreach(cell,source->targetList){TargetEntry *entry=lfirst(cell);if(!entry->resjunk)names=lappend(names,makeString(pstrdup(entry->resname)));}
    IncrementVarSublevelsUp((Node *)source,1,1);
    r->rtekind=RTE_SUBQUERY;r->subquery=source;r->inFromCl=true;r->eref=makeAlias(pstrdup(name),names);
    query->rtable=lappend(query->rtable,r);return list_length(query->rtable);
}
static Var *domain_column(Query *source,Index relation,int position) {
    TargetEntry *entry=get_tle_by_resno(source->targetList,position);Node *value=(Node *)entry->expr;
    return makeVar(relation,position,exprType(value),exprTypmod(value),exprCollation(value),0);
}
static Node *domain_equal(Node *left,Node *right) {
    Oid eq;get_sort_group_operators(exprType(left),false,true,false,NULL,&eq,NULL,NULL);
    DistinctExpr *distinct=(DistinctExpr *)make_opclause(eq,BOOLOID,false,(Expr *)left,(Expr *)right,InvalidOid,exprCollation(left));
    NodeSetTag(distinct,T_DistinctExpr);distinct->opfuncid=get_opcode(eq);return (Node *)make_notclause((Expr *)distinct);
}
static Query *domain_query(void) {
    Query *query=makeNode(Query);query->commandType=CMD_SELECT;query->querySource=QSRC_ORIGINAL;query->canSetTag=false;
    query->jointree=makeFromExpr(NIL,NULL);return query;
}
static RangeTblRef *domain_ref(Index relation) {RangeTblRef *ref=makeNode(RangeTblRef);ref->rtindex=relation;return ref;}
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
typedef struct DomainMap {List *fields;Index relation;unsigned level;List *columns;} DomainMap;
static Node *domain_replace(Node *node,void *opaque) {
    DomainMap *map=opaque;if(!node)return NULL;if(IsA(node,Query))return copyObject(node);
    if(IsA(node,Var) && ((Var *)node)->varlevelsup==map->level){Var *field=copyObject((Var *)node);field->varlevelsup=0;int position=1;ListCell *cell;
        foreach(cell,map->fields){if(equal(field,lfirst(cell)))return map->columns?copyObject(list_nth(map->columns,position-1)):(Node *)makeVar(map->relation,position,field->vartype,field->vartypmod,field->varcollid,0);++position;}
        cspark_pg_unsupported("missing parameter domain field");
    }
    return expression_tree_mutator(node,domain_replace,opaque);
}
/* A wrapper preserves the public positions; domain columns are always last. */
static Query *domain_wrapper(Query *child) {
    Query *query=domain_query();Index input=domain_source(query,child,"__domain_input");ListCell *cell;
    query->jointree->fromlist=list_make1(domain_ref(input));
    foreach(cell,child->targetList){TargetEntry *entry=lfirst(cell);if(!entry->resjunk)domain_target(query,(Node *)domain_column(child,input,entry->resno),entry->resname);}
    return query;
}
static Query *domain_slice(Query *query,int width,int keys,Node *limit,Node *offset,LimitOption option) {
    if(!limit && !offset)return query;
    Query *numbered=domain_wrapper(query);WindowClause *window=makeNode(WindowClause);window->winref=1;window->frameOptions=FRAMEOPTION_DEFAULTS;
    for(int i=0;i<keys;++i)window->partitionClause=lappend(window->partitionClause,domain_group(numbered,get_tle_by_resno(numbered->targetList,width+i+1)));
    /* Keep hidden ORDER BY expressions until numbering has consumed them. */
    ListCell *cell;foreach(cell,query->sortClause){SortGroupClause *key=lfirst(cell);TargetEntry *source=NULL;ListCell *target;
        foreach(target,query->targetList){TargetEntry *entry=lfirst(target);if(entry->ressortgroupref==key->tleSortGroupRef){source=entry;break;}}
        if(!source)return NULL;TargetEntry *entry=get_tle_by_resno(numbered->targetList,source->resno);
        SortGroupClause *mapped=copyObject(key);SortGroupClause *identity=domain_group(numbered,entry);mapped->tleSortGroupRef=identity->tleSortGroupRef;window->orderClause=lappend(window->orderClause,mapped);
    }
    query->sortClause=NIL;numbered->windowClause=list_make1(window);numbered->hasWindowFuncs=true;
    int row_slot=list_length(numbered->targetList)+1,rank_slot=row_slot;
    for(int i=0;i<(option==LIMIT_OPTION_WITH_TIES?2:1);++i){
        WindowFunc *function=makeNode(WindowFunc);function->winfnoid=LookupFuncName(list_make2(makeString("pg_catalog"),makeString(i?"rank":"row_number")),0,NULL,false);
        function->wintype=INT8OID;function->winref=1;function->location=-1;domain_target(numbered,(Node *)function,i?"__domain_rank":"__domain_row");if(i)rank_slot=row_slot+1;
    }
    Query *selected=domain_wrapper(numbered);Node *zero=nested_error_code(0),*skip=slice_offset(offset),*take=slice_bound_or_null(limit);
    Node *row=(Node *)domain_column(numbered,1,row_slot),*rank=(Node *)domain_column(numbered,1,rank_slot);
    NullTest *unlimited=makeNode(NullTest);unlimited->arg=(Expr *)copyObject(take);unlimited->nulltesttype=IS_NULL;
    Node *end=(Node *)make_opclause(LookupOperName(NULL,list_make1(makeString("+")),NUMERICOID,NUMERICOID,false,-1),NUMERICOID,false,(Expr *)slice_numeric(copyObject(skip)),(Expr *)slice_numeric(copyObject(take)),InvalidOid,InvalidOid);
    ((OpExpr *)end)->opfuncid=get_opcode(((OpExpr *)end)->opno);
    selected->jointree->quals=(Node *)make_ands_explicit(list_make4(slice_comparison(copyObject(skip),copyObject(zero),">="),
        make_orclause(list_make2(copyObject(unlimited),slice_comparison(copyObject(take),copyObject(zero),">="))),
        slice_comparison(row,copyObject(skip),">"),make_orclause(list_make2(unlimited,slice_comparison(slice_numeric(rank),end,"<=")))));
    selected->targetList=list_truncate(selected->targetList,width+keys);return selected;
}
static Query *domain_visible(Query *query,int visible,int width,int keys) {
    if(!query || visible==width)return query;
    Query *result=domain_wrapper(query);List *outputs=NIL;
    for(int i=0;i<visible;++i)outputs=lappend(outputs,list_nth(result->targetList,i));
    for(int i=0;i<keys;++i)outputs=lappend(outputs,list_nth(result->targetList,width+i));
    int position=0;ListCell *cell;foreach(cell,outputs)((TargetEntry *)lfirst(cell))->resno=++position;
    result->targetList=outputs;return result;
}
typedef struct DomainCteName {const char *name;unsigned depth;unsigned references;bool found;} DomainCteName;
static bool domain_cte_names(Node *node,void *opaque) {
    DomainCteName *context=opaque;if(!node)return false;
    if(IsA(node,Query)){Query *query=(Query *)node;ListCell *cell;foreach(cell,query->cteList)if(!strcmp(((CommonTableExpr *)lfirst(cell))->ctename,context->name))context->found=true;
        return query_tree_walker(query,domain_cte_names,context,0);}
    return expression_tree_walker(node,domain_cte_names,context);
}
static bool domain_cte_bind(Node *node,void *opaque) {
    DomainCteName *context=opaque;if(!node)return false;
    if(IsA(node,Query)){++context->depth;query_tree_walker((Query *)node,domain_cte_bind,context,QTW_EXAMINE_RTES_BEFORE);--context->depth;return false;}
    if(IsA(node,RangeTblEntry)){RangeTblEntry *r=(RangeTblEntry *)node;
        if(r->rtekind==RTE_CTE && !strcmp(r->ctename,context->name)){r->ctelevelsup=context->depth;++context->references;}return false;}
    return expression_tree_walker(node,domain_cte_bind,context);
}
/* Only CTE ownership shifts when an outer input becomes a CTE definition;
 * local Vars and join aliases still belong to that input query itself. */
static bool domain_cte_shift(Node *node,void *opaque) {
    unsigned *depth=opaque;if(!node)return false;
    if(IsA(node,Query)){++*depth;query_tree_walker((Query *)node,domain_cte_shift,depth,QTW_EXAMINE_RTES_BEFORE);--*depth;return false;}
    if(IsA(node,RangeTblEntry)){RangeTblEntry *r=(RangeTblEntry *)node;if(r->rtekind==RTE_CTE && r->ctelevelsup>=*depth)++r->ctelevelsup;return false;}
    return expression_tree_walker(node,domain_cte_shift,depth);
}
static Query *domain_cte_input(Query *definition,const char *name) {
    Query *query=domain_query();RangeTblEntry *r=makeNode(RangeTblEntry);r->rtekind=RTE_CTE;r->ctename=pstrdup(name);r->inFromCl=true;List *names=NIL;ListCell *cell;
    foreach(cell,definition->targetList){TargetEntry *entry=lfirst(cell);Node *value=(Node *)entry->expr;names=lappend(names,makeString(pstrdup(entry->resname)));
        r->coltypes=lappend_oid(r->coltypes,exprType(value));r->coltypmods=lappend_int(r->coltypmods,exprTypmod(value));r->colcollations=lappend_oid(r->colcollations,exprCollation(value));
        domain_target(query,(Node *)makeVar(1,entry->resno,exprType(value),exprTypmod(value),exprCollation(value),0),entry->resname);}
    r->eref=makeAlias(pstrdup(name),names);query->rtable=list_make1(r);query->jointree->fromlist=list_make1(domain_ref(1));return query;
}

static Query *domain_lower(Query *original,Query *domain,List *fields,unsigned depth);
static bool domain_set_columns(Node *node,Query *query,Query *domain,List *fields,unsigned depth) {
    if(IsA(node,RangeTblRef)){RangeTblEntry *r=rt_fetch(((RangeTblRef *)node)->rtindex,query->rtable);
        if(r->rtekind!=RTE_SUBQUERY)return false;r->subquery=domain_lower(r->subquery,domain,fields,depth+1);if(!r->subquery)return false;
        r->eref->colnames=NIL;ListCell *cell;foreach(cell,r->subquery->targetList){TargetEntry *entry=lfirst(cell);r->eref->colnames=lappend(r->eref->colnames,makeString(pstrdup(entry->resname)));}return true;
    }
    if(!IsA(node,SetOperationStmt))return false;SetOperationStmt *set=(SetOperationStmt *)node;
    if(!domain_set_columns(set->larg,query,domain,fields,depth) || !domain_set_columns(set->rarg,query,domain,fields,depth))return false;
    ListCell *cell;foreach(cell,fields){Var *v=lfirst(cell);set->colTypes=lappend_oid(set->colTypes,v->vartype);set->colTypmods=lappend_int(set->colTypmods,v->vartypmod);set->colCollations=lappend_oid(set->colCollations,v->varcollid);
        if(set->op!=SETOP_UNION || !set->all){SortGroupClause *key=makeNode(SortGroupClause);Oid lt,eq;get_sort_group_operators(v->vartype,true,true,false,&lt,&eq,NULL,&key->hashable);key->eqop=eq;key->sortop=lt;set->groupClauses=lappend(set->groupClauses,key);}
    }return true;
}
typedef struct DomainRelation {Node *tree;List *columns;} DomainRelation;
typedef struct DomainFrom {Query *query,*domain;List *fields;unsigned depth;} DomainFrom;
static Node *domain_nulling(Node *node,void *opaque) {
    if(!node)return NULL;
    if(IsA(node,Var)){Var *value=copyObject((Var *)node);value->varnullingrels=bms_add_member(value->varnullingrels,*(Index *)opaque);return (Node *)value;}
    return expression_tree_mutator(node,domain_nulling,opaque);
}
static List *domain_nullable(List *columns,Index join) {return (List *)domain_nulling((Node *)columns,&join);}
static DomainRelation domain_from(Node *node,DomainFrom *context) {
    Query *query=context->query;List *fields=context->fields;int keys=list_length(fields);
    if(IsA(node,RangeTblRef)){
        Index input=((RangeTblRef *)node)->rtindex;RangeTblEntry *r=rt_fetch(input,query->rtable);List *columns=NIL;
        if(r->rtekind==RTE_SUBQUERY && contain_vars_of_level((Node *)r->subquery,context->depth+2)){
            r->subquery=domain_lower(r->subquery,context->domain,fields,context->depth+1);if(!r->subquery)return (DomainRelation){NULL,NIL};
            int width=list_length(r->subquery->targetList)-keys;r->eref->colnames=NIL;ListCell *cell;
            foreach(cell,r->subquery->targetList){TargetEntry *entry=lfirst(cell);r->eref->colnames=lappend(r->eref->colnames,makeString(pstrdup(entry->resname)));}
            for(int i=0;i<keys;++i)columns=lappend(columns,domain_column(r->subquery,input,width+i+1));
            return (DomainRelation){node,columns};
        }
        Index d=domain_source(query,copyObject(context->domain),"__parameter_domain");
        for(int i=0;i<keys;++i)columns=lappend(columns,domain_column(context->domain,d,i+1));
        return (DomainRelation){append_semantic_join(query,(Node *)domain_ref(d),node,JOIN_INNER,NULL),columns};
    }
    if(!IsA(node,JoinExpr))return (DomainRelation){NULL,NIL};
    JoinExpr *join=(JoinExpr *)node;DomainRelation left=domain_from(join->larg,context),right=domain_from(join->rarg,context);
    if(!left.tree || !right.tree)return (DomainRelation){NULL,NIL};
    DomainMap map={fields,0,context->depth+1,left.columns};Node *condition=domain_replace(join->quals,&map);
    for(int i=0;i<keys;++i)condition=(Node *)make_and_qual(condition,domain_equal(copyObject(list_nth(left.columns,i)),copyObject(list_nth(right.columns,i))));
    join->larg=left.tree;join->rarg=right.tree;join->quals=condition;
    if(join->jointype==JOIN_LEFT || join->jointype==JOIN_FULL)right.columns=domain_nullable(right.columns,join->rtindex);
    if(join->jointype==JOIN_RIGHT || join->jointype==JOIN_FULL)left.columns=domain_nullable(left.columns,join->rtindex);
    List *output=left.columns;
    if(join->jointype==JOIN_RIGHT)output=right.columns;
    if(join->jointype==JOIN_FULL){output=NIL;for(int i=0;i<keys;++i){CoalesceExpr *value=makeNode(CoalesceExpr);Node *a=list_nth(left.columns,i),*b=list_nth(right.columns,i);
        value->coalescetype=exprType(a);value->coalescecollid=exprCollation(a);value->args=list_make2(a,b);value->location=-1;output=lappend(output,value);}}
    return (DomainRelation){node,output};
}
typedef struct DomainEmpty {List *columns;Query *domain;Index relation;} DomainEmpty;
static Node *domain_empty_columns(Node *node,void *opaque) {
    DomainEmpty *context=opaque;if(!node)return NULL;ListCell *cell;int i=1;
    foreach(cell,context->columns){if(equal(node,lfirst(cell)))return (Node *)domain_column(context->domain,context->relation,i);++i;}
    return expression_tree_mutator(node,domain_empty_columns,context);
}
static Node *domain_empty_value(Node *node,DomainEmpty *context) {
    return domain_empty_columns(empty_aggregate_value(copyObject(node),NULL),context);
}
/* Fields refer to the containing outer query. Each recursive child uses fresh
 * local domain columns, so outer references never survive into the owned DAG. */
static Query *domain_lower(Query *original,Query *domain,List *fields,unsigned depth) {
    if(depth>=32 || original->groupingSets)return NULL;
    ListCell *definition;foreach(definition,original->cteList){CommonTableExpr *cte=lfirst(definition);if(contain_vars_of_level(cte->ctequery,depth+2))return NULL;}
    Query *query=copyObject(original);int width=0,visible=0;ListCell *cell;
    if(depth && (original->limitCount || original->limitOffset)){int64 skip,take;bool finite;if(!fixed_slice_bounds(original,&skip,&finite,&take))return NULL;}
    /* Retain sort-only columns as real private outputs until the wrapper. */
    foreach(cell,query->targetList){TargetEntry *entry=lfirst(cell);if(!entry->resjunk)++visible;entry->resno=++width;entry->resjunk=false;if(!entry->resname)entry->resname=psprintf("__domain_value_%d",width);}
    Node *limit=query->limitCount,*offset=query->limitOffset;LimitOption option=query->limitOption;query->limitCount=NULL;query->limitOffset=NULL;
    if(query->setOperations){
        if(!domain_set_columns(query->setOperations,query,domain,fields,depth))return NULL;
        Node *leaf=query->setOperations;while(IsA(leaf,SetOperationStmt))leaf=((SetOperationStmt *)leaf)->larg;
        Index input=((RangeTblRef *)leaf)->rtindex;RangeTblEntry *r=rt_fetch(input,query->rtable);
        for(int i=0;i<list_length(fields);++i)domain_target(query,(Node *)domain_column(r->subquery,input,width+i+1),psprintf("__domain_%d",i));
        return domain_visible(domain_slice(query,width,list_length(fields),limit,offset,option),visible,width,list_length(fields));
    }
    DomainFrom from={query,domain,fields,depth};DomainRelation relation={NULL,NIL};
    foreach(cell,query->jointree->fromlist){DomainRelation next=domain_from(lfirst(cell),&from);if(!next.tree)return NULL;
        if(!relation.tree)relation=next;
        else {Node *condition=NULL;for(int i=0;i<list_length(fields);++i)condition=(Node *)make_and_qual(condition,domain_equal(copyObject(list_nth(relation.columns,i)),copyObject(list_nth(next.columns,i))));
            relation.tree=append_semantic_join(query,relation.tree,next.tree,JOIN_INNER,condition);}
    }
    if(!relation.tree){Index d=domain_source(query,copyObject(domain),"__parameter_domain");relation.tree=(Node *)domain_ref(d);
        for(int i=0;i<list_length(fields);++i)relation.columns=lappend(relation.columns,domain_column(domain,d,i+1));}
    query->jointree->fromlist=list_make1(relation.tree);
    DomainMap map={fields,0,depth+1,relation.columns};
    query=(Query *)query_tree_mutator(query,domain_replace,&map,QTW_DONT_COPY_QUERY|QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES);
    const bool global=(query->hasAggs || query->havingQual) && !query->groupClause;
    Node *having=query->havingQual;if(global)query->havingQual=NULL;
    for(int i=0;i<list_length(fields);++i){
        TargetEntry *entry=domain_target(query,copyObject(list_nth(relation.columns,i)),psprintf("__domain_%d",i));SortGroupClause *key=domain_group(query,entry);
        if(query->hasAggs || query->groupClause || global)query->groupClause=lappend(query->groupClause,copyObject(key));
        if(query->distinctClause)query->distinctClause=lappend(query->distinctClause,copyObject(key));
        ListCell *window;foreach(window,query->windowClause){WindowClause *w=lfirst(window);w->partitionClause=lappend(w->partitionClause,copyObject(key));}
    }
    if(global){
        int present=list_length(query->targetList)+1;domain_target(query,(Node *)makeBoolConst(true,false),"__domain_present");
        int having_slot=0;if(having){having_slot=list_length(query->targetList)+1;domain_target(query,copyObject(having),"__domain_having");}
        Query *restored=domain_query();Index d=domain_source(restored,copyObject(domain),"__empty_domain"),a=domain_source(restored,query,"__domain_aggregate");Node *condition=NULL;
        for(int i=0;i<list_length(fields);++i)condition=(Node *)make_and_qual(condition,domain_equal((Node *)domain_column(domain,d,i+1),(Node *)domain_column(query,a,width+i+1)));
        Node *join=append_semantic_join(restored,(Node *)domain_ref(d),(Node *)domain_ref(a),JOIN_LEFT,condition);restored->jointree->fromlist=list_make1(join);
        DomainEmpty empty={relation.columns,domain,d};
        NullTest *missing=makeNode(NullTest);Var *marker=domain_column(query,a,present);marker->varnullingrels=bms_make_singleton(((JoinExpr *)join)->rtindex);missing->arg=(Expr *)marker;missing->nulltesttype=IS_NULL;
        foreach(cell,query->targetList){TargetEntry *entry=lfirst(cell);if(entry->resno>width)break;Var *value=domain_column(query,a,entry->resno);value->varnullingrels=bms_make_singleton(((JoinExpr *)join)->rtindex);
            TargetEntry *output=domain_target(restored,correlated_condition(copyObject((Node *)missing),domain_empty_value((Node *)entry->expr,&empty),(Node *)value),entry->resname);output->ressortgroupref=entry->ressortgroupref;}
        for(int i=0;i<list_length(fields);++i)domain_target(restored,(Node *)domain_column(domain,d,i+1),psprintf("__domain_%d",i));
        if(having){Var *value=domain_column(query,a,having_slot);value->varnullingrels=bms_make_singleton(((JoinExpr *)join)->rtindex);
            restored->jointree->quals=having_is_true(correlated_condition((Node *)missing,domain_empty_value(having,&empty),(Node *)value));}
        restored->sortClause=copyObject(query->sortClause);query->sortClause=NIL;query=restored;
    }
    return domain_visible(domain_slice(query,width,list_length(fields),limit,offset,option),visible,width,list_length(fields));
}
static Node *decorrelate_domain(SubLink *link,const DecorrelateContext *context) {
    Query *outer=context->outer,*original=(Query *)link->subselect;
    if(!outer->jointree->fromlist || outer->groupingSets || outer->setOperations)return (Node *)link;
    if(link->subLinkType!=EXPR_SUBLINK && link->subLinkType!=EXISTS_SUBLINK && link->subLinkType!=ANY_SUBLINK && link->subLinkType!=ALL_SUBLINK)return (Node *)link;
    /* The comparison's outer value does not make an independent RHS lateral.
     * PG17 convert_ANY_sublink_to_join distinguishes these references, as does
     * Spark 4.0.1 RewritePredicateSubquery. Preserve the native SEMI/SubPlan
     * handoff (and our nullable Mark consumer), without an outer domain scan. */
    if((link->subLinkType==ANY_SUBLINK || link->subLinkType==ALL_SUBLINK) &&
       !contain_vars_of_level((Node *)original,1))return (Node *)link;
    DomainReferences refs={NIL,0,false};domain_references((Node *)original,&refs);
    Node *comparison_left=NULL;Oid comparison_operation=InvalidOid;
    if(link->subLinkType==ANY_SUBLINK || link->subLinkType==ALL_SUBLINK){
        if(!IsA(link->testexpr,OpExpr))return (Node *)link;OpExpr *test=(OpExpr *)link->testexpr;
        if(list_length(test->args)!=2 || !IsA(lsecond(test->args),Param) || ((Param *)lsecond(test->args))->paramkind!=PARAM_SUBLINK ||
           get_func_namespace(get_opcode(test->opno))!=PG_CATALOG_NAMESPACE || !func_strict(get_opcode(test->opno)))return (Node *)link;
        comparison_left=linitial(test->args);comparison_operation=link->subLinkType==ALL_SUBLINK?get_negator(test->opno):test->opno;
        if(!OidIsValid(comparison_operation) || unsafe_grouped_rhs(comparison_left,context->scope))return (Node *)link;
        domain_references(comparison_left,&refs);
    }
    if(refs.invalid || !refs.fields || list_length(refs.fields)>32)return (Node *)link;
    List *group_refs=NIL;
    if(context->after_group && !fixed_outer_group_keys(outer,refs.fields,&group_refs))return (Node *)link;
    bool safe=true;Query *proof=(Query *)domain_safety_copy((Node *)original,&safe);CorrelationScope scope={proof,context->scope,context->scope->depth+1};
    if(!safe || unsafe_grouped_rhs((Node *)proof,&scope))return (Node *)link;
    Query *domain=copyObject(context->domain_input?context->domain_input:outer);domain->targetList=NIL;domain->jointree->quals=NULL;domain->sortClause=NIL;domain->limitCount=NULL;domain->limitOffset=NULL;domain->distinctClause=NIL;domain->hasDistinctOn=false;domain->hasSubLinks=false;domain->windowClause=NIL;domain->hasWindowFuncs=false;domain->hasAggs=false;domain->groupClause=NIL;domain->havingQual=NULL;domain->cteList=NIL;
    ListCell *cell;foreach(cell,refs.fields){TargetEntry *entry=domain_target(domain,copyObject(lfirst(cell)),psprintf("__parameter_%d",list_length(domain->targetList)));domain->groupClause=lappend(domain->groupClause,domain_group(domain,entry));}
    unsigned cte_depth=0;query_tree_walker(domain,domain_cte_shift,&cte_depth,QTW_EXAMINE_RTES_BEFORE);
    CorrelationScope domain_scope={domain,context->scope,context->scope->depth+1};if(unsafe_grouped_rhs((Node *)domain,&domain_scope))return (Node *)link;
    const char *name=NULL;
    for(unsigned i=0;i<10000;++i){name=psprintf("__cspark_parameter_domain_%u",i);DomainCteName names={name,0,0,false};domain_cte_names((Node *)outer,&names);if(!names.found)break;name=NULL;}
    if(!name)return (Node *)link;
    Query *input_domain=domain_cte_input(domain,name);
    Query *lowered=domain_lower(original,input_domain,refs.fields,0);if(!lowered || contain_vars_of_level((Node *)lowered,1))return (Node *)link;
    int keys=list_length(refs.fields),width=list_length(lowered->targetList)-keys;
    if(width<1)return (Node *)link;
    /* Reduce each domain once. NULL/TRUE/existence counts reconstruct ANY;
     * scalar COUNT(*) deliberately includes duplicate and NULL result rows. */
    Query *reduced=domain_query();Index input=domain_source(reduced,lowered,"__domain_results");reduced->jointree->fromlist=list_make1(domain_ref(input));reduced->hasAggs=true;
    Node *candidate=NULL;
    if(link->subLinkType==EXPR_SUBLINK){Oid type=exprType((Node *)((TargetEntry *)linitial(lowered->targetList))->expr),function=scalar_candidate_aggregate(type);if(!OidIsValid(function))return (Node *)link;
        Aggref *value=scalar_count((Node *)domain_column(lowered,input,1),false);value->aggfnoid=function;value->aggtype=type;value->aggargtypes=list_make1_oid(type);value->aggcollid=exprCollation((Node *)((TargetEntry *)linitial(lowered->targetList))->expr);value->inputcollid=value->aggcollid;candidate=(Node *)value;
    }
    if(candidate)domain_target(reduced,candidate,"__domain_value");
    int count_slot=list_length(reduced->targetList)+1;domain_target(reduced,(Node *)scalar_count(NULL,false),"__domain_count");
    int true_slot=0,null_slot=0;
    if(comparison_left){
        List *columns=NIL;for(int i=0;i<keys;++i)columns=lappend(columns,domain_column(lowered,input,width+i+1));
        DomainMap left_map={refs.fields,0,0,columns};Node *lhs=domain_replace(comparison_left,&left_map);
        OpExpr *test=(OpExpr *)make_opclause(comparison_operation,BOOLOID,false,(Expr *)lhs,(Expr *)domain_column(lowered,input,1),InvalidOid,exprCollation(lhs));test->opfuncid=get_opcode(comparison_operation);
        NullTest *unknown=makeNode(NullTest);unknown->arg=(Expr *)copyObject(test);unknown->nulltesttype=IS_NULL;
        true_slot=list_length(reduced->targetList)+1;domain_target(reduced,(Node *)scalar_count(correlated_condition((Node *)test,nested_error_code(1),(Node *)makeNullConst(INT8OID,-1,InvalidOid)),false),"__domain_true");
        null_slot=list_length(reduced->targetList)+1;domain_target(reduced,(Node *)scalar_count(correlated_condition((Node *)unknown,nested_error_code(1),(Node *)makeNullConst(INT8OID,-1,InvalidOid)),false),"__domain_unknown");
    }
    int key_slot=list_length(reduced->targetList)+1;
    for(int i=0;i<keys;++i){TargetEntry *entry=domain_target(reduced,(Node *)domain_column(lowered,input,width+i+1),psprintf("__domain_%d",i));reduced->groupClause=lappend(reduced->groupClause,domain_group(reduced,entry));}
    CommonTableExpr *cte=makeNode(CommonTableExpr);cte->ctename=pstrdup(name);cte->ctematerialized=CTEMaterializeAlways;cte->ctequery=(Node *)domain;
    DomainCteName binding={name,0,0,false};domain_cte_bind((Node *)reduced,&binding);cte->cterefcount=binding.references;
    foreach(cell,domain->targetList){TargetEntry *entry=lfirst(cell);Node *value=(Node *)entry->expr;cte->ctecolnames=lappend(cte->ctecolnames,makeString(pstrdup(entry->resname)));cte->ctecoltypes=lappend_oid(cte->ctecoltypes,exprType(value));cte->ctecoltypmods=lappend_int(cte->ctecoltypmods,exprTypmod(value));cte->ctecolcollations=lappend_oid(cte->ctecolcollations,exprCollation(value));}
    outer->cteList=lappend(outer->cteList,cte);
    Index relation=domain_source(outer,reduced,"__correlated_domain");
    /* This replaces the original SubLink at the same lexical boundary;
     * unlike the wrappers above, attachment adds no ancestor level. */
    IncrementVarSublevelsUp((Node *)reduced,-1,1);binding.depth=0;binding.references=0;domain_cte_bind((Node *)reduced,&binding);cte->cterefcount=binding.references;Node *condition=NULL;int i=0;
    foreach(cell,refs.fields){condition=(Node *)make_and_qual(condition,domain_equal(copyObject(lfirst(cell)),(Node *)domain_column(reduced,relation,key_slot+i)));++i;}
    Node *left=linitial(outer->jointree->fromlist);for_each_from(cell,outer->jointree->fromlist,1)left=append_semantic_join(outer,left,lfirst(cell),JOIN_INNER,NULL);
    Node *join=append_semantic_join(outer,left,(Node *)domain_ref(relation),JOIN_LEFT,condition);outer->jointree->fromlist=list_make1(join);
    Var *rows=domain_column(reduced,relation,count_slot);rows->varnullingrels=bms_make_singleton(((JoinExpr *)join)->rtindex);
    CoalesceExpr *count=makeNode(CoalesceExpr);count->coalescetype=INT8OID;count->args=list_make2(rows,nested_error_code(0));count->location=-1;
    if(context->after_group){GroupCorrelationCheck *check=palloc(sizeof(*check));check->query=outer;check->keys=copyObject(refs.fields);*context->group_checks=lappend(*context->group_checks,check);}
    Node *result;
    if(comparison_left){
        Var *yes=domain_column(reduced,relation,true_slot),*unknown=domain_column(reduced,relation,null_slot);
        yes->varnullingrels=bms_make_singleton(((JoinExpr *)join)->rtindex);unknown->varnullingrels=bms_make_singleton(((JoinExpr *)join)->rtindex);
        result=correlated_condition(scalar_count_greater((Node *)yes,nested_error_code(0)),(Node *)makeBoolConst(true,false),
            correlated_condition(scalar_count_greater((Node *)unknown,nested_error_code(0)),(Node *)makeBoolConst(false,true),(Node *)makeBoolConst(false,false)));
        if(link->subLinkType==ALL_SUBLINK)result=(Node *)make_notclause((Expr *)result);
    }else if(link->subLinkType==EXISTS_SUBLINK)result=scalar_count_greater((Node *)count,nested_error_code(0));
    else {Var *value=domain_column(reduced,relation,1);value->varnullingrels=bms_make_singleton(((JoinExpr *)join)->rtindex);Oid types[2]={ANYELEMENTOID,INT8OID};
        Oid function=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("cspark_scalar_value")),2,types,false);
        Node *candidate=(Node *)value,*cardinality=(Node *)count;
        if(context->after_group){Oid type=INT8OID;Oid minimum=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("min")),1,&type,false);
            candidate=group_constant_result(outer,candidate,(Node *)makeNullConst(value->vartype,value->vartypmod,value->varcollid),refs.fields,group_refs,scalar_candidate_aggregate(value->vartype));
            cardinality=group_constant_result(outer,cardinality,nested_error_code(0),refs.fields,group_refs,minimum);
            CoalesceExpr *rows=makeNode(CoalesceExpr);rows->coalescetype=INT8OID;rows->args=list_make2(cardinality,nested_error_code(0));rows->location=-1;cardinality=(Node *)rows;}
        result=(Node *)makeFuncExpr(function,value->vartype,list_make2(candidate,cardinality),value->varcollid,InvalidOid,COERCE_EXPLICIT_CALL);
    }
    if(context->after_group && link->subLinkType!=EXPR_SUBLINK)result=group_constant_result(outer,result,(Node *)makeBoolConst(link->subLinkType==ALL_SUBLINK,false),refs.fields,group_refs,scalar_candidate_aggregate(BOOLOID));
    if(original->limitCount || original->limitOffset){Oid types[3]={ANYELEMENTOID,INT8OID,INT8OID};Oid function=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("cspark_slice_bounds")),3,types,false);
        result=(Node *)makeFuncExpr(function,exprType(result),list_make3(result,slice_bound_or_null(original->limitCount),slice_bound_or_null(original->limitOffset)),exprCollation(result),InvalidOid,COERCE_EXPLICIT_CALL);}
    return result;
}

static Node *decorrelate_scalar(Node *node,void *opaque);
static Node *decorrelate_scalar_existing(Node *node,void *opaque) {
    DecorrelateContext *conversion=opaque;Query *outer=conversion->outer,*sub;SubLink *link;List *locals=NIL,*outers=NIL,*remaining=NIL,*clauses;ListCell *cell,*other;TargetEntry *value=NULL;
    bool exists,grouped,global_exists,global_aggregate,expression_keys=false,plain_scalar=false,distinct_scalar=false,ordered_error=false;Node *cardinality_value=NULL,*nested_error=NULL,*nested_ordinal=NULL,*sort_demand=NULL;Node *having=NULL,*empty_having=NULL;int having_slot=0;Oid group_function=InvalidOid;List *group_refs=NIL;int result_slot,present_slot,count_slot=0,error_slot=0;Index relation;RangeTblEntry *rte;RangeTblRef *ref;Node *left,*quals=NULL;List *names=NIL;
    if(!node)return NULL;
    if(IsA(node,Query))return node;
    if(IsA(node,Aggref)){DecorrelateContext input=*conversion;input.after_group=false;return expression_tree_mutator(node,decorrelate_scalar,&input);}
    if(!IsA(node,SubLink))return expression_tree_mutator(node,decorrelate_scalar,opaque);
    link=(SubLink *)node;if(!IsA(link->subselect,Query))return node;sub=(Query *)link->subselect;sort_demand=query_sort_demand(sub,conversion->sort_demands);exists=link->subLinkType==EXISTS_SUBLINK;grouped=sub->groupClause!=NIL;global_aggregate=!grouped && (sub->hasAggs || sub->havingQual);global_exists=exists && global_aggregate;
    /* PG moves independent HAVING conjuncts into the input. An outer-only
     * total predicate is constant within each correlated domain: when it is
     * not TRUE, neither an output row nor aggregate input errors are consumed.
     * Keep the deferred guard inside that domain, after ordinary conversion.
     * Root slicing is excluded because its initialization may fail even when
     * HAVING closes the aggregate input. */
    if(link->subLinkType==EXPR_SUBLINK && sub->hasAggs && sub->havingQual &&
       !sub->groupingSets && !sub->windowClause && !sub->sortClause && !sub->distinctClause &&
       !sub->setOperations && !sub->limitCount && !sub->limitOffset && !sub->hasTargetSRFs){
        List *input_conditions=NIL,*retained=NIL;CorrelationScope proof={sub,conversion->scope,conversion->scope->depth+1};
        foreach(cell,make_ands_implicit((Expr *)sub->havingQual)){Node *clause=lfirst(cell);
            if(correlation_operand_side(clause)==2 && !volatile_computation(clause) && !unsafe_grouped_rhs(clause,&proof))input_conditions=lappend(input_conditions,clause);
            else retained=lappend(retained,clause);
        }
        if(input_conditions){
            SubLink *prepared=copyObject(link);Query *body=(Query *)prepared->subselect;body->havingQual=(Node *)make_ands_explicit(copyObject(retained));
            DecorrelateContext guarded=*conversion;guarded.require_pure_rhs=true;
            Node *converted=decorrelate_scalar((Node *)prepared,&guarded);
            CorrelationScope candidate_scope={body,conversion->scope,conversion->scope->depth+1};
            CandidateBindingMemo memo={NIL,NIL,0};CandidateBindingContext candidate={&candidate_scope,-1,&memo};
            bool independent=converted==(Node *)prepared && !body->groupClause &&
                !external_candidate_binding((Node *)body,&candidate) && !unsafe_grouped_rhs((Node *)body,&candidate_scope);
            /* A closed, total global aggregate has at most one result row,
             * including HAVING. Its ordinary InitPlan cannot expose a scalar
             * cardinality or expression error before the row's input gate. */
            if(independent || (converted!=(Node *)prepared && !IsA(converted,SubLink))){
                Node *condition=(Node *)make_ands_explicit(copyObject(input_conditions));IncrementVarSublevelsUp(condition,-1,1);
                return correlated_condition(having_is_true(condition),converted,(Node *)makeNullConst(exprType(converted),exprTypmod(converted),exprCollation(converted)));
            }
            return node;
        }
    }
    if((exists || link->subLinkType==EXPR_SUBLINK || link->subLinkType==ANY_SUBLINK || link->subLinkType==ALL_SUBLINK) && (sub->limitCount || sub->limitOffset) && contain_vars_of_level((Node *)sub,1)){
        int64 skip,take;bool finite;
        if(!fixed_slice_bounds(sub,&skip,&finite,&take) && (!sub->limitCount || integer_series_fixed_argument(sub->limitCount)) && (!sub->limitOffset || integer_series_fixed_argument(sub->limitOffset))){
            Query *body=copyObject(sub);body->limitCount=NULL;body->limitOffset=NULL;Query *selected=NULL;
            if(global_aggregate){
                CorrelationScope proof={body,conversion->scope,conversion->scope->depth+1};
                if(!body->groupingSets && !body->setOperations && !body->windowClause && !body->hasSubLinks && !body->hasTargetSRFs && !unsafe_grouped_rhs((Node *)body,&proof)){
                    Node *zero=(Node *)makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(0),false,true),*limit=slice_bound_or_null(sub->limitCount);
                    NullTest *unbounded=makeNode(NullTest);unbounded->arg=(Expr *)copyObject(limit);unbounded->nulltesttype=IS_NULL;
                    Node *keep=(Node *)makeBoolExpr(AND_EXPR,list_make2(slice_comparison(slice_offset(sub->limitOffset),zero,"="),makeBoolExpr(OR_EXPR,list_make2(unbounded,slice_comparison(limit,copyObject(zero),">")),-1)),-1);
                    body->havingQual=(Node *)make_and_qual(body->havingQual,keep);selected=body;
                }
            }else selected=correlated_ordered_relation(body,conversion,true,0,false,0,sub->limitOption==LIMIT_OPTION_WITH_TIES,sub);
            if(selected){
                SubLink *prepared=copyObject(link);prepared->subselect=(Node *)selected;Node *value=decorrelate_scalar((Node *)prepared,opaque);
                Oid types[3]={ANYELEMENTOID,INT8OID,INT8OID};Oid guard=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("cspark_slice_bounds")),3,types,false);
                return (Node *)makeFuncExpr(guard,exprType(value),list_make3(value,slice_bound_or_null(sub->limitCount),slice_bound_or_null(sub->limitOffset)),exprCollation(value),InvalidOid,COERCE_EXPLICIT_CALL);
            }
        }
    }
    if((exists || link->subLinkType==EXPR_SUBLINK || link->subLinkType==ANY_SUBLINK || link->subLinkType==ALL_SUBLINK) && global_aggregate && (sub->limitCount || sub->limitOffset) && contain_vars_of_level((Node *)sub,1)){
        Query *selected=correlated_global_slice(sub,conversion);
        if(selected){link=copyObject(link);link->subselect=(Node *)selected;sub=selected;}
    }
    if((link->subLinkType==EXPR_SUBLINK || link->subLinkType==ANY_SUBLINK || link->subLinkType==ALL_SUBLINK) && (sub->limitCount || sub->limitOffset) && contain_vars_of_level((Node *)sub,1)){
        Query *selected=correlated_slice_relation(sub,conversion);
        if(selected){link=copyObject(link);link->subselect=(Node *)selected;sub=selected;grouped=false;global_aggregate=false;global_exists=false;}
    }
    if((link->subLinkType==ANY_SUBLINK || link->subLinkType==ALL_SUBLINK) && sub->hasDistinctOn && contain_vars_of_level((Node *)sub,1)){
        Query *selected=correlated_distinct_relation(sub,conversion);
        if(!selected)return node;
        link=copyObject(link);link->subselect=(Node *)selected;sub=selected;
    }
    if(link->subLinkType==EXPR_SUBLINK && sub->hasDistinctOn && sub->groupClause){
        Query *selected=correlated_distinct_relation(sub,conversion);
        if(!selected)return node;
        link=copyObject(link);link->subselect=(Node *)selected;sub=selected;
        grouped=false;global_aggregate=false;global_exists=false;
    }
    Node *quantified=decorrelate_quantified(link,conversion);if(quantified)return decorrelate_scalar(quantified,opaque);
    if((!exists && link->subLinkType!=EXPR_SUBLINK) || !contain_vars_of_level((Node *)sub,1))return node;
    if(!exists && sub->hasAggs){
        Node *state=NULL;Query *prepared=nested_aggregate_relation(sub,&state,conversion->scope,conversion->sort_demands);
        if(prepared){link=copyObject(link);link->subselect=(Node *)prepared;sub=prepared;nested_error=state;}
    }
    if(!exists && !grouped && !sub->hasAggs && !sub->havingQual){
        TargetEntry *target=NULL;bool single=true;
        foreach(cell,sub->targetList){TargetEntry *entry=lfirst(cell);if(!entry->resjunk){if(target)single=false;target=entry;}}
        if(single && target){
            NestedScalarLift rewrite={sub,nested_error_code(0),false,NULL};Node *candidate=lift_nested_scalar((Node *)target->expr,&rewrite);
            if(rewrite.found){link=copyObject(link);sub=(Query *)link->subselect;target=get_tle_by_resno(sub->targetList,target->resno);target->expr=(Expr *)candidate;
                nested_error=rewrite.error;
            }
        }
    }
    if(conversion->require_pure_rhs){
        /* Removing the last HAVING must not bypass its producer proof. Only
         * total candidates and lifted error states can run before the outer
         * row's input gate without exposing an unrequested failure. */
        CorrelationScope proof={sub,conversion->scope,conversion->scope->depth+1};
        if(unsafe_grouped_rhs((Node *)sub,&proof) || (nested_error && unsafe_grouped_rhs(nested_error,&proof)))return node;
    }
    /* Keep the original relation tree/permission metadata for LIMIT 0.
     * Only an undemanded pure WHERE correlation is removed; the retained
     * empty subquery still travels through normal validation and planning. */
    if(exists && sub->limitCount && !sub->limitOffset && !sub->hasAggs && !sub->groupClause && !sub->havingQual){
        Query *proof=copyObject(sub);proof->limitCount=NULL;
        CorrelationScope right={proof,conversion->scope,conversion->scope->depth+1};
        if(!unsafe_grouped_rhs((Node *)proof,&right)){
            Node *folded=eval_const_expressions(NULL,sub->limitCount);proof->jointree->quals=NULL;
            if(IsA(folded,Const) && ((Const *)folded)->consttype==INT8OID && !((Const *)folded)->constisnull &&
               DatumGetInt64(((Const *)folded)->constvalue)==0 && !contain_vars_of_level((Node *)proof,1)){
                link=copyObject(link);sub=(Query *)link->subselect;
                sub->jointree->quals=(Node *)makeBoolConst(false,false);
                sub->targetList=list_make1(makeTargetEntry((Expr *)makeConst(INT4OID,-1,InvalidOid,4,Int32GetDatum(1),false,true),1,NULL,false));
                sub->sortClause=NIL;sub->distinctClause=NIL;sub->hasDistinctOn=false;
                return (Node *)link;
            }
        }
    }
    /* For a pure equality-correlated relation, OFFSET k preserves existence
     * exactly when COUNT(*) > k. Reuse owned grouped aggregation/HAVING. */
    if(exists && sub->limitOffset && !sub->hasAggs && !sub->groupClause && !sub->havingQual && !sub->distinctClause){
        Query *proof=copyObject(sub);proof->limitCount=NULL;proof->limitOffset=NULL;
        CorrelationScope right={proof,conversion->scope,conversion->scope->depth+1};
        if(!unsafe_grouped_rhs((Node *)proof,&right)){
            Node *folded=eval_const_expressions(NULL,sub->limitOffset);
            Node *bound=sub->limitCount?eval_const_expressions(NULL,sub->limitCount):NULL;
            bool positive=!bound || (IsA(bound,Const) && ((Const *)bound)->consttype==INT8OID &&
                (((Const *)bound)->constisnull || DatumGetInt64(((Const *)bound)->constvalue)>0));
            if(positive && IsA(folded,Const) && ((Const *)folded)->consttype==INT8OID){
                Const *offset=(Const *)folded;int64 skip=offset->constisnull?0:DatumGetInt64(offset->constvalue);
                if(skip>=0){
                    link=copyObject(link);sub=(Query *)link->subselect;sub->limitCount=NULL;sub->limitOffset=NULL;
                    if(skip>0){
                        Aggref *count=makeNode(Aggref);Oid gt;
                        count->aggfnoid=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("count")),0,NULL,false);
                        count->aggtype=INT8OID;count->aggstar=true;count->aggkind='n';count->aggsplit=AGGSPLIT_SIMPLE;
                        count->aggno=-1;count->aggtransno=-1;count->location=-1;
                        get_sort_group_operators(INT8OID,false,false,true,NULL,NULL,&gt,NULL);
                        OpExpr *having=(OpExpr *)make_opclause(gt,BOOLOID,false,(Expr *)count,
                            (Expr *)makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(skip),false,true),InvalidOid,InvalidOid);
                        having->opfuncid=get_opcode(gt);sub->havingQual=(Node *)having;sub->hasAggs=true;
                        sub->targetList=NIL;sub->sortClause=NIL;global_aggregate=true;global_exists=true;
                    }
                }
            }
        }
    }
    /* Match PG17 simplify_EXISTS_query's positive/NULL constant LIMIT
     * rule. Prove the relation pure before exposing all RHS rows to a mark;
     * an ordinary early-stop LIMIT must not expose previously unseen errors. */
    if(exists && sub->limitCount && !sub->limitOffset && !sub->hasAggs && !sub->groupClause && !sub->havingQual){
        Query *proof=copyObject(sub);proof->limitCount=NULL;proof->targetList=NIL;proof->sortClause=NIL;
        CorrelationScope right={proof,conversion->scope,conversion->scope->depth+1};
        if(!unsafe_grouped_rhs((Node *)proof,&right)){
            Node *folded=eval_const_expressions(NULL,sub->limitCount);
            if(IsA(folded,Const)){
                Const *limit=(Const *)folded;
                if(limit->consttype==INT8OID && (limit->constisnull || DatumGetInt64(limit->constvalue)>0)){
                    link=copyObject(link);sub=(Query *)link->subselect;sub->limitCount=NULL;
                }
            }
        }
    }
    /* DISTINCT ON the sole output expression has the same scalar row set
     * as DISTINCT: ordering can only choose an identical output value. */
    if(!exists && sub->hasDistinctOn && !sub->hasAggs && !sub->groupClause && !sub->havingQual){
        TargetEntry *output=NULL;bool equivalent=true;ListCell *key_cell,*entry_cell;
        foreach(entry_cell,sub->targetList){TargetEntry *entry=lfirst(entry_cell);if(!entry->resjunk){if(output){equivalent=false;break;}output=entry;}}
        if(!output)equivalent=false;
        foreach(key_cell,sub->distinctClause){SortGroupClause *key=lfirst(key_cell);bool matched=false;
            foreach(entry_cell,sub->targetList){TargetEntry *entry=lfirst(entry_cell);
                if(entry->ressortgroupref==key->tleSortGroupRef && output && equal(entry->expr,output->expr)){matched=true;break;}
            }
            if(!matched){equivalent=false;break;}
        }
        if(equivalent){link=copyObject(link);sub=(Query *)link->subselect;sub->hasDistinctOn=false;}else {Query *selected=correlated_distinct_relation(sub,conversion);if(selected){link=copyObject(link);link->subselect=(Node *)selected;sub=selected;}}
    }
    if(!outer->jointree->fromlist || sub->setOperations || sub->groupingSets || sub->windowClause || sub->limitCount || sub->limitOffset || (!exists && sub->distinctClause && (sub->hasDistinctOn || sub->hasAggs || sub->groupClause || sub->havingQual)) || sub->hasSubLinks || sub->hasTargetSRFs || volatile_computation((Node *)sub))return node;
    /* PG17 simplify_EXISTS_query likewise discards DISTINCT: duplicates
     * cannot change existence. Keep aggregate/HAVING cases separate, since
     * those still need the owned grouped decorrelation proof. */
    if(exists && sub->distinctClause){
        if(sub->hasAggs || sub->groupClause || sub->havingQual)return node;
        link=copyObject(link);sub=(Query *)link->subselect;
        sub->distinctClause=NIL;sub->hasDistinctOn=false;
    }
    if(exists){Node *comparison=decorrelate_comparison_exists(link,conversion,false);if(comparison)return comparison;
        Node *boolean=decorrelate_boolean_exists(link,conversion);if(boolean)return boolean;}
    plain_scalar=!exists && !sub->hasAggs && !grouped && !sub->havingQual;
    distinct_scalar=plain_scalar && sub->distinctClause!=NIL;
    sub=copyObject(sub);CorrelationScope right={sub,conversion->scope,conversion->scope->depth+1};clauses=make_ands_implicit(canonicalize_qual((Expr *)sub->jointree->quals,false));
    foreach(cell,clauses){Node *clause=lfirst(cell);
        if(contain_vars_of_level(clause,1)){
            OpExpr *op;Node *a,*b;
            if(!IsA(clause,OpExpr))return node;op=(OpExpr *)clause;
            if(list_length(op->args)!=2 || strcmp(get_opname(op->opno),"="))return node;
            if((grouped || global_exists || sub->havingQual) && get_func_namespace(get_opcode(op->opno))!=PG_CATALOG_NAMESPACE)return node;
            a=linitial(op->args);b=lsecond(op->args);
            if(!IsA(a,Var) || !IsA(b,Var)){
                if(get_func_namespace(get_opcode(op->opno))!=PG_CATALOG_NAMESPACE)return node;
                unsigned left=correlation_operand_side(a),right=correlation_operand_side(b);
                if(left==2 && right<=1){Node *swap=a;a=b;b=swap;}
                else if(!(left<=1 && right==2))return node;
                if(conversion->after_group && outer->groupingSets && !strict_correlation_key(b))return node;
                if(unsafe_grouped_rhs(a,conversion->scope) || unsafe_grouped_rhs(b,conversion->scope))return node;
                expression_keys=true;
            }else{
                if(((Var *)a)->varlevelsup==1 && ((Var *)b)->varlevelsup==0){Node *swap=a;a=b;b=swap;}
                if(((Var *)a)->varlevelsup!=0 || ((Var *)b)->varlevelsup!=1)return node;
            }
            locals=lappend(locals,copyObject(a));b=copyObject(b);IncrementVarSublevelsUp(b,-1,0);outers=lappend(outers,b);
        }else remaining=lappend(remaining,clause);
    }
    if(!locals){
        Node *residual=(Node *)make_ands_explicit(remaining);
        /* Canonical FALSE can remove the correlation equality. A checked
         * non-aggregate empty producer never consumes its generated state;
         * retain its Query/RTEs so permission and shape checks still run. */
        if(nested_error && !grouped && !sub->hasAggs && IsA(residual,Const) && ((Const *)residual)->consttype==BOOLOID && !((Const *)residual)->constisnull && !DatumGetBool(((Const *)residual)->constvalue) && bounded_error_state(nested_error,sub,3)){
            sub->jointree->quals=residual;
            if(!contain_vars_of_level((Node *)sub,1) && !unsafe_grouped_rhs((Node *)sub,&right) && !unsafe_grouped_rhs(nested_error,&right))return (Node *)link;
        }
        return node;
    }
    sub->jointree->quals=(Node *)make_ands_explicit(remaining);
    if(contain_vars_of_level((Node *)sub,1))return node;
    if(plain_scalar && unsafe_grouped_rhs((Node *)sub,&right))return node;
    if(nested_error && (!bounded_error_state(nested_error,sub,3) || unsafe_grouped_rhs(nested_error,&right)))return node;
    if(expression_keys && unsafe_grouped_rhs((Node *)sub,&right))return node;
    if(grouped && !grouped_correlation_keys(sub,locals,&right))return node;
    if(sub->cteList && unsafe_grouped_rhs((Node *)sub,&right))return node;
    if(!grouped && (sub->havingQual || global_exists)){
        if(unsafe_grouped_rhs((Node *)sub,&right))return node;
        having=sub->havingQual;empty_having=having?empty_aggregate_value(copyObject(having),NULL):(Node *)makeBoolConst(true,false);
        sub->havingQual=NULL;
    }
    if(grouped && nested_error && sub->havingQual){
        /* The scalar domain contains at most one fixed-key group. Carry
         * HAVING separately so filtering that group cannot hide its inputs'
         * errors; an empty grouped domain still has no result row. */
        having=sub->havingQual;empty_having=(Node *)makeBoolConst(false,false);sub->havingQual=NULL;
    }
    if(conversion->after_group && (!fixed_outer_group_keys(outer,outers,&group_refs) || unsafe_grouped_rhs((Node *)sub,&right)))return node;
    if(plain_scalar && nested_error && !bounded_error_state(nested_error,sub,1)){
        Query *numbered=nested_error_relation(sub,&locals,&nested_error,sort_demand,&nested_ordinal);if(!numbered)return node;sub=numbered;right.query=sub;ordered_error=true;
    }
    if(!exists){foreach(cell,sub->targetList){TargetEntry *entry=lfirst(cell);if(!entry->resjunk){if(value)return node;value=entry;}}
        if(!value)return node;
        if(plain_scalar){
            cardinality_value=(Node *)copyObject(value->expr);sub->distinctClause=NIL;
            Oid type=exprType((Node *)value->expr),minimum=scalar_candidate_aggregate(type);
            if(!OidIsValid(minimum))return node;
            Aggref *aggregate=makeNode(Aggref);aggregate->aggfnoid=minimum;aggregate->aggtype=type;
            aggregate->aggcollid=exprCollation((Node *)value->expr);aggregate->inputcollid=aggregate->aggcollid;
            aggregate->aggargtypes=list_make1_oid(type);aggregate->args=list_make1(makeTargetEntry(value->expr,1,NULL,false));
            aggregate->aggkind='n';aggregate->aggsplit=AGGSPLIT_SIMPLE;aggregate->aggno=-1;aggregate->aggtransno=-1;aggregate->location=-1;
            value->expr=(Expr *)aggregate;sub->hasAggs=true;
        }
        sub->targetList=list_make1(value);value->resno=1;value->resjunk=false;value->resname=pstrdup("__scalar_value");
    }else sub->targetList=NIL;
    if(conversion->after_group){Oid type=exists?BOOLOID:exprType((Node *)value->expr);
        group_function=scalar_candidate_aggregate(type);
        if(!OidIsValid(group_function))return node;
    }
    sub->sortClause=NIL;sub->groupClause=NIL;
    foreach(cell,locals){Node *key=lfirst(cell);int slot=list_length(sub->targetList)+1;TargetEntry *entry=makeTargetEntry((Expr *)key,slot,psprintf("__correlation_%d",slot),false);SortGroupClause *group=makeNode(SortGroupClause);Oid lt,eq,gt;
        entry->ressortgroupref=slot;get_sort_group_operators(exprType(key),true,true,false,&lt,&eq,&gt,&group->hashable);group->tleSortGroupRef=slot;group->eqop=eq;group->sortop=lt;
        sub->targetList=lappend(sub->targetList,entry);sub->groupClause=lappend(sub->groupClause,group);
    }
    present_slot=list_length(sub->targetList)+1;sub->targetList=lappend(sub->targetList,makeTargetEntry((Expr *)makeBoolConst(true,false),present_slot,pstrdup("__present"),false));
    if(plain_scalar){
        Node *count=(Node *)scalar_count(NULL,false);
        if(distinct_scalar){
            Node *unique=(Node *)scalar_count(cardinality_value,true);
            Node *has_null=scalar_count_greater(count,(Node *)scalar_count(cardinality_value,false));
            Node *zero=(Node *)makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(0),false,true);
            Node *one=(Node *)makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(1),false,true);
            Node *two=(Node *)makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(2),false,true);
            count=correlated_condition(has_null,correlated_condition(scalar_count_greater(copyObject(unique),zero),two,one),unique);
        }
        count_slot=list_length(sub->targetList)+1;sub->targetList=lappend(sub->targetList,makeTargetEntry((Expr *)count,count_slot,pstrdup("__scalar_cardinality"),false));
        if(nested_error){
            Oid type=INT8OID;Aggref *maximum=scalar_count(copyObject(nested_error),false);
            maximum->aggfnoid=LookupFuncName(list_make2(makeString("pg_catalog"),makeString(ordered_error?"min":"max")),1,&type,false);maximum->aggargtypes=list_make1_oid(type);
            Node *code=correlated_condition(scalar_count_greater(copyObject(count),nested_error_code(1)),nested_error_code(1),nested_error_code(0));
            if(nested_ordinal){
                Node *first[3];
                for(int category=1;category<=3;++category){
                    Node *selected=correlated_condition(slice_comparison(copyObject(nested_error),nested_error_code(category),"="),copyObject(nested_ordinal),(Node *)makeNullConst(INT8OID,-1,InvalidOid));
                    Aggref *minimum=scalar_count(selected,false);minimum->aggfnoid=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("min")),1,&type,false);minimum->aggargtypes=list_make1_oid(type);first[category-1]=(Node *)minimum;
                }
                for(int category=0;category<3;++category){
                    NullTest *present=makeNode(NullTest);present->arg=(Expr *)copyObject(first[category]);present->nulltesttype=IS_NOT_NULL;List *conditions=list_make1(present);
                    for(int other=0;other<3;++other)if(other!=category){
                        NullTest *missing=makeNode(NullTest);missing->arg=(Expr *)copyObject(first[other]);missing->nulltesttype=IS_NULL;
                        conditions=lappend(conditions,make_orclause(list_make2(missing,slice_comparison(copyObject(first[category]),copyObject(first[other]),"<"))));
                    }
                    code=correlated_condition((Node *)make_ands_explicit(conditions),nested_error_code(category+1),code);
                }
            }else if(ordered_error){
                for(int category=1;category<=3;++category){
                    Node *matched=(Node *)make_orclause(list_make2(slice_comparison(copyObject((Node *)maximum),nested_error_code(category),"="),slice_comparison(copyObject((Node *)maximum),nested_error_code(category+4),"=")));
                    code=correlated_condition(matched,nested_error_code(category),code);
                }
            }else code=correlated_condition(nested_error_present((Node *)maximum),nested_error_code(1),code);
            error_slot=list_length(sub->targetList)+1;sub->targetList=lappend(sub->targetList,makeTargetEntry((Expr *)code,error_slot,pstrdup("__scalar_error"),false));
        }
    }
    if(nested_error && !plain_scalar){error_slot=list_length(sub->targetList)+1;sub->targetList=lappend(sub->targetList,makeTargetEntry((Expr *)copyObject(nested_error),error_slot,pstrdup("__scalar_error"),false));}
    if(having){having_slot=list_length(sub->targetList)+1;sub->targetList=lappend(sub->targetList,makeTargetEntry((Expr *)having,having_slot,pstrdup("__having"),false));}
    rte=makeNode(RangeTblEntry);rte->rtekind=RTE_SUBQUERY;rte->subquery=sub;rte->inFromCl=true;
    foreach(cell,sub->targetList)names=lappend(names,makeString(pstrdup(((TargetEntry *)lfirst(cell))->resname)));
    rte->eref=makeAlias(psprintf("__correlated_%d",list_length(outer->rtable)+1),names);outer->rtable=lappend(outer->rtable,rte);relation=list_length(outer->rtable);
    result_slot=exists?present_slot:1;
    {int slot=exists?1:2;forboth(cell,locals,other,outers){Node *key=lfirst(cell);Var *right=makeVar(relation,slot++,exprType(key),exprTypmod(key),exprCollation(key),0);
        Oid eq;get_sort_group_operators(exprType(key),false,true,false,NULL,&eq,NULL,NULL);
        {Expr *condition=make_opclause(eq,BOOLOID,false,(Expr *)lfirst(other),(Expr *)right,InvalidOid,exprCollation(key));((OpExpr *)condition)->opfuncid=get_opcode(eq);
        quals=(Node *)makeBoolExpr(AND_EXPR,list_make2(quals?quals:(Node *)makeBoolConst(true,false),condition),-1);}
    }}
    ref=makeNode(RangeTblRef);ref->rtindex=relation;left=linitial(outer->jointree->fromlist);
    for_each_from(cell,outer->jointree->fromlist,1)left=append_semantic_join(outer,left,lfirst(cell),JOIN_INNER,NULL);
    left=append_semantic_join(outer,left,(Node *)ref,JOIN_LEFT,quals);outer->jointree->fromlist=list_make1(left);
    if(conversion->after_group){GroupCorrelationCheck *check=palloc(sizeof(*check));check->query=outer;check->keys=copyObject(outer_correlation_fields(outers));
        *conversion->group_checks=lappend(*conversion->group_checks,check);
    }
    if(exists){NullTest *present=makeNode(NullTest);present->arg=(Expr *)makeVar(relation,result_slot,BOOLOID,-1,InvalidOid,0);((Var *)present->arg)->varnullingrels=bms_make_singleton(((JoinExpr *)left)->rtindex);present->nulltesttype=IS_NOT_NULL;
        Node *result=(Node *)present,*missing=(Node *)makeBoolConst(false,false);
        if(global_exists){missing=having_is_true(empty_having);Node *matched=(Node *)makeBoolConst(true,false);
            if(having){Var *condition=makeVar(relation,having_slot,BOOLOID,-1,InvalidOid,0);condition->varnullingrels=bms_make_singleton(((JoinExpr *)left)->rtindex);matched=having_is_true((Node *)condition);}
            result=correlated_condition((Node *)present,matched,missing);
        }
        return conversion->after_group?group_constant_result(outer,result,missing,outers,group_refs,group_function):result;
    }
    {CaseExpr *result=makeNode(CaseExpr);CaseWhen *when=makeNode(CaseWhen);NullTest *missing=makeNode(NullTest);
        result->casetype=exprType((Node *)value->expr);result->casecollid=exprCollation((Node *)value->expr);
        missing->arg=(Expr *)makeVar(relation,present_slot,BOOLOID,-1,InvalidOid,0);((Var *)missing->arg)->varnullingrels=bms_make_singleton(((JoinExpr *)left)->rtindex);missing->nulltesttype=IS_NULL;
        when->expr=(Expr *)missing;when->result=grouped?(Expr *)makeNullConst(result->casetype,exprTypmod((Node *)value->expr),result->casecollid):(Expr *)empty_aggregate_value((Node *)value->expr,NULL);result->args=list_make1(when);
        result->defresult=(Expr *)makeVar(relation,1,result->casetype,exprTypmod((Node *)value->expr),result->casecollid,0);((Var *)result->defresult)->varnullingrels=bms_make_singleton(((JoinExpr *)left)->rtindex);
        if(having){Var *condition=makeVar(relation,having_slot,BOOLOID,-1,InvalidOid,0);condition->varnullingrels=bms_make_singleton(((JoinExpr *)left)->rtindex);
            Node *null= (Node *)makeNullConst(result->casetype,exprTypmod((Node *)value->expr),result->casecollid);
            when->result=(Expr *)correlated_condition(copyObject(empty_having),(Node *)when->result,copyObject(null));
            result->defresult=(Expr *)correlated_condition((Node *)condition,(Node *)result->defresult,copyObject(null));
        }
        if(plain_scalar){
            Var *count=makeVar(relation,count_slot,INT8OID,-1,InvalidOid,0);count->varnullingrels=bms_make_singleton(((JoinExpr *)left)->rtindex);
            CoalesceExpr *rows=makeNode(CoalesceExpr);rows->coalescetype=INT8OID;rows->location=-1;
            rows->args=list_make2(count,makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(0),false,true));
            Oid types[2]={ANYELEMENTOID,INT8OID};Oid function=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("cspark_scalar_value")),2,types,false);
            Node *guard_value=(Node *)result,*guard_count=(Node *)rows;
            if(conversion->after_group){
                Oid count_type=INT8OID;Oid minimum=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("min")),1,&count_type,false);
                guard_value=group_constant_result(outer,guard_value,(Node *)copyObject(when->result),outers,group_refs,group_function);
                guard_count=group_constant_result(outer,guard_count,(Node *)makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(0),false,true),outers,group_refs,minimum);
                CoalesceExpr *group_rows=makeNode(CoalesceExpr);group_rows->coalescetype=INT8OID;group_rows->location=-1;
                group_rows->args=list_make2(guard_count,makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(0),false,true));guard_count=(Node *)group_rows;
            }
            if(error_slot){
                Var *state=makeVar(relation,error_slot,INT8OID,-1,InvalidOid,0);state->varnullingrels=bms_make_singleton(((JoinExpr *)left)->rtindex);
                Node *code=(Node *)state;
                if(conversion->after_group){Oid type=INT8OID;Oid maximum=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("max")),1,&type,false);code=group_constant_result(outer,code,nested_error_code(0),outers,group_refs,maximum);}
                CoalesceExpr *safe=makeNode(CoalesceExpr);safe->coalescetype=INT8OID;safe->args=list_make2(code,nested_error_code(0));safe->location=-1;
                function=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("cspark_deferred_error")),2,types,false);
                return (Node *)makeFuncExpr(function,result->casetype,list_make2(guard_value,safe),result->casecollid,InvalidOid,COERCE_EXPLICIT_CALL);
            }
            return (Node *)makeFuncExpr(function,result->casetype,list_make2(guard_value,guard_count),result->casecollid,InvalidOid,COERCE_EXPLICIT_CALL);
        }
        if(error_slot){
            Var *state=makeVar(relation,error_slot,INT8OID,-1,InvalidOid,0);state->varnullingrels=bms_make_singleton(((JoinExpr *)left)->rtindex);Node *code=(Node *)state,*candidate=(Node *)result;
            if(conversion->after_group){Oid type=INT8OID;Oid maximum=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("max")),1,&type,false);code=group_constant_result(outer,code,nested_error_code(0),outers,group_refs,maximum);candidate=group_constant_result(outer,candidate,(Node *)copyObject(when->result),outers,group_refs,group_function);}
            CoalesceExpr *safe=makeNode(CoalesceExpr);safe->coalescetype=INT8OID;safe->args=list_make2(code,nested_error_code(0));safe->location=-1;
            Oid types[2]={ANYELEMENTOID,INT8OID};Oid function=LookupFuncName(list_make2(makeString("pg_catalog"),makeString("cspark_deferred_error")),2,types,false);
            return (Node *)makeFuncExpr(function,result->casetype,list_make2(candidate,safe),result->casecollid,InvalidOid,COERCE_EXPLICIT_CALL);
        }
        return conversion->after_group?group_constant_result(outer,(Node *)result,(Node *)copyObject(when->result),outers,group_refs,group_function):(Node *)result;
    }
}
/* Only admission: joined outer bags remain PG-bound relations, not adapter
 * generated decorrelation joins. Other outer shapes retain the existing path. */
static bool master_scalar_outer(const DecorrelateContext *context) {
    Query *outer=context->outer;ListCell *cell;
    if(list_length(outer->rtable)==1 && linitial_node(RangeTblEntry,outer->rtable)->rtekind==RTE_RELATION)return true;
    if(!context->projection || outer->distinctClause || outer->hasRowSecurity || outer->rowMarks ||
       list_length(outer->jointree->fromlist)!=1 || list_length(outer->rtable)!=3)return false;
    Node *from=linitial(outer->jointree->fromlist);
    if(!IsA(from,JoinExpr))return false;
    JoinExpr *join=(JoinExpr *)from;
    if(join->jointype!=JOIN_INNER || !IsA(join->larg,RangeTblRef) || !IsA(join->rarg,RangeTblRef) || join->usingClause || join->alias)return false;
    unsigned relations=0,joins=0;
    foreach(cell,outer->rtable){RangeTblEntry *entry=lfirst(cell);
        if(entry->rtekind==RTE_RELATION && !entry->lateral)++relations;
        else if(entry->rtekind==RTE_JOIN && entry->jointype==JOIN_INNER)++joins;
        else return false;
    }
    return relations==2 && joins==1 && !unsafe_grouped_rhs(join->quals,context->scope) &&
        !unsafe_grouped_rhs(outer->jointree->quals,context->scope);
}
/* Admission only: preserve the original bound relation and correlation.
 * The master owns the equivalent relational rewrite for the admitted slices. */
static bool master_scalar_value_type(Oid type) {
    return type==INT2OID || type==INT4OID || type==INT8OID || type==TEXTOID || type==BOOLOID;
}
static bool master_scalar_target(Node *node,bool aggregate) {
    if(!aggregate)return IsA(node,Var) && !((Var *)node)->varlevelsup && master_scalar_value_type(exprType(node));
    if(!IsA(node,Aggref))return false;
    Aggref *a=(Aggref *)node;char *name=get_func_name(a->aggfnoid);
    if(a->agglevelsup || a->aggkind!='n' || a->aggsplit!=AGGSPLIT_SIMPLE || a->aggfilter || a->aggorder || a->aggdirectargs ||
       get_func_namespace(a->aggfnoid)!=PG_CATALOG_NAMESPACE || !name)return false;
    if(!strcmp(name,"count")) {
        if(a->aggtype!=INT8OID)return false;
        if(a->aggstar)return !a->args;
        if(list_length(a->args)!=1)return false;
        TargetEntry *argument=linitial_node(TargetEntry,a->args);
        return IsA(argument->expr,Var) && !((Var *)argument->expr)->varlevelsup;
    }
    if((strcmp(name,"min") && strcmp(name,"max")) || a->aggdistinct || a->aggstar || list_length(a->args)!=1)return false;
    TargetEntry *argument=linitial_node(TargetEntry,a->args);
    return IsA(argument->expr,Var) && !((Var *)argument->expr)->varlevelsup && master_scalar_value_type(a->aggtype) && exprType((Node *)argument->expr)==a->aggtype;
}
static bool master_scalar_shape(SubLink *link,const DecorrelateContext *context) {
    if(link->subLinkType!=EXPR_SUBLINK || !IsA(link->subselect,Query) || context->after_group || context->scope->parent)return false;
    Query *q=(Query *)link->subselect,*outer=context->outer;ListCell *cell;bool correlated=false;
    if(!master_scalar_outer(context))return false;
    if(outer->hasAggs || outer->groupClause || outer->havingQual || outer->groupingSets || outer->setOperations || outer->cteList || outer->windowClause || outer->hasTargetSRFs)return false;
    if(q->groupClause || q->havingQual || q->groupingSets || q->windowClause || q->setOperations || q->distinctClause || q->sortClause || q->limitCount || q->limitOffset || q->hasSubLinks || q->hasTargetSRFs || q->cteList || q->hasRowSecurity || q->rowMarks)return false;
    if(list_length(q->rtable)!=1 || list_length(q->jointree->fromlist)!=1 || !IsA(linitial(q->jointree->fromlist),RangeTblRef))return false;
    RangeTblEntry *source=linitial_node(RangeTblEntry,q->rtable);if(source->rtekind!=RTE_RELATION)return false;
    CorrelationScope scope={q,context->scope,context->scope->depth+1};if(unsafe_grouped_rhs((Node *)q,&scope))return false;
    unsigned visible=0;foreach(cell,q->targetList){TargetEntry *t=lfirst(cell);if(!t->resjunk){++visible;if(!master_scalar_target((Node *)t->expr,q->hasAggs))return false;}}
    if(visible!=1)return false;
    foreach(cell,make_ands_implicit((Expr *)q->jointree->quals)){
        Node *clause=lfirst(cell);if(!contain_vars_of_level(clause,1))continue;
        if(!IsA(clause,OpExpr))return false;OpExpr *op=(OpExpr *)clause;
        if(list_length(op->args)!=2 || strcmp(get_opname(op->opno),"=") || !func_strict(get_opcode(op->opno)))return false;
        Node *a=linitial(op->args),*b=lsecond(op->args);if(!IsA(a,Var) || !IsA(b,Var))return false;
        Var *x=(Var *)a,*y=(Var *)b;if(!((x->varlevelsup==0 && y->varlevelsup==1)||(x->varlevelsup==1 && y->varlevelsup==0)) || x->vartype!=y->vartype)return false;
        if(!master_scalar_value_type(x->vartype))return false;
        correlated=true;
    }
    return correlated;
}
static Node *decorrelate_scalar(Node *node,void *opaque) {
    if(node && IsA(node,SubLink) && master_scalar_shape((SubLink *)node,opaque))return node;
    Node *converted=decorrelate_scalar_existing(node,opaque);
    if(converted && IsA(converted,SubLink) && IsA(((SubLink *)converted)->subselect,Query))
        return decorrelate_domain((SubLink *)converted,opaque);
    return converted;
}
static bool contains_scalar_guard(Node *node,void *unused) {
    (void)unused;if(!node)return false;
    if(IsA(node,FuncExpr)){FuncExpr *function=(FuncExpr *)node;char *name=get_func_name(function->funcid);
        if(name && (!strcmp(name,"cspark_scalar_value") || !strcmp(name,"cspark_slice_bounds") || !strcmp(name,"cspark_deferred_error")) && get_func_namespace(function->funcid)==PG_CATALOG_NAMESPACE)return true;
    }
    return expression_tree_walker(node,contains_scalar_guard,NULL);
}
static void decorrelate_query(Query *query,const CorrelationScope *scope,List **group_checks,List *sort_demands) {
    ListCell *cell;DecorrelateContext context={query,query->groupClause!=NIL || query->groupingSets!=NIL,scope,group_checks,sort_demands,false,copyObject(query),true};
    foreach(cell,query->targetList){TargetEntry *target=lfirst(cell);target->expr=(Expr *)decorrelate_scalar((Node *)target->expr,&context);}
    context.projection=false;context.after_group=true;query->havingQual=decorrelate_scalar(query->havingQual,&context);
    context.after_group=false;query->jointree->quals=decorrelate_scalar(query->jointree->quals,&context);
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
typedef struct PrepareQueryContext {const CorrelationScope *scope;List **group_checks;List *sort_demands;} PrepareQueryContext;
/* A row-independent target generator with pure companions uses an owned cross product.
 * Bind it as the existing owned relation, preserving LIMIT/ORDER semantics.
 * Aggregation remains in a seed query; multiple SRFs/windows stay separate. */
static void standalone_target_series(Query *query) {
    if(!query->hasTargetSRFs || !query->jointree || query->hasRecursive || query->hasModifyingCTE ||
       query->hasWindowFuncs ||
       query->hasSubLinks || query->setOperations)return;
    const bool input=query->jointree->fromlist!=NIL;
    const bool grouped_seed=query->hasAggs || query->groupClause || query->groupingSets || query->havingQual;
    if(!input && (query->rtable || query->cteList || (query->jointree->quals && !IsA(query->jointree->quals,Const))))return;
    TargetEntry *target=NULL;ListCell *cell;
    foreach(cell,query->targetList){TargetEntry *entry=lfirst(cell);
        if(cspark_pg_integer_series((Node *)entry->expr)){if(target || entry->resjunk)return;target=entry;}
        else if(expression_returns_set((Node *)entry->expr) || (!input && !grouped_seed && !integer_series_fixed_argument((Node *)entry->expr)))return;
    }
    if(!target)return;
    RangeTblFunction *function=makeNode(RangeTblFunction);function->funcexpr=(Node *)copyObject(target->expr);function->funccolcount=1;
    (void)integer_series_call(function);
    const bool postponed_distinct=query->hasDistinctOn && !target->ressortgroupref;
    if(input || postponed_distinct || grouped_seed){
        FuncExpr *call=(FuncExpr *)function->funcexpr;
        if(list_length(call->args)==3){Node *step=lthird(call->args);
            while(IsA(step,FuncExpr) && list_length(((FuncExpr *)step)->args)==1)step=linitial(((FuncExpr *)step)->args);
            if(!IsA(step,Const))return;Const *fixed=(Const *)step;
            if(!fixed->constisnull){int64 value=fixed->consttype==INT2OID?DatumGetInt16(fixed->constvalue):fixed->consttype==INT4OID?DatumGetInt32(fixed->constvalue):DatumGetInt64(fixed->constvalue);if(!value)return;}
        }
        Query *proof=copyObject(query);proof->limitCount=NULL;proof->limitOffset=NULL;proof->hasTargetSRFs=false;
        foreach(cell,proof->targetList){TargetEntry *entry=lfirst(cell);if(entry->resno==target->resno)entry->expr=(Expr *)makeConst(INT4OID,-1,InvalidOid,4,Int32GetDatum(0),false,true);}
        CorrelationScope scope={proof,NULL,0};if(unsafe_grouped_rhs((Node *)proof,&scope))return;
    }

    if(postponed_distinct || grouped_seed){
        Query *seed=copyObject(query);List *names=NIL;seed->hasTargetSRFs=false;seed->limitCount=NULL;seed->limitOffset=NULL;
        if(!postponed_distinct){seed->distinctClause=NIL;seed->hasDistinctOn=false;seed->sortClause=NIL;}
        foreach(cell,seed->targetList){TargetEntry *entry=lfirst(cell);
            if(entry->resno==target->resno)entry->expr=(Expr *)makeNullConst(exprType(function->funcexpr),-1,InvalidOid);
            entry->resjunk=false;entry->resname=psprintf("__series_seed_%d",entry->resno);names=lappend(names,makeString(pstrdup(entry->resname)));
        }
        RangeTblEntry *source=makeNode(RangeTblEntry);source->rtekind=RTE_SUBQUERY;source->subquery=seed;source->inFromCl=true;source->eref=makeAlias("__series_seed",names);
        query->rtable=list_make1(source);query->rteperminfos=NIL;RangeTblRef *ref=makeNode(RangeTblRef);ref->rtindex=1;
        query->jointree=makeFromExpr(list_make1(ref),NULL);query->cteList=NIL;
        if(postponed_distinct){query->distinctClause=NIL;query->hasDistinctOn=false;}
        query->hasAggs=false;query->groupClause=NIL;query->groupingSets=NIL;query->havingQual=NULL;
        foreach(cell,query->targetList){TargetEntry *entry=lfirst(cell);if(entry==target)continue;
            Node *value=(Node *)entry->expr;entry->expr=(Expr *)makeVar(1,entry->resno,exprType(value),exprTypmod(value),exprCollation(value),0);
        }
    }
    RangeTblEntry *rte=makeNode(RangeTblEntry);rte->rtekind=RTE_FUNCTION;rte->functions=list_make1(function);rte->inFromCl=true;
    rte->eref=makeAlias("__target_series",list_make1(makeString("value")));query->rtable=lappend(query->rtable,rte);
    RangeTblRef *source=makeNode(RangeTblRef);source->rtindex=list_length(query->rtable);query->jointree->fromlist=lappend(query->jointree->fromlist,source);
    target->expr=(Expr *)makeVar(source->rtindex,1,exprType(function->funcexpr),-1,InvalidOid,0);query->hasTargetSRFs=false;
}
static bool query_has_sublink(Node *node,void *unused) {
    (void)unused;if(!node || IsA(node,Query))return false;
    if(IsA(node,SubLink))return true;
    return expression_tree_walker(node,query_has_sublink,NULL);
}
/* Normalize original derived projections in a separate phase, before CTE
 * references become subqueries or any internal guard is introduced. */
static bool prepare_derived_projections(Node *node,void *unused) {
    (void)unused;if(!node)return false;check_stack_depth();
    if(IsA(node,Query)){
        Query *query=(Query *)node;
        if(query->commandType!=CMD_SELECT || !query->jointree || query->hasRecursive || query->hasModifyingCTE)return false;
        while(list_length(query->jointree->fromlist)==1 && IsA(linitial(query->jointree->fromlist),RangeTblRef)){
            int index=((RangeTblRef *)linitial(query->jointree->fromlist))->rtindex;
            if(!inline_control_projection(query,index))break;
        }
        return query_tree_walker(query,prepare_derived_projections,NULL,0);
    }
    return expression_tree_walker(node,prepare_derived_projections,NULL);
}
static bool prepare_query(Node *node,void *opaque) {
    if(!node)return false;check_stack_depth();
    if(IsA(node,Query)){Query *query=(Query *)node;PrepareQueryContext *conversion=opaque;
        CorrelationScope frame={query,conversion->scope,conversion->scope?conversion->scope->depth+1:0};PrepareQueryContext child={&frame,conversion->group_checks,conversion->sort_demands};
        standalone_target_series(query);
        inline_safe_ctes(query);
        move_grouped_local_having(query,&frame);
        stamp_aggregate_producer(query,&frame);
        // Prepare each lexical child before deciding whether its containing
        // scalar producer still has unresolved sublinks. Preserve guards for
        // genuinely fallible/multirow children; pure aggregate children can
        // reuse the ordinary grouped decorrelation contract.
        query_tree_walker(query,prepare_query,&child,0);
        query->hasSubLinks=query_tree_walker(query,query_has_sublink,NULL,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES);
        decorrelate_query(query,&frame,conversion->group_checks,conversion->sort_demands);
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
    {uint64 prepare_started=cspark_pg_phase_clock();List *group_checks=NIL;QueryScope *scope;PrepareQueryContext preparation={NULL,&group_checks,NIL};
    prepare_derived_projections((Node *)query,NULL);
    preparation.sort_demands=capture_sort_demands(query);
    prepare_query((Node *)query,&preparation);restore_sort_labels((Node *)query,preparation.sort_demands);scope=query_scope(query,NULL,0);
    cspark_pg_phase_record("query_convert_prepare",prepare_started);
    convert_scope(pstate,scope,query_explicit_integer_casts(pstate),group_checks);}

    cspark_pg_phase_record("query_convert",phase_started);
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
PlannedStmt *cspark_pg_plan_business(Query *q,const char *text,int options,ParamListInfo params,planner_hook_type old_planner) {
    PlanContext context;PlannedStmt *planned;ListCell *cell;StringInfoData ordering;uint64 phase_started;
    if(!cspark_pg_business(q)){
        cspark_pg_local_guard((Node *)q,NULL);
        return old_planner?old_planner(q,text,options,params):standard_planner(q,text,options,params);
    }
    if(!q->externalFunctionChecksSet)cspark_pg_unsupported("business query lacks original function permission metadata");
    check_function_permissions(q->externalFunctionChecks);
    if(q->commandType==CMD_INSERT)return plan_insert(q,text,options,params,old_planner);
    if(q->commandType!=CMD_SELECT || q->hasModifyingCTE ||
        q->rowMarks || q->resultRelation || list_length(q->rtable)>256)cspark_pg_unsupported("unsupported business query shape");
    phase_started=cspark_pg_phase_clock();
    if(XactIsoLevel!=XACT_READ_COMMITTED)cspark_pg_unsupported("business reads currently use statement-scoped fixed contexts at READ COMMITTED only");
    if(IsTransactionBlock() && !XactReadOnly)ereport(ERROR,(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),errmsg("cspark business queries require autocommit or BEGIN READ ONLY; PG local transactions do not enlist business data")));
    ExecCheckPermissions(q->rtable,q->rteperminfos,true);
    if(contains_sort_binding((Node *)q,NULL)){SortBindContext binding={params,text,options,NIL};q=(Query *)bind_sort_demand((Node *)q,&binding);}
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
typedef struct GraphBuild {
    PlanContext *context;
    CsparkPgOperator *nodes;
    uint32 count,result_fields;
    CsparkPgField *result_schema;
    CsparkPgOperator ordering;
    bool order_applied,preserve_subquery_order;
    PlannedStmt *planned;
    bool *marks,*true_marks;
    uint32 *ctes;
    bool *cte_building;
} GraphBuild;
static bool empty_null_any(SubPlan *sub,PlanContext *context) {
    Plan *rhs;
    /* PG folds NULL = RHS into a NULL testexpr and may wrap the empty
     * subplan in Material. That wrapper adds no evaluation or rows. */
    if(!context->build || (sub->subLinkType!=ANY_SUBLINK && sub->subLinkType!=ALL_SUBLINK) || sub->parParam || sub->args ||
       sub->plan_id<=0 || sub->plan_id>list_length(context->build->planned->subplans) ||
       !sub->testexpr || !IsA(sub->testexpr,Const) || ((Const *)sub->testexpr)->consttype!=BOOLOID ||
       !((Const *)sub->testexpr)->constisnull)return false;
    rhs=list_nth(context->build->planned->subplans,sub->plan_id-1);
    for(int depth=0;rhs && IsA(rhs,Material) && depth<128;++depth)rhs=outerPlan(rhs);
    return empty_result(rhs);
}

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
    input=palloc(sizeof(uint32));input[0]=child;op.kind=CSPARK_PG_OP_SORT;op.children=1;op.child_ids=input;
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
static uint64 graph_bound(Node *node,PlanContext *context,bool *present) {
    CsparkPgExpr *e;int64 value;
    *present=false;if(!node)return 0;e=owned_expr(node,NULL,context,0);if(e->kind==CSPARK_PG_NULL)return 0;
    if(e->kind!=CSPARK_PG_INTEGER)cspark_pg_unsupported("LIMIT/OFFSET requires an integer constant or external parameter");
    value=pg_strtoint64(e->value);if(value<0)cspark_pg_unsupported("negative LIMIT/OFFSET");*present=true;return value;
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
    memset(&op,0,sizeof(op));op.kind=CSPARK_PG_OP_SORT;op.children=1;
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

/* PG Unique keeps the first complete row in each key domain. Grouping all
 * outputs is equivalent only when every output is a key. Otherwise preserve
 * the PG input ordering using existing ROW_NUMBER -> Filter -> Project. */
static SubgraphResult graph_first_row(Unique *unique,GraphBuild *build,SubgraphResult child,CsparkPgOperator *output) {
    Plan *input=outerPlan(&unique->plan);uint32 width=list_length(input->targetlist),position=0;
    CsparkPgOperator window={0},filter={0};CsparkPgOutput *targets;const CsparkPgExpr **keys;
    CsparkPgExpr *rank=palloc0(sizeof(*rank)),*condition=palloc0(sizeof(*condition)),*slot=palloc0(sizeof(*slot)),*one=palloc0(sizeof(*one));
    const CsparkPgExpr **args=palloc(sizeof(*args)*2);uint32 *edge=palloc(sizeof(*edge));ListCell *cell;
    if(width>=10000)cspark_pg_unsupported("first-row selection requires a private field within the Schema limit");
    window.kind=CSPARK_PG_OP_WINDOW_RANK;window.children=1;edge[0]=child.id;window.child_ids=edge;
    window.window_ref=UINT32_MAX-build->count;window.groups=unique->numCols;keys=palloc(sizeof(*keys)*window.groups);window.group=keys;
    for(uint32 i=0;i<window.groups;++i)keys[i]=child_slot(input,unique->uniqColIdx[i]);
    window.orders=child.orders;window.order=child.order;window.outputs=width+1;
    targets=palloc0(sizeof(*targets)*window.outputs);window.target=targets;
    foreach(cell,input->targetlist){TargetEntry *target=lfirst(cell);
        targets[position].name="first_row_input";targets[position++].expression=child_slot(input,target->resno);
    }
    rank->kind=CSPARK_PG_WINDOW;rank->relation=window.window_ref;rank->value="row_number";
    targets[width].name="first_row_rank";targets[width].expression=rank;
    edge=palloc(sizeof(*edge));edge[0]=graph_append(build,&window);filter.kind=CSPARK_PG_OP_FILTER;filter.children=1;filter.child_ids=edge;
    slot->kind=CSPARK_PG_CHILD_COLUMN;slot->slot=width+1;one->kind=CSPARK_PG_INTEGER;one->value="1";
    condition->kind=CSPARK_PG_COMPARE;condition->type=2;condition->value="=";condition->children=2;condition->args=args;
    args[0]=slot;args[1]=one;filter.predicate=condition;
    edge=palloc(sizeof(*edge));edge[0]=graph_append(build,&filter);output->kind=CSPARK_PG_OP_PROJECT;output->children=1;output->child_ids=edge;
    return output_order(&unique->plan,child,graph_append(build,output));
}

static SubgraphResult graph_plan(Plan *plan,GraphBuild *build,int depth) {
    CsparkPgOperator op;uint32 *children;PlanContext *context=build->context;SubgraphResult left={0,0,NULL};
    if(!plan || depth>=128)cspark_pg_unsupported("missing/deep PG operator");memset(&op,0,sizeof(op));
    children=palloc0(sizeof(uint32)*2);op.child_ids=children;
    {ListCell *cell;foreach(cell,plan->initPlan){SubPlan *sub=lfirst(cell);CsparkPgOperator scalar;uint32 *input;
        if(sub->subLinkType==CTE_SUBLINK){if(sub->parParam || sub->args || sub->plan_id<1 || sub->plan_id>list_length(build->planned->subplans))cspark_pg_unsupported("parameterized CTE producer unsupported");continue;}
        if((sub->subLinkType!=EXPR_SUBLINK && sub->subLinkType!=EXISTS_SUBLINK) || sub->parParam || sub->args || list_length(sub->setParam)!=1 || sub->plan_id<1 || sub->plan_id>list_length(build->planned->subplans))cspark_pg_unsupported("unsupported InitPlan parameter contract");
        memset(&scalar,0,sizeof(scalar));scalar.kind=CSPARK_PG_OP_SCALAR_SUBQUERY;scalar.exec_param=linitial_int(sub->setParam);
        if(sub->subLinkType==EXISTS_SUBLINK){
            scalar.kind=CSPARK_PG_OP_EXISTS_SUBQUERY;scalar.children=1;input=palloc(sizeof(uint32));
            input[0]=graph_plan(list_nth(build->planned->subplans,sub->plan_id-1),build,depth+1).id;scalar.child_ids=input;
            graph_append(build,&scalar);continue;
        }
        {Plan *subplan=list_nth(build->planned->subplans,sub->plan_id-1);CsparkPgOperator visible;CsparkPgOutput *target;ListCell *cell;
            memset(&visible,0,sizeof(visible));visible.kind=CSPARK_PG_OP_PROJECT;visible.children=1;input=palloc(sizeof(uint32));input[0]=graph_plan(subplan,build,depth+1).id;visible.child_ids=input;
            target=palloc0(sizeof(*target));visible.target=target;
            foreach(cell,subplan->targetlist){TargetEntry *entry=lfirst(cell);if(!entry->resjunk){if(visible.outputs)cspark_pg_unsupported("scalar plan output width");visible.outputs=1;target->name="scalar";target->expression=child_slot(subplan,entry->resno);}}
            input=palloc(sizeof(uint32));input[0]=graph_append(build,&visible);scalar.children=1;scalar.child_ids=input;
        }
        graph_append(build,&scalar);
    }}
    if(IsA(plan,CteScan)) {
        CteScan *scan=(CteScan *)plan;Plan *producer=cte_subplan(plan,context);uint32 key=scan->ctePlanId;
        if(build->cte_building[key])cspark_pg_unsupported("cyclic CTE producer graph");
        if(!build->ctes[key]) {
            CsparkPgOperator visible={0},shared={0};ListCell *cell;uint32 *input=palloc(sizeof(uint32));
            build->cte_building[key]=true;input[0]=graph_plan(producer,build,depth+1).id;
            visible.kind=CSPARK_PG_OP_PROJECT;visible.children=1;visible.child_ids=input;
            foreach(cell,producer->targetlist)if(!((TargetEntry *)lfirst(cell))->resjunk)++visible.outputs;
            visible.target=palloc0(sizeof(CsparkPgOutput)*visible.outputs);
            {uint32 index=0;foreach(cell,producer->targetlist){TargetEntry *target=lfirst(cell);if(target->resjunk)continue;
                ((CsparkPgOutput *)visible.target)[index].name=target->resname?target->resname:"cte_field";
                ((CsparkPgOutput *)visible.target)[index++].expression=child_slot(producer,target->resno);
            }}
            input=palloc(sizeof(uint32));input[0]=graph_append(build,&visible);
            shared.kind=CSPARK_PG_OP_SHARED_ROOT;shared.children=1;shared.child_ids=input;
            build->ctes[key]=graph_append(build,&shared);build->cte_building[key]=false;
        }
        children[0]=build->ctes[key];op.children=1;op.kind=CSPARK_PG_OP_PROJECT;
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
    if(IsA(plan,ForeignScan)) {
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
        Agg *agg=(Agg *)plan;const CsparkPgExpr **groups;Plan *child=outerPlan(plan);uint32 i;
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
        if(unique->numCols<list_length(plan->targetlist))return graph_first_row(unique,build,left,&op);
        op.kind=CSPARK_PG_OP_AGGREGATE;op.groups=unique->numCols;groups=palloc0(sizeof(*groups)*op.groups);op.group=groups;
        for(uint32 i=0;i<op.groups;++i)groups[i]=child_slot(outerPlan(plan),unique->uniqColIdx[i]);
        /* Every output is a key here. First-row selection with additional
         * slots was handled above. The owned grouping need not execute in
         * order; retain PG Unique ordering metadata for semantic consumers
         * to restore a Sort or bind the following window order. */
    }else if(IsA(plan,Sort) || IsA(plan,IncrementalSort)) {
        Sort *sort=IsA(plan,IncrementalSort)?&((IncrementalSort *)plan)->sort:(Sort *)plan;CsparkPgOrder *keys=palloc0(sizeof(*keys)*sort->numCols);
        /* Record the property rather than retaining PG implementation sorts.
         * Only semantic consumers (query boundaries/LIMIT) demand a real Sort. */
        op.kind=CSPARK_PG_OP_PROJECT;op.orders=sort->numCols;op.order=keys;
        for(int i=0;i<sort->numCols;++i){char *name=get_opname(sort->sortOperators[i]);
            if(!name || (strcmp(name,"<") && strcmp(name,">")))cspark_pg_unsupported("unsupported subgraph ordering operator");
            keys[i].expression=child_slot(outerPlan(plan),sort->sortColIdx[i]);keys[i].descending=!strcmp(name,">");keys[i].nulls_first=sort->nullsFirst[i];
        }
    }else if(IsA(plan,Limit)) {
        Limit *limit=(Limit *)plan;bool present;
        if(limit->limitOption!=LIMIT_OPTION_COUNT)cspark_pg_unsupported("FETCH WITH TIES unsupported");
        if(op.children!=1)cspark_pg_unsupported("LIMIT child arity");children[0]=depth==0 && build->ordering.orders?graph_order(build,children[0]):restore_order(build,left);
        op.kind=CSPARK_PG_OP_LIMIT;op.limit=graph_bound(limit->limitCount,context,&present);op.has_limit=present;op.offset=graph_bound(limit->limitOffset,context,&present);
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
static uint32 register_correlated_scalar(SubPlan *sub,Plan *owner,PlanContext *context,int depth) {
    GraphBuild *build=context->build;CsparkPgOperator scalar={0};ListCell *cell;uint32 *input;
    if(!build || !owner || context->correlated_params || depth>=64 || sub->subLinkType!=EXPR_SUBLINK || !sub->parParam || list_length(sub->parParam)!=list_length(sub->args) || list_length(sub->args)>32 || sub->plan_id<1 || sub->plan_id>list_length(build->planned->subplans))cspark_pg_unsupported("correlated scalar descriptor");
    const uint32 identity=200000u+sub->plan_id;
    for(uint32 i=0;i<build->count;++i)if(build->nodes[i].kind==CSPARK_PG_OP_CORRELATED_SCALAR && build->nodes[i].exec_param==identity)return identity;
    scalar.kind=CSPARK_PG_OP_CORRELATED_SCALAR;scalar.exec_param=identity;scalar.parameters=list_length(sub->args);scalar.parameter_args=palloc0(scalar.parameters*sizeof(*scalar.parameter_args));
    unsigned i=0;foreach(cell,sub->args)scalar.parameter_args[i++]=owned_expr(lfirst(cell),owner,context,depth+1);
    Plan *rhs=list_nth(build->planned->subplans,sub->plan_id-1);List *saved=context->correlated_params;context->correlated_params=sub->parParam;
    uint32 root=graph_plan(rhs,build,depth+1).id;context->correlated_params=saved;
    CsparkPgOperator visible={0};visible.kind=CSPARK_PG_OP_PROJECT;visible.children=1;visible.child_ids=palloc(sizeof(uint32));((uint32 *)visible.child_ids)[0]=root;
    foreach(cell,rhs->targetlist){TargetEntry *t=lfirst(cell);if(!t->resjunk)++visible.outputs;}
    if(visible.outputs!=1)cspark_pg_unsupported("correlated scalar output width");
    CsparkPgOutput *target=palloc0(sizeof(*target));foreach(cell,rhs->targetlist){TargetEntry *t=lfirst(cell);if(!t->resjunk){target->name="scalar";target->expression=child_slot(rhs,t->resno);}}
    visible.target=target;root=graph_append(build,&visible);input=palloc(sizeof(uint32));input[0]=root;scalar.children=1;scalar.child_ids=input;
    graph_append(build,&scalar);return identity;
}
static uint32 register_mark_subplan(SubPlan *sub,Plan *owner,PlanContext *context,int depth){
    GraphBuild *build=context->build;Plan *plan;CsparkPgOperator visible,mark;CsparkPgOutput *target;ListCell *cell;uint32 *input;
    if(!build || !owner || depth>=64 || (sub->subLinkType!=ANY_SUBLINK && sub->subLinkType!=ALL_SUBLINK) || sub->parParam || sub->args || sub->plan_id<1 || sub->plan_id>list_length(build->planned->subplans) || sub->plan_id>=10000 || !sub->testexpr || (!IsA(sub->testexpr,OpExpr) && !(context->mark_true_only && sub->subLinkType==ANY_SUBLINK && IsA(sub->testexpr,BoolExpr) && ((BoolExpr *)sub->testexpr)->boolop==AND_EXPR) && !(IsA(sub->testexpr,Const) && ((Const *)sub->testexpr)->consttype==BOOLOID && ((Const *)sub->testexpr)->constisnull)))cspark_pg_unsupported("unsupported predicate SubPlan contract");
    if(build->marks[sub->plan_id]){if(build->true_marks[sub->plan_id] && !context->mark_true_only)cspark_pg_unsupported("truth-only mark reused by a nullable consumer");return 100000u+sub->plan_id;}
    build->marks[sub->plan_id]=true;plan=list_nth(build->planned->subplans,sub->plan_id-1);
    {bool saved=context->mark_true_only;context->mark_true_only=false;
    memset(&visible,0,sizeof(visible));visible.kind=CSPARK_PG_OP_PROJECT;visible.children=1;input=palloc(sizeof(uint32));input[0]=graph_plan(plan,build,1).id;visible.child_ids=input;
    context->mark_true_only=saved;}
    foreach(cell,plan->targetlist)if(!((TargetEntry *)lfirst(cell))->resjunk)++visible.outputs;
    if(!visible.outputs || visible.outputs>10000 || (visible.outputs>1 && (!context->mark_true_only || sub->subLinkType!=ANY_SUBLINK)))cspark_pg_unsupported("IN plan output width requires a truth-only consumer");
    target=palloc0(sizeof(*target)*visible.outputs);visible.target=target;
    {unsigned slot=0;foreach(cell,plan->targetlist){TargetEntry *entry=lfirst(cell);if(!entry->resjunk){target[slot].name=psprintf("in_value_%u",slot+1);target[slot].expression=child_slot(plan,entry->resno);++slot;}}}
    memset(&mark,0,sizeof(mark));mark.kind=CSPARK_PG_OP_MARK_SUBQUERY;mark.exec_param=100000u+sub->plan_id;mark.children=1;input=palloc(sizeof(uint32));input[0]=graph_append(build,&visible);mark.child_ids=input;
    mark.mark_true_only=context->mark_true_only && (visible.outputs>1 || IsA(sub->testexpr,BoolExpr));build->true_marks[sub->plan_id]=mark.mark_true_only;
    {List *saved=context->mark_params;if(list_length(sub->paramIds)!=(int)visible.outputs)cspark_pg_unsupported("IN parameter arity");context->mark_params=sub->paramIds;
        if(sub->subLinkType==ALL_SUBLINK && IsA(sub->testexpr,OpExpr)){
            OpExpr *inverse=copyObject((OpExpr *)sub->testexpr);inverse->opno=get_negator(inverse->opno);
            if(!OidIsValid(inverse->opno))cspark_pg_unsupported("ALL requires a supported comparison negator");
            inverse->opfuncid=get_opcode(inverse->opno);mark.predicate=owned_expr((Node *)inverse,owner,context,depth+1);
        }else mark.predicate=owned_expr(sub->testexpr,owner,context,depth+1);
        context->mark_params=saved;}
    graph_append(build,&mark);return mark.exec_param;
}
void *cspark_pg_adapt_owned_plan(PlannedStmt *planned,ParamListInfo params) {
    PlanContext context;GraphBuild build;CsparkPgGraph graph;CsparkPgOperator output;
    void *volatile owned=NULL;CsparkPgError error;char *wire=NULL;uint32 *child;
    if(!planned->externalExecution || !planned->externalBindings)cspark_pg_unsupported("plan lacks Portal ownership");
    check_function_permissions(planned->externalFunctionChecks);
    ExecCheckPermissions(planned->rtable,planned->permInfos,true);memset(&context,0,sizeof(context));context.params=params;context.child_refs=true;
    {
        int trailing=planned->commandType==CMD_INSERT?2:1;
        List *bindings=list_truncate(list_copy(planned->externalBindings),list_length(planned->externalBindings)-trailing);
        List *relations=planned->commandType==CMD_INSERT?list_truncate(list_copy(planned->rtable),list_length(planned->rtable)-1):planned->rtable;
        get_bindings(relations,bindings,&context);
    }
    memset(&build,0,sizeof(build));build.context=&context;build.planned=planned;build.marks=palloc0(sizeof(bool)*10000);build.true_marks=palloc0(sizeof(bool)*10000);build.ctes=palloc0(sizeof(uint32)*10001);build.cte_building=palloc0(sizeof(bool)*10001);context.build=&build;build.nodes=palloc0(sizeof(CsparkPgOperator)*10000);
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
