#include "internal.h"
#include "field_contract.h"
#include "lemo/common/scalar_calls.h"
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
#error "lemo requires the PG inline-only SQL expression binding API"
#endif
#include <optimizer/cost.h>
#include <rewrite/rewriteManip.h>
#include <storage/proc.h>

/* Stable frontend capability refusals are planning errors, never a signal to
 * retry business execution through another engine. Permissions retain PG codes. */
static void native_unsupported_at(const char *code,const char *reason,const char *file,const char *function,int line) pg_attribute_noreturn();
#define native_unsupported(code,reason) native_unsupported_at(code,reason,__FILE__,__func__,__LINE__)
static void native_unsupported_at(const char *code,const char *reason,const char *file,const char *function,int line) {
    const char *relative=strstr(file,"modules/");
    ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
        errmsg("lemo native planning [frontend/%s]: %s",code,reason),
        errdetail_log("component=frontend_pg phase=adapt reason_code=%s source=%s:%d function=%s",code,relative ? relative : file,line,function),
        errhint("Unsupported business queries are not retried through a legacy planner.")));
}

/* Preserve original call identities before numeric/aggregate normalization.
 * These PG-only OIDs never cross the owned-plan ABI. */
static bool function_checks(Node *node,void *opaque);
static bool rewritten_function_checks(Node *node,void *opaque);
static bool collect_function_checks(Node *node,void *opaque,bool rewritten) {
    List **checks=opaque;Oid function=InvalidOid;ListCell *cell;
    if(!node)return false;check_stack_depth();
    if(IsA(node,Query)){
        Query *query=(Query *)node;
        if(rewritten){
            foreach(cell,query->externalFunctionChecks)*checks=list_append_unique_oid(*checks,lfirst_oid(cell));
            if(list_length(*checks)>10000)lemo_pg_unsupported("function permission identity limit");
            return query_tree_walker(query,rewritten_function_checks,opaque,0);
        }
        if(!query->externalFunctionChecksSet){
            List *original=NIL;query_tree_walker(query,function_checks,&original,0);
            if(list_length(original)>10000)lemo_pg_unsupported("function permission identity limit");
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
    if(list_length(*checks)>10000)lemo_pg_unsupported("function permission identity limit");
    return expression_tree_walker(node,rewritten?rewritten_function_checks:function_checks,opaque);
}
static bool function_checks(Node *node,void *opaque) {return collect_function_checks(node,opaque,false);}
static bool rewritten_function_checks(Node *node,void *opaque) {return collect_function_checks(node,opaque,true);}
void lemo_pg_check_function_permissions(List *functions) {
    ListCell *cell;
    foreach(cell,functions){Oid function=lfirst_oid(cell);const char *name=get_func_name(function);AclResult permission;
        if(!name)lemo_pg_unsupported("original function identity no longer exists");
        permission=object_aclcheck(ProcedureRelationId,function,GetUserId(),ACL_EXECUTE);
        if(permission!=ACLCHECK_OK)aclcheck_error(permission,OBJECT_FUNCTION,name);
    }
}
static bool native_numeric_oid(Oid type) {
    return type == INT2OID || type == INT4OID || type == INT8OID ||
        type == NUMERICOID || type == FLOAT4OID || type == FLOAT8OID;
}

/* PG 17.4 transformValuesClause calls coerce_to_common_type once per
 * cell. Undo only that outer coercion, before SQL inlining can expose
 * a function body's own return cast. Original ACLs are already captured.
 * DuckDB binds the column, then native_prepare_values_rte installs its
 * final declaration. Leave typed constants, typmods and inner casts alone. */
static void native_values_operands(RangeTblEntry *rte) {
    ListCell *rowcell;
    foreach(rowcell, rte->values_lists) {
        List *row = lfirst(rowcell);
        ListCell *cell, *column;
        forboth(cell, row, column, rte->coltypes) {
            Node *value = lfirst(cell);
            if (!IsA(value, FuncExpr)) continue;
            FuncExpr *cast = (FuncExpr *)value;
            Oid target = lfirst_oid(column);
            if (cast->funcformat != COERCE_IMPLICIT_CAST || cast->location != -1 ||
                cast->funcresulttype != target || list_length(cast->args) != 1)
                continue;
            Node *operand = linitial(cast->args);
            Oid source = exprType(operand);
            if (source == target ||
                !((native_numeric_oid(source) && native_numeric_oid(target)) ||
                  (source == DATEOID && target == TIMESTAMPOID)))
                continue;
            Oid function = InvalidOid;
            if (find_coercion_pathway(target, source, COERCION_IMPLICIT, &function) == COERCION_PATH_FUNC &&
                function == cast->funcid && get_func_namespace(function) == PG_CATALOG_NAMESPACE)
                lfirst(cell) = operand;
        }
    }
}

/* PG expands table-free immutable SQL expressions; the owned adapter then
 * handles the resulting tree exactly like caller-written expressions. */
typedef struct SqlInlineContext {List **checks;List *active;unsigned depth;} SqlInlineContext;
static Node *expand_sql_functions(Node *node,void *opaque) {
    SqlInlineContext *context=opaque;
    if(!node)return NULL;
    check_stack_depth();
    if(context->depth>=64)lemo_pg_unsupported("SQL function expansion depth limit");
    if(IsA(node,Query)){
        Query *query=(Query *)node;SqlInlineContext nested=*context;
        nested.checks=&query->externalFunctionChecks;++nested.depth;
        ListCell *cell;
        foreach(cell, query->rtable) {
            RangeTblEntry *rte = lfirst(cell);
            if (rte->rtekind == RTE_VALUES) native_values_operands(rte);
        }
        query=query_tree_mutator(query,expand_sql_functions,&nested,QTW_DONT_COPY_QUERY);
        if(context->checks!=nested.checks)*context->checks=list_concat_unique_oid(*context->checks,list_copy(query->externalFunctionChecks));
        return (Node *)query;
    }
    if(IsA(node,FuncExpr) && get_func_namespace(((FuncExpr *)node)->funcid)!=PG_CATALOG_NAMESPACE){
        FuncExpr *call=copyObject((FuncExpr *)node);HeapTuple tuple;
        SqlInlineContext nested=*context;Expr *body;
        tuple=SearchSysCache1(PROCOID,ObjectIdGetDatum(call->funcid));
        if(!HeapTupleIsValid(tuple))lemo_pg_unsupported("SQL function identity no longer exists");
        /* PG owns named positions, default expressions and their coercions.
         * Expand before walking arguments so defaults get the same ACL,
         * dependency and nested-function treatment as explicit arguments. */
        call->args=expand_function_arguments(call->args,false,call->funcresulttype,tuple);
        ReleaseSysCache(tuple);
        function_checks((Node *)call->args,context->checks);lemo_pg_check_function_permissions(*context->checks);
        call=(FuncExpr *)expression_tree_mutator((Node *)call,expand_sql_functions,context);
        if(list_member_oid(context->active,call->funcid))lemo_pg_unsupported("recursive SQL expression function requires a separate execution contract");
        *context->checks=list_append_unique_oid(*context->checks,call->funcid);
        lemo_pg_check_function_permissions(*context->checks);
        body=external_inline_sql_function(call,context->active);
        if(!body)lemo_pg_unsupported("SQL function is not an immutable safely inlineable scalar expression");
        /* Nested body calls retain their original ACL identities before they
         * too disappear. This metadata also feeds PG cache invalidation. */
        function_checks((Node *)body,context->checks);lemo_pg_check_function_permissions(*context->checks);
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
bool lemo_pg_generator(Node *node) {
    if(!node || !IsA(node,FuncExpr))return false;
    FuncExpr *function=(FuncExpr *)node;const char *name=get_func_name(function->funcid);
    return function->funcretset && get_func_namespace(function->funcid)==PG_CATALOG_NAMESPACE && name &&
        (!strcmp(name,"generate_series") || !strcmp(name,"unnest"));
}
bool lemo_pg_integer_series(Node *node) {
    if(!node || !IsA(node,FuncExpr))return false;
    FuncExpr *function=(FuncExpr *)node;
    return function->funcid==F_GENERATE_SERIES_INT4_INT4 || function->funcid==F_GENERATE_SERIES_INT4_INT4_INT4 ||
        function->funcid==F_GENERATE_SERIES_INT8_INT8 || function->funcid==F_GENERATE_SERIES_INT8_INT8_INT8;
}
static bool integer_series_argument(Node *node,bool row_arguments);
static bool integer_series_argument_walker(Node *node,void *opaque){
    return node && !integer_series_argument(node,*(bool *)opaque);
}
static bool integer_series_argument(Node *node,bool row_arguments) {
    if(!node)return false;check_stack_depth();
    if(IsA(node,Var))return row_arguments && ((Var *)node)->varattno>0;
    if(IsA(node,Const))return true;
    if(IsA(node,Param))return ((Param *)node)->paramkind==PARAM_EXTERN;
    /* Export still goes through owned_expr's finite scalar/cast contracts.
     * This walk only enforces the generator's additional purity and scope
     * restrictions; it must not maintain a second function-name/type list. */
    if(IsA(node,FuncExpr)){
        FuncExpr *function=(FuncExpr *)node;
        if(function->funcretset || get_func_namespace(function->funcid)!=PG_CATALOG_NAMESPACE || func_volatile(function->funcid)==PROVOLATILE_VOLATILE)return false;
    }else if(IsA(node,OpExpr) || IsA(node,DistinctExpr) || IsA(node,NullIfExpr)){
        OpExpr *op=(OpExpr *)node;Oid function=get_opcode(op->opno);char *name=get_opname(op->opno);
        if(!name || get_func_namespace(function)!=PG_CATALOG_NAMESPACE || func_volatile(function)==PROVOLATILE_VOLATILE || !strcmp(name,"/"))return false;
    }else if(IsA(node,ScalarArrayOpExpr)){
        Oid function=get_opcode(((ScalarArrayOpExpr *)node)->opno);
        if(get_func_namespace(function)!=PG_CATALOG_NAMESPACE || func_volatile(function)==PROVOLATILE_VOLATILE)return false;
    }else if(IsA(node,ArrayExpr)){
        if(((ArrayExpr *)node)->multidims)return false; // Only the existing flat IN-list export can consume this.
    }else if(!(IsA(node,List) || IsA(node,RelabelType) || IsA(node,CoerceViaIO) || IsA(node,MinMaxExpr) || IsA(node,CoalesceExpr) ||
        IsA(node,NullTest) || IsA(node,BooleanTest) || IsA(node,CaseTestExpr) ||
        IsA(node,BoolExpr) || IsA(node,CaseExpr) || IsA(node,CaseWhen)))return false;
    return !expression_tree_walker(node,integer_series_argument_walker,&row_arguments);
}
static FuncExpr *integer_series_call_mode(RangeTblFunction *entry,bool row_arguments) {
    if(!lemo_pg_integer_series(entry->funcexpr) || entry->funccolcount!=1 || entry->funccolnames || entry->funccoltypes)
        lemo_pg_unsupported("only integer generate_series without column definitions is supported");
    FuncExpr *function=(FuncExpr *)entry->funcexpr;ListCell *cell;
    if(!function->funcretset || list_length(function->args)<2 || list_length(function->args)>3)lemo_pg_unsupported("integer generate_series arity");
    foreach(cell,function->args){Node *argument=lfirst(cell);
        if(!integer_series_argument(argument,row_arguments) || exprType(argument)!=function->funcresulttype)
            lemo_pg_unsupported(row_arguments?"ProjectSet arguments require admitted row columns or pure fixed controls":"integer generate_series arguments require admitted pure fixed scalar controls");
    }
    return function;
}
static Node *native_series_argument_probe(Node *node,void *unused){
    (void)unused;if(!node)return NULL;check_stack_depth();
    if(lemo_pg_integer_series(node)){
        Oid type=exprType(node);return (Node *)makeNullConst(type,-1,InvalidOid);
    }
    return expression_tree_mutator(node,native_series_argument_probe,NULL);
}
static FuncExpr *native_target_series_call(Node *node){
    if(!lemo_pg_integer_series(node))lemo_pg_unsupported("target generator requires integer series");
    FuncExpr *call=(FuncExpr *)node;
    RangeTblFunction probe={0};probe.funccolcount=1;
    /* Validate the outer grammar with generated children as typed input values;
     * the splitter independently checks every nested call and its arguments. */
    FuncExpr *copy=copyObject(call);copy->args=(List *)expression_tree_mutator((Node *)call->args,native_series_argument_probe,NULL);probe.funcexpr=(Node *)copy;
    (void)integer_series_call_mode(&probe,true);return call;
}
static bool pair_statistical_name(const char *name) {
    return name && (!strcmp(name,"covar_samp") || !strcmp(name,"covar_pop") || !strcmp(name,"corr") || !strcmp(name,"regr_avgx") || !strcmp(name,"regr_avgy"));
}
/* Adapter-owned result metadata, never a user CAST. The output schema
 * carries the public typmod. Clauses consume the underlying expression. */
typedef enum NativeResultRelabel {
    NATIVE_RESULT_NONE,
    NATIVE_RESULT_HUGEINT,
    NATIVE_RESULT_UBIGINT
} NativeResultRelabel;

static NativeResultRelabel native_result_relabel(const RelabelType *relabel) {
    if (relabel->relabelformat != COERCE_SQL_SYNTAX || relabel->location != -1 ||
        relabel->resulttype != NUMERICOID)
        return NATIVE_RESULT_NONE;
    if (relabel->resulttypmod == ((38 << 16) + VARHDRSZ)) return NATIVE_RESULT_HUGEINT;
    if (relabel->resulttypmod == ((20 << 16) + VARHDRSZ)) return NATIVE_RESULT_UBIGINT;
    return NATIVE_RESULT_NONE;
}

static Node *native_clause_expr(SortGroupClause *clause, List *targets) {
    Node *value = get_sortgroupclause_expr(clause, targets);
    if (IsA(value, RelabelType) && native_result_relabel((RelabelType *)value))
        return (Node *)((RelabelType *)value)->arg;
    return value;
}

static uint32_t owned_type(Oid type) {
    switch(type){case INT8OID:return 0;case NUMERICOID:return 1;case BOOLOID:return 2;case TEXTOID:return 3;case DATEOID:return 4;case INT2OID:return 7;case INT4OID:return 5;case FLOAT4OID:return 8;case FLOAT8OID:return 6;case UUIDOID:return 9;case BYTEAOID:return 10;case TIMESTAMPOID:return 11;case TIMEOID:return 12;case TIMESTAMPTZOID:return 13;default:lemo_pg_unsupported("unsupported PG type");}return 0;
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
        if(param->paramkind==PARAM_EXTERN && param->paramtype==INTERVALOID && context==(void *)2){if(param->paramid<=0)lemo_pg_unsupported("invalid calendar parameter number");return false;}
        if(param->paramkind==PARAM_SUBLINK && context){if(param->paramid<=0)lemo_pg_unsupported("invalid sublink parameter");(void)owned_type(param->paramtype);return false;}
        if(param->paramkind!=PARAM_EXTERN)lemo_pg_unsupported("internal execution parameters are unsupported");
        if(param->paramid<=0)lemo_pg_unsupported("invalid external parameter number");
        (void)owned_type(param->paramtype);
        return false;
    }
    return expression_tree_walker(node,check_parameter,context);
}
void lemo_pg_check_parameters(Query *query) {
    (void)query_tree_walker(query,check_parameter,NULL,QTW_EXAMINE_SORTGROUP);
}
Oid lemo_pg_output_type(uint32_t type) {
    const Oid oid=lemo_pg_owned_type_oid(type);
    if(!OidIsValid(oid))lemo_pg_unsupported("invalid owned output type");
    return oid;
}
typedef struct QueryScope {
    Query *query;
    struct QueryScope *parent;
    List *ctes;
    List *native_sublinks;
    List *native_source_bindings;
    struct QueryScope *native_source_owner;
    const char *cte_name;
    const LemoPgField *bound_cte_column;
    /* Only outputs observed as HUGEINT with a signed SUM source qualify. */
    Bitmapset *wide_sum_outputs;
    bool converted;
    uint32 native_id,native_loop_id;bool native_materialized,native_recursive;
    int relation_ids[257];
    struct QueryScope *children[257];
    struct QueryScope *recursive_input[257];
} QueryScope;

/* Use the same lexical owner for column export, declaration refresh and
 * result eligibility. Relation numbers are local to the owning query. */
static QueryScope *native_var_scope(QueryScope *scope, const Var *var) {
    for (Index level = 0; level < var->varlevelsup; ++level) {
        if (!scope->parent) lemo_pg_unsupported("native outer scope depth");
        scope = scope->parent;
    }
    return scope;
}

typedef struct NativeSubLinkScope {SubLink *link;QueryScope *scope;} NativeSubLinkScope;
typedef struct NativeObservation {Node *node;const LemoPgExpr *semantic;uint32 id;LemoPgField field;bool public_type;const char *kernel_type;} NativeObservation;
typedef struct NativeSeriesItem {FuncExpr *series;Index sortgroupref;List *occurrences;uint32 phase,level;} NativeSeriesItem;
/* State saved and restored as one value at each query-block boundary. */
typedef struct NativeBlockContext {
    int relation_ids[257];
    QueryScope *scope;
    List *native_series_nodes;
    uint32 native_series_phase,native_series_limit;
    LemoPgNativeWindow *native_windows;
    List *native_window_nodes;
    uint32 native_window_count;
    LemoPgNativeAggregate *native_aggregates;
    List *native_aggregate_nodes;
    uint32 native_aggregate_count,native_aggregate_capacity;
} NativeBlockContext;

/* Analysis observations span the exported graph, including nested blocks. */
typedef struct NativeAnalysisContext {
    bool native_analysis,native_lexical_analysis;
    QueryScope *native_values_probe_scope,*native_set_probe_scope;
    uint32 *native_set_probe_ids;
    RangeTblEntry *native_values_probe;
    uint32 *native_values_probe_ids;
    QueryScope *observation_scope;
    List *observations;
    uint32 next_observation;
} NativeAnalysisContext;

typedef struct PlanContext {
    NativeBlockContext block;
    NativeAnalysisContext analysis;
    int sources,entries;
    ParamListInfo params;
    bool validating;
    bool native_range_numeric,native_values_cells,native_generator_args,native_sample_args;
    QueryScope *native_test_scope;
    Node *case_argument;
    const char *bindings[128];
} PlanContext;
static void *native_composition_value(Query *query,PlanContext *context,List *seeds);
static void native_prepare_query_types(ParseState *pstate,Query *query);
static LemoPgExpr *native_window_value(WindowFunc *window,PlanContext *context);
static LemoPgExpr *native_aggregate_value(Aggref *aggregate,PlanContext *context);
static bool supported_join(JoinType type) {
    return type==JOIN_SEMI || type==JOIN_INNER || type==JOIN_LEFT || type==JOIN_RIGHT || type==JOIN_FULL || type==JOIN_ANTI || type==JOIN_RIGHT_ANTI;
}

static QueryScope *query_scope(Query *query,QueryScope *parent,int depth);
static void native_collect_sublinks(QueryScope *scope,List **seen);
static bool native_collect_sublink(Node *node,void *opaque){
    QueryScope *scope=opaque;if(!node)return false;check_stack_depth();
    if(IsA(node,Query))return false;
    if(IsA(node,SubLink)){
        SubLink *link=(SubLink *)node;
        if(!IsA(link->subselect,Query) || (link->subLinkType!=EXPR_SUBLINK && link->subLinkType!=EXISTS_SUBLINK && link->subLinkType!=ANY_SUBLINK && link->subLinkType!=ALL_SUBLINK))lemo_pg_unsupported("native subquery kind");
        NativeSubLinkScope *item=palloc0(sizeof(*item));item->link=link;item->scope=query_scope((Query *)link->subselect,scope,0);scope->native_sublinks=lappend(scope->native_sublinks,item);
        return native_collect_sublink(link->testexpr,opaque);
    }
    return expression_tree_walker(node,native_collect_sublink,opaque);
}
static void native_collect_sublinks(QueryScope *scope,List **seen){
    if(list_member_ptr(*seen,scope))return;if(list_length(*seen)>=128)lemo_pg_unsupported("native lexical scope limit");*seen=lappend(*seen,scope);ListCell *cell;
    query_tree_walker(scope->query,native_collect_sublink,scope,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES|QTW_EXAMINE_SORTGROUP);
    foreach(cell,scope->ctes)native_collect_sublinks(lfirst(cell),seen);
    for(int i=1;i<=list_length(scope->query->rtable);++i)if(scope->children[i])native_collect_sublinks(scope->children[i],seen);
    foreach(cell,scope->native_sublinks)native_collect_sublinks(((NativeSubLinkScope *)lfirst(cell))->scope,seen);
}
static void scope_relations(QueryScope *scope,List **relations,List **seen);
/* Check PG call syntax before consulting the shared expression vocabulary.
 * A native alias is not a PG spelling. Overload checks stay on the PG side. */
static const char *mapped_scalar_call(const FuncExpr *f,const char *name) {
    static const struct {const char *name;int min_args,max_args;} mapped_calls[] = {
#define LEMO_PG_SCALAR_CALL(id, spelling, native, lo, hi, family) {spelling, lo, hi},
        LEMO_SCALAR_FUNCTIONS(LEMO_PG_SCALAR_CALL)
#undef LEMO_PG_SCALAR_CALL
    };
    if(!name || get_func_namespace(f->funcid)!=PG_CATALOG_NAMESPACE)return NULL;
    if(f->funcformat!=COERCE_EXPLICIT_CALL && f->funcformat!=COERCE_SQL_SYNTAX)return NULL;
    if(!strcmp(name,"substring")){
        bool positions=(f->funcid==F_SUBSTRING_TEXT_INT4 && list_length(f->args)==2) ||
                       (f->funcid==F_SUBSTRING_TEXT_INT4_INT4 && list_length(f->args)==3);
        if(!positions && f->funcformat==COERCE_SQL_SYNTAX)return NULL;
        if(!positions)lemo_pg_unsupported("SUBSTRING requires text and integer positions");
    }else if(f->funcformat==COERCE_SQL_SYNTAX && strcmp(name,"extract"))return NULL;

    /* Only PG EXTRACT can produce the date_extract descriptor. */
    if(!strcmp(name,LEMO_DATE_EXTRACT_NAME))return NULL;
    if(!strcmp(name,"extract"))name=LEMO_DATE_EXTRACT_NAME;
    for(size_t i=0;i<lengthof(mapped_calls);++i){
        if(strcmp(name,mapped_calls[i].name))continue;
        int arity=list_length(f->args);
        if(arity<mapped_calls[i].min_args || arity>mapped_calls[i].max_args)
            lemo_pg_unsupported("scalar function argument count");
        return mapped_calls[i].name;
    }
    return NULL;
}

static LemoPgExpr *owned_expr(Node *node,PlanContext *context,int depth);
static void children(LemoPgExpr *out,List *args,PlanContext *context,int depth) {
    ListCell *cell;int i=0;out->children=list_length(args);out->args=palloc0(sizeof(LemoPgExpr *)*out->children);
    foreach(cell,args)out->args[i++]=owned_expr(lfirst(cell),context,depth+1);
}

static void slot_numeric_typmod(LemoPgExpr *out,Oid type,int32 typmod) {
    if(type==NUMERICOID && typmod>=VARHDRSZ){int32 numeric=typmod-VARHDRSZ;out->precision=(numeric>>16)&65535;out->scale=numeric&2047;}
}
static LemoPgExpr *owned_expr_impl(Node *node,PlanContext *context,int depth);
static uint32 native_available_series_phase(Node *node,Query *query,uint32 phase);
static bool native_observer_expr(const LemoPgExpr *e){return e && e->kind==LEMO_PG_SCALAR && e->value && !strcmp(e->value,"__lemo_native_analysis_expression") && e->children==1;}
static bool native_semantic_equal(const LemoPgExpr *a,const LemoPgExpr *b,unsigned depth){
    if(depth>=64)lemo_pg_unsupported("native analysis semantic depth");
    while(native_observer_expr(a))a=a->args[0];while(native_observer_expr(b))b=b->args[0];
    if(!a || !b)return a==b;
    if(a->kind!=b->kind || a->type!=b->type || a->precision!=b->precision || a->scale!=b->scale || a->relation!=b->relation || a->slot!=b->slot || a->children!=b->children || (a->value!=NULL)!=(b->value!=NULL) || (a->value && strcmp(a->value,b->value)))return false;
    for(uint32 i=0;i<a->children;++i)if(!native_semantic_equal(a->args[i],b->args[i],depth+1))return false;return true;
}
static LemoPgExpr *owned_expr(Node *node,PlanContext *context,int depth){
    uint32 saved_phase=context->block.native_series_phase;
    if(context->block.scope && context->block.native_series_nodes)context->block.native_series_phase=native_available_series_phase(node,context->block.scope->query,saved_phase);
    LemoPgExpr *value=owned_expr_impl(node,context,depth);
    context->block.native_series_phase=saved_phase;
    /* Standalone VALUES already exports numeric literals losslessly. Only
     * computations need signatures there. Lexical analysis observes all nodes. */
    const bool numeric_literal = !context->native_values_cells && node && IsA(node, Const) &&
        exprType(node) == NUMERICOID;
    /* PG tags NULLIF separately from OpExpr. Its result follows the bound
     * first argument, even when equality coerces both inputs. */
    const bool structural = node && (IsA(node, OpExpr) || IsA(node, NullIfExpr) ||
        IsA(node, FuncExpr) || IsA(node, Aggref) || IsA(node, WindowFunc) ||
        IsA(node, CoalesceExpr) || IsA(node, CaseExpr) || IsA(node, MinMaxExpr) ||
        IsA(node, RelabelType));
    if(!context->analysis.native_analysis || (context->native_values_cells && !context->analysis.native_values_probe) || context->native_generator_args || context->native_sample_args || context->block.scope!=context->analysis.observation_scope || value->kind==LEMO_PG_NUMERIC_WIDEN || (!numeric_literal && !structural && !IsA(node,SubLink) && !context->analysis.native_lexical_analysis))return value;
    uint32 id=0;ListCell *cell;foreach(cell,context->analysis.observations){NativeObservation *o=lfirst(cell);if(native_semantic_equal(o->semantic,value,0)){id=o->id;break;}}
    if(!id){if(context->analysis.next_observation>=100000)lemo_pg_unsupported("native observation budget");id=++context->analysis.next_observation;}
    NativeObservation *observation=palloc0(sizeof(*observation));observation->node=node;observation->semantic=value;observation->id=id;context->analysis.observations=lappend(context->analysis.observations,observation);
    LemoPgExpr *out=palloc0(sizeof(*out));out->kind=LEMO_PG_SCALAR;out->value="__lemo_native_analysis_expression";out->type=value->type;out->precision=value->precision;out->scale=value->scale;out->slot=id;out->children=1;out->args=palloc(sizeof(*out->args));out->args[0]=value;return out;
}
static LemoPgExpr *owned_expr_impl(Node *node,PlanContext *context,int depth) {
    LemoPgExpr *out;bool integral_numeric_parameter=false;
    if(!node || depth>=64 || ++context->entries>100000)lemo_pg_unsupported("expression limits");
    if(!context->native_range_numeric && (context->analysis.native_analysis || context->native_values_cells) && IsA(node,Const) && exprType(node)==NUMERICOID && exprTypmod(node)<VARHDRSZ){
        Const *c=(Const *)node;
        /* An unconstrained NUMERIC NULL contributes no fixed scale to native
         * common-type inference. Fixed typmods and real CASTs keep their path. */
        out=palloc0(sizeof(*out));out->kind=LEMO_PG_SCALAR;out->type=1;out->value="__lemo_native_analysis_numeric";out->children=1;out->args=palloc0(sizeof(*out->args));LemoPgExpr *lexeme=palloc0(sizeof(*lexeme));lexeme->kind=LEMO_PG_TEXT;lexeme->type=3;lexeme->value=c->constisnull?"":DatumGetCString(DirectFunctionCall1(numeric_out,c->constvalue));out->args[0]=lexeme;return out;
    }
    if(context->block.scope && IsA(node,Var)){
        Var *var=(Var *)node;
        if(!var->varlevelsup && var->varno>0 && var->varno<=list_length(context->block.scope->query->rtable) && rt_fetch(var->varno,context->block.scope->query->rtable)->rtekind==RTE_JOIN)
            return owned_expr(flatten_join_alias_vars(NULL,context->block.scope->query,node),context,depth+1);
    }
    if(context->native_range_numeric && IsA(node,FuncExpr)){
        FuncExpr *cast=(FuncExpr *)node;
        if((cast->funcid==F_NUMERIC_INT2 || cast->funcid==F_NUMERIC_INT4 || cast->funcid==F_NUMERIC_INT8) &&
            cast->funcformat!=COERCE_EXPLICIT_CALL && list_length(cast->args)==1 && IsA(linitial(cast->args),Const)){
            /* Integral casts to unconstrained NUMERIC are exact and nonthrowing. */
            node=eval_const_expressions(NULL,node);
        }
    }
    if(context->native_range_numeric && IsA(node,OpExpr)){
        OpExpr *minus=(OpExpr *)node;
        if(get_opcode(minus->opno)==F_NUMERIC_UMINUS && list_length(minus->args)==1){
            Node *arg=linitial(minus->args);
            bool literal=IsA(arg,Const) && exprType(arg)==NUMERICOID;
            if(IsA(arg,FuncExpr)){
                FuncExpr *cast=(FuncExpr *)arg;
                literal=(cast->funcid==F_NUMERIC_INT2 || cast->funcid==F_NUMERIC_INT4 ||
                    cast->funcid==F_NUMERIC_INT8) && list_length(cast->args)==1 && IsA(linitial(cast->args),Const);
            }
            /* Fold only a fixed numeric negation. Preserve the resulting
             * signed value and scale in the existing RANGE literal export. */
            if(literal)node=eval_const_expressions(NULL,node);
        }
    }
    if(context->native_range_numeric && exprType(node)==NUMERICOID && exprTypmod(node)<VARHDRSZ && (IsA(node,Const) || IsA(node,Param))){
        Datum datum=0;bool null=true;
        if(IsA(node,Const)){Const *c=(Const *)node;datum=c->constvalue;null=c->constisnull;}
        else {Param *p=(Param *)node;ParamExternData fetched,*value;
            if(p->paramkind!=PARAM_EXTERN || p->paramid<=0)native_unsupported("unsupported_range_numeric","RANGE numeric parameter identity");
            if(!context->validating){
                if(!context->params || p->paramid>context->params->numParams)ereport(ERROR,(errcode(ERRCODE_UNDEFINED_PARAMETER),errmsg("lemo: missing RANGE numeric parameter")));
                value=context->params->paramFetch?context->params->paramFetch(context->params,p->paramid,false,&fetched):&context->params->params[p->paramid-1];
                if(!value || value->ptype!=NUMERICOID)ereport(ERROR,(errcode(ERRCODE_DATATYPE_MISMATCH),errmsg("lemo: RANGE numeric parameter type mismatch")));
                datum=value->value;null=value->isnull;
            }
        }
        if(!null && (numeric_is_nan(DatumGetNumeric(datum)) || numeric_is_inf(DatumGetNumeric(datum))))
            lemo_pg_unsupported("nonfinite NUMERIC RANGE value has no bounded DECIMAL representation");
        out=palloc0(sizeof(*out));out->kind=LEMO_PG_SCALAR;out->type=1;out->precision=38;out->value="__lemo_native_range_numeric";out->children=1;out->args=palloc0(sizeof(*out->args));
        LemoPgExpr *lexeme=palloc0(sizeof(*lexeme));lexeme->kind=LEMO_PG_TEXT;lexeme->type=3;lexeme->value=null?"":DatumGetCString(DirectFunctionCall1(numeric_out,datum));out->args[0]=lexeme;return out;
    }
    if(lemo_pg_integer_series(node)){
        (void)native_target_series_call(node);
        out=palloc0(sizeof(*out));out->type=owned_type(exprType(node));
        uint32 slot=0,index=0,selected_phase=0;ListCell *cell;
        foreach(cell,context->block.native_series_nodes){++index;NativeSeriesItem *item=lfirst(cell);
            if(index>context->block.native_series_limit || item->phase>context->block.native_series_phase)continue;
            if(list_member_ptr(item->occurrences,node) && (!slot || item->phase>=selected_phase)){slot=index;selected_phase=item->phase;}
        }
        if(!slot){index=0;foreach(cell,context->block.native_series_nodes){++index;NativeSeriesItem *item=lfirst(cell);
            if(index>context->block.native_series_limit || item->phase>context->block.native_series_phase || !equal(node,item->series))continue;
            if(slot && item->phase==selected_phase)lemo_pg_unsupported("ambiguous target generator identity");
            if(!slot || item->phase>selected_phase){slot=index;selected_phase=item->phase;}
        }}
        if(!slot)lemo_pg_unsupported("native target generator identity");
        out->kind=LEMO_PG_SCALAR;out->slot=slot;out->value="__lemo_native_series_value";return out;
    }
    if(IsA(node,SubPlan))native_unsupported("retired_planned_expression","native Query expressions cannot contain PG SubPlans");
    if(IsA(node,SubLink)){
        SubLink *link=(SubLink *)node;
        if(!context->block.scope)native_unsupported("unsupported_subquery_scope","native subquery requires its lexical scope");
        uint32 position=0;ListCell *cell;foreach(cell,context->block.scope->native_sublinks){NativeSubLinkScope *item=lfirst(cell);++position;if(item->link==link || item->link->subselect==link->subselect)break;}
        /* Equal text can occur in different lexical slots. Only use the
         * structural fallback after checking every exact scope identity. */
        if(!cell){position=0;foreach(cell,context->block.scope->native_sublinks){NativeSubLinkScope *item=lfirst(cell);++position;if(equal(item->link,link))break;}}
        if(!cell)lemo_pg_unsupported("native subquery scope identity");
        out=palloc0(sizeof(*out));out->kind=LEMO_PG_SCALAR;out->value="__lemo_native_subquery";out->slot=position;out->type=owned_type(exprType(node));slot_numeric_typmod(out,exprType(node),exprTypmod(node));return out;
    }
    if(IsA(node,Param)){
        Param *param=(Param *)node;ParamExternData fetched,*value;int16 length;bool byval;
        if(context->native_test_scope && param->paramkind==PARAM_SUBLINK){
            uint32 position=0;ListCell *cell;foreach(cell,context->native_test_scope->query->targetList){TargetEntry *target=lfirst(cell);if(target->resjunk)continue;++position;if(target->resno==param->paramid)break;}
            if(!cell)lemo_pg_unsupported("native subquery output identity");
            out=palloc0(sizeof(*out));out->kind=LEMO_PG_SCALAR;out->value="__lemo_native_subquery_column";out->slot=position;TargetEntry *target=lfirst(cell);out->type=owned_type(exprType((Node *)target->expr));slot_numeric_typmod(out,exprType((Node *)target->expr),exprTypmod((Node *)target->expr));return out;
        }
        if(param->paramkind!=PARAM_EXTERN)lemo_pg_unsupported("internal execution parameters are unsupported");
        if(param->paramid<=0)lemo_pg_unsupported("invalid external parameter number");
        (void)owned_type(param->paramtype);
        if(context->validating){
            /* Type/shape validation only; no value belongs to the cached plan. */
            node=(Node *)makeNullConst(param->paramtype,param->paramtypmod,param->paramcollid);
        }else{
            if(!context->params || param->paramid>context->params->numParams)
                ereport(ERROR,(errcode(ERRCODE_UNDEFINED_PARAMETER),errmsg("lemo: missing parameter $%d",param->paramid)));
            value=context->params->paramFetch?context->params->paramFetch(context->params,param->paramid,false,&fetched):&context->params->params[param->paramid-1];
            if(!value || value->ptype!=param->paramtype)
                ereport(ERROR,(errcode(ERRCODE_DATATYPE_MISMATCH),errmsg("lemo: parameter $%d type mismatch",param->paramid)));
            if(param->paramtype==NUMERICOID && !value->isnull &&
                (numeric_is_nan(DatumGetNumeric(value->value)) || numeric_is_inf(DatumGetNumeric(value->value))))
                lemo_pg_unsupported("nonfinite NUMERIC parameter has no bounded DECIMAL representation");
            if(param->paramtype==NUMERICOID && !value->isnull && param->paramtypmod<VARHDRSZ){
                char *literal=DatumGetCString(DirectFunctionCall1(numeric_out,value->value));char *dot=strchr(literal,'.');char *digit;
                if(dot)for(digit=dot+1;*digit;++digit)if(*digit!='0')lemo_pg_unsupported("fractional unconstrained NUMERIC parameter has no fixed result scale");
                integral_numeric_parameter=true;
            }
            get_typlenbyval(param->paramtype,&length,&byval);
            /* Only this Portal owns the Const and copied pass-by-reference Datum. */
            node=(Node *)makeConst(param->paramtype,param->paramtypmod,param->paramcollid,length,
                value->isnull?(Datum)0:datumCopy(value->value,byval,length),value->isnull,byval);
        }
    }
    if(IsA(node,CoerceViaIO)){
        CoerceViaIO *cast=(CoerceViaIO *)node;
        const Oid source = exprType((Node *)cast->arg);
        const Oid target = cast->resulttype;
        const bool text_to_integer = source == TEXTOID &&
            (target == INT2OID || target == INT4OID || target == INT8OID);
        const bool bigint_to_text = source == INT8OID && target == TEXTOID &&
            cast->coerceformat == COERCE_EXPLICIT_CAST &&
            (!OidIsValid(cast->resultcollid) || lc_collate_is_c(cast->resultcollid));
        const bool text_to_date = source == TEXTOID && target == DATEOID &&
            cast->coerceformat == COERCE_EXPLICIT_CAST;
        if (!text_to_integer && !bigint_to_text && !text_to_date)
            native_unsupported("unsupported_io_cast","unsupported native I/O cast signature");
        out=palloc0(sizeof(*out));out->kind=LEMO_PG_CAST;out->type=owned_type(cast->resulttype);
        if (bigint_to_text) out->value = "__lemo_bigint_to_text";
        children(out,list_make1(cast->arg),context,depth);return out;
    }
    if(IsA(node,Var)){
        Var *v=(Var *)node;

        if(v->varlevelsup){
            QueryScope *ancestor = native_var_scope(context->block.scope, v);
            if(v->varno<=0 || v->varno>list_length(ancestor->query->rtable) || v->varattno<=0)lemo_pg_unsupported("native outer column identity");
            uint32 relation=0;ListCell *cell;int index=0;foreach(cell,ancestor->query->rtable){RangeTblEntry *r=lfirst(cell);++index;if(r->rtekind!=RTE_JOIN)++relation;if(index==v->varno)break;}
            if(rt_fetch(v->varno,ancestor->query->rtable)->rtekind==RTE_JOIN){
                Var *local=copyObject(v);local->varlevelsup=0;Node *expanded=flatten_join_alias_vars(NULL,ancestor->query,(Node *)local);IncrementVarSublevelsUp(expanded,v->varlevelsup,0);return owned_expr(expanded,context,depth+1);
            }
            LemoPgExpr *column=palloc0(sizeof(*column));column->kind=LEMO_PG_COLUMN;column->relation=relation;column->slot=v->varattno;column->type=owned_type(v->vartype);slot_numeric_typmod(column,v->vartype,v->vartypmod);
            out=palloc0(sizeof(*out));*out=*column;out->kind=LEMO_PG_SCALAR;out->value="__lemo_native_outer_ref";out->slot=v->varlevelsup;out->relation=0;out->children=1;out->args=palloc0(sizeof(*out->args));out->args[0]=column;return out;
        }
        if(v->varattno<=0)lemo_pg_unsupported("outer/system column reference");
        if(v->varno<=0 || v->varno>=257 || !context->block.relation_ids[v->varno])native_unsupported("unsupported_column_scope","native composition column scope");
        out=palloc0(sizeof(*out));out->kind=LEMO_PG_COLUMN;out->type=owned_type(v->vartype);out->relation=context->block.relation_ids[v->varno];out->slot=v->varattno;slot_numeric_typmod(out,v->vartype,v->vartypmod);return out;
    }
    if(IsA(node,CaseTestExpr)){if(!context->case_argument)lemo_pg_unsupported("CASE test without argument");return owned_expr(context->case_argument,context,depth+1);}
    /* PG strips an unused result collation in a binary-compatible relabel
     * (e.g. text equality). Validate its actual input instead of interpreting
     * InvalidOid as a request for a different collation. */
    if(IsA(node,RelabelType) && exprType(node)==TEXTOID && !OidIsValid(exprCollation(node)) && exprType((Node *)((RelabelType *)node)->arg)==TEXTOID)
        return owned_expr((Node *)((RelabelType *)node)->arg,context,depth+1);
    out=palloc0(sizeof(*out));out->type=owned_type(exprType(node));
    /* PG exprTypmod inherits matching branch typmods. They describe
     * the operands' public fields, not a declaration on the computation.
     * The output schema and any enclosing CAST keep their own typmods. */
    if (!IsA(node, CaseExpr) && !IsA(node, CoalesceExpr) && !IsA(node, MinMaxExpr))
        slot_numeric_typmod(out, exprType(node), exprTypmod(node));
    if(exprType(node)==TEXTOID && !lc_collate_is_c(exprCollation(node)))lemo_pg_unsupported("text requires C collation");
    if(IsA(node,Const)){
        Const *c=(Const *)node;
        if(c->constisnull){out->kind=LEMO_PG_NULL;
            if(c->consttype==NUMERICOID && c->consttypmod>=VARHDRSZ){out->precision=((c->consttypmod-VARHDRSZ)>>16)&65535;out->scale=(c->consttypmod-VARHDRSZ)&2047;}
        }
        else {Oid output;bool var;
            if(c->consttype!=BYTEAOID && c->consttype!=TIMESTAMPOID && c->consttype!=TIMEOID && c->consttype!=TIMESTAMPTZOID){getTypeOutputInfo(c->consttype,&output,&var);out->value=OidOutputFunctionCall(output,c->constvalue);}
            if(c->consttype==INT2OID || c->consttype==INT4OID || c->consttype==INT8OID)out->kind=LEMO_PG_INTEGER;
            else if(c->consttype==DATEOID){
                DateADT date=DatumGetDateADT(c->constvalue);int year,month,day;
                if(DATE_NOT_FINITE(date))lemo_pg_unsupported("infinite DATE literal unsupported");
                j2date(date+POSTGRES_EPOCH_JDATE,&year,&month,&day);if(year<1 || year>9999)lemo_pg_unsupported("DATE literal outside the admitted ISO range");
                out->kind=LEMO_PG_DATE;out->value=psprintf("%04d-%02d-%02d",year,month,day);
            }
            else if((c->consttype==FLOAT4OID || c->consttype==FLOAT8OID))out->kind=LEMO_PG_DOUBLE;
            else if(c->consttype==NUMERICOID){out->kind=LEMO_PG_DECIMAL;if(integral_numeric_parameter){char *dot=strchr((char *)out->value,'.');if(dot)*dot='\0';}}
            else if(c->consttype==BOOLOID)out->kind=LEMO_PG_BOOLEAN;
            else if(c->consttype==TIMEOID){
                struct pg_tm tm;fsec_t fsec;
                if(time2tm(DatumGetTimeADT(c->constvalue),&tm,&fsec)!=0)lemo_pg_unsupported("TIME literal outside range");
                out->kind=LEMO_PG_TEXT;out->value=psprintf("%02d:%02d:%02d.%06d",tm.tm_hour,tm.tm_min,tm.tm_sec,(int)fsec);
            }
            else if(c->consttype==TIMESTAMPOID || c->consttype==TIMESTAMPTZOID){
                Timestamp value=DatumGetTimestamp(c->constvalue);struct pg_tm tm;fsec_t fsec;
                out->kind=LEMO_PG_TEXT;
                if(TIMESTAMP_NOT_FINITE(value))out->value=value<0?"-infinity":"infinity";
                else {
                    if(timestamp2tm(value,NULL,&tm,&fsec,NULL,NULL)!=0)lemo_pg_unsupported("TIMESTAMP literal outside calendar range");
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
                if(size>4096)lemo_pg_unsupported("BYTEA literal/parameter exceeds 4096-byte plan limit");
                encoded=palloc(size*4+1);
                for(i=0;i<size;++i){encoded[4*i]='\\';encoded[4*i+1]='x';encoded[4*i+2]=hex[bytes[i]>>4];encoded[4*i+3]=hex[bytes[i]&15];}
                encoded[size*4]='\0';out->kind=LEMO_PG_TEXT;out->value=encoded;
            }
            else if(c->consttype==TEXTOID || c->consttype==UUIDOID)out->kind=LEMO_PG_TEXT;
            else lemo_pg_unsupported("unsupported literal semantics");}
    }else if(IsA(node,ScalarArrayOpExpr)){
        ScalarArrayOpExpr *a=(ScalarArrayOpExpr *)node;char *name=get_opname(a->opno);Node *array;List *args;bool negated;
        if(!name || list_length(a->args)!=2 || get_func_namespace(a->opfuncid)!=PG_CATALOG_NAMESPACE || !func_strict(a->opfuncid))lemo_pg_unsupported("unsupported scalar array operator");
        negated=!strcmp(name,"<>") && !a->useOr;
        if(!negated && (strcmp(name,"=") || !a->useOr))lemo_pg_unsupported("only IN and NOT IN scalar arrays supported");
        args=list_make1(linitial(a->args));array=lsecond(a->args);
        /* The Portal parser preserves explicit same-type casts. Only strip
         * relabels that leave the static array's complete SQL type unchanged. */
        while(IsA(array,RelabelType)){
            RelabelType *cast=(RelabelType *)array;
            Node *inner=(Node *)cast->arg;
            if(cast->resulttype!=exprType(inner) || cast->resulttypmod!=exprTypmod(inner) ||
                cast->resultcollid!=exprCollation(inner))break;
            array=inner;
        }
        if(IsA(array,ArrayExpr)){
            ArrayExpr *values=(ArrayExpr *)array;if(values->multidims)lemo_pg_unsupported("multidimensional IN unsupported");
            args=list_concat(args,list_copy(values->elements));
        }else if(IsA(array,Const)){
            Const *c=(Const *)array;ArrayType *values;Datum *items;bool *nulls;int count,i;int16 length;bool byval;char align;Oid element;
            if(c->constisnull)lemo_pg_unsupported("NULL array unsupported");
            values=DatumGetArrayTypeP(c->constvalue);if(ARR_NDIM(values)>1)lemo_pg_unsupported("multidimensional IN unsupported");
            element=ARR_ELEMTYPE(values);get_typlenbyvalalign(element,&length,&byval,&align);
            deconstruct_array(values,element,length,byval,align,&items,&nulls,&count);
            if(count>9999)lemo_pg_unsupported("IN list too large");
            for(i=0;i<count;++i)args=lappend(args,makeConst(element,-1,a->inputcollid,length,items[i],nulls[i],byval));
        }else lemo_pg_unsupported("dynamic array IN unsupported");
        if(list_length(args)==1){out->kind=LEMO_PG_BOOLEAN;out->value=negated?"t":"f";}
        else{out->kind=LEMO_PG_SCALAR;out->value=negated?"not_in":"in";children(out,args,context,depth);}
    }else if(IsA(node,DistinctExpr) || IsA(node,NullIfExpr)){
        DistinctExpr *d=(DistinctExpr *)node;char *name=get_opname(d->opno);
        if(!name || strcmp(name,"=") || list_length(d->args)!=2 || get_func_namespace(d->opfuncid)!=PG_CATALOG_NAMESPACE || !func_strict(d->opfuncid))
            lemo_pg_unsupported("unsupported conditional equality operator");
        out->kind=LEMO_PG_SCALAR;out->value=IsA(node,NullIfExpr)?"null_if":"distinct_from";children(out,d->args,context,depth);
    }else if(IsA(node,OpExpr)){
        OpExpr *o=(OpExpr *)node;char *name=get_opname(o->opno);
        if(name && (!strcmp(name,"~~") || !strcmp(name,"!~~")) && get_func_namespace(o->opfuncid)==PG_CATALOG_NAMESPACE && func_strict(o->opfuncid)){
            List *args=o->args;
            if(list_length(args)==2 && IsA(lsecond(args),FuncExpr)){
                FuncExpr *escape=lsecond(args);char *function=get_func_name(escape->funcid);
                if(function && !strcmp(function,"like_escape") && get_func_namespace(escape->funcid)==PG_CATALOG_NAMESPACE && list_length(escape->args)==2)
                    args=list_make3(linitial(args),linitial(escape->args),lsecond(escape->args));
            }
            out->kind=LEMO_PG_SCALAR;out->value=!strcmp(name,"~~")?"like":"not_like";children(out,args,context,depth);return out;
        }
        if(name && !strcmp(name,"||") && get_func_namespace(o->opfuncid)==PG_CATALOG_NAMESPACE &&
            func_strict(o->opfuncid) && list_length(o->args)==2 && (exprType(node)==TEXTOID || exprType(node)==BYTEAOID)){
            /* Do not alias strict || to the NULL-skipping concat function. */
            out->kind=LEMO_PG_SCALAR;out->value=LEMO_CONCAT_OPERATOR_NAME;children(out,o->args,context,depth);return out;
        }
        if(name && !strcmp(name,"%") && get_func_namespace(o->opfuncid)==PG_CATALOG_NAMESPACE && func_strict(o->opfuncid)){
            out->kind=LEMO_PG_SCALAR;out->value="mod";children(out,o->args,context,depth);return out;
        }
        if(get_func_namespace(o->opfuncid)!=PG_CATALOG_NAMESPACE || !func_strict(o->opfuncid) || !name ||
            (strcmp(name,"=") && strcmp(name,"<>") && strcmp(name,"<") && strcmp(name,">") && strcmp(name,"<=") && strcmp(name,">=") && strcmp(name,"+") && strcmp(name,"-") && strcmp(name,"*") && strcmp(name,"/")))lemo_pg_unsupported("unsupported comparison operator");
        /* Match bound-query unary plus normalization before interning a
         * descriptor, including the operand's numeric typmod. */
        if(!strcmp(name,"+") && list_length(o->args)==1)
            return owned_expr(linitial(o->args),context,depth+1);
        const bool arithmetic=!strcmp(name,"+") || !strcmp(name,"-") || !strcmp(name,"*") || !strcmp(name,"/");
        out->kind=arithmetic?LEMO_PG_ARITHMETIC:LEMO_PG_COMPARE;
        out->value=name;
        children(out,o->args,context,depth);
    }else if(IsA(node,BoolExpr)){
        BoolExpr *b=(BoolExpr *)node;
        if(b->boolop==NOT_EXPR){out->kind=LEMO_PG_SCALAR;out->value="not";children(out,b->args,context,depth);return out;}
        if(b->boolop!=AND_EXPR && b->boolop!=OR_EXPR)lemo_pg_unsupported("NOT expression unsupported");
        out->kind=b->boolop==AND_EXPR?LEMO_PG_AND:LEMO_PG_OR;children(out,b->args,context,depth);
    }else if(IsA(node,BooleanTest)){
        BooleanTest *test=(BooleanTest *)node;
        if(exprType((Node *)test->arg)!=BOOLOID)lemo_pg_unsupported("boolean test requires BOOLEAN input");
        if(test->booltesttype==IS_UNKNOWN || test->booltesttype==IS_NOT_UNKNOWN){
            out->kind=test->booltesttype==IS_UNKNOWN?LEMO_PG_IS_NULL:LEMO_PG_IS_NOT_NULL;
            children(out,list_make1(test->arg),context,depth);
        }else{
            bool positive=test->booltesttype==IS_TRUE || test->booltesttype==IS_FALSE;
            bool value=test->booltesttype==IS_TRUE || test->booltesttype==IS_NOT_TRUE;
            if(test->booltesttype!=IS_TRUE && test->booltesttype!=IS_NOT_TRUE && test->booltesttype!=IS_FALSE && test->booltesttype!=IS_NOT_FALSE)
                lemo_pg_unsupported("unsupported boolean test");
            out->kind=LEMO_PG_SCALAR;out->value="distinct_from";
            children(out,list_make2(test->arg,makeBoolConst(value,false)),context,depth);
            if(positive){LemoPgExpr *comparison=palloc(sizeof(*comparison));*comparison=*out;
                out->value="not";out->children=1;out->args=palloc(sizeof(*out->args));out->args[0]=comparison;}
        }
    }else if(IsA(node,NullTest)){
        NullTest *n=(NullTest *)node;if(n->argisrow)lemo_pg_unsupported("row NULL test");out->kind=n->nulltesttype==IS_NULL?LEMO_PG_IS_NULL:LEMO_PG_IS_NOT_NULL;children(out,list_make1(n->arg),context,depth);
    }else if(IsA(node,FuncExpr)){
        FuncExpr *f=(FuncExpr *)node;
        const char *name=mapped_scalar_call(f,get_func_name(f->funcid));
        if(name){
            if(!strcmp(name,LEMO_DATE_EXTRACT_NAME)){
                if(!IsA(linitial(f->args),Const))lemo_pg_unsupported("EXTRACT requires fixed field literal");
                Oid source=exprType(lsecond(f->args));
                if(source!=DATEOID && source!=TIMESTAMPOID && source!=TIMEOID)lemo_pg_unsupported("EXTRACT requires DATE, TIMESTAMP or TIME input");
            }
            if((!strcmp(name,"lower") || !strcmp(name,"upper")) && !lc_ctype_is_c(f->inputcollid))lemo_pg_unsupported("LOWER requires C character classification");
            if(!strcmp(name,"trunc") && f->funcresulttype==NUMERICOID && list_length(f->args)==2){
                Node *scale=lsecond(f->args);
                while(IsA(scale,RelabelType) || (IsA(scale,FuncExpr) && ((FuncExpr *)scale)->funcformat!=COERCE_EXPLICIT_CALL && list_length(((FuncExpr *)scale)->args)==1))
                    scale=IsA(scale,RelabelType)?(Node *)((RelabelType *)scale)->arg:linitial(((FuncExpr *)scale)->args);
                /* A validating Param is represented as NULL by owned_expr;
                 * never mistake that placeholder for a fixed NULL scale. */
                if(!IsA(scale,Const))lemo_pg_unsupported("DECIMAL TRUNC scale requires a fixed integer literal or NULL");
            }
            if(f->funcvariadic)lemo_pg_unsupported("variadic array function unsupported");
            List *args=NIL;ListCell *cell;
            foreach(cell,f->args){Node *arg=lfirst(cell);
                /* Variadic any text concatenation leaves literals UNKNOWN. */
                if((!strcmp(name,"concat") || !strcmp(name,"concat_ws")) && exprType(arg)==UNKNOWNOID){
                    arg=coerce_to_target_type(NULL,arg,UNKNOWNOID,TEXTOID,-1,COERCION_IMPLICIT,COERCE_IMPLICIT_CAST,-1);
                    if(!arg)lemo_pg_unsupported("CONCAT literal conversion failed");
                }
                args=lappend(args,arg);
            }
            out->kind=LEMO_PG_SCALAR;out->value=(!strcmp(name,"round") && f->funcresulttype==FLOAT8OID && list_length(args)==1)?"round_even":name;children(out,args,context,depth);return out;
        }
        if(!f->args)lemo_pg_unsupported("function call without cast argument unsupported");
        Oid source=exprType(linitial(f->args));int32 typmod=exprTypmod(node);
        if(list_length(f->args)==1 && ((f->funcid==F_TIMESTAMP_DATE && source==DATEOID && f->funcresulttype==TIMESTAMPOID) ||
            (f->funcid==F_DATE_TIMESTAMP && source==TIMESTAMPOID && f->funcresulttype==DATEOID))){
            out->kind=LEMO_PG_CAST;children(out,f->args,context,depth);return out;
        }
        if(f->funcformat==COERCE_EXPLICIT_CALL || get_func_namespace(f->funcid)!=PG_CATALOG_NAMESPACE ||
            !native_numeric_oid(source) || !native_numeric_oid(f->funcresulttype) ||
            (list_length(f->args)!=1 && !(f->funcresulttype==NUMERICOID && list_length(f->args)==2)))lemo_pg_unsupported(psprintf("function or explicit cast unsupported: %s source=%u target=%u args=%d form=%d",get_func_name(f->funcid),source,f->funcresulttype,list_length(f->args),f->funcformat));
        out->kind=(f->funcformat==COERCE_IMPLICIT_CAST && f->funcresulttype==NUMERICOID && typmod<0)?LEMO_PG_NUMERIC_WIDEN:LEMO_PG_CAST;
        if(f->funcresulttype==NUMERICOID && typmod>=VARHDRSZ){out->precision=((typmod-VARHDRSZ)>>16)&65535;out->scale=(typmod-VARHDRSZ)&2047;}
        if(f->funcresulttype==NUMERICOID && typmod>=VARHDRSZ &&
            IsA(linitial(f->args),Param) && ((Param *)linitial(f->args))->paramkind==PARAM_EXTERN && source==NUMERICOID){
            /* An explicit fixed numeric cast supplies this direct parameter's
             * public scale. Copy only the owned export node, never the cached Query. */
            Param *parameter=copyObject(linitial(f->args));parameter->paramtypmod=typmod;
            children(out,list_make1(parameter),context,depth);
        }else children(out,list_make1(linitial(f->args)),context,depth);
    }else if(IsA(node,Aggref)){
        if(!context->block.native_aggregates)native_unsupported("unsupported_aggregate_scope","native aggregate requires its owning query scope");
        return native_aggregate_value((Aggref *)node,context);
    }else if(IsA(node,CaseExpr)){
        CaseExpr *c=(CaseExpr *)node;List *args=NIL;ListCell *cell;Node *saved=context->case_argument;
        if(c->arg)context->case_argument=(Node *)c->arg;
        foreach(cell,c->args){CaseWhen *when=lfirst(cell);args=lappend(args,when->expr);args=lappend(args,when->result);}
        args=lappend(args,c->defresult);out->kind=LEMO_PG_CASE;children(out,args,context,depth);context->case_argument=saved;
    }else if(IsA(node,MinMaxExpr)){
        MinMaxExpr *m=(MinMaxExpr *)node;
        if(m->op!=IS_GREATEST && m->op!=IS_LEAST)lemo_pg_unsupported("unsupported extremum expression");
        if(m->minmaxtype==TEXTOID && !lc_collate_is_c(m->inputcollid))lemo_pg_unsupported("extremum text requires C collation");
        out->kind=LEMO_PG_SCALAR;out->value=m->op==IS_GREATEST?"greatest":"least";children(out,m->args,context,depth);
    }else if(IsA(node,CoalesceExpr)){out->kind=LEMO_PG_COALESCE;children(out,((CoalesceExpr *)node)->args,context,depth);
    }else if(IsA(node,RelabelType)){
        RelabelType *cast=(RelabelType *)node;
        /* PG can already emit a no-op relabel when dropping a NUMERIC
         * typmod. No declared scale means no new rounding boundary. */
        bool unbounded_numeric=cast->resulttype==NUMERICOID && cast->resulttypmod<VARHDRSZ;
        const NativeResultRelabel result_relabel = native_result_relabel(cast);
        /* HUGEINT stays native through the last relational operator. The
         * LP root owns its checked export, including for a bare SUM.
         * UBIGINT keeps its existing top-level conversion. */
        if (result_relabel == NATIVE_RESULT_HUGEINT ||
            (result_relabel == NATIVE_RESULT_UBIGINT && context->block.scope && context->block.scope->parent))
            return owned_expr((Node *)cast->arg, context, depth + 1);
        if (result_relabel == NATIVE_RESULT_UBIGINT || (cast->relabelformat == COERCE_EXPLICIT_CAST && !unbounded_numeric)) {
            out->kind=LEMO_PG_CAST;children(out,list_make1(cast->arg),context,depth);return out;
        }
        LemoPgExpr *child=owned_expr((Node *)cast->arg,context,depth+1);
        /* An implicit same-type relabel can carry the observed result typmod
         * of an OpExpr/FuncExpr. Never push an explicit CAST into its operand. */
        if(cast->relabelformat==COERCE_IMPLICIT_CAST && cast->resulttype==NUMERICOID &&
           cast->resulttypmod>=VARHDRSZ && child->type==out->type && !child->precision &&
           (child->kind==LEMO_PG_ARITHMETIC || child->kind==LEMO_PG_SCALAR)){
            child->precision=out->precision;
            child->scale=out->scale;
        }
        return child;
    }else if(IsA(node,WindowFunc)){
        return native_window_value((WindowFunc *)node,context);
    }
    else if(IsA(node,GroupingFunc)){
        GroupingFunc *g=(GroupingFunc *)node;StringInfoData keys;ListCell *cell;
        out->kind=LEMO_PG_GROUPING;initStringInfo(&keys);
        foreach(cell,g->cols)appendStringInfo(&keys,"%d ",lfirst_int(cell));
        out->value=keys.data;
        children(out,g->args,context,depth);
    }
    else lemo_pg_unsupported(psprintf("unsupported expression node tag=%d",(int)nodeTag(node)));
    /* PG can fold a typed inner projection to Const. Keep its declared
     * precision at that boundary, not just at the final RowDescription. */
    if(IsA(node,Const) && exprType(node)==NUMERICOID && exprTypmod(node)>=VARHDRSZ){
        int32 typmod=exprTypmod(node)-VARHDRSZ;LemoPgExpr *cast=palloc0(sizeof(*cast));
        cast->kind=LEMO_PG_CAST;cast->type=1;cast->precision=(typmod>>16)&65535;cast->scale=typmod&2047;
        cast->children=1;cast->args=palloc(sizeof(LemoPgExpr *));cast->args[0]=out;return cast;
    }
    return out;
}

static void verify_mapping(Oid relid,const char *wire) {
    void *volatile binding=NULL;LemoPgError error;volatile Relation relation=NULL;uint32_t i;
    binding=lemo_pg_binding(wire,&error);if(!binding)lemo_pg_abi_error(&error);
    PG_TRY();{
        if(strcmp(lemo_pg_mapped_table_id(relid),lemo_pg_source_table_id(binding)))lemo_pg_unsupported("foreign table identity changed or missing; rebind before reprepare");
        relation=table_open(relid,AccessShareLock);
        if(RelationGetDescr(relation)->natts!=(int)lemo_pg_field_count(binding))lemo_pg_unsupported("foreign table Schema width differs from fixed source");
        for(i=0;i<lemo_pg_field_count(binding);++i){LemoPgField field;Form_pg_attribute attr=TupleDescAttr(RelationGetDescr(relation),i);
            if(!lemo_pg_field(binding,i,&field) || attr->attisdropped || attr->atttypid!=lemo_pg_output_type(field.type) ||
                ((field.type==11 || field.type==12 || field.type==13) && attr->atttypmod!=-1 && attr->atttypmod!=6) ||
                (field.type==18 && attr->atttypmod!=(int32)((20<<16)+VARHDRSZ)) ||
                (field.type==1 && attr->atttypmod!=(int32)(((field.precision<<16)|field.scale)+VARHDRSZ)) ||
                strcmp(NameStr(attr->attname),field.name) || attr->attnotnull==field.nullable)lemo_pg_unsupported("foreign table mapping is stale or unsupported; refresh Schema before reprepare");
        }
    }PG_FINALLY();{if(relation)table_close(relation,AccessShareLock);lemo_pg_plan_free(binding);}PG_END_TRY();
}
static void get_bindings(List *rtable,List *seeds,PlanContext *context) {
    ListCell *cell;int index=0,count=0,i;const char *names[128],*unique_names[128];int unique_index[128],unique_count=0;Oid relids[128];
    void *volatile sources=NULL;
    foreach(cell,rtable){RangeTblEntry *r=lfirst(cell);++index;
        if(index>=257)lemo_pg_unsupported("too many range table entries");
        if(r->rtekind==RTE_SUBQUERY || r->rtekind==RTE_CTE || r->rtekind==RTE_VALUES || r->rtekind==RTE_FUNCTION || r->rtekind==RTE_RESULT)continue;
        if(r->rtekind==RTE_JOIN){if(!supported_join(r->jointype))lemo_pg_unsupported("outer Join unsupported");continue;}
        if(r->rtekind!=RTE_RELATION || !lemo_pg_mapped(r->relid) || count>=128)lemo_pg_unsupported("business queries require only registered foreign sources");
        context->block.relation_ids[index]=count+1;names[count]=lemo_pg_mapped_source(r->relid);relids[count++]=r->relid;
    }
    context->sources=count;if(!count){if(seeds)lemo_pg_unsupported("unexpected source bindings");return;}
    if(seeds){
        if(list_length(seeds)!=count)lemo_pg_unsupported("cached source description count mismatch");
        for(i=0;i<count;++i){Node *seed=list_nth(seeds,i);
            if(!IsA(seed,String))lemo_pg_unsupported("invalid cached source description");
            context->bindings[i]=strVal(seed);verify_mapping(relids[i],context->bindings[i]);
        }
        return;
    }
    for(i=0;i<count;++i){int j;for(j=0;j<unique_count;++j)if(!strcmp(names[i],unique_names[j]))break;
        if(j==unique_count)unique_names[unique_count++]=names[i];unique_index[i]=j;}
    sources=lemo_pg_read_sources(unique_names,unique_count);

    PG_TRY();{
        if(lemo_pg_context_count(sources)!=(uint32_t)unique_count)lemo_pg_unsupported("read context source count mismatch");
        for(i=0;i<count;++i){const char *wire=lemo_pg_context_binding(sources,unique_index[i]);
            if(!wire)lemo_pg_unsupported("missing read context source");context->bindings[i]=pstrdup(wire);verify_mapping(relids[i],wire);
        }

    }PG_FINALLY();{lemo_pg_context_free(sources);}PG_END_TRY();
}

/* copyObject clears the hint even when PREPARE and EXECUTE share a command
 * ID and timestamp. Also check the context of an uncopied Query. The hint
 * is not an execution snapshot or an authorization decision. */
static List *analysis_binding_context(void) {
    return list_make4(makeString(psprintf("%u/%u/" INT64_FORMAT, MyProc->vxid.lxid,
                                          GetCurrentCommandId(false), GetCurrentStatementStartTimestamp())),
                      makeString(pstrdup(lemo_master_endpoint)),
                      list_make1_oid(GetUserId()),
                      makeString(GetUserNameFromId(GetUserId(), false)));
}

static List *analysis_relation_keys(List *relations) {
    List *keys = NIL;
    ListCell *cell;
    foreach(cell, relations) {
        RangeTblEntry *r = lfirst_node(RangeTblEntry, cell);
        if (r->rtekind != RTE_RELATION || !lemo_pg_mapped(r->relid)) return NIL;
        keys = lappend(keys, list_make2(list_make1_oid(r->relid),
                                        makeString(pstrdup(lemo_pg_mapped_source(r->relid)))));
    }
    return keys;
}

static void remember_analysis_bindings(Query *query, List *relations, const PlanContext *context) {
    List *bindings = NIL;
    query->externalSourceBindings = NIL;
    if (!context->sources || context->sources != list_length(relations)) return;
    List *keys = analysis_relation_keys(relations);
    if (!keys) return;
    for (int i = 0; i < context->sources; ++i)
        bindings = lappend(bindings, makeString(pstrdup(context->bindings[i])));
    query->externalSourceBindings = list_make3(analysis_binding_context(), keys, bindings);
}

static List *planning_bindings(const Query *query, List *relations) {
    List *hint = query->externalSourceBindings;
    if (!hint || !lemo_master_endpoint || !*lemo_master_endpoint ||
        !equal(linitial(hint), analysis_binding_context()) ||
        !equal(lsecond(hint), analysis_relation_keys(relations))) return NIL;
    return lthird(hint);
}

/* Fixed source descriptions are shared only while preparing one Query tree.
 * Keep occurrence-specific PG mapping verification and all permission checks. */
typedef struct NativeSourceBinding {const char *name;const char *wire;} NativeSourceBinding;
static void native_analysis_bindings(QueryScope *scope,List *relations,PlanContext *context){
    QueryScope *owner=scope;while(owner->parent)owner=owner->parent;
    while(owner->native_source_owner)owner=owner->native_source_owner;
    List *seeds=NIL;ListCell *cell;bool complete=true;
    foreach(cell,relations){
        RangeTblEntry *r=lfirst(cell);
        if(r->rtekind!=RTE_RELATION)continue;
        if(!lemo_pg_mapped(r->relid)){get_bindings(relations,NIL,context);return;}
        const char *name=lemo_pg_mapped_source(r->relid);NativeSourceBinding *found=NULL;ListCell *item;
        foreach(item,owner->native_source_bindings){NativeSourceBinding *binding=lfirst(item);if(!strcmp(binding->name,name)){found=binding;break;}}
        if(!found){complete=false;break;}
        seeds=lappend(seeds,makeString((char *)found->wire));
    }
    get_bindings(relations,complete?seeds:NIL,context);
    if(complete)return;
    uint32 index=0;
    foreach(cell,relations){
        RangeTblEntry *r=lfirst(cell);if(r->rtekind!=RTE_RELATION)continue;
        const char *name=lemo_pg_mapped_source(r->relid);bool found=false;ListCell *item;
        foreach(item,owner->native_source_bindings){NativeSourceBinding *binding=lfirst(item);if(!strcmp(binding->name,name)){found=true;break;}}
        if(!found){NativeSourceBinding *binding=palloc(sizeof(*binding));binding->name=pstrdup(name);binding->wire=pstrdup(context->bindings[index]);owner->native_source_bindings=lappend(owner->native_source_bindings,binding);}
        ++index;
    }
}
/* Query-local indexes never escape their scope. Only real relation bindings
 * enter the flat owned graph, in deterministic depth-first order. */
static QueryScope *cte_scope(QueryScope *scope,RangeTblEntry *r) {
    ListCell *cell;

    for(Index level=0;level<r->ctelevelsup;++level){scope=scope->parent;if(!scope)lemo_pg_unsupported("invalid CTE scope level");}
    foreach(cell,scope->ctes){QueryScope *body=lfirst(cell);if(!strcmp(body->cte_name,r->ctename)){if(r->self_reference && !body->native_recursive)lemo_pg_unsupported("invalid recursive CTE owner");return body;}}
    lemo_pg_unsupported(psprintf("unbound CTE scope: %s at level %u",r->ctename,r->ctelevelsup));return NULL;
}
/* Reuse the ordinary derived-Query ingress. PG's preprocess_function_rtes
 * performs the same RTE kind normalization for inlineable SQL SRFs; here only
 * the fixed integer builtin is wrapped, without PG evaluation or execution. */
static void native_series_query(RangeTblEntry *r) {
    if(r->rtekind!=RTE_FUNCTION)return;
    const int functions=list_length(r->functions);
    if(!r->lateral && functions==1)return; // Preserve the fixed single FROM Range path.
    if(functions<1 || functions>32)
        native_unsupported("unsupported_set_function","integer function input requires 1..32 generators");
    if(r->funcordinality) {
        if(!r->eref || list_length(r->eref->colnames)!=functions+1)native_unsupported("unsupported_lateral_source","ordinal integer input output width");
        ListCell *cell;foreach(cell,r->functions){
            (void)integer_series_call_mode(lfirst_node(RangeTblFunction,cell),r->lateral);
        }
        return; // Keep the real PG ordinality authority; v29/v31 export this input directly.
    }
    if(!r->eref || list_length(r->eref->colnames)!=functions)
        native_unsupported("unsupported_set_function","integer function input output width");
    Query *subquery=makeNode(Query);subquery->commandType=CMD_SELECT;
    subquery->hasTargetSRFs=true;subquery->jointree=makeFromExpr(NIL,NULL);
    ListCell *cell;int position=0;
    foreach(cell,r->functions){
        FuncExpr *function=copyObject(integer_series_call_mode(lfirst_node(RangeTblFunction,cell),r->lateral));
        // The derived Query adds exactly one lexical level for every call.
        // Preserve its bound OID, varno/attno and original nulling relations.
        IncrementVarSublevelsUp((Node *)function,1,0);
        subquery->targetList=lappend(subquery->targetList,makeTargetEntry((Expr *)function,position+1,pstrdup(strVal(list_nth(r->eref->colnames,position))),false));++position;
    }
    List *checks=NIL;function_checks((Node *)subquery,&checks);
    // Keep the parent RTE index, alias/eref, lateral and all security fields.
    // The kind transition makes repeated scope construction/rebind idempotent.
    r->subquery=subquery;r->functions=NIL;r->funcordinality=false;r->rtekind=RTE_SUBQUERY;
}
static QueryScope *query_scope(Query *query,QueryScope *parent,int depth) {
    QueryScope *scope;ListCell *cell;int index=0;
    if(depth>=64 || list_length(query->rtable)>256 || list_length(query->cteList)>256)lemo_pg_unsupported("query scope limits");
    scope=palloc0(sizeof(*scope));scope->query=query;scope->parent=parent;
    /* Publish definition identity before descending into its term, while
     * keeping self-reference out of the ordinary child dependency graph. */
    if(parent)foreach(cell,parent->query->cteList){CommonTableExpr *cte=lfirst(cell);if(cte->ctequery==(Node *)query){
        if(cte->search_clause || cte->cycle_clause)lemo_pg_unsupported("recursive SEARCH/CYCLE requires owned metadata");
        scope->cte_name=cte->ctename;scope->native_recursive=cte->cterecursive;
        scope->native_materialized=cte->cterecursive || cte->ctematerialized==CTEMaterializeAlways ||
            contain_volatile_functions(cte->ctequery);
        parent->ctes=lappend(parent->ctes,scope);break;
    }}
    if(scope->native_recursive && (!query->setOperations || !IsA(query->setOperations,SetOperationStmt) || ((SetOperationStmt *)query->setOperations)->op!=SETOP_UNION || query->sortClause || query->limitCount || query->limitOffset))
        lemo_pg_unsupported("recursive CTE requires an unmodified UNION anchor and term");
    foreach(cell,query->cteList){CommonTableExpr *cte=lfirst(cell);
        if(!IsA(cte->ctequery,Query))lemo_pg_unsupported("invalid retained CTE");
        (void)query_scope((Query *)cte->ctequery,scope,depth+1);
    }
    foreach(cell,query->rtable){RangeTblEntry *r=lfirst(cell);++index;
        native_series_query(r);
        if(r->rtekind==RTE_SUBQUERY)scope->children[index]=query_scope(r->subquery,scope,depth+1);
        else if(r->rtekind==RTE_CTE){QueryScope *owner=cte_scope(scope,r);if(r->self_reference)scope->recursive_input[index]=owner;else scope->children[index]=owner;}
        else if(r->rtekind==RTE_FUNCTION){
            const int functions=list_length(r->functions);
            if(functions<1 || functions>32 || (functions!=1 && !r->funcordinality))lemo_pg_unsupported("invalid raw integer function input");
            ListCell *function;foreach(function,r->functions)(void)integer_series_call_mode(lfirst_node(RangeTblFunction,function),r->lateral && r->funcordinality);
        }else if(r->rtekind!=RTE_RELATION && r->rtekind!=RTE_JOIN && r->rtekind!=RTE_VALUES)lemo_pg_unsupported("unsupported query source kind");
    }
    return scope;
}
static void scope_relations(QueryScope *scope,List **relations,List **seen) {
    ListCell *cell;int index=0;
    check_stack_depth();if(list_member_ptr(*seen,scope))return;
    if(list_length(*seen)>=10000)lemo_pg_unsupported("query scope graph limit");*seen=lappend(*seen,scope);
    foreach(cell,scope->ctes)scope_relations(lfirst(cell),relations,seen);
    foreach(cell,scope->native_sublinks)scope_relations(((NativeSubLinkScope *)lfirst(cell))->scope,relations,seen);
    foreach(cell,scope->query->rtable){RangeTblEntry *r=lfirst(cell);++index;
        if(r->rtekind==RTE_RELATION){*relations=lappend(*relations,r);scope->relation_ids[index]=list_length(*relations);}
        else if(scope->children[index])scope_relations(scope->children[index],relations,seen);
    }
}

/* Child result signatures are fixed first. Refresh outer Vars by position,
 * before re-resolving operators/casts, rather than by display names. */
typedef struct NativeOutputDeclaration {Oid type;int32 typmod;Oid collation;} NativeOutputDeclaration;
static NativeOutputDeclaration native_output_declaration(Query *query,TargetEntry *target){
    if(!target || target->resjunk)lemo_pg_unsupported("invalid derived field reference");
    if(query->setOperations){SetOperationStmt *set=(SetOperationStmt *)query->setOperations;int column=target->resno-1;
        if(column<0 || column>=list_length(set->colTypes))lemo_pg_unsupported("invalid derived set field reference");
        NativeOutputDeclaration result={list_nth_oid(set->colTypes,column),list_nth_int(set->colTypmods,column),list_nth_oid(set->colCollations,column)};return result;}
    NativeOutputDeclaration result={exprType((Node *)target->expr),exprTypmod((Node *)target->expr),exprCollation((Node *)target->expr)};return result;
}
static Node *refresh_derived_var(Node *node,void *opaque) {
    QueryScope *scope=opaque;Query *query=scope->query;
    if(!node || IsA(node,Query))return node;
    if(IsA(node,Var)){
        Var *v=copyObject((Var *)node);
        /* Correlated Vars keep their lexical identity, but use the converted
         * field type of that same ancestor binding. No expression is pulled
         * across a query boundary and varlevelsup/varno/attno remain unchanged. */
        QueryScope *binding = native_var_scope(scope, v);
        query=binding->query;
        if(query->setOperations){
            /* Set-result Vars name output positions, not the left branch's
             * original type. Preserve the already chosen common declaration. */
            SetOperationStmt *set=(SetOperationStmt *)query->setOperations;
            if(v->varattno<=0 || v->varattno>list_length(set->colTypes))lemo_pg_unsupported("invalid set output reference");
            v->vartype=list_nth_oid(set->colTypes,v->varattno-1);v->vartypmod=list_nth_int(set->colTypmods,v->varattno-1);v->varcollid=list_nth_oid(set->colCollations,v->varattno-1);
            return (Node *)v;
        }
        if(v->varno>0 && v->varno<=list_length(query->rtable)){
            RangeTblEntry *r=rt_fetch(v->varno,query->rtable);
            if(r->rtekind==RTE_VALUES){
                if(v->varattno<=0 || v->varattno>list_length(r->coltypes))lemo_pg_unsupported("invalid VALUES column");
                v->vartype=list_nth_oid(r->coltypes,v->varattno-1);v->vartypmod=list_nth_int(r->coltypmods,v->varattno-1);v->varcollid=list_nth_oid(r->colcollations,v->varattno-1);
            }else if(binding->children[v->varno] || binding->recursive_input[v->varno]){QueryScope *producer=binding->children[v->varno]?binding->children[v->varno]:binding->recursive_input[v->varno];Query *child=producer->query;
                NativeOutputDeclaration declaration=native_output_declaration(child,get_tle_by_resno(child->targetList,v->varattno));
                v->vartype=declaration.type;v->vartypmod=declaration.typmod;v->varcollid=declaration.collation;
            }
        }
        return (Node *)v;
    }
    Node *updated=expression_tree_mutator(node,refresh_derived_var,opaque);
    if(IsA(node,FuncExpr)){
        FuncExpr *before=(FuncExpr *)node,*after=(FuncExpr *)updated;
        if(before->funcformat==COERCE_IMPLICIT_CAST && list_length(before->args)==1 && get_func_namespace(before->funcid)==PG_CATALOG_NAMESPACE){
            Oid source=exprType(linitial(before->args)),target=before->funcresulttype;
            bool integer_widen=(source==INT2OID && (target==INT4OID || target==INT8OID)) || (source==INT4OID && target==INT8OID);
            /* A derived field was rebound by DuckDB. The old PG widening
             * function no longer describes that input; let the native Binder
             * choose the common type. Explicit user casts are retained. */
            if(integer_widen && exprType(linitial(after->args))!=source)return linitial(after->args);
        }
    }
    return updated;
}
static LemoPgExpr *combine(LemoPgExpr *left,LemoPgExpr *right) {
    LemoPgExpr *result;if(!left)return right;if(!right)return left;result=palloc0(sizeof(*result));result->kind=LEMO_PG_AND;result->type=2;result->children=2;
    result->args=palloc(sizeof(LemoPgExpr *)*2);result->args[0]=left;result->args[1]=right;return result;
}
/* The reserved, unused INSERT CTE is an explicit write scope. Inspect the
 * analyzed VALUES nodes; no expression in this declaration is executed. */
static char *overwrite_partition_values(Query *q) {
    CommonTableExpr *cte;
    Query *values;
    RangeTblEntry *input;
    ListCell *row;
    if (!q->cteList) return NULL;
    if (list_length(q->cteList) != 1 || q->hasRecursive)
        lemo_pg_unsupported("INSERT supports only the lemo_overwrite_partitions CTE");
    cte = linitial_node(CommonTableExpr, q->cteList);
    if (strcmp(cte->ctename, "lemo_overwrite_partitions") || cte->cterefcount ||
        cte->aliascolnames || cte->ctematerialized != CTEMaterializeDefault || !IsA(cte->ctequery, Query))
        lemo_pg_unsupported("overwrite requires an unused lemo_overwrite_partitions AS (VALUES ...) declaration");
    values = castNode(Query, cte->ctequery);
    if (values->commandType != CMD_SELECT || values->cteList || list_length(values->rtable) != 1 ||
        list_length(values->targetList) != 1 || values->sortClause || values->limitCount ||
        values->limitOffset || values->rowMarks)
        lemo_pg_unsupported("overwrite requires a single column of literal VALUES");
    if (!values->jointree || values->jointree->quals ||
        list_length(values->jointree->fromlist) != 1 || values->distinctClause ||
        values->groupClause || values->groupingSets || values->havingQual ||
        values->windowClause || values->setOperations || values->hasTargetSRFs ||
        !IsA(linitial(values->jointree->fromlist), RangeTblRef) ||
        linitial_node(RangeTblRef, values->jointree->fromlist)->rtindex != 1)
        lemo_pg_unsupported("overwrite scope must be an unfiltered VALUES declaration");
    TargetEntry *projection = linitial_node(TargetEntry, values->targetList);
    if (projection->resjunk || !IsA(projection->expr, Var) ||
        ((Var *)projection->expr)->varno != 1 || ((Var *)projection->expr)->varattno != 1 ||
        ((Var *)projection->expr)->varlevelsup)
        lemo_pg_unsupported("overwrite scope must project the literal VALUES column");
    input = linitial_node(RangeTblEntry, values->rtable);
    if (input->rtekind != RTE_VALUES || input->alias || !input->values_lists || list_length(input->values_lists) > 10000)
        lemo_pg_unsupported("overwrite requires 1 to 10000 partition values");
    foreach(row, input->values_lists) {
        List *entry = lfirst(row);
        if (list_length(entry) != 1) lemo_pg_unsupported("overwrite requires a single VALUES column");
        Node *value = linitial(entry);
        while (IsA(value, RelabelType) || IsA(value, FuncExpr)) {
            if (IsA(value, RelabelType)) value = (Node *)((RelabelType *)value)->arg;
            else {
                FuncExpr *cast = (FuncExpr *)value;
                bool numeric_typmod = cast->funcid == F_NUMERIC_NUMERIC_INT4 &&
                    list_length(cast->args) == 2 && IsA(lsecond(cast->args), Const) &&
                    ((Const *)lsecond(cast->args))->consttype == INT4OID &&
                    !((Const *)lsecond(cast->args))->constisnull;
                if (cast->funcformat == COERCE_EXPLICIT_CALL ||
                    (list_length(cast->args) != 1 && !numeric_typmod) ||
                    get_func_namespace(cast->funcid) != PG_CATALOG_NAMESPACE)
                    lemo_pg_unsupported("overwrite scope requires literals and built-in casts");
                value = linitial(cast->args);
            }
        }
        if (!IsA(value, Const)) lemo_pg_unsupported("overwrite scope requires literal values");
    }
    /* VALUES can lose the common NUMERIC typmod when one row is NULL.
     * Use the normal Binder preparation on an owned scope before export. */
    values = copyObject(values);
    native_prepare_query_types(NULL, values);
    PlanContext context;
    memset(&context, 0, sizeof(context));
    context.validating = true;
    void *volatile owned = NULL;
    char *wire = NULL;
    PG_TRY(); {
        owned = native_composition_value(values, &context, NIL);
        wire = pstrdup(lemo_pg_plan_wire(owned));
    } PG_FINALLY(); {lemo_pg_plan_free(owned);} PG_END_TRY();
    return wire;
}
/* Keep PG assignment coercions outside the source query. Pushing them into
 * its target list could change DISTINCT, ordering or which rows reach LIMIT.
 * The source has already been typed by the Binder, so bind the copied Vars
 * to its current output declarations, not PG's pre-analysis typmods. */
static Query *insert_source_query(Query *insert, RangeTblEntry *source, Relation relation) {
    ListCell *cell;
    int column = 0;
    bool project = false;
    List *targets = copyObject(insert->targetList);
    foreach(cell, targets) {
        TargetEntry *target = lfirst_node(TargetEntry, cell);
        Form_pg_attribute attr = TupleDescAttr(RelationGetDescr(relation), column);
        Expr *input = target->expr;
        ++column;
        if (target->resjunk || target->resno != column || attr->attisdropped ||
            attr->attgenerated || attr->attidentity)
            lemo_pg_unsupported("INSERT target mapping/defaults/generated columns are unsupported");
        if (IsA(input, FuncExpr)) {
            FuncExpr *cast = (FuncExpr *)input;
            int32 typmod;
            if (attr->atttypid != NUMERICOID || attr->atttypmod < VARHDRSZ ||
                cast->funcid != F_NUMERIC_NUMERIC_INT4 || cast->funcresulttype != NUMERICOID ||
                cast->funcformat != COERCE_IMPLICIT_CAST || cast->funcretset ||
                list_length(cast->args) != 2 || !exprIsLengthCoercion((Node *)cast, &typmod) ||
                typmod != attr->atttypmod)
                lemo_pg_unsupported("INSERT requires a matching NUMERIC target conversion");
            input = linitial(cast->args);
            project = true;
        }
        if (!IsA(input, Var))
            lemo_pg_unsupported("INSERT target mapping/defaults/generated columns are unsupported");
        Var *var = (Var *)input;
        if (var->varlevelsup || var->varattno != column || var->vartype != attr->atttypid ||
            var->varno <= 0 || var->varno > list_length(insert->rtable) ||
            rt_fetch(var->varno, insert->rtable) != source)
            lemo_pg_unsupported("INSERT requires exact ordered target types");
        var->varno = var->varnosyn = 1;
    }
    if (!project) return copyObject(source->subquery);
    foreach(cell, targets) {
        TargetEntry *target = lfirst_node(TargetEntry, cell);
        Var *var = IsA(target->expr, Var) ? (Var *)target->expr :
            linitial_node(Var, ((FuncExpr *)target->expr)->args);
        NativeOutputDeclaration field = native_output_declaration(source->subquery,
            get_tle_by_resno(source->subquery->targetList, var->varattno));
        if (field.type != var->vartype)
            lemo_pg_unsupported("INSERT source type changed during binding");
        var->vartypmod = field.typmod;
        var->varcollid = field.collation;
    }
    Query *select = makeNode(Query);
    RangeTblRef *ref = makeNode(RangeTblRef);
    ref->rtindex = 1;
    select->commandType = CMD_SELECT;
    select->queryId = source->subquery->queryId;
    select->rtable = list_make1(copyObject(source));
    select->jointree = makeFromExpr(list_make1(ref), NULL);
    select->targetList = targets;
    /* Collect the assignment function as well as the original checks kept
     * by the input query, including functions already inlined there. */
    lemo_pg_capture_function_permissions(select, false);
    return select;
}

/* INSERT is compiled as an owned SELECT plus a fixed target descriptor.
 * Its target ACL stays in PlannedStmt, but no ModifyTable or FDW writer runs. */
static PlannedStmt *plan_native_query(Query *q);
static PlannedStmt *plan_insert(Query *q,const char *text,int options,ParamListInfo params,planner_hook_type previous) {
    RangeTblEntry *target,*source=NULL,*target_copy;RTEPermissionInfo *permission;Relation relation;
    Query *select;PlannedStmt *planned;ListCell *cell;int index=0;const char *names[1];
    void *volatile context=NULL;char *binding=NULL;char *overwrite=NULL;
    if(!q->resultRelation || q->returningList || q->onConflict || q->hasSubLinks ||
       q->hasModifyingCTE || q->withCheckOptions || q->override!=OVERRIDING_NOT_SET ||
       !q->jointree || q->jointree->quals || list_length(q->jointree->fromlist)!=1)
        lemo_pg_unsupported("INSERT requires a full-column SELECT without RETURNING/ON CONFLICT/CTE");
    if(IsTransactionBlock() || XactReadOnly)
        ereport(ERROR,(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),errmsg("lemo INSERT requires autocommit and a writable session; PG transactions do not enlist business data")));
    overwrite=overwrite_partition_values(q);
    target=rt_fetch(q->resultRelation,q->rtable);
    if(target->rtekind!=RTE_RELATION || !lemo_pg_mapped(target->relid) || !target->perminfoindex)
        lemo_pg_unsupported("INSERT requires a mapped internal target");
    foreach(cell,q->rtable){RangeTblEntry *r=lfirst(cell);++index;
        if(index==q->resultRelation)continue;
        if(r->rtekind!=RTE_SUBQUERY || source)lemo_pg_unsupported("INSERT requires one SELECT input");source=r;
    }
    if(!source || source->subquery->commandType!=CMD_SELECT)
        lemo_pg_unsupported("INSERT requires one SELECT input; VALUES is unsupported");
    if (overwrite)
        list_nth_node(RTEPermissionInfo,q->rteperminfos,target->perminfoindex-1)->requiredPerms |= ACL_DELETE;
    ExecCheckPermissions(q->rtable,q->rteperminfos,true);
    relation=table_open(target->relid,AccessShareLock);
    if(relation->trigdesc || relation->rd_rel->relhasrules || (relation->rd_att->constr && relation->rd_att->constr->num_check))
        lemo_pg_unsupported("INSERT target triggers/rules/check constraints are unsupported");
    if(list_length(q->targetList)!=RelationGetDescr(relation)->natts)
        lemo_pg_unsupported("INSERT must provide all target columns");
    select=insert_source_query(q,source,relation);
    table_close(relation,AccessShareLock);
    names[0]=lemo_pg_mapped_source(target->relid);context=lemo_pg_read_sources(names,1);
    PG_TRY();{
        if(lemo_pg_context_count(context)!=1)lemo_pg_unsupported("INSERT target context count");
        binding=pstrdup(lemo_pg_context_binding(context,0));verify_mapping(target->relid,binding);
    }PG_FINALLY();{lemo_pg_context_free(context);}PG_END_TRY();
    select->canSetTag=true;
    planned=lemo_pg_business(select) ? lemo_pg_plan_business(select,text,options,params,previous) : plan_native_query(select);
    planned->commandType=CMD_INSERT;planned->canSetTag=q->canSetTag;
    planned->stmt_location=q->stmt_location;planned->stmt_len=q->stmt_len;
    target_copy=copyObject(target);permission=copyObject(list_nth(q->rteperminfos,target->perminfoindex-1));
    target_copy->perminfoindex=list_length(planned->permInfos)+1;
    planned->rtable=lappend(planned->rtable,target_copy);planned->permInfos=lappend(planned->permInfos,permission);
    planned->relationOids=list_append_unique_oid(planned->relationOids,target->relid);
    planned->externalBindings=lappend(planned->externalBindings,makeString(binding));
    if (overwrite) planned->externalBindings=lappend(planned->externalBindings,list_make1(makeString(overwrite)));
    planned->externalFunctionChecks=list_concat_unique_oid(planned->externalFunctionChecks,list_copy(q->externalFunctionChecks));
    add_function_dependencies(planned,planned->externalFunctionChecks);
    return planned;
}
static PlannedStmt *plan_native_query(Query *q);
static PlannedStmt *plan_cow_write(Query *q) {
    const bool updating = q->commandType == CMD_UPDATE;
    if (!q->jointree || list_length(q->rtable) != 1 || q->resultRelation != 1 ||
        list_length(q->jointree->fromlist) != 1 || !q->jointree->quals || !IsA(q->jointree->quals, OpExpr) ||
        q->returningList || q->cteList || q->hasSubLinks)
        lemo_pg_unsupported("COW write requires one mapped table and one BIGINT equality");
    if (IsInTransactionBlock(true) || XactReadOnly || XactIsoLevel != XACT_READ_COMMITTED)
        ereport(ERROR,(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),errmsg("lemo COW write requires writable READ COMMITTED autocommit")));
    RangeTblEntry *target = linitial_node(RangeTblEntry, q->rtable);
    if (target->rtekind != RTE_RELATION || !lemo_pg_mapped(target->relid) || !target->perminfoindex)
        lemo_pg_unsupported("DELETE requires a mapped internal target");
    OpExpr *equal = castNode(OpExpr, q->jointree->quals);
    if (list_length(equal->args) != 2 ||
        (equal->opfuncid != F_INT8EQ && equal->opfuncid != F_INT84EQ && equal->opfuncid != F_INT82EQ))
        lemo_pg_unsupported("DELETE requires BIGINT column = integer literal");
    Node *left = linitial(equal->args), *right = lsecond(equal->args);
    /* The Portal parser preserves explicit same-type casts as RelabelType. */
    while (IsA(right, RelabelType)) {
        RelabelType *cast = castNode(RelabelType, right);
        Node *argument = (Node *)cast->arg;
        if (cast->relabelformat != COERCE_EXPLICIT_CAST ||
            cast->resulttype != exprType(argument) || cast->resulttypmod != exprTypmod(argument))
            break;
        right = argument;
    }
    if (IsA(right, FuncExpr)) {
        FuncExpr *cast = castNode(FuncExpr, right);
        const Oid function = cast->funcid;
        if (cast->funcformat == COERCE_EXPLICIT_CAST && list_length(cast->args) == 1 &&
            IsA(linitial(cast->args), Const) &&
            (function == F_INT2_INT4 || function == F_INT2_INT8 ||
             function == F_INT4_INT2 || function == F_INT4_INT8 ||
             function == F_INT8_INT2 || function == F_INT8_INT4))
            right = eval_const_expressions(NULL, right);
    }
    if (!IsA(left, Var) || !IsA(right, Const))
        lemo_pg_unsupported("DELETE requires BIGINT column = integer literal");
    Var *column = castNode(Var,left);
    Const *literal = castNode(Const,right);
    if (column->varno != 1 || column->varlevelsup || column->varattno <= 0 ||
        column->vartype != INT8OID || literal->constisnull ||
        (literal->consttype != INT8OID && literal->consttype != INT4OID && literal->consttype != INT2OID))
        lemo_pg_unsupported("DELETE requires BIGINT column = integer literal");
    ExecCheckPermissions(q->rtable,q->rteperminfos,true);
    Relation relation = table_open(target->relid, AccessShareLock);
    if (relation->trigdesc || relation->rd_rel->relhasrules || relation->rd_rel->relrowsecurity)
        lemo_pg_unsupported("DELETE target triggers, rules and RLS are unsupported");
    int64 value = literal->consttype == INT8OID ? DatumGetInt64(literal->constvalue) :
        literal->consttype == INT4OID ? DatumGetInt32(literal->constvalue) : DatumGetInt16(literal->constvalue);
    char *field = pstrdup(NameStr(TupleDescAttr(RelationGetDescr(relation), column->varattno - 1)->attname));
    Query *select = copyObject(q);
    select->commandType = CMD_SELECT;
    select->resultRelation = 0;
    int assignment = 0;
    Const *assigned = NULL;
    if (updating) {
        if (list_length(q->targetList) != 1) lemo_pg_unsupported("UPDATE requires one constant assignment");
        TargetEntry *entry = linitial_node(TargetEntry,q->targetList);
        assignment = entry->resno;
        Expr *expression = entry->expr;
        if (IsA(expression,FuncExpr)) {
            FuncExpr *cast = castNode(FuncExpr, expression);
            if (cast->funcid == F_NUMERIC_NUMERIC_INT4 && cast->funcformat == COERCE_IMPLICIT_CAST &&
                list_length(cast->args) == 2 && IsA(linitial(cast->args),Const) &&
                IsA(lsecond(cast->args),Const))
                expression = (Expr *)eval_const_expressions(NULL,(Node *)expression);
        }
        if (entry->resjunk || assignment <= 0 || assignment > RelationGetDescr(relation)->natts ||
            assignment == column->varattno || !IsA(expression,Const))
            lemo_pg_unsupported("UPDATE requires a constant for one non-predicate column");
        Form_pg_attribute attr = TupleDescAttr(RelationGetDescr(relation),assignment-1);
        assigned = copyObject(castNode(Const,expression));
        if (attr->attisdropped || attr->attgenerated || attr->attidentity ||
            assigned->consttype != attr->atttypid || (assigned->constisnull && attr->attnotnull))
            lemo_pg_unsupported("UPDATE constant must match the writable target type");
        if (attr->atttypid == NUMERICOID && !assigned->constisnull && attr->atttypmod >= VARHDRSZ)
            assigned->consttypmod = attr->atttypmod;
    }
    select->targetList = NIL;
    for (int i = 0; i < RelationGetDescr(relation)->natts; ++i) {
        Form_pg_attribute attr = TupleDescAttr(RelationGetDescr(relation),i);
        if (attr->attisdropped) lemo_pg_unsupported("DELETE requires a complete target mapping");
        Var *var = makeVar(1,i+1,attr->atttypid,attr->atttypmod,attr->attcollation,0);
        select->targetList = lappend(select->targetList, makeTargetEntry((Expr *)var,i+1,pstrdup(NameStr(attr->attname)),false));
    }
    table_close(relation,AccessShareLock);
    BooleanTest *keep = makeNode(BooleanTest);
    OpExpr *comparison = castNode(OpExpr, select->jointree->quals);
    /* The match marker must contain the normalized BIGINT constant. */
    if (literal->consttype != INT8OID || right != lsecond(equal->args)) {
        Oid less, eq, greater;
        get_sort_group_operators(INT8OID,false,true,false,&less,&eq,&greater,NULL);
        comparison->opno = eq;
        comparison->opfuncid = F_INT8EQ;
        comparison->args = list_make2(linitial(comparison->args),
            makeConst(INT8OID,-1,InvalidOid,8,Int64GetDatum(value),false,FLOAT8PASSBYVAL));
    }
    keep->arg = (Expr *)comparison;
    keep->booltesttype = IS_NOT_TRUE;
    keep->location = -1;
    if (updating) {
        TargetEntry *entry = list_nth_node(TargetEntry,select->targetList,assignment-1);
        CaseWhen *arm = makeNode(CaseWhen);
        arm->expr = (Expr *)copyObject(comparison);
        arm->result = (Expr *)assigned;
        arm->location = -1;
        CaseExpr *choice = makeNode(CaseExpr);
        choice->casetype = exprType((Node *)entry->expr);
        choice->casecollid = exprCollation((Node *)entry->expr);
        choice->args = list_make1(arm);
        choice->defresult = entry->expr;
        choice->location = -1;
        entry->expr = (Expr *)choice;
        if (assigned->consttype == NUMERICOID && assigned->consttypmod >= VARHDRSZ)
            entry->expr = (Expr *)makeRelabelType(entry->expr, NUMERICOID, assigned->consttypmod,
                InvalidOid, COERCE_EXPLICIT_CAST);
        select->targetList = lappend(select->targetList,
            makeTargetEntry((Expr *)comparison,list_length(select->targetList)+1,
                pstrdup("__lemo_update_match"),false));
        select->jointree->quals = NULL;
    } else select->jointree->quals = (Node *)keep;
    PlannedStmt *planned = plan_native_query(select);
    int size = list_length(planned->externalBindings);
    if (size != 4) lemo_pg_unsupported("DELETE requires one native source");
    const char *binding = strVal(list_nth(planned->externalBindings,2));
    planned->commandType = q->commandType;
    planned->externalBindings = lappend(planned->externalBindings, makeString(pstrdup(binding)));
    planned->externalBindings = lappend(planned->externalBindings,
        list_make2(makeString(field),makeString(psprintf(INT64_FORMAT,value))));
    return planned;
}
static bool query_has_sublink(Node *node,void *unused) {
    (void)unused;if(!node || IsA(node,Query))return false;
    if(IsA(node,SubLink))return true;
    return expression_tree_walker(node,query_has_sublink,NULL);
}
/* The original pg_proc identity survives metadata updates to argument
 * and result types. Only these signed overloads own the PG export contract. */
static bool native_integer_sum_call(Node *node) {
    Oid function = InvalidOid;
    if (IsA(node, Aggref))
        function = ((Aggref *)node)->aggfnoid;
    else if (IsA(node, WindowFunc) && ((WindowFunc *)node)->winagg)
        function = ((WindowFunc *)node)->winfnoid;
    return function == F_SUM_INT2 || function == F_SUM_INT4 || function == F_SUM_INT8;
}
void lemo_pg_capture_function_permissions(Query *query,bool rewritten) {
    if(!query->externalFunctionChecksSet){List *functions=NIL;function_checks((Node *)query,&functions);
        if(list_length(functions)>10000)lemo_pg_unsupported("function permission identity limit");
        query->externalFunctionChecks=functions;query->externalFunctionChecksSet=true;}
    if(rewritten){
        List *functions=NIL;
        rewritten_function_checks((Node *)query,&functions);
        if(list_length(functions)>10000)lemo_pg_unsupported("function permission identity limit");
        query->externalFunctionChecks=functions;
    }
    lemo_pg_check_function_permissions(query->externalFunctionChecks);
}
void lemo_pg_prepare_native_query(ParseState *pstate,Query *query) {
    lemo_pg_capture_function_permissions(query,false);
    if(query->commandType==CMD_SELECT){
        SqlInlineContext expansion={&query->externalFunctionChecks,NIL,0};
        expand_sql_functions((Node *)query,&expansion);
        native_prepare_query_types(pstate,query);
    }
    else if(query->commandType==CMD_INSERT){ListCell *cell;foreach(cell,query->rtable){RangeTblEntry *r=lfirst(cell);if(r->rtekind==RTE_SUBQUERY)lemo_pg_prepare_native_query(pstate,r->subquery);}}
}

/* INTERVAL belongs to frame metadata here, not to the public row types.
 * A Portal binds external values afresh; cached validation retains no value. */
static const LemoPgCalendarOffset *calendar_offset_tree(Node *node,PlanContext *context,unsigned depth) {
    if(depth>=64)lemo_pg_unsupported("calendar frame expression depth");
    while(IsA(node,RelabelType))node=(Node *)((RelabelType *)node)->arg;
    LemoPgCalendarOffset *result=palloc0(sizeof(*result));Datum datum=0;bool null=false;
    if(exprType(node)!=INTERVALOID)lemo_pg_unsupported("calendar frame offset type");
    if(IsA(node,Const)){Const *value=(Const *)node;null=value->constisnull;datum=value->constvalue;}
    else if(IsA(node,Param) && ((Param *)node)->paramkind==PARAM_EXTERN){Param *param=(Param *)node;ParamExternData fetched,*value;
        if(context->validating)return result;
        if(param->paramid<=0 || !context->params || param->paramid>context->params->numParams)ereport(ERROR,(errcode(ERRCODE_UNDEFINED_PARAMETER),errmsg("lemo: missing calendar frame parameter")));
        value=context->params->paramFetch?context->params->paramFetch(context->params,param->paramid,false,&fetched):&context->params->params[param->paramid-1];
        if(!value || value->ptype!=INTERVALOID)ereport(ERROR,(errcode(ERRCODE_DATATYPE_MISMATCH),errmsg("lemo: calendar frame parameter type mismatch")));
        null=value->isnull;datum=value->value;
    }else if(IsA(node,OpExpr)){
        OpExpr *op=(OpExpr *)node;Oid function=get_opcode(op->opno);unsigned arguments=list_length(op->args),factor=UINT_MAX;
        if(get_func_namespace(function)!=PG_CATALOG_NAMESPACE)lemo_pg_unsupported("calendar frame expression operator identity");
        if(function==F_INTERVAL_PL && arguments==2)result->operation=2;
        else if(function==F_INTERVAL_MI && arguments==2)result->operation=3;
        else if(function==F_INTERVAL_UM && arguments==1)result->operation=4;
        else if(function==F_INTERVAL_MUL && arguments==2){result->operation=5;factor=1;}
        else if(function==F_MUL_D_INTERVAL && arguments==2){result->operation=5;factor=0;}
        else if(function==F_INTERVAL_DIV && arguments==2){result->operation=6;factor=1;}
        else lemo_pg_unsupported("calendar RANGE expression requires interval arithmetic");
        result->arguments=factor==UINT_MAX?arguments:1;result->args=palloc(sizeof(*result->args)*result->arguments);
        if(factor!=UINT_MAX){
            result->factor=owned_expr(list_nth(op->args,factor),context,0);
            result->args[0]=calendar_offset_tree(list_nth(op->args,1-factor),context,depth+1);
        }else for(unsigned i=0;i<arguments;++i)result->args[i]=calendar_offset_tree(list_nth(op->args,i),context,depth+1);
        return result;
    }else lemo_pg_unsupported("calendar RANGE offset requires literal, external parameter or interval arithmetic");
    if(null){result->operation=1;return result;}
    Interval *value=DatumGetIntervalP(datum);
    if(INTERVAL_IS_NOEND(value))result->infinity=1;
    else if(INTERVAL_IS_NOBEGIN(value))result->infinity=-1;
    else {result->months=value->month;result->days=value->day;result->micros=value->time;}
    if(result->infinity)native_unsupported("unsupported_range_interval_infinity","DuckDB native RANGE does not represent infinite INTERVAL offsets");
    return result;
}
static const LemoPgCalendarOffset *calendar_offset(Node *node,PlanContext *context) {
    return calendar_offset_tree(node,context,0);
}

/* Preserve explicit nested SQL ordering conservatively at all SubqueryScan
 * boundaries when any nested scope requests it. PG algorithm-only ordering
 * can be discarded only when this query-level proof is available. */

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
/* Preserve the established frozen/extern-parameter path. Other expressions
 * cross the owned boundary; do not try PG constant evaluation to classify them. */
static bool native_frozen_slice(Node *node) {
    check_stack_depth();
    if(!node)return true;
    while(IsA(node,RelabelType))node=(Node *)((RelabelType *)node)->arg;
    if(IsA(node,Const) || (IsA(node,Param) && ((Param *)node)->paramkind==PARAM_EXTERN))return true;
    if(IsA(node,FuncExpr)) {
        FuncExpr *cast=(FuncExpr *)node;
        if(list_length(cast->args)==1 && (cast->funcid==F_INT8_INT4 || cast->funcid==F_INT8_INT2 || cast->funcid==F_INT4_INT2))
            return native_frozen_slice(linitial(cast->args));
    }
    if(IsA(node,OpExpr)) {
        OpExpr *op=(OpExpr *)node;Oid function=get_opcode(op->opno);
        if(list_length(op->args)==1 && (function==F_INT8UM || function==F_INT4UM || function==F_INT2UM))
            return native_frozen_slice(linitial(op->args));
    }
    return false;
}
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
            ereport(ERROR,(errcode(ERRCODE_UNDEFINED_PARAMETER),errmsg("lemo: missing slice parameter")));
        bound=context->params->paramFetch?context->params->paramFetch(context->params,parameter->paramid,false,&fetched):&context->params->params[parameter->paramid-1];
        if(!bound || bound->ptype!=type)ereport(ERROR,(errcode(ERRCODE_DATATYPE_MISMATCH),errmsg("lemo: slice parameter type mismatch")));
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
/* Keep the PG aggregate identity for ACL/cache dependencies; export one owned
 * call per scope and let the common native Binder own function resolution. */
static LemoPgExpr *native_aggregate_value(Aggref *aggregate,PlanContext *context) {
    if(!context->block.scope || !context->block.native_aggregates)native_unsupported("unsupported_aggregate_scope","native aggregate requires SELECT scope");
    uint32 slot=1;ListCell *cell;foreach(cell,context->block.native_aggregate_nodes){if(equal(aggregate,lfirst(cell)))break;++slot;}
    LemoPgExpr *out=palloc0(sizeof(*out));out->kind=LEMO_PG_NATIVE_AGGREGATE;out->type=owned_type(aggregate->aggtype);out->slot=slot;
    if(slot<=context->block.native_aggregate_count)return out;
    if(context->block.native_aggregate_count>=10000)native_unsupported("unsupported_aggregate_count","native aggregate call limit");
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
    if(context->block.native_aggregate_count>=context->block.native_aggregate_capacity)native_unsupported("aggregate_capacity_accounting","native aggregate occurrence bound exhausted");
    LemoPgNativeAggregate *value=&context->block.native_aggregates[context->block.native_aggregate_count];
    value->function=pstrdup(name);value->type=out->type;value->precision=out->precision;value->scale=out->scale;
    value->arguments=list_length(args);value->distinct=aggregate->aggdistinct!=NIL;
    const LemoPgExpr **arguments=palloc0(sizeof(*arguments)*value->arguments);uint32 index=0;
    foreach(cell,args)arguments[index++]=owned_expr(lfirst(cell),context,0);value->argument=arguments;
    if(aggregate->aggfilter)value->filter=owned_expr((Node *)aggregate->aggfilter,context,0);
    context->block.native_aggregate_nodes=lappend(context->block.native_aggregate_nodes,aggregate);++context->block.native_aggregate_count;
    return out;
}
/* New descriptors are needed only when a scope uses an extended aggregate;
 * old plain-five scopes retain their original value envelope. */
static LemoPgExpr *native_window_value(WindowFunc *window,PlanContext *context) {
    if(!context->block.scope || !context->block.native_windows)native_unsupported("unsupported_window_scope","native window requires SELECT scope");
    uint32 slot=1;ListCell *cell;foreach(cell,context->block.native_window_nodes){if(equal(window,lfirst(cell)))break;++slot;}
    LemoPgExpr *out=palloc0(sizeof(*out));out->kind=LEMO_PG_WINDOW;out->type=owned_type(window->wintype);out->slot=slot;
    const char *name=get_func_name(window->winfnoid);
    if(name && !strcmp(name,"stddev"))name="stddev_samp";
    if(name && !strcmp(name,"variance"))name="var_samp";
    if(name && !strcmp(name,"every"))name="bool_and";
    bool ranking=!window->winagg && name && (!strcmp(name,"row_number") || !strcmp(name,"rank") || !strcmp(name,"dense_rank") || !strcmp(name,"percent_rank") || !strcmp(name,"cume_dist"));
    bool lag_lead=!window->winagg && name && (!strcmp(name,"lag") || !strcmp(name,"lead"));
    bool value_window=!window->winagg && name && (!strcmp(name,"first_value") || !strcmp(name,"last_value") || !strcmp(name,"nth_value") || !strcmp(name,"ntile"));
    /* A value window has no result typmod of its own. A derived argument
     * can expose NUMERIC(38,0) while its actual SUM slot is HUGEINT. */
    bool pair=window->winagg && name && (pair_statistical_name(name) || !strcmp(name,"regr_count"));
    bool single=window->winagg && name && (!strcmp(name,"count") || !strcmp(name,"sum") || !strcmp(name,"min") || !strcmp(name,"max") || !strcmp(name,"avg") || !strcmp(name,"stddev_samp") || !strcmp(name,"stddev_pop") || !strcmp(name,"var_samp") || !strcmp(name,"var_pop") || !strcmp(name,"bool_and") || !strcmp(name,"bool_or"));
    if(get_func_namespace(window->winfnoid)!=PG_CATALOG_NAMESPACE || !name || window->runCondition || (!ranking && !lag_lead && !value_window && !pair && !single) || (window->aggfilter && !window->winagg))
        native_unsupported("unsupported_window_function","native window requires supported pg_catalog window or aggregate call");
    int arity=list_length(window->args);
    if((ranking && arity) || (lag_lead && (arity<1 || arity>3)) || (value_window && arity!=(!strcmp(name,"nth_value")?2:1)) || (window->winagg && (window->winstar?arity!=0:!strcmp(name,"count")?(arity<1 || arity>100):arity!=(pair?2:1))) || (window->winstar && strcmp(name,"count")))
        native_unsupported("unsupported_window_function","native window argument count");
    if(slot<=context->block.native_window_count)return out;
    if(context->block.native_window_count>=10000)native_unsupported("unsupported_window_count","native window call limit");
    WindowClause *clause=NULL;foreach(cell,context->block.scope->query->windowClause){WindowClause *candidate=lfirst_node(WindowClause,cell);if(candidate->winref==window->winref){clause=candidate;break;}}
    if(!clause)native_unsupported("unsupported_window_scope","native window clause missing");
    LemoPgNativeWindow *value=&context->block.native_windows[context->block.native_window_count];
    value->function=window->winstar?"count_star":pstrdup(name);value->type=out->type;value->precision=out->precision;value->scale=out->scale;
    value->arguments=list_length(window->args);value->argument=palloc0(sizeof(*value->argument)*value->arguments);uint32 index=0;
    foreach(cell,window->args)value->argument[index++]=owned_expr(lfirst(cell),context,0);
    if(window->aggfilter)value->filter=owned_expr((Node *)window->aggfilter,context,0);
    value->partitions=list_length(clause->partitionClause);value->partition=palloc0(sizeof(*value->partition)*value->partitions);index=0;
    foreach(cell,clause->partitionClause){Node *key=native_clause_expr(lfirst_node(SortGroupClause,cell),context->block.scope->query->targetList);
        if(exprType(key)==TEXTOID && !lc_collate_is_c(exprCollation(key)))native_unsupported("unsupported_window_collation","native text window partition requires C collation");
        value->partition[index++]=owned_expr(key,context,0);}
    value->orders=list_length(clause->orderClause);LemoPgOrder *orders=palloc0(sizeof(*orders)*value->orders);value->order=orders;index=0;
    foreach(cell,clause->orderClause){SortGroupClause *order=lfirst_node(SortGroupClause,cell);char *op=get_opname(order->sortop);Node *key=native_clause_expr(order,context->block.scope->query->targetList);
        if(!op || get_func_namespace(get_opcode(order->sortop))!=PG_CATALOG_NAMESPACE || (strcmp(op,"<") && strcmp(op,">")))native_unsupported("unsupported_window_order","native window ORDER BY requires built-in direction");
        if(exprType(key)==TEXTOID && !lc_collate_is_c(exprCollation(key)))native_unsupported("unsupported_window_collation","native text window ORDER BY requires C collation");
        orders[index].expression=owned_expr(key,context,0);orders[index].descending=!strcmp(op,">");orders[index].nulls_first=order->nulls_first;++index;}
    value->start=0;value->end=2;
    /* DuckDB initializes RANK's ROWS offsets even when peer ranks do not
     * consume frame bounds. Export these controls before normalizing the
     * other ranking frames to the PG prosupport default. */
    const bool rank_rows_init = !strcmp(name,"rank") && (clause->frameOptions & FRAMEOPTION_ROWS) &&
        !(clause->frameOptions & FRAMEOPTION_EXCLUSION) && (clause->startOffset || clause->endOffset);
    if((ranking && !rank_rows_init) || (value_window && !strcmp(name,"ntile"))){value->frame_unit=0;value->exclusion=0;}
    else {int options=clause->frameOptions;
        value->frame_unit=options&FRAMEOPTION_ROWS?0:options&FRAMEOPTION_GROUPS?2:1;
        value->exclusion=options&FRAMEOPTION_EXCLUDE_CURRENT_ROW?1:options&FRAMEOPTION_EXCLUDE_GROUP?2:options&FRAMEOPTION_EXCLUDE_TIES?3:0;

        value->start=options&FRAMEOPTION_START_UNBOUNDED_PRECEDING?0:options&FRAMEOPTION_START_OFFSET_PRECEDING?1:options&FRAMEOPTION_START_CURRENT_ROW?2:options&FRAMEOPTION_START_OFFSET_FOLLOWING?3:4;
        value->end=options&FRAMEOPTION_END_UNBOUNDED_FOLLOWING?4:options&FRAMEOPTION_END_OFFSET_FOLLOWING?3:options&FRAMEOPTION_END_CURRENT_ROW?2:options&FRAMEOPTION_END_OFFSET_PRECEDING?1:0;
        if(value->frame_unit==1){
            const bool saved=context->native_range_numeric;context->native_range_numeric=true;
            if(clause->startOffset){if(exprType(clause->startOffset)==INTERVALOID)value->start_calendar=calendar_offset(clause->startOffset,context);else value->start_expression=owned_expr(clause->startOffset,context,0);}
            if(clause->endOffset){if(exprType(clause->endOffset)==INTERVALOID)value->end_calendar=calendar_offset(clause->endOffset,context);else value->end_expression=owned_expr(clause->endOffset,context,0);}
            context->native_range_numeric=saved;
        }else {
            if(clause->startOffset)value->start_expression=owned_expr(clause->startOffset,context,0);
            if(clause->endOffset)value->end_expression=owned_expr(clause->endOffset,context,0);
        }
        // Preserve the old v10 carrier for the unordered default complete frame.
        if(value->frame_unit==1 && !value->exclusion && !clause->orderClause &&
            !(options&FRAMEOPTION_NONDEFAULT) && value->start==0 && value->end==2){value->frame_unit=0;value->end=4;}
    }
    context->block.native_window_nodes=lappend(context->block.native_window_nodes,window);++context->block.native_window_count;return out;
}
/* Export only the bound binary FROM topology; PG algorithm choices never
 * enter this tree. Leaves retain the stable owned source slot. */
static unsigned native_from_count(Node *node,unsigned depth) {
    check_stack_depth();if(!node || depth>=32)native_unsupported("unsupported_join","native Join tree depth limit");
    if(IsA(node,RangeTblRef))return 1;
    if(!IsA(node,JoinExpr))native_unsupported("unsupported_from","native Query requires direct sources or explicit JOIN ON");
    JoinExpr *join=(JoinExpr *)node;
    if((join->jointype!=JOIN_INNER && join->jointype!=JOIN_LEFT && join->jointype!=JOIN_RIGHT && join->jointype!=JOIN_FULL) || (!join->quals && join->jointype!=JOIN_INNER && !join->isNatural))
        native_unsupported("unsupported_join","native Query requires supported INNER/LEFT/RIGHT/FULL Join semantics");
    return native_from_count(join->larg,depth+1)+native_from_count(join->rarg,depth+1);
}
static uint32 native_from_value(Node *node,PlanContext *context,LemoPgNativeJoin *nodes,uint32 *count) {
    check_stack_depth();LemoPgNativeJoin value;memset(&value,0,sizeof(value));
    if(IsA(node,RangeTblRef)){RangeTblRef *source=(RangeTblRef *)node;
        if(source->rtindex<=0 || source->rtindex>=257 || !context->block.relation_ids[source->rtindex])native_unsupported("unsupported_source","native Join leaf must be a mapped base relation");
        value.source=context->block.relation_ids[source->rtindex];
    }else{JoinExpr *join=(JoinExpr *)node;
        value.left=native_from_value(join->larg,context,nodes,count);value.right=native_from_value(join->rarg,context,nodes,count);
        value.kind=join->jointype==JOIN_LEFT?1:join->jointype==JOIN_RIGHT?2:join->jointype==JOIN_FULL?3:0;
        if(join->quals)value.condition=owned_expr(join->quals,context,0);
        else {LemoPgExpr *truth=palloc0(sizeof(*truth));truth->kind=LEMO_PG_BOOLEAN;truth->type=2;truth->value="t";value.condition=truth;}
    }
    nodes[*count]=value;return ++*count;
}
/* Comma-separated FROM items retain their independent, already-bound scopes.
 * A CROSS product is represented by the existing INNER + TRUE contract. */
static uint32 native_from_list(FromExpr *from,PlanContext *context,LemoPgNativeJoin *nodes,uint32 *count){
    uint32 root=0;ListCell *cell;
    foreach(cell,from->fromlist){uint32 next=native_from_value(lfirst(cell),context,nodes,count);if(!root){root=next;continue;}
        LemoPgNativeJoin join;memset(&join,0,sizeof(join));join.left=root;join.right=next;
        LemoPgExpr *truth=palloc0(sizeof(*truth));truth->kind=LEMO_PG_BOOLEAN;truth->type=2;truth->value="t";join.condition=truth;nodes[*count]=join;root=++*count;
    }return root;
}

typedef struct NativeComposeBuild {
    PlanContext *context;
    LemoPgNativeBlock blocks[128];
    uint32 count;
    List *recursive_inputs;
} NativeComposeBuild;
typedef struct NativeRecursiveInput {LemoPgNativeInput *input;QueryScope *owner;} NativeRecursiveInput;
static void native_bind_recursive_inputs(NativeComposeBuild *build){
    ListCell *cell;foreach(cell,build->recursive_inputs){NativeRecursiveInput *item=lfirst(cell);uint32 loop=item->owner->native_loop_id;
        if(!loop || loop>build->count || !build->blocks[loop-1].recursive)lemo_pg_unsupported("unbound native recursive working table");item->input->loop=loop;
    }
}
static LemoPgField native_field(Oid oid,int32 typmod,uint32 position,bool hint) {
    LemoPgField field;memset(&field,0,sizeof(field));field.id=position;field.type=owned_type(oid);field.nullable=1;field.name=psprintf("__pg_col_%u",position);
    if(oid==NUMERICOID){if(typmod<VARHDRSZ){if(!hint)native_unsupported("numeric_output_typmod","native scoped NUMERIC output requires a fixed typmod");return field;}typmod-=VARHDRSZ;field.precision=(typmod>>16)&65535;field.scale=typmod&2047;}
    return field;
}
static LemoPgField *native_target_fields(Query *query,uint32 *count,bool hint) {
    ListCell *cell;uint32 n=0;foreach(cell,query->targetList)if(!lfirst_node(TargetEntry,cell)->resjunk)++n;
    if(n>10000)native_unsupported("unsupported_output","native scoped output dimensions");
    LemoPgField *fields=palloc0(sizeof(*fields)*n);n=0;
    foreach(cell,query->targetList){TargetEntry *entry=lfirst_node(TargetEntry,cell);if(entry->resjunk)continue;fields[n]=native_field(exprType((Node *)entry->expr),exprTypmod((Node *)entry->expr),n+1,hint);++n;}
    *count=n;return fields;
}
static void native_values_input(RangeTblEntry *r,PlanContext *context,LemoPgNativeInput *input){
    if(r->lateral || !r->values_lists)native_unsupported("unsupported_values","native VALUES requires nonlateral rows");
    uint32 width=list_length(r->coltypes),rows=list_length(r->values_lists),index=0;ListCell *rowcell;
    if(!width || !rows || (uint64)width*rows>10000)native_unsupported("unsupported_values","native VALUES expression budget");
    input->kind=1;input->fields=width;input->rows=rows;
    LemoPgField *fields=palloc0(sizeof(*fields)*width);uint32 *infer=palloc0(sizeof(*infer)*width);bool *typed_null_columns=palloc0(sizeof(bool)*width);
    for(uint32 col=0;col<width;++col){Oid type=list_nth_oid(r->coltypes,col);int32 typmod=list_nth_int(r->coltypmods,col);fields[col]=native_field(type,typmod,col+1,context->analysis.native_analysis);
        if(context->analysis.native_analysis && type==NUMERICOID && typmod<VARHDRSZ){bool all_null=true;
            foreach(rowcell,r->values_lists){Node *v=list_nth((List *)lfirst(rowcell),col);if(!IsA(v,Const) || !((Const *)v)->constisnull){all_null=false;break;}}
            if (!all_null) infer[input->infer_numeric_columns++] = col;
            else {
                /* An all-NULL column has no numeric witness. Keep its typed
                 * NULL contract instead of letting the binder select INTEGER. */
                fields[col].precision = 38;
                typed_null_columns[col] = true;
            }
        }
    }
    input->schema=fields;input->infer_numeric_column=infer;const LemoPgExpr **values=palloc0(sizeof(*values)*width*rows);bool saved=context->native_values_cells;context->native_values_cells=true;
    QueryScope *saved_observation_scope=context->analysis.observation_scope;
    if(context->analysis.native_values_probe==r)
        context->analysis.observation_scope=context->block.scope;
    foreach(rowcell,r->values_lists){List *row=lfirst(rowcell);ListCell *cell;if(list_length(row)!=(int)width)native_unsupported("unsupported_values","native VALUES width mismatch");uint32 col=0;foreach(cell,row){
            if(typed_null_columns[col]){LemoPgExpr *typed=palloc0(sizeof(*typed));typed->kind=LEMO_PG_NULL;typed->type=fields[col].type;typed->precision=fields[col].precision;typed->scale=fields[col].scale;values[index++]=typed;}
            else values[index++]=owned_expr(lfirst(cell),context,0);++col;
        }}
    context->analysis.observation_scope=saved_observation_scope;
    context->native_values_cells=saved;input->values=values;
}
static bool native_series_reference(List *clauses,List *targets){
    ListCell *cell;foreach(cell,clauses)if(expression_returns_set(get_sortgroupclause_expr(lfirst_node(SortGroupClause,cell),targets)))return true;return false;
}
/* PG REL_17_4 tlist.c: input expressions are already computed; stop at
 * them and Var/Aggref/WindowFunc, and zip only equal-depth SRFs. Phase barriers
 * retain group/window expression identities rather than globally interning text. */
typedef struct NativeTargetSeries {List *items;Index current_ref;Query *query;uint32 phase,depth;} NativeTargetSeries;
static bool native_clause_expression(Node *node,List *clauses,List *targets){
    ListCell *cell;foreach(cell,clauses)if(equal(node,get_sortgroupclause_expr(lfirst_node(SortGroupClause,cell),targets)))return true;return false;
}
static uint32 native_available_series_phase(Node *node,Query *query,uint32 phase){
    if(phase && native_clause_expression(node,query->groupClause,query->targetList))return 0;
    if(phase>1){ListCell *cell;foreach(cell,query->windowClause){WindowClause *window=lfirst(cell);
        if(native_clause_expression(node,window->partitionClause,query->targetList) || native_clause_expression(node,window->orderClause,query->targetList))return 1;
    }}return phase;
}
static bool native_collect_target_series(Node *node,void *opaque){
    NativeTargetSeries *context=opaque;if(!node || IsA(node,Query))return false;check_stack_depth();
    if(native_available_series_phase(node,context->query,context->phase)<context->phase)return false;
    if(IsA(node,Var) || IsA(node,Aggref) || IsA(node,GroupingFunc) || IsA(node,WindowFunc) || IsA(node,PlaceHolderVar))return false;
    if(lemo_pg_integer_series(node)){
        FuncExpr *series=native_target_series_call(node);ListCell *cell;
        foreach(cell,context->items){NativeSeriesItem *item=lfirst(cell);
            bool visible=item->phase==context->phase || (item->phase<context->phase &&
                (!(context->query->hasAggs || context->query->groupClause || context->query->havingQual) || item->phase>0 || native_clause_expression(node,context->query->groupClause,context->query->targetList)));
            if(visible && equal(item->series,series) && (!item->sortgroupref || !context->current_ref || item->sortgroupref==context->current_ref)){
                if(context->current_ref)item->sortgroupref=context->current_ref;item->occurrences=lappend(item->occurrences,node);
                if(item->phase==context->phase)context->depth=Max(context->depth,item->level);return false;
            }
        }
        uint32 saved_depth=context->depth;Index saved_ref=context->current_ref;context->depth=0;context->current_ref=0;
        expression_tree_walker(node,native_collect_target_series,opaque);uint32 level=context->depth+1;context->current_ref=saved_ref;context->depth=Max(saved_depth,level);
        if(list_length(context->items)>=32 || level>32)native_unsupported("unsupported_set_function","target generator layer/function limit");
        NativeSeriesItem *item=palloc0(sizeof(*item));item->series=series;item->sortgroupref=saved_ref;item->occurrences=list_make1(node);item->phase=context->phase;item->level=level;context->items=lappend(context->items,item);return false;
    }
    if(IsA(node,FuncExpr) && ((FuncExpr *)node)->funcretset)native_unsupported("unsupported_set_function","target generator requires integer series");
    Index saved=context->current_ref;context->current_ref=0;bool result=expression_tree_walker(node,native_collect_target_series,opaque);context->current_ref=saved;return result;
}
static void native_collect_series_clauses(NativeTargetSeries *context,List *clauses){
    ListCell *cell;foreach(cell,clauses){SortGroupClause *clause=lfirst_node(SortGroupClause,cell);context->current_ref=clause->tleSortGroupRef;context->depth=0;native_collect_target_series(get_sortgroupclause_expr(clause,context->query->targetList),context);}
}
static List *native_target_series(Query *query,uint32 *phase){
    NativeTargetSeries collected={0};collected.query=query;ListCell *cell;*phase=3;
    collected.phase=0;native_collect_series_clauses(&collected,query->groupClause);
    collected.phase=1;foreach(cell,query->windowClause){WindowClause *window=lfirst(cell);native_collect_series_clauses(&collected,window->partitionClause);native_collect_series_clauses(&collected,window->orderClause);}
    bool before_sort=(query->distinctClause && (!query->hasDistinctOn || !query->sortClause)) || native_series_reference(query->distinctClause,query->targetList) || native_series_reference(query->sortClause,query->targetList);
    /* Like make_sort_input_target, any SRF sort/group target synchronizes the
     * other SRFs at this boundary; ordinary scalar costing is not imported. */
    foreach(cell,query->targetList){TargetEntry *target=lfirst_node(TargetEntry,cell);if(target->ressortgroupref && expression_returns_set((Node *)target->expr))before_sort=true;}
    collected.phase=before_sort?2:3;
    foreach(cell,query->targetList){TargetEntry *target=lfirst_node(TargetEntry,cell);collected.current_ref=target->ressortgroupref;collected.depth=0;native_collect_target_series((Node *)target->expr,&collected);}
    if(!collected.items){if(query->hasTargetSRFs)native_unsupported("unsupported_set_function","target generator requires integer series");return NIL;}
    List *ordered=NIL;
    for(uint32 stage=0;stage<4;++stage)for(uint32 level=1;level<=32;++level)foreach(cell,collected.items){NativeSeriesItem *item=lfirst(cell);if(item->phase==stage && item->level==level)ordered=lappend(ordered,item);}
    *phase=((NativeSeriesItem *)linitial(ordered))->phase;return ordered;
}
static LemoPgNativeGenerator *native_generator_value(FuncExpr *function,PlanContext *context,bool ordinality){
    LemoPgNativeGenerator *value=palloc0(sizeof(*value));value->type=owned_type(function->funcresulttype);value->ordinality=ordinality;
    bool saved=context->native_generator_args;context->native_generator_args=true;
    value->start=owned_expr(linitial(function->args),context,0);value->end=owned_expr(lsecond(function->args),context,0);
    value->step=owned_expr(list_length(function->args)==3?lthird(function->args):(Node *)makeConst(function->funcresulttype,-1,InvalidOid,function->funcresulttype==INT4OID?4:8,function->funcresulttype==INT4OID?Int32GetDatum(1):Int64GetDatum(1),false,true),context,0);
    context->native_generator_args=saved;return value;
}
static uint32 native_append_block(NativeComposeBuild *build,LemoPgNativeBlock *block) {
    if(build->count>=128)native_unsupported("unsupported_query_depth","native scoped query block limit");
    build->blocks[build->count]=*block;return ++build->count;
}
static void native_scope_permissions(QueryScope *scope,List **seen) {
    ListCell *cell;if(list_member_ptr(*seen,scope))return;*seen=lappend(*seen,scope);
    Query *q=scope->query;
    /* hasRecursive records the keyword. query_scope preserves a finite
     * dependency graph and exports validated self-references as symbols. */
    if(q->commandType!=CMD_SELECT || q->hasModifyingCTE || q->rowMarks || q->resultRelation)native_unsupported("unsupported_statement","native composition requires read-only SELECT scopes");
    {uint32 phase;(void)native_target_series(q,&phase);}
    if(q->hasRowSecurity)native_unsupported("unsupported_security","native row security is not supported");
    ExecCheckPermissions(q->rtable,q->rteperminfos,true);
    foreach(cell,q->rtable){RangeTblEntry *r=lfirst(cell);if(r->securityQuals || r->security_barrier)native_unsupported("unsupported_security","native composition security qualifiers unsupported");if(r->lateral && r->rtekind!=RTE_SUBQUERY && !(r->rtekind==RTE_FUNCTION && r->funcordinality))native_unsupported("unsupported_lateral_source","native LATERAL requires an admitted derived query or ordinal series");}
    foreach(cell,scope->ctes)native_scope_permissions(lfirst(cell),seen);
    foreach(cell,scope->native_sublinks)native_scope_permissions(((NativeSubLinkScope *)lfirst(cell))->scope,seen);
    for(int i=1;i<=list_length(q->rtable);++i)if(scope->children[i])native_scope_permissions(scope->children[i],seen);
}
static void native_block_terminal(Query *q,PlanContext *context,LemoPgNativeBlock *b) {
    ListCell *cell;uint32 i=0;b->orders=list_length(q->sortClause);LemoPgOrder *orders=palloc0(sizeof(*orders)*b->orders);
    foreach(cell,q->sortClause){SortGroupClause *order=lfirst_node(SortGroupClause,cell);Oid function=get_opcode(order->sortop);char *name=get_opname(order->sortop);
        if(!name || get_func_namespace(function)!=PG_CATALOG_NAMESPACE || (strcmp(name,"<") && strcmp(name,">")))native_unsupported("unsupported_order_operator","native ORDER BY requires built-in direction");
        orders[i].expression=owned_expr(native_clause_expr(order,q->targetList),context,0);orders[i].descending=!strcmp(name,">");orders[i].nulls_first=order->nulls_first;++i;}
    b->order=orders;b->has_slice=q->limitOffset || q->limitCount;b->with_ties=q->limitOption==LIMIT_OPTION_WITH_TIES;
    const bool offset_expression=q->limitOffset && !native_frozen_slice(q->limitOffset);
    const bool limit_expression=q->limitCount && !native_frozen_slice(q->limitCount);
    if(b->with_ties && (offset_expression || limit_expression))native_unsupported("unsupported_slice_expression","dynamic WITH TIES boundary is not supported");
    if(offset_expression)b->offset_expression=owned_expr(q->limitOffset,context,0);
    else if(q->limitOffset){bool null=false;int64 value=native_slice_value(q->limitOffset,context,&null);if(!null && value<0)ereport(ERROR,(errcode(ERRCODE_INVALID_ROW_COUNT_IN_RESULT_OFFSET_CLAUSE),errmsg("OFFSET must not be negative")));b->offset=null?0:value;}
    if(limit_expression)b->limit_expression=owned_expr(q->limitCount,context,0);
    else if(q->limitCount){bool null=false;int64 value=native_slice_value(q->limitCount,context,&null);if(!null && value<0)ereport(ERROR,(errcode(ERRCODE_INVALID_ROW_COUNT_IN_LIMIT_CLAUSE),errmsg("LIMIT must not be negative")));b->has_limit=!null;b->limit=null?0:value;}
}
/* Bind a VALUES column in its real lexical graph without adding public
 * result columns. IS NULL / IS NOT NULL is an analysis-only tautology; the
 * observer sees the Binder's common column type, not an individual cell. */
static const LemoPgExpr *native_values_type_probes(QueryScope *scope,PlanContext *context,const LemoPgNativeInput *inputs){
    const LemoPgExpr *predicate=NULL;if(!context->analysis.native_analysis || context->analysis.native_values_probe_scope!=scope)return NULL;
    uint32 relation=0;int index=0;ListCell *cell;foreach(cell,scope->query->rtable){RangeTblEntry *r=lfirst(cell);++index;if(!context->block.relation_ids[index])continue;if(r==context->analysis.native_values_probe){relation=context->block.relation_ids[index];break;}}
    if(!relation)lemo_pg_unsupported("native VALUES analysis scope identity");const LemoPgNativeInput *input=&inputs[relation-1];LemoPgExpr **predicates=palloc0(sizeof(*predicates)*input->fields);
    for(uint32 i=0;i<input->fields;++i){
        LemoPgExpr *column=palloc0(sizeof(*column));column->kind=LEMO_PG_COLUMN;column->type=input->schema[i].type;column->precision=input->schema[i].precision;column->scale=input->schema[i].scale;column->relation=relation;column->slot=i+1;
        LemoPgExpr *observer=palloc0(sizeof(*observer));*observer=*column;observer->kind=LEMO_PG_SCALAR;observer->relation=0;observer->slot=++context->analysis.next_observation;observer->value="__lemo_native_analysis_expression";observer->children=1;observer->args=palloc(sizeof(*observer->args));observer->args[0]=column;context->analysis.native_values_probe_ids[i]=observer->slot;
        LemoPgExpr *is_null=palloc0(sizeof(*is_null)),*is_not_null=palloc0(sizeof(*is_not_null)),*either=palloc0(sizeof(*either));is_null->kind=LEMO_PG_IS_NULL;is_null->type=2;is_null->children=1;is_null->args=palloc(sizeof(*is_null->args));is_null->args[0]=observer;*is_not_null=*is_null;is_not_null->kind=LEMO_PG_IS_NOT_NULL;
        either->kind=LEMO_PG_OR;either->type=2;either->children=2;either->args=palloc(2*sizeof(*either->args));either->args[0]=is_null;either->args[1]=is_not_null;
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
    LemoPgNativeBlock block;memset(&block,0,sizeof(block));block.kind=set->op==SETOP_UNION?(set->all?1:2):set->op==SETOP_INTERSECT?(set->all?4:3):(set->all?6:5);
    block.left=native_set_value(set->larg,scope,build);block.right=native_set_value(set->rarg,scope,build);block.outputs=list_length(set->colTypes);
    if(!block.outputs || block.outputs>10000 || block.outputs!=build->blocks[block.left-1].outputs || block.outputs!=build->blocks[block.right-1].outputs)native_unsupported("unsupported_set_width","native set operation width");
    LemoPgField *fields=palloc0(sizeof(*fields)*block.outputs);uint32 i=0;ListCell *cell;
    foreach(cell,set->colTypes){Oid oid=lfirst_oid(cell);int32 typmod=list_nth_int(set->colTypmods,i);
        if(oid==NUMERICOID && typmod<VARHDRSZ){const LemoPgField *l=&build->blocks[block.left-1].schema[i],*r=&build->blocks[block.right-1].schema[i];if(l->type==1 && r->type==1 && l->precision==r->precision && l->scale==r->scale)typmod=((l->precision<<16)|l->scale)+VARHDRSZ;}
        fields[i]=native_field(oid,typmod,i+1,build->context->analysis.native_analysis);++i;}
    block.schema=fields;return native_append_block(build,&block);
}
/* Count owning-scope occurrences, an upper bound on distinct exported calls.
 * Duplicates do not change admission; keep the existing 10000 distinct limit. */
static bool native_count_aggregate_slots(Node *node,void *opaque){
    if(!node || IsA(node,Query))return false;check_stack_depth();
    uint32 *count=opaque;
    if(IsA(node,Aggref)){if(!((Aggref *)node)->agglevelsup && *count<10000)++*count;return false;}
    return expression_tree_walker(node,native_count_aggregate_slots,opaque);
}
static uint32 native_aggregate_slots(Query *query){
    uint32 count=0;
    if(!query->hasAggs)return 0;
    query_tree_walker(query,native_count_aggregate_slots,&count,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES);
    return Max(count,1u);
}
static void native_sample_input(RangeTblEntry *r,PlanContext *context,LemoPgNativeInput *input) {
    if(!r->tablesample)return;
    TableSampleClause *sample=r->tablesample;
    if(sample->tsmhandler!=F_BERNOULLI || list_length(sample->args)!=1 || !lemo_pg_mapped(r->relid))
        native_unsupported("unsupported_sample","native sampling requires mapped BERNOULLI");
    LemoPgNativeSample *value=palloc0(sizeof(*value));value->method=1;
    bool saved=context->native_sample_args;context->native_sample_args=true;
    value->percentage=owned_expr(linitial(sample->args),context,0);
    if(sample->repeatable)value->repeatable=owned_expr((Node *)sample->repeatable,context,0);
    context->native_sample_args=saved;
    input->sample=value;
}
static uint32 native_scope_value(QueryScope *scope,NativeComposeBuild *build) {
    check_stack_depth();if(scope->native_id)return scope->native_id;
    Query *q=scope->query;ListCell *cell;PlanContext *context=build->context;
    query_tree_walker(q,native_refresh_sublink,scope,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES|QTW_EXAMINE_SORTGROUP);
    foreach(cell,scope->ctes)native_scope_value(lfirst(cell),build);
    foreach(cell,scope->native_sublinks)native_scope_value(((NativeSubLinkScope *)lfirst(cell))->scope,build);
    for(int i=1;i<=list_length(q->rtable);++i)if(scope->children[i])native_scope_value(scope->children[i],build);
    LemoPgNativeBlock block;memset(&block,0,sizeof(block));
    NativeBlockContext saved_block=context->block;
    memset(&context->block,0,sizeof(context->block));
    context->block.scope=scope;
    uint32 series_phase=3;
    context->block.native_series_nodes=native_target_series(q,&series_phase);
    context->block.native_series_phase=3;
    context->block.native_series_limit=list_length(context->block.native_series_nodes);
    const LemoPgStartupCost aggregate_cost=lemo_pg_startup_cost_begin();
    context->block.native_aggregate_capacity=native_aggregate_slots(q);
    context->block.native_aggregates=context->block.native_aggregate_capacity?palloc0(sizeof(LemoPgNativeAggregate)*context->block.native_aggregate_capacity):NULL;
    lemo_pg_startup_cost_end("frontend.aggregate_reserve",aggregate_cost,sizeof(LemoPgNativeAggregate)*context->block.native_aggregate_capacity,context->block.native_aggregate_capacity,0);
    context->block.native_aggregate_nodes=NIL;context->block.native_aggregate_count=0;
    context->block.native_windows=q->hasWindowFuncs?palloc0(sizeof(LemoPgNativeWindow)*10000):NULL;context->block.native_window_nodes=NIL;context->block.native_window_count=0;
    if(q->setOperations){
        uint32 root=native_set_value(q->setOperations,scope,build);block=build->blocks[root-1];
        for(int i=1;i<257;++i)context->block.relation_ids[i]=1;
        native_block_terminal(q,context,&block);block.cte_mode=scope->native_materialized ? LEMO_PG_CTE_MATERIALIZED : (scope->cte_name ? LEMO_PG_CTE_ORDINARY : LEMO_PG_CTE_NONE);block.recursive=scope->native_recursive;build->blocks[root-1]=block;scope->native_id=root;if(scope->native_recursive)scope->native_loop_id=root;
        if(context->analysis.native_analysis && (context->analysis.native_set_probe_scope==scope || context->analysis.observation_scope==scope)){
            LemoPgNativeBlock probe;memset(&probe,0,sizeof(probe));
            LemoPgNativeInput *input=palloc0(sizeof(*input));input->query=root;input->alias="set_type_probe";input->fields=block.outputs;input->schema=block.schema;
            LemoPgNativeJoin *leaf=palloc0(sizeof(*leaf));leaf->source=1;
            LemoPgOutput *targets=palloc0(sizeof(*targets)*block.outputs);
            for(uint32 col=0;col<block.outputs;++col){
                if(context->analysis.next_observation>=100000)lemo_pg_unsupported("native observation budget");
                uint32 id=++context->analysis.next_observation;if(context->analysis.native_set_probe_scope==scope)context->analysis.native_set_probe_ids[col]=id;
                LemoPgExpr *column=palloc0(sizeof(*column));column->kind=LEMO_PG_COLUMN;column->relation=1;column->slot=col+1;column->type=block.schema[col].type;column->precision=block.schema[col].precision;column->scale=block.schema[col].scale;
                LemoPgExpr *observe=palloc0(sizeof(*observe));observe->kind=LEMO_PG_SCALAR;observe->value="__lemo_native_analysis_expression";observe->slot=id;observe->type=column->type;observe->precision=column->precision;observe->scale=column->scale;observe->children=1;observe->args=palloc(sizeof(*observe->args));observe->args[0]=column;
                if(context->analysis.observation_scope==scope){
                    TargetEntry *target=get_tle_by_resno(q->targetList,col+1);if(!target || target->resjunk)lemo_pg_unsupported("native set observation target identity");
                    NativeObservation *observation=palloc0(sizeof(*observation));observation->node=(Node *)target->expr;observation->semantic=column;observation->id=id;context->analysis.observations=lappend(context->analysis.observations,observation);
                }
                targets[col].name=block.schema[col].name;targets[col].expression=observe;
            }
            probe.inputs=1;probe.input=input;probe.joins=probe.join_root=1;probe.join=leaf;probe.outputs=block.outputs;probe.schema=block.schema;probe.target=targets;
            if (block.cte_mode == LEMO_PG_CTE_ORDINARY ||
                    (block.cte_mode == LEMO_PG_CTE_MATERIALIZED && !block.recursive)) {
                /* The wrapper owns both the CTE identity and its nested lexical definitions.
                 * The observed nonrecursive set must bind inside that scope. */
                probe.cte_mode = block.cte_mode;
                build->blocks[root-1].cte_mode = LEMO_PG_CTE_NONE;
            }
            scope->native_id=native_append_block(build,&probe);
        }
    }else {
        if(!q->jointree)native_unsupported("unsupported_from","native composition requires a FROM scope");
        uint32 inputs=0;int index=0;foreach(cell,q->rtable){RangeTblEntry *r=lfirst(cell);++index;if(r->rtekind==RTE_RELATION || r->rtekind==RTE_SUBQUERY || r->rtekind==RTE_CTE || r->rtekind==RTE_VALUES || r->rtekind==RTE_FUNCTION)context->block.relation_ids[index]=++inputs;else if(r->rtekind!=RTE_JOIN)native_unsupported("unsupported_source","native composition input kind");}
        if(inputs>32)native_unsupported("unsupported_source_count","native scoped source limit");
        LemoPgNativeInput *in=palloc0(sizeof(*in)*inputs);index=0;uint32 slot=0;
        foreach(cell,q->rtable){RangeTblEntry *r=lfirst(cell);++index;if(!context->block.relation_ids[index])continue;LemoPgNativeInput *a=&in[slot];a->alias=psprintf("s%u",slot+1);a->lateral=r->lateral;
            if(r->rtekind==RTE_RELATION){a->source=scope->relation_ids[index];LemoPgError error;void *binding=lemo_pg_binding(context->bindings[a->source-1],&error);if(!binding)lemo_pg_abi_error(&error);a->fields=lemo_pg_field_count(binding);LemoPgField *fields=palloc0(sizeof(*fields)*a->fields);for(uint32 j=0;j<a->fields;++j){if(!lemo_pg_field(binding,j,&fields[j]))lemo_pg_unsupported("native source field");fields[j].name=pstrdup(fields[j].name);}lemo_pg_plan_free(binding);a->schema=fields;native_sample_input(r,context,a);}
            else if(r->rtekind==RTE_VALUES)native_values_input(r,context,a);
            else if(r->rtekind==RTE_FUNCTION){
                const uint32 functions=list_length(r->functions);ListCell *cell;uint32 index=0;
                if(!functions || functions>32 || (functions>1 && !r->funcordinality))native_unsupported("unsupported_source","invalid raw ordinal function input");
                a->kind=2;a->fields=functions+(r->funcordinality?1:0);a->additional_generators=functions-1;
                LemoPgNativeGenerator *extra=palloc0(sizeof(*extra)*a->additional_generators);a->additional_generator=extra;
                LemoPgField *fields=palloc0(sizeof(*fields)*a->fields);
                foreach(cell,r->functions){FuncExpr *function=integer_series_call_mode(lfirst_node(RangeTblFunction,cell),r->lateral && r->funcordinality);
                    LemoPgNativeGenerator *value=native_generator_value(function,context,!index && r->funcordinality);
                    if(!index)a->generator=value;else extra[index-1]=*value;
                    fields[index]=native_field(function->funcresulttype,-1,index+1,false);fields[index].nullable=functions>1;++index;
                }
                if(r->funcordinality){fields[functions]=native_field(INT8OID,-1,functions+1,false);fields[functions].nullable=0;}a->schema=fields;
            }

            else if(scope->recursive_input[index]) {
                a->kind=3;a->fields=list_length(r->coltypes);LemoPgField *fields=palloc0(sizeof(*fields)*a->fields);
                for(uint32 col=0;col<a->fields;++col)fields[col]=native_field(list_nth_oid(r->coltypes,col),list_nth_int(r->coltypmods,col),col+1,context->analysis.native_analysis);
                a->schema=fields;NativeRecursiveInput *pending=palloc(sizeof(*pending));pending->input=a;pending->owner=scope->recursive_input[index];build->recursive_inputs=lappend(build->recursive_inputs,pending);
            }
            else {a->query=scope->children[index]->native_id;a->fields=build->blocks[a->query-1].outputs;a->schema=build->blocks[a->query-1].schema;}++slot;}
        block.inputs=inputs;block.input=in;block.schema=native_target_fields(q,&block.outputs,context->analysis.native_analysis);block.aggregation=q->hasAggs || q->groupClause || q->groupingSets || q->havingQual;block.distinct=q->distinctClause!=NIL && !q->hasDistinctOn;block.cte_mode=scope->native_materialized ? LEMO_PG_CTE_MATERIALIZED : (scope->cte_name ? LEMO_PG_CTE_ORDINARY : LEMO_PG_CTE_NONE);
        if(context->block.native_series_nodes){
            LemoPgNativeProjectSet *sets=palloc0(sizeof(*sets)*list_length(context->block.native_series_nodes));uint32 count=0,offset=0;ListCell *seriescell;
            foreach(seriescell,context->block.native_series_nodes){NativeSeriesItem *item=lfirst(seriescell);
                LemoPgNativeProjectSet *set=count?&sets[count-1]:NULL;
                NativeSeriesItem *previous=offset?list_nth(context->block.native_series_nodes,offset-1):NULL;
                if(!previous || previous->phase!=item->phase || previous->level!=item->level){set=&sets[count++];set->phase=item->phase;set->additional_generator=palloc0(sizeof(LemoPgNativeGenerator)*31);context->block.native_series_limit=offset;}
                context->block.native_series_phase=item->phase;
                LemoPgNativeGenerator value=*native_generator_value(item->series,context,false);
                if(!previous || previous->phase!=item->phase || previous->level!=item->level)set->generator=value;
                else ((LemoPgNativeGenerator *)set->additional_generator)[set->additional_generators++]=value;
                ++offset;
            }
            block.project_set=sets;block.additional_project_sets=count-1;block.additional_project_set=count>1?sets+1:NULL;
            context->block.native_series_phase=3;context->block.native_series_limit=offset;
        }
        LemoPgOutput *targets=palloc0(sizeof(*targets)*block.outputs);slot=0;
        foreach(cell,q->targetList){TargetEntry *entry=lfirst_node(TargetEntry,cell);if(entry->resjunk)continue;targets[slot].name=psprintf("__pg_col_%u",slot+1);targets[slot++].expression=owned_expr((Node *)entry->expr,context,0);}block.target=targets;
        if(inputs){unsigned leaves=0;foreach(cell,q->jointree->fromlist)leaves+=native_from_count(lfirst(cell),0);if(leaves!=inputs)native_unsupported("unsupported_from","native scoped Join leaf coverage");LemoPgNativeJoin *joins=palloc0(sizeof(*joins)*(2*inputs-1));block.join_root=native_from_list(q->jointree,context,joins,&block.joins);block.join=joins;}
        if(q->hasDistinctOn){block.distinct_on=list_length(q->distinctClause);const LemoPgExpr **keys=palloc0(sizeof(*keys)*block.distinct_on);uint32 i=0;foreach(cell,q->distinctClause)keys[i++]=owned_expr(native_clause_expr(lfirst_node(SortGroupClause,cell),q->targetList),context,0);block.distinct_on_expression=keys;}
        block.filter=q->jointree->quals?owned_expr(q->jointree->quals,context,0):NULL;block.filter=combine((LemoPgExpr *)block.filter,(LemoPgExpr *)native_values_type_probes(scope,context,in));block.having=q->havingQual?owned_expr(q->havingQual,context,0):NULL;
        block.groups=list_length(q->groupClause);const LemoPgExpr **groups=palloc0(sizeof(*groups)*block.groups);slot=0;foreach(cell,q->groupClause)groups[slot++]=owned_expr(native_clause_expr(lfirst_node(SortGroupClause,cell),q->targetList),context,0);block.group=groups;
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
        block.subqueries=list_length(scope->native_sublinks);LemoPgNativeSubquery *subqueries=palloc0(sizeof(*subqueries)*block.subqueries);uint32 subindex=0;
        foreach(cell,scope->native_sublinks){NativeSubLinkScope *item=lfirst(cell);LemoPgNativeSubquery *sub=&subqueries[subindex++];sub->kind=item->link->subLinkType==EXPR_SUBLINK?0:item->link->subLinkType==EXISTS_SUBLINK?1:item->link->subLinkType==ANY_SUBLINK?2:3;sub->query=item->scope->native_id;
            QueryScope *saved_test=context->native_test_scope;context->native_test_scope=item->scope;sub->test=item->link->testexpr?owned_expr(item->link->testexpr,context,0):NULL;context->native_test_scope=saved_test;}
        block.subquery=subqueries;
        native_block_terminal(q,context,&block);block.windows=context->block.native_window_count;block.window=context->block.native_windows;block.aggregates=context->block.native_aggregate_count;block.aggregate=context->block.native_aggregates;scope->native_id=native_append_block(build,&block);
    }
    lemo_pg_startup_phase("frontend.aggregate_used",lemo_pg_startup_clock_ns(),context->block.native_aggregate_count,sizeof(LemoPgNativeAggregate));
    context->block=saved_block;
    return scope->native_id;
}
static bool native_needs_lexical_graph(QueryScope *scope,List **seen){
    if(list_member_ptr(*seen,scope))return false;*seen=lappend(*seen,scope);if(scope->native_sublinks || scope->cte_name || scope->native_recursive)return true;ListCell *cell;
    foreach(cell,scope->query->rtable)if(((RangeTblEntry *)lfirst(cell))->lateral)return true;
    foreach(cell,scope->ctes)if(native_needs_lexical_graph(lfirst(cell),seen))return true;
    for(int i=1;i<=list_length(scope->query->rtable);++i)if(scope->children[i] && native_needs_lexical_graph(scope->children[i],seen))return true;return false;
}
static bool native_refresh_sublink(Node *node,void *opaque){
    QueryScope *scope=opaque;if(!node || IsA(node,Query))return false;
    if(IsA(node,SubLink)){SubLink *link=(SubLink *)node;ListCell *cell;foreach(cell,scope->native_sublinks){NativeSubLinkScope *item=lfirst(cell);if(item->link->subselect==link->subselect){item->link=link;break;}}return native_refresh_sublink(link->testexpr,opaque);}
    return expression_tree_walker(node,native_refresh_sublink,opaque);
}
static void native_scope_parents(QueryScope *scope,NativeComposeBuild *build,List **seen){
    if(list_member_ptr(*seen,scope))return;*seen=lappend(*seen,scope);ListCell *cell;
    if(scope->parent && scope->native_id)build->blocks[scope->native_id-1].parent=scope->parent->native_id;
    if(scope->native_loop_id && scope->native_loop_id!=scope->native_id)
        build->blocks[scope->native_loop_id-1].parent=scope->native_id; // Analysis-only set observer owns this definition.
    foreach(cell,scope->ctes)native_scope_parents(lfirst(cell),build,seen);
    for(int i=1;i<=list_length(scope->query->rtable);++i)if(scope->children[i])native_scope_parents(scope->children[i],build,seen);
    foreach(cell,scope->native_sublinks)native_scope_parents(((NativeSubLinkScope *)lfirst(cell))->scope,build,seen);
}
/* Both adapters consume the same scope graph. Resolve recursive references
 * and lexical parents after all block IDs have been assigned. */
static uint32 native_compose_scope(QueryScope *scope, NativeComposeBuild *build) {
    uint32 root = native_scope_value(scope, build);
    native_bind_recursive_inputs(build);
    List *seen = NIL;
    if (native_needs_lexical_graph(scope, &seen)) {
        seen = NIL;
        native_scope_parents(scope, build, &seen);
    }
    return root;
}

/* The caller owns the bindings and blocks until the synchronous ABI call returns. */
static LemoPgQuery native_query_view(PlanContext *context, const LemoPgNativeBlock *blocks,
                                     uint32 count, uint32 root) {
    LemoPgQuery query = {0};
    query.sources = context->sources;
    query.bindings = context->sources ? context->bindings : NULL;
    query.native_blocks = count;
    query.native_root = root;
    query.native_block = blocks;
    return query;
}

static void *native_composition_value(Query *query,PlanContext *context,List *seeds) {
    QueryScope *scope=query_scope(query,NULL,0);List *relations=NIL,*seen=NIL;native_collect_sublinks(scope,&seen);seen=NIL;native_scope_permissions(scope,&seen);native_parameter((Node *)query,NULL);
    seen=NIL;scope_relations(scope,&relations,&seen);
    if (context->validating && !seeds) seeds = planning_bindings(query, relations);
    get_bindings(relations,seeds,context);
    NativeComposeBuild build = {0};
    build.context = context;
    uint32 root = native_compose_scope(scope, &build);
    LemoPgQuery out = native_query_view(context, build.blocks, build.count, root);
    LemoPgError error;
    void *result = lemo_pg_adapt_native_query(&out, &error);
    if (!result) lemo_pg_abi_error(&error);
    return result;
}
/* Native preparation assembles PG metadata from the public Binder response. */
typedef struct NativeApplyContext {ParseState *pstate;QueryScope *scope;List *observations;} NativeApplyContext;
static int32 native_declared_typmod(const LemoPgField *field) {
    return lemo_pg_declared_field_typmod(field,VARHDRSZ);
}
int32 lemo_pg_output_typmod(const LemoPgField *field) {
    return lemo_pg_public_field_typmod(field,VARHDRSZ);
}
static Node *native_declared_boundary(ParseState *pstate,Node *value,const LemoPgField *field){
    Oid oid=lemo_pg_output_type(field->type);int32 typmod=native_declared_typmod(field);
    if(exprType(value)==oid && exprTypmod(value)==typmod)return value;
    Node *mapped=coerce_to_target_type(pstate,value,exprType(value),oid,typmod,COERCION_EXPLICIT,COERCE_EXPLICIT_CAST,-1);
    if(!mapped)native_unsupported("unsupported_public_boundary","native Binder result cannot be represented by a PG declaration");assign_expr_collations(pstate,mapped);return mapped;
}
/* Only check eligibility for the existing public conversion. The Binder
 * has already determined the result type. Never search a child query for
 * an unrelated SUM, or use a filter or CASE condition as a value source. */
static bool native_sum_source(Node *node, void *opaque) {
    QueryScope *scope = opaque;
    if (!node || IsA(node, Query)) return false;
    check_stack_depth();
    if (IsA(node, Var)) {
        Var *var = (Var *)node;
        QueryScope *owner = native_var_scope(scope, var);
        if (var->varno <= 0 || var->varno > list_length(owner->query->rtable) || var->varattno <= 0)
            return false;
        if (rt_fetch(var->varno, owner->query->rtable)->rtekind == RTE_JOIN) {
            Var *local = copyObject(var);
            local->varlevelsup = 0;
            return native_sum_source(flatten_join_alias_vars(NULL, owner->query, (Node *)local), owner);
        }
        QueryScope *child = owner->children[var->varno];
        return child && bms_is_member(var->varattno, child->wide_sum_outputs);
    }
    if (IsA(node, SubLink)) {
        SubLink *link = (SubLink *)node;
        if (link->subLinkType != EXPR_SUBLINK) return false;
        ListCell *cell;
        foreach(cell, scope->native_sublinks) {
            NativeSubLinkScope *child = lfirst(cell);
            if (child->link->subselect == link->subselect)
                return bms_is_member(1, child->scope->wide_sum_outputs);
        }
        return false;
    }
    if (native_integer_sum_call(node)) return true;
    if (IsA(node, Aggref))
        return native_sum_source((Node *)((Aggref *)node)->args, scope);
    if (IsA(node, WindowFunc))
        return native_sum_source((Node *)((WindowFunc *)node)->args, scope);
    if (IsA(node, CaseExpr)) {
        CaseExpr *expr = (CaseExpr *)node;
        ListCell *cell;
        foreach(cell, expr->args)
            if (native_sum_source((Node *)lfirst_node(CaseWhen, cell)->result, scope)) return true;
        return native_sum_source((Node *)expr->defresult, scope);
    }
    return expression_tree_walker(node, native_sum_source, scope);
}

static bool native_set_sum_slot(QueryScope *scope, Node *node, int position) {
    check_stack_depth();
    if (IsA(node, SetOperationStmt)) {
        SetOperationStmt *set = (SetOperationStmt *)node;
        return native_set_sum_slot(scope, set->larg, position) &&
            native_set_sum_slot(scope, set->rarg, position);
    }
    if (!IsA(node, RangeTblRef)) return false;
    int index = ((RangeTblRef *)node)->rtindex;
    if (index <= 0 || index > list_length(scope->query->rtable) || !scope->children[index]) return false;
    return bms_is_member(position, scope->children[index]->wide_sum_outputs);
}

static bool native_sum_public_boundary(QueryScope *scope, Node *set, TargetEntry *target,
                                       int position, const char *kernel, LemoPgField *field) {
    if (!kernel || strcmp(kernel, "HUGEINT")) return false;
    if (set) {
        if (!native_set_sum_slot(scope, set, position)) return false;
    } else if (!target || !native_sum_source((Node *)target->expr, scope)) return false;
    field->type = 1;
    field->precision = 38;
    field->scale = 0;
    /* An intermediate set probe must not publish a column of its owner. */
    if (target) scope->wide_sum_outputs = bms_add_member(scope->wide_sum_outputs, target->resno);
    return true;
}

static void native_read_scope_fields(void *result, QueryScope *scope, uint32 count,
                                     LemoPgField *fields) {
    if (lemo_pg_native_analysis_field_count(result) != count)
        native_unsupported("analysis_result_width", "native Binder result width changed");
    uint32 i = 0;
    ListCell *cell;
    foreach(cell, scope->query->targetList) {
        TargetEntry *target = lfirst(cell);
        if (target->resjunk) continue;
        const char *kernel = NULL;
        int public_type = 0;
        if (!lemo_pg_native_analysis_field(result, i, &fields[i], &kernel, &public_type))
            lemo_pg_unsupported("missing native analysis result field");
        if (!public_type && !native_sum_public_boundary(scope, scope->query->setOperations,
                                                        target, i + 1, kernel, &fields[i]))
            native_unsupported("unsupported_public_type", psprintf("native result type %s needs an explicit public CAST", kernel));
        fields[i].name = pstrdup(fields[i].name);
        ++i;
    }
}
static void native_read_fields(void *result,uint32 count,LemoPgField *fields){
    if(lemo_pg_native_analysis_field_count(result)!=count)native_unsupported("analysis_result_width","native Binder result width changed");
    for(uint32 i=0;i<count;++i){const char *kernel=NULL;int public_type=0;
        if(!lemo_pg_native_analysis_field(result,i,&fields[i],&kernel,&public_type))lemo_pg_unsupported("missing native analysis result field");
        if(!public_type)native_unsupported("unsupported_public_type",psprintf("native result type %s needs an explicit public CAST",kernel));fields[i].name=pstrdup(fields[i].name);
    }
}
/* Reinstall declarations only: no common-type inference or expression
 * evaluation. Keep RTE identity because a pending VALUES analysis owns one. */
typedef struct NativeScopeLinks {QueryScope *scope;uint32 next;} NativeScopeLinks;
static bool native_relink_sublinks(Node *node,void *opaque){
    NativeScopeLinks *links=opaque;if(!node || IsA(node,Query))return false;
    if(IsA(node,SubLink)){
        if(links->next>=list_length(links->scope->native_sublinks))lemo_pg_unsupported("native SubLink relink identity");
        NativeSubLinkScope *item=list_nth(links->scope->native_sublinks,links->next++);SubLink *link=(SubLink *)node;
        link->subselect=(Node *)item->scope->query;item->link=link;
        return native_relink_sublinks(link->testexpr,links);
    }
    return expression_tree_walker(node,native_relink_sublinks,links);
}
static void native_relink_scope_queries(QueryScope *scope){
    int index=0;ListCell *cell;foreach(cell,scope->query->rtable){RangeTblEntry *r=lfirst(cell);++index;
        if(r->rtekind==RTE_SUBQUERY){if(!scope->children[index])lemo_pg_unsupported("native derived relink identity");r->subquery=scope->children[index]->query;}}
    foreach(cell,scope->query->cteList){CommonTableExpr *cte=lfirst(cell);QueryScope *body=NULL;ListCell *candidate;
        foreach(candidate,scope->ctes){QueryScope *s=lfirst(candidate);if(s->cte_name && !strcmp(s->cte_name,cte->ctename)){body=s;break;}}
        if(!body)lemo_pg_unsupported("native CTE relink identity");cte->ctequery=(Node *)body->query;}
    NativeScopeLinks links={scope,0};query_tree_walker(scope->query,native_relink_sublinks,&links,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES|QTW_EXAMINE_SORTGROUP);
    if(links.next!=list_length(scope->native_sublinks))lemo_pg_unsupported("native SubLink relink coverage");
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
static void *native_describe_scope(QueryScope *scope, PlanContext *context, LemoPgField *observed_fields);
static Node *native_apply_expression(Node *node,void *opaque);
/* A VALUES expression belongs to its query's lexical scope even when the
 * VALUES RTE itself is not marked lateral (an enclosing subquery is). */
static bool native_values_outer_reference(Node *node,void *unused){
    if(!node || IsA(node,Query))return false;check_stack_depth();
    if(IsA(node,Var))return ((Var *)node)->varlevelsup>0;
    return expression_tree_walker(node,native_values_outer_reference,unused);
}
/* Independent rows need only their own ExpressionList and column projections.
 * Use the same cell observations as a VALUES input in a lexical query. */
static void *native_describe_values(RangeTblEntry *r, PlanContext *context) {
    LemoPgNativeInput input = {0};
    input.alias = "s1";
    native_values_input(r, context, &input);
    LemoPgExpr *columns = palloc0(sizeof(*columns) * input.fields);
    LemoPgOutput *targets = palloc0(sizeof(*targets) * input.fields);
    for (uint32 i = 0; i < input.fields; ++i) {
        columns[i].kind = LEMO_PG_COLUMN;
        columns[i].relation = 1;
        columns[i].slot = i + 1;
        columns[i].type = input.schema[i].type;
        columns[i].precision = input.schema[i].precision;
        columns[i].scale = input.schema[i].scale;
        targets[i].name = input.schema[i].name;
        targets[i].expression = &columns[i];
    }
    LemoPgNativeJoin leaf = {0};
    leaf.source = 1;
    LemoPgNativeBlock block = {0};
    block.inputs = 1;
    block.input = &input;
    block.joins = block.join_root = 1;
    block.join = &leaf;
    block.outputs = input.fields;
    block.schema = input.schema;
    block.target = targets;
    LemoPgQuery query = native_query_view(context, &block, 1, 1);
    return lemo_pg_describe_native(&query);
}

static void native_prepare_values_rte(ParseState *pstate, QueryScope *scope, RangeTblEntry *r) {
    const uint32 width = list_length(r->coltypes);
    const bool lexical = query_has_sublink((Node *)r->values_lists, NULL) ||
        native_values_outer_reference((Node *)r->values_lists, NULL);
    PlanContext context = {0};
    context.analysis.native_values_probe = r;
    LemoPgField *fields = palloc0(sizeof(*fields) * width);
    void *volatile result;
    if (lexical) {
        context.analysis.native_values_probe_scope = scope;
        context.analysis.native_values_probe_ids = palloc0(sizeof(uint32) * width);
        result = native_describe_scope(scope, &context, NULL);
    } else {
        context.validating = true;
        context.analysis.native_analysis = true;
        context.block.scope = scope;
        result = native_describe_values(r, &context);
    }
    PG_TRY(); {
        if (!lexical) native_read_fields(result, width, fields);
        for (uint32 i = 0; i < lemo_pg_native_analysis_expression_count(result); ++i) {
            LemoPgField field;
            const char *kernel = NULL;
            int public_type = 0;
            if (!lemo_pg_native_analysis_expression(result, i, &field, &kernel, &public_type))
                lemo_pg_unsupported("native VALUES expression analysis response");
            if (lexical) {
                for (uint32 col = 0; col < width; ++col) {
                    if (field.id != context.analysis.native_values_probe_ids[col]) continue;
                    if (!public_type)
                        native_unsupported("unsupported_values_public_type",
                            psprintf("native VALUES column type %s needs an explicit public CAST", kernel));
                    fields[col] = field;
                }
            }
            ListCell *item;
            foreach(item, context.analysis.observations) {
                NativeObservation *observation = lfirst(item);
                if (observation->id != field.id) continue;
                observation->field = field;
                observation->public_type = public_type != 0;
                observation->kernel_type = pstrdup(kernel);
            }
        }
        if (lexical) {
            for (uint32 i = 0; i < width; ++i)
                if (!fields[i].id) lemo_pg_unsupported("native VALUES column analysis response missing");
        }
    } PG_FINALLY(); {
        lemo_pg_native_analysis_result_free(result);
    } PG_END_TRY();

    r->coltypes = NIL;
    r->coltypmods = NIL;
    r->colcollations = NIL;
    for (uint32 i = 0; i < width; ++i) {
        r->coltypes = lappend_oid(r->coltypes, lemo_pg_output_type(fields[i].type));
        r->coltypmods = lappend_int(r->coltypmods, native_declared_typmod(&fields[i]));
        r->colcollations = lappend_oid(r->colcollations, fields[i].type == 3 ? C_COLLATION_OID : InvalidOid);
    }
    /* Bind each computation before imposing the common column type. A column
     * cast cannot recover a quotient already truncated by integer division. */
    NativeApplyContext apply = {pstate, scope, context.analysis.observations};
    ListCell *rowcell;
    foreach(rowcell, r->values_lists) {
        List *row = lfirst(rowcell);
        for (uint32 i = 0; i < width; ++i) {
            Node *value = list_nth(row, i);
            if (apply.observations) value = native_apply_expression(value, &apply);
            list_nth_cell(row, i)->ptr_value = native_declared_boundary(pstate, value, &fields[i]);
        }
    }
}
static void native_reset_scope_ids(QueryScope *scope,List **seen){
    if(list_member_ptr(*seen,scope))return;*seen=lappend(*seen,scope);scope->native_id=0;scope->native_loop_id=0;ListCell *cell;foreach(cell,scope->native_sublinks)native_reset_scope_ids(((NativeSubLinkScope *)lfirst(cell))->scope,seen);foreach(cell,scope->ctes)native_reset_scope_ids(lfirst(cell),seen);for(int i=1;i<=list_length(scope->query->rtable);++i)if(scope->children[i])native_reset_scope_ids(scope->children[i],seen);
}
/* Like PG's contain_vars_of_level_walker, inspect expressions at their
 * owning Query. Reject every capture, including a grandparent reference.
 * Child queries are checked separately through their actual RTE edges. */
static bool native_needs_outer_binding(Node *node, void *unused) {
    if (!node) return false;
    check_stack_depth();
    if (IsA(node, Var)) return ((Var *)node)->varlevelsup != 0;
    if (IsA(node, Aggref) && ((Aggref *)node)->agglevelsup) return true;
    if (IsA(node, GroupingFunc) && ((GroupingFunc *)node)->agglevelsup) return true;
    if (IsA(node, Param) || IsA(node, SubLink) || IsA(node, Query) ||
        IsA(node, PlaceHolderVar) || IsA(node, CurrentOfExpr)) return true;
    /* A nested DuckDB Binder can preserve SQLNULL where a root must
     * resolve it. Keep potentially context-dependent inputs nested. */
    if (IsA(node, Const)) return ((Const *)node)->constisnull || ((Const *)node)->consttype == UNKNOWNOID;
    return expression_tree_walker(node, native_needs_outer_binding, unused);
}

static bool native_closed_description_tree(QueryScope *scope, bool cte_body) {
    Query *q = scope->query;
    ListCell *cell;
    int index = 0;
    check_stack_depth();
    if ((scope->cte_name && !cte_body) || scope->ctes || scope->native_recursive || scope->native_sublinks ||
        q->hasRecursive || q->hasSubLinks || q->hasTargetSRFs || q->hasWindowFuncs) return false;
    foreach(cell, q->rtable) {
        RangeTblEntry *r = lfirst(cell);
        ++index;
        if (r->lateral || r->tablesample) return false;
        if (r->rtekind == RTE_SUBQUERY) {
            QueryScope *child = scope->children[index];
            if (!child || child->parent != scope || child->query != r->subquery ||
                !native_closed_description_tree(child, false)) return false;
        } else if (r->rtekind != RTE_RELATION && r->rtekind != RTE_JOIN) return false;
    }
    return !query_tree_walker(q, native_needs_outer_binding, NULL,
                              QTW_IGNORE_RT_SUBQUERIES | QTW_IGNORE_CTE_SUBQUERIES);
}

static bool native_closed_description(QueryScope *scope) {
    for (QueryScope *owner = scope->parent; owner; owner = owner->parent) {
        ListCell *cell;
        if (owner->native_recursive || owner->query->hasRecursive) return false;
        foreach(cell, owner->query->rtable) {
            RangeTblEntry *r = lfirst(cell);
            if (r->lateral && r->rtekind == RTE_SUBQUERY && r->subquery == scope->query) return false;
        }
    }
    return native_closed_description_tree(scope, false);
}

/* Keep the ordinary CTE in a child Binder (including its SQLNULL rules).
 * A metadata-only SELECT 1 FROM cte gives it a lexical owner and a use
 * site without exporting its intermediate types as public root columns.
 * The actual observations are attached to the definition's expressions. */
static uint32 native_cte_description_root(NativeComposeBuild *build, uint32 id) {
    LemoPgNativeBlock *definition = &build->blocks[id - 1];
    LemoPgNativeInput *input = palloc0(sizeof(*input));
    input->query = id;
    input->alias = "cte_type_probe";
    input->fields = definition->outputs;
    input->schema = definition->schema;
    LemoPgNativeJoin *leaf = palloc0(sizeof(*leaf));
    leaf->source = 1;
    LemoPgField *field = palloc(sizeof(*field));
    *field = native_field(INT4OID, -1, 1, false);
    LemoPgExpr *one = palloc0(sizeof(*one));
    one->kind = LEMO_PG_INTEGER;
    one->value = "1";
    one->type = field->type;
    LemoPgOutput *target = palloc0(sizeof(*target));
    target->name = field->name;
    target->expression = one;
    LemoPgNativeBlock probe = {0};
    probe.inputs = probe.joins = probe.join_root = probe.outputs = 1;
    probe.input = input;
    probe.join = leaf;
    probe.schema = field;
    probe.target = target;
    definition->parent = native_append_block(build, &probe);
    return definition->parent;
}

/* The complete graph already passed permissions, parameter and mapping
 * checks. Project its fixed bindings by RTE occurrence, never by name.
 * scope_relations renumbers the subtree for this build only. */
static void native_project_description(QueryScope *scope, List *relations, PlanContext *context) {
    List *local = NIL, *seen = NIL;
    ListCell *cell;
    int next = 0;
    scope_relations(scope, &local, &seen);
    foreach(cell, relations) {
        if (next < list_length(local) && lfirst(cell) == list_nth(local, next)) {
            context->bindings[next++] = context->bindings[foreach_current_index(cell)];
        }
    }
    if (next != list_length(local)) lemo_pg_unsupported("native description binding identity");
    context->sources = next;
}

/* Only an identity projection of the exact same Binder output can
 * forward a type. Do not infer a native type from the PG declaration:
 * widened integers, numeric boundaries and collations are not bijective. */
static bool native_forward_cte_column(QueryScope *scope, LemoPgField *field) {
    Query *q = scope->query;
    if (scope->cte_name || scope->ctes || scope->native_sublinks || q->setOperations ||
        q->hasAggs || q->hasWindowFuncs || q->hasTargetSRFs || q->hasSubLinks ||
        q->groupClause || q->groupingSets || q->havingQual || q->distinctClause ||
        q->sortClause || q->limitCount || q->limitOffset || q->windowClause ||
        list_length(q->targetList) != 1 || list_length(q->rtable) != 1 ||
        !q->jointree || q->jointree->quals || list_length(q->jointree->fromlist) != 1)
        return false;
    for (QueryScope *owner = scope; owner; owner = owner->parent)
        if (owner->native_recursive || owner->query->hasRecursive) return false;
    Node *from = linitial(q->jointree->fromlist);
    RangeTblEntry *r = rt_fetch(1, q->rtable);
    TargetEntry *entry = linitial_node(TargetEntry, q->targetList);
    QueryScope *body = scope->children[1];
    if (!IsA(from, RangeTblRef) || ((RangeTblRef *)from)->rtindex != 1 ||
        r->rtekind != RTE_CTE || r->self_reference || r->lateral ||
        !body || !body->parent || body->parent->parent || body != cte_scope(scope, r) ||
        !body->converted || !body->bound_cte_column ||
        entry->resjunk || !IsA(entry->expr, Var)) return false;
    Var *var = (Var *)entry->expr;
    const LemoPgField *bound = body->bound_cte_column;
    if (var->varlevelsup || var->varno != 1 || var->varattno != 1 || var->varnullingrels ||
        var->vartype != lemo_pg_output_type(bound->type) || var->vartypmod != -1 ||
        OidIsValid(var->varcollid)) return false;
    field->type = bound->type;
    return true;
}

static void *native_describe_scope(QueryScope *scope, PlanContext *context, LemoPgField *observed_fields) {
    const bool observe = observed_fields != NULL;
    const uint64 startup_begin=lemo_pg_startup_clock_ns();
    QueryScope *observed_scope=scope,*lexical_root=scope;while(lexical_root->parent)lexical_root=lexical_root->parent;List *lexical_seen=NIL;context->analysis.native_lexical_analysis=native_needs_lexical_graph(lexical_root,&lexical_seen);if(context->analysis.native_lexical_analysis)scope=lexical_root;
    List *relations=NIL,*seen=NIL;native_refresh_scope_bindings(scope,&seen);seen=NIL;native_scope_permissions(scope,&seen);native_parameter((Node *)scope->query,NULL);seen=NIL;scope_relations(scope,&relations,&seen);native_analysis_bindings(scope,relations,context);
    if (observe && observed_scope != lexical_root && scope == lexical_root &&
        native_forward_cte_column(observed_scope, observed_fields)) {
        lemo_pg_startup_phase("frontend.forward_cte_column", startup_begin, context->sources, 1);
        return NULL;
    }
    const bool cte_body = observe && observed_scope->cte_name && observed_scope->parent == lexical_root &&
        !lexical_root->query->hasRecursive && !observed_scope->native_materialized &&
        !observed_scope->query->setOperations && native_closed_description_tree(observed_scope, true);
    if (cte_body || (scope != observed_scope && (observe || context->analysis.native_set_probe_scope) &&
        native_closed_description(observed_scope))) {
        scope = observed_scope;
        native_project_description(scope, relations, context);
    }
    context->validating=true;context->analysis.native_analysis=true;context->analysis.observation_scope=observe?observed_scope:NULL;
    seen = NIL;
    native_reset_scope_ids(scope, &seen);
    NativeComposeBuild build = {0};
    build.context = context;
    uint32 root = native_compose_scope(scope, &build);
    if (cte_body) root = native_cte_description_root(&build, root);
    LemoPgQuery query = native_query_view(context, build.blocks, build.count, root);
    if (observe && observed_scope == lexical_root)
        remember_analysis_bindings(lexical_root->query, relations, context);
    void *result=lemo_pg_describe_native(&query);
    lemo_pg_startup_phase("frontend.describe_scope",startup_begin,query.sources,query.native_blocks);return result;
}
static NativeObservation *native_observation(List *observations, Node *node) {
    ListCell *cell;
    foreach(cell, observations) {
        NativeObservation *entry = lfirst(cell);
        if (entry->node == node) return entry;
    }
    return NULL;
}

static Node *native_apply_expression(Node *node, void *opaque) {
    NativeApplyContext *context = opaque;
    if (!node || IsA(node, Query)) return node;
    Node *value = expression_tree_mutator(node, native_apply_expression, opaque);
    NativeObservation *observed = native_observation(context->observations, node);
    ListCell *cell;
    if (!observed) return value;
    /* PG has no HUGEINT OID. Preserve its observed computation as the
     * unqualified numeric family, without casting operands or assigning
     * the public precision. Export eligibility is checked per output. */
    const bool wide = !observed->public_type && observed->kernel_type &&
        !strcmp(observed->kernel_type, "HUGEINT");
    if (!wide && !observed->public_type) return value;
    const Oid result_oid = wide ? NUMERICOID : lemo_pg_output_type(observed->field.type);
    /* These nodes retain their original PG identity for syntax, ACL and
     * dependencies. Only the native Binder owns the post-adaptation signature;
     * externalExecution prevents evaluating this metadata tree in PG. */
    if(IsA(value,OpExpr) || IsA(value,DistinctExpr) || IsA(value,NullIfExpr)){
        ((OpExpr *)value)->opresulttype=result_oid;
    }else if(IsA(value,FuncExpr)){
        FuncExpr *function=(FuncExpr *)value;
        /* Explicit/implicit CAST forms keep their declared destination. */
        const bool extract_syntax=function->funcformat==COERCE_SQL_SYNTAX &&
            get_func_namespace(function->funcid)==PG_CATALOG_NAMESPACE && !strcmp(get_func_name(function->funcid),"extract");
        if(function->funcformat==COERCE_EXPLICIT_CALL || extract_syntax)
            function->funcresulttype=result_oid;
    }else if(IsA(value,Aggref)){
        ((Aggref *)value)->aggtype=result_oid;
    }else if(IsA(value,WindowFunc)){
        ((WindowFunc *)value)->wintype=result_oid;
    } else if (IsA(value, CaseExpr)) {
        ((CaseExpr *)value)->casetype = result_oid;
    } else if (IsA(value, CoalesceExpr)) {
        ((CoalesceExpr *)value)->coalescetype = result_oid;
    } else if (IsA(value, MinMaxExpr)) {
        ((MinMaxExpr *)value)->minmaxtype = result_oid;
    }
    if (wide) return value;
    if (IsA(value, CaseExpr)) {
        CaseExpr *expression = (CaseExpr *)value;
        foreach(cell, expression->args) {
            CaseWhen *arm = lfirst(cell);
            arm->result = (Expr *)native_declared_boundary(context->pstate, (Node *)arm->result, &observed->field);
        }
        expression->defresult = (Expr *)native_declared_boundary(context->pstate,
            (Node *)expression->defresult, &observed->field);
    } else if (IsA(value, CoalesceExpr) || IsA(value, MinMaxExpr)) {
        List *args = IsA(value, CoalesceExpr) ? ((CoalesceExpr *)value)->args : ((MinMaxExpr *)value)->args;
        foreach(cell, args)
            lfirst(cell) = native_declared_boundary(context->pstate, lfirst(cell), &observed->field);
    }
    /* PG has no typmod field on ordinary operators and functions. The
     * backend has already bound this exact result, so record its metadata
     * without manufacturing a numeric rounding operation. User coercions
     * and conversions to a different declared type keep their own nodes. */
    if(observed->field.type==1 && exprType(value)==NUMERICOID && exprTypmod(value)<VARHDRSZ &&
       (IsA(value,OpExpr) || (IsA(value,FuncExpr) && ((FuncExpr *)value)->funcformat==COERCE_EXPLICIT_CALL)))
        return (Node *)makeRelabelType((Expr *)value,NUMERICOID,native_declared_typmod(&observed->field),
                                       InvalidOid,COERCE_IMPLICIT_CAST);
    value=native_declared_boundary(context->pstate,value,&observed->field);
    if(observed->field.type==14){
        /* TINYINT has a SMALLINT PG declaration. Changing funcresulttype
         * alone does not cast the native value; retain an explicit boundary
         * even when both PG metadata nodes already have the same OID. */
        RelabelType *boundary=makeNode(RelabelType);boundary->arg=(Expr *)value;
        boundary->resulttype=INT2OID;boundary->resulttypmod=-1;
        boundary->resultcollid=InvalidOid;boundary->relabelformat=COERCE_EXPLICIT_CAST;boundary->location=-1;
        return (Node *)boundary;
    }
    return value;
}
typedef struct NativeSetClone {QueryScope *owner;Query *replacement,*observed;uint32 matches;} NativeSetClone;
typedef struct NativeSetCloneLinks {QueryScope *scope;NativeSetClone *clone;uint32 next;unsigned depth;} NativeSetCloneLinks;
static Query *native_clone_scope_probe(QueryScope *scope,NativeSetClone *clone,unsigned depth);
static Node *native_clone_scope_links(Node *node,void *opaque){
    NativeSetCloneLinks *links=opaque;if(!node || IsA(node,Query))return node;check_stack_depth();
    if(IsA(node,SubLink)){
        if(links->next>=list_length(links->scope->native_sublinks))lemo_pg_unsupported("native clone SubLink identity");
        NativeSubLinkScope *item=list_nth(links->scope->native_sublinks,links->next++);
        SubLink *result=copyObject((SubLink *)node);
        result->subselect=(Node *)native_clone_scope_probe(item->scope,links->clone,links->depth+1);
        result->testexpr=native_clone_scope_links(result->testexpr,links);return (Node *)result;
    }
    return expression_tree_mutator(node,native_clone_scope_links,links);
}
static Query *native_clone_scope_probe(QueryScope *scope,NativeSetClone *clone,unsigned depth){
    check_stack_depth();if(depth>=64)lemo_pg_unsupported("native clone scope depth");
    bool match=scope==clone->owner;Query *result=copyObject(match?clone->replacement:scope->query);
    NativeSetCloneLinks links={scope,clone,0,depth};
    result=query_tree_mutator(result,native_clone_scope_links,&links,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES);
    if(links.next!=list_length(scope->native_sublinks))lemo_pg_unsupported("native clone SubLink coverage");
    /* Scope edges are authoritative: metadata rewrites may have copied the
     * Query-owned child pointers, while RTE positions/CTE names stay stable. */
    int index=0;ListCell *cell;foreach(cell,result->rtable){RangeTblEntry *r=lfirst(cell);++index;
        if(r->rtekind==RTE_SUBQUERY){if(!scope->children[index] || scope->children[index]->parent!=scope)lemo_pg_unsupported("native clone derived scope identity");r->subquery=native_clone_scope_probe(scope->children[index],clone,depth+1);}}
    foreach(cell,result->cteList){CommonTableExpr *cte=lfirst(cell);QueryScope *body=NULL;ListCell *candidate;
        foreach(candidate,scope->ctes){QueryScope *s=lfirst(candidate);if(s->cte_name && !strcmp(s->cte_name,cte->ctename)){body=s;break;}}
        if(!body)lemo_pg_unsupported("native clone CTE identity");cte->ctequery=(Node *)native_clone_scope_probe(body,clone,depth+1);}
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
    /* The type-only Set probe has no terminal slice or peer boundary. */
    probe->limitOption=LIMIT_OPTION_COUNT;
    QueryScope *original_root=owner;while(original_root->parent)original_root=original_root->parent;
    NativeSetClone clone={owner,probe,NULL,0};Query *root_query=native_clone_scope_probe(original_root,&clone,0);
    if(clone.matches!=1 || !clone.observed)lemo_pg_unsupported("native set probe owner identity");
    QueryScope *root=query_scope(root_query,NULL,0);root->native_source_owner=original_root;List *seen=NIL;native_collect_sublinks(root,&seen);seen=NIL;
    QueryScope *scope=native_find_probe_scope(root,clone.observed,&seen);if(!scope)lemo_pg_unsupported("native set probe scope identity");
    PlanContext context;memset(&context,0,sizeof(context));uint32 width=list_length(set->colTypes);
    context.analysis.native_set_probe_scope=scope;context.analysis.native_set_probe_ids=palloc0(sizeof(uint32)*width);
    LemoPgField *fields=palloc0(sizeof(*fields)*width);bool *found=palloc0(sizeof(bool)*width);void *volatile result=native_describe_scope(scope, &context, NULL);
    PG_TRY();{
        for(uint32 i=0;i<lemo_pg_native_analysis_expression_count(result);++i){LemoPgField field;const char *kernel=NULL;int public_type=0;
            if(!lemo_pg_native_analysis_expression(result,i,&field,&kernel,&public_type))lemo_pg_unsupported("native set probe analysis response");
            for(uint32 col=0;col<width;++col)if(field.id==context.analysis.native_set_probe_ids[col]){
                if(!public_type && !native_sum_public_boundary(owner,node,NULL,col+1,kernel,&field))
                    native_unsupported("unsupported_set_public_type","native set result needs an explicit public CAST");
                fields[col]=field;found[col]=true;
            }
        }
        for(uint32 col=0;col<width;++col)if(!found[col])lemo_pg_unsupported("missing native set type observation");
    }PG_FINALLY();{lemo_pg_native_analysis_result_free(result);}PG_END_TRY();
    set->colTypes=NIL;set->colTypmods=NIL;set->colCollations=NIL;
    for(uint32 i=0;i<width;++i){set->colTypes=lappend_oid(set->colTypes,lemo_pg_output_type(fields[i].type));set->colTypmods=lappend_int(set->colTypmods,native_declared_typmod(&fields[i]));set->colCollations=lappend_oid(set->colCollations,fields[i].type==3?C_COLLATION_OID:InvalidOid);}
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
/* Analyze using the shared query exporter. Copy borrowed result metadata before
 * releasing the analysis handle; this step does not rewrite PG declarations. */
static void native_analyze_scope(QueryScope *scope,PlanContext *context,
                                 uint32 outputs,LemoPgField *fields,bool sublinks,
                                 QueryScope *lexical_root){
    Query *query=scope->query;ListCell *cell;
    void *volatile result = native_describe_scope(scope, context, fields);
    if (!result) return; /* Direct reference to an already observed CTE column. */
    PG_TRY();{
        if(!sublinks || scope==lexical_root)native_read_scope_fields(result,scope,outputs,fields);
        for(uint32 i=0;i<lemo_pg_native_analysis_expression_count(result);++i){LemoPgField field;const char *kernel=NULL;int public_type=0;if(!lemo_pg_native_analysis_expression(result,i,&field,&kernel,&public_type))lemo_pg_unsupported("native expression analysis response");ListCell *item;foreach(item,context->analysis.observations){NativeObservation *observation=lfirst(item);if(observation->id==field.id){observation->field=field;observation->public_type=public_type!=0;observation->kernel_type=pstrdup(kernel);}}}
    }PG_FINALLY();{lemo_pg_native_analysis_result_free(result);}PG_END_TRY();
    if (sublinks && scope != lexical_root) {
        uint32 position = 0;
        foreach(cell, query->targetList) {
            TargetEntry *target = lfirst(cell);
            if (target->resjunk) continue;
            NativeObservation *found = native_observation(context->analysis.observations, (Node *)target->expr);
            if (!found)
                native_unsupported("missing_subquery_observation",
                    psprintf("native scoped output %u has no Binder observation", position + 1));
            fields[position] = found->field;
            if (!found->public_type && !native_sum_public_boundary(scope, query->setOperations, target,
                    position + 1, found->kernel_type, &fields[position]))
                native_unsupported("unsupported_subquery_public_type",
                    psprintf("native scoped output %u type %s needs an explicit public CAST", position + 1,
                        found->kernel_type ? found->kernel_type : "unknown"));
            ++position;
        }
    }
}

/* Apply backend types to PG metadata after source and child declarations are ready. */
static void native_apply_scope_types(ParseState *pstate,QueryScope *scope,
                                     List *observations,LemoPgField *fields){
    Query *query=scope->query;ListCell *cell;Query *updated;
    uint32 public_index=0;foreach(cell,query->targetList){TargetEntry *entry=lfirst(cell);if(entry->resjunk)continue;
        if(fields[public_index++].type==1 && native_unbounded_numeric_parameter((Node *)entry->expr,NULL))
            native_unsupported("numeric_output_typmod","native NUMERIC parameter output requires an explicit fixed typmod cast");}
    NativeApplyContext apply={pstate,scope,observations};updated=query_tree_mutator(query,native_apply_expression,&apply,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES);*query=*updated;native_relink_scope_queries(scope);
    uint32 position=0;
    foreach(cell,query->targetList){
        TargetEntry *entry=lfirst(cell);
        if(entry->resjunk)continue;
        const bool wide = bms_is_member(entry->resno, scope->wide_sum_outputs);
        LemoPgField *field=&fields[position++];
        Node *value=(Node *)entry->expr;
        if ((!scope->parent && field->type == 18) || (wide && !query->setOperations)) {
            entry->expr = (Expr *)makeRelabelType(entry->expr, NUMERICOID, lemo_pg_output_typmod(field),
                                                InvalidOid, COERCE_SQL_SYNTAX);
        } else {
            entry->expr = (Expr *)native_declared_boundary(pstate, value, field);
        }
    }
    List *clauses=list_concat(list_concat(list_copy(query->sortClause),list_copy(query->groupClause)),list_copy(query->distinctClause));foreach(cell,clauses){SortGroupClause *key=lfirst(cell);TargetEntry *target=get_sortgroupclause_tle(key,query->targetList);bool descending=OidIsValid(key->sortop) && !strcmp(get_opname(key->sortop),">");Oid lt,eq,gt;get_sort_group_operators(exprType((Node *)target->expr),true,true,true,&lt,&eq,&gt,&key->hashable);key->eqop=eq;if(OidIsValid(key->sortop))key->sortop=descending?gt:lt;}
}

static void native_prepare_scope(ParseState *pstate,QueryScope *scope){
    if(scope->converted)return;List *seen=NIL;QueryScope *lexical_root=scope;while(lexical_root->parent)lexical_root=lexical_root->parent;bool sublinks=native_needs_lexical_graph(lexical_root,&seen);seen=NIL;Query *query=scope->query;ListCell *cell;
    /* RTE children include referenced CTEs and their dependencies. Unused
     * SELECT CTEs have no native Binder use site for type observations. */
    for(int i=1;i<=list_length(query->rtable);++i)if(scope->children[i])native_prepare_scope(pstate,scope->children[i]);
    foreach(cell,query->rtable){RangeTblEntry *r=lfirst(cell);if(r->rtekind==RTE_VALUES)native_prepare_values_rte(pstate,scope,r);}
    foreach(cell,scope->native_sublinks)native_prepare_scope(pstate,((NativeSubLinkScope *)lfirst(cell))->scope);
    Query *updated=query_tree_mutator(query,refresh_derived_var,scope,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES);*query=*updated;native_relink_scope_queries(scope);
    updated=query_tree_mutator(query,native_expand_join_alias,scope,QTW_IGNORE_RT_SUBQUERIES|QTW_IGNORE_CTE_SUBQUERIES);*query=*updated;native_relink_scope_queries(scope);
    native_refresh_cte_declarations(scope);
    if(query->setOperations && !scope->native_recursive){native_prepare_set_types(pstate,scope,query->setOperations);SetOperationStmt *set=(SetOperationStmt *)query->setOperations;uint32 col=0;foreach(cell,query->targetList){TargetEntry *entry=lfirst(cell);if(entry->resjunk)continue;if(!IsA(entry->expr,Var))native_unsupported("analysis_set_output","native set output must be positional");Var *v=(Var *)entry->expr;v->vartype=list_nth_oid(set->colTypes,col);v->vartypmod=list_nth_int(set->colTypmods,col);v->varcollid=list_nth_oid(set->colCollations,col++);}}
    PlanContext context;memset(&context,0,sizeof(context));
    uint32 outputs=0;
    foreach(cell,query->targetList)if(!((TargetEntry *)lfirst(cell))->resjunk)++outputs;
    LemoPgField *fields=palloc0(sizeof(*fields)*outputs);
    native_analyze_scope(scope,&context,outputs,fields,sublinks,lexical_root);
    if(scope->native_recursive) {
        // Full-graph RecursiveCTENode analysis owns the anchor type. A partial
        // ordinary set probe would infer a two-sided common type or remove the
        // work-table use site; neither represents the recursive computation.
        SetOperationStmt *set=(SetOperationStmt *)query->setOperations;
        set->colTypes=NIL;set->colTypmods=NIL;set->colCollations=NIL;
        for(uint32 col=0;col<outputs;++col){Oid oid=lemo_pg_output_type(fields[col].type);int32 typmod=native_declared_typmod(&fields[col]);Oid collation=fields[col].type==3?C_COLLATION_OID:InvalidOid;
            set->colTypes=lappend_oid(set->colTypes,oid);set->colTypmods=lappend_int(set->colTypmods,typmod);set->colCollations=lappend_oid(set->colCollations,collation);
        }
        uint32 col=0;foreach(cell,query->targetList){TargetEntry *entry=lfirst(cell);if(entry->resjunk)continue;
            if(IsA(entry->expr,Var)){Var *var=(Var *)entry->expr;var->vartype=list_nth_oid(set->colTypes,col);var->vartypmod=list_nth_int(set->colTypmods,col);var->varcollid=list_nth_oid(set->colCollations,col);}++col;
        }
    }
    native_apply_scope_types(pstate,scope,context.analysis.observations,fields);
    /* Preserve only exact fixed-width public Binder declarations in the
     * current analysis graph. Do not retain borrowed names or result handles. */
    if (scope->cte_name && !scope->native_materialized && !scope->native_recursive &&
        outputs == 1 && (fields[0].type == 0 || fields[0].type == 5 ||
        fields[0].type == 6 || fields[0].type == 7 || fields[0].type == 8)) {
        fields[0].name = NULL;
        scope->bound_cte_column = fields;
    }
    scope->converted=true;
}
static void native_prepare_query_types(ParseState *pstate,Query *query){
    QueryScope *scope=query_scope(query,NULL,0);List *seen=NIL;native_collect_sublinks(scope,&seen);native_prepare_scope(pstate,scope);
}

typedef struct NativeCachedQuery {
    Query *query;
    const char *signature;
    List *bindings;
} NativeCachedQuery;

static List *native_cache_query(Query *query,char *wire,const PlanContext *context) {
    List *cache=list_make2(makeString(pstrdup("LEMO_NATIVE_QUERY_4")),makeString(wire));
    for(int i=0;i<context->sources;++i)
        cache=lappend(cache,makeString(pstrdup(context->bindings[i])));
    return lappend(cache,copyObject(query));
}

static NativeCachedQuery native_cached_query(List *cache) {
    int size=list_length(cache);
    if(size<3 || size>131 || !IsA(llast(cache),Query))
        lemo_pg_unsupported("invalid native scoped cached Query");
    NativeCachedQuery result;
    result.query=(Query *)llast(cache);
    result.signature=strVal(list_nth(cache,1));
    result.bindings=list_truncate(list_copy_tail(cache,2),size-3);
    return result;
}

static PlannedStmt *plan_native_query(Query *q) {
    const uint64 startup_begin=lemo_pg_startup_clock_ns();
    PlanContext context;
    void *volatile owned=NULL;char *wire=NULL;PlannedStmt *planned;Result *result;bool rls=false;
    if(q->commandType!=CMD_SELECT || q->hasModifyingCTE || q->rowMarks || q->resultRelation)
        native_unsupported("unsupported_statement","native planning requires a read-only SELECT");
    {uint32 phase;(void)native_target_series(q,&phase);}
    if(q->hasRowSecurity)native_unsupported("unsupported_security","native row security is not supported");
    native_parameter((Node *)q,NULL);
    memset(&context,0,sizeof(context));context.validating=true;
    owned=native_composition_value(q,&context,NIL);
    PG_TRY();{wire=pstrdup(lemo_pg_plan_wire(owned));}PG_FINALLY();{lemo_pg_plan_free(owned);}PG_END_TRY();
    /* Metadata shell only. externalExecution prevents any business PG Executor entry. */
    planned=makeNode(PlannedStmt);result=makeNode(Result);result->plan.targetlist=copyObject(q->targetList);
    planned->commandType=CMD_SELECT;planned->queryId=q->queryId;planned->canSetTag=q->canSetTag;
    planned->planTree=(Plan *)result;planned->rtable=copyObject(q->rtable);planned->permInfos=copyObject(q->rteperminfos);
    planned->stmt_location=q->stmt_location;planned->stmt_len=q->stmt_len;planned->dependsOnRole=true;
    extract_query_dependencies((Node *)q,&planned->relationOids,&planned->invalItems,&rls);
    if(rls)native_unsupported("unsupported_security","native Query RLS unsupported");
    planned->externalExecution=true;planned->externalFunctionChecks=list_copy(q->externalFunctionChecks);
    add_function_dependencies(planned,planned->externalFunctionChecks);
    planned->externalBindings=native_cache_query(q,wire,&context);
    lemo_pg_startup_phase("frontend.owned_plan",startup_begin,context.sources,0);return planned;
}
PlannedStmt *lemo_pg_plan_business(Query *q,const char *text,int options,ParamListInfo params,planner_hook_type old_planner) {
    if(!lemo_pg_business(q)){
        lemo_pg_local_guard((Node *)q,NULL);
        return old_planner?old_planner(q,text,options,params):standard_planner(q,text,options,params);
    }
    if(lemo_pg_admission_hook)lemo_pg_admission_hook(LEMO_PG_ADMISSION_PREPARE,q,NULL);
    if(q->commandType==CMD_DELETE || q->commandType==CMD_UPDATE)return plan_cow_write(q);
    if(q->commandType==CMD_INSERT)return plan_insert(q,text,options,params,old_planner);
    return plan_native_query(q);
}
/* Decode the write trailer and adapt its SELECT input through the same entry. */
static void *native_adapt_write(PlannedStmt *planned,ParamListInfo params) {
    void *owned=NULL;LemoPgError error;char *wire=NULL;
    /* The fixed target is an INSERT envelope trailer, never a source
     * seed or cached Query. Rebind the unchanged SELECT envelope first. */
    int size=list_length(planned->externalBindings);
    const char *overwrite=NULL;
    const bool deleting=planned->commandType!=CMD_INSERT;
    Node *last=llast(planned->externalBindings);
    if (IsA(last,List)) {
        List *scope=(List *)last;
        if (list_length(scope)!=(deleting ? 2 : 1) || !IsA(linitial(scope),String) ||
            IsInTransactionBlock(true) || XactReadOnly || XactIsoLevel!=XACT_READ_COMMITTED)
            lemo_pg_unsupported("partition overwrite requires writable READ COMMITTED autocommit");
        overwrite=strVal(linitial(scope));--size;
    }
    if(size<2 || !IsA(list_nth(planned->externalBindings,size-1),String) || !planned->rtable || !planned->permInfos)lemo_pg_unsupported("invalid native INSERT target envelope");
    const char *target=strVal(list_nth(planned->externalBindings,size-1));PlannedStmt source=*planned;source.commandType=CMD_SELECT;
    source.externalBindings=list_truncate(list_copy(planned->externalBindings),size-1);
    if (!deleting) {
        source.rtable=list_truncate(list_copy(planned->rtable),list_length(planned->rtable)-1);
        source.permInfos=list_truncate(list_copy(planned->permInfos),list_length(planned->permInfos)-1);
    }
    void *volatile input=NULL;
    PG_TRY();{input=lemo_pg_adapt_owned_plan(&source,params);wire=pstrdup(lemo_pg_plan_wire(input));}
    PG_FINALLY();{lemo_pg_plan_free(input);}PG_END_TRY();
    if (deleting) {
        if (!IsA(last,List) || !IsA(lsecond((List *)last),String)) lemo_pg_unsupported("missing DELETE equality");
        int64 value=DatumGetInt64(DirectFunctionCall1(int8in,CStringGetDatum(strVal(lsecond((List *)last)))));
        owned=lemo_pg_delete_plan(wire,target,overwrite,value,planned->commandType==CMD_UPDATE,&error);
    } else owned=lemo_pg_insert_plan(wire,target,overwrite,&error);if(!owned)lemo_pg_abi_error(&error);return owned;
}

void *lemo_pg_adapt_owned_plan(PlannedStmt *planned,ParamListInfo params) {
    PlanContext context;
    void *volatile owned=NULL;LemoPgError error;
    if(!planned->externalExecution || !planned->externalBindings)lemo_pg_unsupported("plan lacks Portal ownership");
    if(lemo_pg_admission_hook)lemo_pg_admission_hook(LEMO_PG_ADMISSION_EXECUTE,NULL,planned);
    memset(&context,0,sizeof(context));context.params=params;
    if((planned->commandType==CMD_INSERT || planned->commandType==CMD_DELETE || planned->commandType==CMD_UPDATE) && IsA(linitial(planned->externalBindings),String) &&
       !strncmp(strVal(linitial(planned->externalBindings)),"LEMO_NATIVE_QUERY",strlen("LEMO_NATIVE_QUERY"))){
        return native_adapt_write(planned,params);
    }
    if(IsA(linitial(planned->externalBindings),String) && !strcmp(strVal(linitial(planned->externalBindings)),"LEMO_NATIVE_QUERY_4")) {
        NativeCachedQuery cached=native_cached_query(planned->externalBindings);
        owned=native_composition_value(cached.query,&context,cached.bindings);
        if(!lemo_pg_native_signature(cached.signature,owned,&error)){lemo_pg_plan_free(owned);lemo_pg_abi_error(&error);}return owned;
    }
    native_unsupported("retired_cached_plan","business execution requires the current native scoped cache envelope");
    return NULL;
}

char *lemo_pg_adapt_plan(PlannedStmt *planned,ParamListInfo params) {
    void *volatile owned=lemo_pg_adapt_owned_plan(planned,params);char *wire=NULL;
    PG_TRY();{wire=pstrdup(lemo_pg_plan_wire(owned));}PG_FINALLY();{lemo_pg_plan_free(owned);}PG_END_TRY();
    return wire;
}
