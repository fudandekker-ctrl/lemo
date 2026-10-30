#ifndef CSPARK_FRONTEND_PG_BRIDGE_H
#define CSPARK_FRONTEND_PG_BRIDGE_H
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
/* No PG pointers, OIDs, callbacks or allocation cross this ABI. All calls catch
 * C++ exceptions before returning. Returned handles own their strings until free. */
typedef struct CsparkPgError { char sqlstate[6]; char message[4097]; } CsparkPgError;
typedef struct CsparkPgField {
    uint32_t id, type, precision, scale;
    int nullable;
    const char *name;
} CsparkPgField;
typedef enum CsparkPgExprKind {
    CSPARK_PG_COLUMN, CSPARK_PG_INTEGER, CSPARK_PG_NULL, CSPARK_PG_COMPARE,
    CSPARK_PG_AND, CSPARK_PG_OR, CSPARK_PG_IS_NULL, CSPARK_PG_IS_NOT_NULL,
    CSPARK_PG_DATE, CSPARK_PG_DECIMAL, CSPARK_PG_AGGREGATE, CSPARK_PG_NUMERIC_WIDEN, CSPARK_PG_BOOLEAN, CSPARK_PG_TEXT,
    CSPARK_PG_CHILD_COLUMN, CSPARK_PG_ARITHMETIC, CSPARK_PG_CASE, CSPARK_PG_CAST, CSPARK_PG_DOUBLE, CSPARK_PG_COALESCE, CSPARK_PG_SCALAR, CSPARK_PG_WINDOW, CSPARK_PG_GROUPING, CSPARK_PG_EXEC_PARAM, CSPARK_PG_SUBLINK_COLUMN, CSPARK_PG_SERIES_OUTPUT, CSPARK_PG_NATIVE_AGGREGATE
} CsparkPgExprKind;
typedef struct CsparkPgExpr {
    CsparkPgExprKind kind;
    uint32_t type, relation, slot, children;
    const char *value;
    const struct CsparkPgExpr **args;
    /* Exact numeric cast target; zero means unconstrained. */
#ifdef __cplusplus
    uint32_t precision=0,scale=0;
#else
    uint32_t precision,scale;
#endif
    uint32_t transition; /* owned aggregate input evaluation order, zero unknown */
} CsparkPgExpr;
typedef struct CsparkPgOutput { const char *name; const CsparkPgExpr *expression; } CsparkPgOutput;
typedef struct CsparkPgOrder {const CsparkPgExpr *expression;int descending,nulls_first;} CsparkPgOrder;
typedef struct CsparkPgNativeJoin {
    uint32_t source,left,right,kind;
    const CsparkPgExpr *condition;
} CsparkPgNativeJoin;
typedef struct CsparkPgNativeGenerator {
    uint32_t type;
    const CsparkPgExpr *start,*end,*step;
    uint32_t ordinality;
} CsparkPgNativeGenerator;
typedef struct CsparkPgNativeProjectSet {
    CsparkPgNativeGenerator generator;
    uint32_t phase; /* 0 before group, 1 before window, 2 after window, 3 after order/distinct. */
} CsparkPgNativeProjectSet;
typedef struct CsparkPgNativeInput {
    uint32_t source,query,fields;
    const char *alias;
    const CsparkPgField *schema;
    uint32_t kind,rows; /* 0 existing source/query, 1 literal VALUES; row-major cells. */
    const CsparkPgExpr **values;
    uint32_t infer_numeric_columns;
    const uint32_t *infer_numeric_column; /* Zero-based columns, analysis only. */
    const CsparkPgNativeGenerator *generator;
} CsparkPgNativeInput;
typedef struct CsparkPgCalendarOffset CsparkPgCalendarOffset;
typedef struct CsparkPgNativeWindow {
    const char *function;
    uint32_t type,precision,scale,arguments,partitions,orders,start,end;
    const CsparkPgExpr **argument,**partition;
    const CsparkPgOrder *order;
    uint64_t start_offset,end_offset;
    uint32_t frame_unit,exclusion;
    const CsparkPgExpr *filter;
    const CsparkPgExpr *start_expression,*end_expression;
    const CsparkPgCalendarOffset *start_calendar,*end_calendar;
} CsparkPgNativeWindow;
typedef struct CsparkPgNativeAggregate {
    const char *function;
    uint32_t type,precision,scale,arguments;
    const CsparkPgExpr **argument;
    int distinct;
    const CsparkPgExpr *filter;
} CsparkPgNativeAggregate;
typedef struct CsparkPgNativeSubquery {
    uint32_t kind,query;
    const CsparkPgExpr *test;
} CsparkPgNativeSubquery;
typedef struct CsparkPgNativeBlock {
    /* 0 SELECT, 1/2 UNION ALL/DISTINCT, 3/4 INTERSECT DISTINCT/ALL, 5/6 EXCEPT DISTINCT/ALL. */
    uint32_t kind,left,right,inputs,joins,join_root,outputs,groups,orders;
    const CsparkPgNativeInput *input;
    const CsparkPgNativeJoin *join;
    const CsparkPgOutput *target;
    const CsparkPgField *schema;
    const CsparkPgExpr *filter,*having;
    const CsparkPgExpr **group;
    const CsparkPgOrder *order;
    int aggregation,distinct,materialized,has_slice,has_limit;
    uint64_t limit,offset;
    uint32_t windows;
    const CsparkPgNativeWindow *window;
    uint32_t aggregates;
    const CsparkPgNativeAggregate *aggregate;
    uint32_t grouping_sets;
    const uint32_t *grouping_set_sizes;
    const uint32_t **grouping_set;
    uint32_t distinct_on;
    const CsparkPgExpr **distinct_on_expression;
    uint32_t parent,subqueries;
    const CsparkPgNativeSubquery *subquery;
    const CsparkPgNativeProjectSet *project_set;
    uint32_t with_ties;
} CsparkPgNativeBlock;
typedef struct CsparkPgQuery {
    uint32_t sources, outputs;
    int aggregation;
    const char **bindings; /* source_binding wire; repeated entries allow self Join */
    const char **aliases;
    const CsparkPgExpr *join, *filter, *group, *having;
    const CsparkPgOutput *target;
    uint32_t native_groups;
    const CsparkPgExpr **native_group;
    uint32_t native_orders;
    const CsparkPgOrder *native_order;
    int native_has_slice,native_has_limit;
    uint64_t native_limit,native_offset;
    uint32_t native_joins,native_join_root;
    const CsparkPgNativeJoin *native_join;
    uint32_t native_blocks,native_root;
    const CsparkPgNativeBlock *native_block;
    uint32_t native_join_kind; /* 0 Inner, 1 Left, 2 Right, 3 Full; native value carrier only. */
    uint32_t native_relations; /* v19: CROSS/USING/NATURAL/alias/DISTINCT ON Query semantics. */
    uint32_t native_binder_values; /* Query21 VALUES types come from native cells, not schema hints. */
    uint32_t native_binder_types; /* Source-only public Describe uses v19 Binder types. */
    uint32_t native_with_ties; /* Query23: recursive FETCH WITH TIES feature. */
} CsparkPgQuery;
/* Composable PG plan handoff. Scan expressions name source attributes; other
 * nodes address their direct child's planned slots. PG slots end in this
 * adapter; the public graph uses stable field identities and child ports. */
typedef enum CsparkPgOperatorKind {CSPARK_PG_OP_INPUT,CSPARK_PG_OP_FILTER,CSPARK_PG_OP_PROJECT,
    CSPARK_PG_OP_AGGREGATE,CSPARK_PG_OP_INNER_JOIN,CSPARK_PG_OP_UNION_ALL,CSPARK_PG_OP_SORT,CSPARK_PG_OP_LIMIT,CSPARK_PG_OP_LEFT_JOIN,CSPARK_PG_OP_RIGHT_JOIN,CSPARK_PG_OP_FULL_JOIN,CSPARK_PG_OP_ANTI_JOIN,CSPARK_PG_OP_RIGHT_ANTI_JOIN,CSPARK_PG_OP_INTERSECT,CSPARK_PG_OP_INTERSECT_ALL,CSPARK_PG_OP_EXCEPT,CSPARK_PG_OP_EXCEPT_ALL,CSPARK_PG_OP_WINDOW_AGGREGATE,CSPARK_PG_OP_WINDOW_RANK,CSPARK_PG_OP_WINDOW_ROWS,CSPARK_PG_OP_WINDOW_RANGE,CSPARK_PG_OP_SCALAR_SUBQUERY,CSPARK_PG_OP_SEMI_JOIN,CSPARK_PG_OP_MARK_SUBQUERY,CSPARK_PG_OP_SHARED_ROOT,CSPARK_PG_OP_EMPTY,CSPARK_PG_OP_VALUES,CSPARK_PG_OP_EXISTS_SUBQUERY,CSPARK_PG_OP_INTEGER_SERIES,CSPARK_PG_OP_CORRELATED_SCALAR,CSPARK_PG_OP_UNIQUE,CSPARK_PG_OP_PROJECT_SET} CsparkPgOperatorKind;
typedef struct CsparkPgGroupingSet { uint32_t count; const uint32_t *keys; } CsparkPgGroupingSet;
struct CsparkPgCalendarOffset {
    int32_t months,days;int64_t micros;int32_t infinity;
    uint32_t operation,arguments;
    const struct CsparkPgCalendarOffset **args;
    const CsparkPgExpr *factor;
};
typedef struct CsparkPgOperator {
    uint32_t id,kind,source,children,outputs,groups,orders;
    const uint32_t *child_ids;
    const CsparkPgOutput *target;
    const CsparkPgExpr *predicate;
    const CsparkPgExpr **group;
    const CsparkPgOrder *order;
    int has_limit;
    uint64_t limit,offset;
    int final_output;
    const CsparkPgExpr *post_predicate; /* Outer Join WHERE/plan qual, after NULL extension. */
    uint32_t exec_param; /* output identity of an uncorrelated scalar InitPlan */
    int mark_true_only; /* v66 compound EXISTS truth, never a nullable row IN. */
    uint32_t grouping_sets;
    const CsparkPgGroupingSet *sets;
    uint32_t window_ref; /* Private PG scope identity, never a public field ID. */
    int has_rows_frame,frame_initialization_only;
    uint32_t frame_groups,frame_exclusion;
    uint32_t frame_start,frame_end;
    uint64_t frame_start_offset,frame_end_offset;
    int has_range_frame;
    const CsparkPgExpr *range_start_offset,*range_end_offset;
    const CsparkPgCalendarOffset *range_start_calendar,*range_end_calendar;
    uint32_t value_rows; /* VALUES row-major cells, width = outputs. */
    const CsparkPgExpr **values;
    const CsparkPgExpr *series_start,*series_end,*series_step;
    uint32_t parameters;
    const CsparkPgExpr **parameter_args;
    uint32_t scope; /* owned lexical capture scope, zero denotes global */
    uint32_t subquery_kind; /* Scalar=0, Exists=1, Any=2, All=3, TrueOnly=4 */
    uint32_t blocking_input; /* 0 unknown; 1 ordered streaming; 2 complete input. */
    const CsparkPgExpr *limit_expression,*offset_expression;
    int with_ties;
    int aggregate_global; /* PG AGG_PLAIN empty-input cardinality proof */
} CsparkPgOperator;
typedef struct CsparkPgGraph {
    uint32_t sources,nodes,result;
    const char **bindings,**aliases;
    const CsparkPgOperator *operators;
} CsparkPgGraph;
/* Shared converter result type for UNION ALL branches; no PG objects. */
int cspark_pg_union_type(const CsparkPgField *left,const CsparkPgField *right,
                         CsparkPgField *result,CsparkPgError *error);
/* One call owns validated source metadata; expression state remains independent. */
int cspark_pg_infer_expressions(const CsparkPgGraph *graph,uint32_t count,const CsparkPgExpr *const *expressions,CsparkPgField *fields,CsparkPgError *error);
int cspark_pg_infer_expression(const CsparkPgGraph *graph,const CsparkPgExpr *expression,CsparkPgField *field,CsparkPgError *error);
void *cspark_pg_adapt_graph(const CsparkPgGraph *graph,CsparkPgError *error);
void *cspark_pg_decode_plan(const char *wire, CsparkPgError *error);
void *cspark_pg_binding(const char *wire, CsparkPgError *error);
void *cspark_pg_adapt(const CsparkPgQuery *query, CsparkPgError *error);
void *cspark_pg_adapt_native_query(const CsparkPgQuery *query, CsparkPgError *error);
/* Observer private scalar uses slot as its positive expression ID. Analysis handles
 * expose only their independent wire; ordinary plan field readers return no fields. */
void *cspark_pg_adapt_native_analysis(const CsparkPgQuery *query, CsparkPgError *error);
void *cspark_pg_native_analysis_result(const char *wire, CsparkPgError *error);
uint32_t cspark_pg_native_analysis_field_count(const void *result);
uint32_t cspark_pg_native_analysis_expression_count(const void *result);
int cspark_pg_native_analysis_field(const void *result,uint32_t index,CsparkPgField *out,const char **kernel_type,int *has_public_type);
int cspark_pg_native_analysis_expression(const void *result,uint32_t index,CsparkPgField *out,const char **kernel_type,int *has_public_type);
void cspark_pg_native_analysis_result_free(void *result);
void *cspark_pg_describe_native_start(const char *endpoint,const char *principal,const char *wire,CsparkPgError *error);
int cspark_pg_native_signature(const char *cached, const void *bound, CsparkPgError *error);
void *cspark_pg_insert_plan(const char *query, const char *target, CsparkPgError *error);
const char *cspark_pg_plan_wire(const void *plan);
const char *cspark_pg_source_name(const void *plan);
uint32_t cspark_pg_field_count(const void *plan);
int cspark_pg_field(const void *plan, uint32_t index, CsparkPgField *out);
void cspark_pg_plan_free(void *plan);
/* Async RPC handles are created only in a backend after fork. poll never calls
 * PG; free waits for one bounded transport operation. */
void *cspark_pg_read_context_start(const char *endpoint, const char *principal,
                                   const char *const *sources, uint32_t count, CsparkPgError *error);
/* Read-only distributed planning; never submits a Query or contacts Workers.
 * Success is bounded plan text; errors retain their planning SQLSTATE. */
void *cspark_pg_explain_start(const char *endpoint, const char *wire, const char *principal,
                             uint32_t partitions, CsparkPgError *error);
int cspark_pg_rpc_poll(void *rpc, const char **response, CsparkPgError *error);
/* Borrowed, level-triggered completion fd. Do not read/close; valid until free.
 * Readability follows future value/exception publication; poll remains authority. */
int cspark_pg_rpc_wait_fd(const void *rpc);
void cspark_pg_rpc_free(void *rpc);
void *cspark_pg_context(const char *wire, CsparkPgError *error);
uint32_t cspark_pg_context_count(const void *context);
const char *cspark_pg_context_binding(const void *context, uint32_t index);
void cspark_pg_context_free(void *context);
void *cspark_pg_session_start(const char *endpoint, const char *wire, const char *principal,
                             uint32_t partitions, uint32_t rows, uint32_t bytes, CsparkPgError *error);
int cspark_pg_session_poll(void *session, CsparkPgError *error); /* 0 wait, 1 batch, -1 error */
uint32_t cspark_pg_session_rows(const void *session);
uint64_t cspark_pg_session_affected(const void *session);
const char *cspark_pg_session_id(const void *session);
int cspark_pg_session_end(const void *session);
int cspark_pg_session_cell(const void *session, uint32_t row, uint32_t column,
                          const char **value, uint32_t *bytes); /* -1 invalid, 0 NULL, 1 value */
void cspark_pg_session_next(void *session);
void cspark_pg_session_free(void *session);
#ifdef __cplusplus
}
#endif
#endif
