#ifndef CSPARK_FRONTEND_PG_BRIDGE_H
#define CSPARK_FRONTEND_PG_BRIDGE_H
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
/* No PG pointers, callbacks or allocation cross this ABI. Numeric recovery identities are opaque. All calls catch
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
    CSPARK_PG_DATE, CSPARK_PG_DECIMAL, CSPARK_PG_RETIRED_AGGREGATE, CSPARK_PG_NUMERIC_WIDEN, CSPARK_PG_BOOLEAN, CSPARK_PG_TEXT,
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
    uint32_t sources;
    const char **bindings; /* source_binding wire; repeated entries allow self Join */
    uint32_t native_blocks,native_root;
    const CsparkPgNativeBlock *native_block;
    uint32_t native_binder_values; /* Query21 VALUES types come from native cells, not schema hints. */
    uint32_t native_binder_types; /* Source-only public Describe uses v19 Binder types. */
} CsparkPgQuery;
typedef struct CsparkPgGroupingSet { uint32_t count; const uint32_t *keys; } CsparkPgGroupingSet;
struct CsparkPgCalendarOffset {
    int32_t months,days;int64_t micros;int32_t infinity;
    uint32_t operation,arguments;
    const struct CsparkPgCalendarOffset **args;
    const CsparkPgExpr *factor;
};
void *cspark_pg_decode_plan(const char *wire, CsparkPgError *error);
void *cspark_pg_binding(const char *wire, CsparkPgError *error);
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
/* Successful trace-only startup intervals; no SQL or owned payload is logged. */
uint64_t cspark_pg_startup_clock_ns(void);
typedef struct CsparkPgStartupCost {uint64_t wall_ns,cpu_ns;} CsparkPgStartupCost;
CsparkPgStartupCost cspark_pg_startup_cost_begin(void);
void cspark_pg_startup_cost_end(const char *phase,CsparkPgStartupCost begin,uint64_t requested_bytes,uint32_t slots,uint32_t used);
void cspark_pg_startup_phase(const char *phase,uint64_t begin,uint32_t sources,uint32_t blocks);
void *cspark_pg_describe_native_start(const char *endpoint,const char *principal,const char *wire,CsparkPgError *error);
void *cspark_pg_describe_native_plan_start(const char *endpoint,const char *principal,const void *request,CsparkPgError *error);
int cspark_pg_native_signature(const char *cached, const void *bound, CsparkPgError *error);
void *cspark_pg_delete_plan(const char *query,const char *target,const char *field,int64_t value,int updating,CsparkPgError *error);
void *cspark_pg_insert_plan(const char *query, const char *target, const char *partitions, CsparkPgError *error);
const char *cspark_pg_plan_wire(const void *plan);
const char *cspark_pg_source_name(const void *plan);
const char *cspark_pg_source_table_id(const void *plan);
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
int cspark_pg_new_identity(char *out,uint32_t capacity,CsparkPgError *error);
void *cspark_pg_ddl_start(const char *endpoint,const char *principal,const char *source,const char *action,
    const char *origin,const char *mapping,const char *operation,const char *table_id,
    const char *column,uint32_t type,uint32_t precision,uint32_t scale,int drop_table,uint32_t namespace_identity,uint32_t owner_identity,const CsparkPgField *columns,uint32_t count,uint32_t partition_source,CsparkPgError *error);
void *cspark_pg_ddl_reply(void *rpc,CsparkPgError *error);
uint32_t cspark_pg_ddl_count(const void *reply);
const char *cspark_pg_ddl_text(const void *reply,uint32_t index,uint32_t field);
uint32_t cspark_pg_ddl_create_namespace(const void *reply,uint32_t index);
uint32_t cspark_pg_ddl_create_owner(const void *reply,uint32_t index);
int cspark_pg_ddl_create_superseded(const void *reply,uint32_t index);
void *cspark_pg_ddl_binding(const void *reply,uint32_t index,int result,CsparkPgError *error);
void cspark_pg_ddl_free(void *reply);
void *cspark_pg_context(const char *wire, CsparkPgError *error);
uint32_t cspark_pg_context_count(const void *context);
const char *cspark_pg_context_binding(const void *context, uint32_t index);
void cspark_pg_context_free(void *context);
void *cspark_pg_session_start(const char *endpoint, const char *wire, const char *principal,
                             uint32_t partitions, uint32_t rows, uint32_t bytes, CsparkPgError *error);
void *cspark_pg_write_session_start(const char *endpoint, const char *wire, const char *principal,
    const char *scope, const char *operation, uint32_t partitions, uint32_t rows, uint32_t bytes, CsparkPgError *error);
void *cspark_pg_write_receipt_start(const char *endpoint, const char *principal,
    const char *scope, const char *operation, CsparkPgError *error);
int cspark_pg_session_wait_fd(const void *session); /* Readiness hint; poll owns state. */
int cspark_pg_session_poll(void *session, CsparkPgError *error); /* 0 wait, 1 batch, -1 error */
uint32_t cspark_pg_session_rows(const void *session);
uint64_t cspark_pg_session_affected(const void *session);
const char *cspark_pg_session_operation(const void *session);
/* Synchronized read; once assigned, borrowed ID is immutable until free. */
const char *cspark_pg_session_query_id(void *session);
int cspark_pg_session_end(const void *session);
int cspark_pg_session_cell(const void *session, uint32_t row, uint32_t column,
                          const char **value, uint32_t *bytes); /* -1 invalid, 0 NULL, 1 value */
void cspark_pg_session_next(void *session);
void cspark_pg_session_free(void *session);
#ifdef __cplusplus
}
#endif
#endif
