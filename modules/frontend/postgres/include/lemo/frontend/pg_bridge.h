#ifndef LEMO_FRONTEND_PG_BRIDGE_H
#define LEMO_FRONTEND_PG_BRIDGE_H
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
/* No PG pointers, callbacks or allocation cross this ABI. Numeric recovery identities are opaque. All calls catch
 * C++ exceptions before returning. Returned handles own their strings until free. */
typedef struct LemoPgError { char sqlstate[6]; char message[4097]; } LemoPgError;
typedef struct LemoPgField {
    uint32_t id, type, precision, scale;
    int nullable;
    const char *name;
} LemoPgField;
typedef enum LemoPgExprKind {
    LEMO_PG_COLUMN, LEMO_PG_INTEGER, LEMO_PG_NULL, LEMO_PG_COMPARE,
    LEMO_PG_AND, LEMO_PG_OR, LEMO_PG_IS_NULL, LEMO_PG_IS_NOT_NULL,
    LEMO_PG_DATE, LEMO_PG_DECIMAL, LEMO_PG_RETIRED_AGGREGATE, LEMO_PG_NUMERIC_WIDEN, LEMO_PG_BOOLEAN, LEMO_PG_TEXT,
    LEMO_PG_CHILD_COLUMN, LEMO_PG_ARITHMETIC, LEMO_PG_CASE, LEMO_PG_CAST, LEMO_PG_DOUBLE, LEMO_PG_COALESCE, LEMO_PG_SCALAR, LEMO_PG_WINDOW, LEMO_PG_GROUPING, LEMO_PG_EXEC_PARAM, LEMO_PG_SUBLINK_COLUMN, LEMO_PG_SERIES_OUTPUT, LEMO_PG_NATIVE_AGGREGATE
} LemoPgExprKind;
typedef struct LemoPgExpr {
    LemoPgExprKind kind;
    uint32_t type, relation, slot, children;
    const char *value;
    const struct LemoPgExpr **args;
    /* Numeric declaration, observed result or CAST target. Zero precision is unconstrained. */
#ifdef __cplusplus
    uint32_t precision=0,scale=0;
#else
    uint32_t precision,scale;
#endif
    uint32_t transition; /* owned aggregate input evaluation order, zero unknown */
} LemoPgExpr;
typedef struct LemoPgOutput { const char *name; const LemoPgExpr *expression; } LemoPgOutput;
typedef struct LemoPgOrder {const LemoPgExpr *expression;int descending,nulls_first;} LemoPgOrder;
typedef struct LemoPgNativeJoin {
    uint32_t source,left,right,kind;
    const LemoPgExpr *condition;
} LemoPgNativeJoin;
typedef struct LemoPgNativeGenerator {
    uint32_t type;
    const LemoPgExpr *start,*end,*step;
    uint32_t ordinality;
} LemoPgNativeGenerator;
typedef struct LemoPgNativeProjectSet {
    LemoPgNativeGenerator generator;
    uint32_t phase; /* 0 before group, 1 before window, 2 after window, 3 after order/distinct. */
    uint32_t additional_generators; /* v30: remaining parallel calls, same phase. */
    const LemoPgNativeGenerator *additional_generator;
} LemoPgNativeProjectSet;
typedef struct LemoPgNativeSample {
    uint32_t method; /* 1 = fixed BERNOULLI; all other methods rejected. */
    const LemoPgExpr *percentage, *repeatable;
} LemoPgNativeSample;
typedef struct LemoPgNativeInput {
    uint32_t source,query,fields;
    const char *alias;
    const LemoPgField *schema;
    uint32_t kind,rows; /* 0 existing source/query, 1 literal VALUES; row-major cells. */
    const LemoPgExpr **values;
    uint32_t infer_numeric_columns;
    const uint32_t *infer_numeric_column; /* Zero-based columns, analysis only. */
    const LemoPgNativeGenerator *generator;
    uint32_t lateral; /* Derived query or v29 ordinal series; legal left prefix. */
    uint32_t loop; /* v26 symbolic recursive UNION block ID, input kind 3. */
    const LemoPgNativeSample *sample; /* v27, base occurrence only. */
    uint32_t additional_generators; /* v31: raw parallel input, combined public ordinal. */
    const LemoPgNativeGenerator *additional_generator;
} LemoPgNativeInput;
typedef struct LemoPgCalendarOffset LemoPgCalendarOffset;
typedef struct LemoPgNativeWindow {
    const char *function;
    uint32_t type,precision,scale,arguments,partitions,orders,start,end;
    const LemoPgExpr **argument,**partition;
    const LemoPgOrder *order;
    uint64_t start_offset,end_offset;
    uint32_t frame_unit,exclusion;
    const LemoPgExpr *filter;
    const LemoPgExpr *start_expression,*end_expression;
    const LemoPgCalendarOffset *start_calendar,*end_calendar;
} LemoPgNativeWindow;
typedef struct LemoPgNativeAggregate {
    const char *function;
    uint32_t type,precision,scale,arguments;
    const LemoPgExpr **argument;
    int distinct;
    const LemoPgExpr *filter;
} LemoPgNativeAggregate;
typedef struct LemoPgNativeSubquery {
    uint32_t kind,query;
    const LemoPgExpr *test;
} LemoPgNativeSubquery;
enum LemoPgCteMode { LEMO_PG_CTE_NONE, LEMO_PG_CTE_MATERIALIZED, LEMO_PG_CTE_ORDINARY };
typedef struct LemoPgNativeBlock {
    /* 0 SELECT, 1/2 UNION ALL/DISTINCT, 3/4 INTERSECT DISTINCT/ALL, 5/6 EXCEPT DISTINCT/ALL. */
    uint32_t kind,left,right,inputs,joins,join_root,outputs,groups,orders;
    const LemoPgNativeInput *input;
    const LemoPgNativeJoin *join;
    const LemoPgOutput *target;
    const LemoPgField *schema;
    const LemoPgExpr *filter,*having;
    const LemoPgExpr **group;
    const LemoPgOrder *order;
    int aggregation,distinct,cte_mode,has_slice,has_limit;
    uint64_t limit,offset;
    uint32_t windows;
    const LemoPgNativeWindow *window;
    uint32_t aggregates;
    const LemoPgNativeAggregate *aggregate;
    uint32_t grouping_sets;
    const uint32_t *grouping_set_sizes;
    const uint32_t **grouping_set;
    uint32_t distinct_on;
    const LemoPgExpr **distinct_on_expression;
    uint32_t parent,subqueries;
    const LemoPgNativeSubquery *subquery;
    const LemoPgNativeProjectSet *project_set;
    uint32_t with_ties;
    const LemoPgExpr *limit_expression,*offset_expression; /* v25, alternative frozen count authority. */
    uint32_t recursive; /* Symbolic recursive UNION marker. */
    uint32_t additional_project_sets;
    const LemoPgNativeProjectSet *additional_project_set;
} LemoPgNativeBlock;
/* Both adapter entry points consume the same scoped graph. VALUES carries
 * its cell expressions in LemoPgNativeInput. Only analysis may request
 * inference for columns without a numeric typmod. */
typedef struct LemoPgQuery {
    uint32_t sources;
    const char **bindings; /* source_binding wire; repeated entries allow self Join */
    uint32_t native_blocks,native_root;
    const LemoPgNativeBlock *native_block;
} LemoPgQuery;
typedef struct LemoPgGroupingSet { uint32_t count; const uint32_t *keys; } LemoPgGroupingSet;
struct LemoPgCalendarOffset {
    int32_t months,days;int64_t micros;int32_t infinity;
    uint32_t operation,arguments;
    const struct LemoPgCalendarOffset **args;
    const LemoPgExpr *factor;
};
void *lemo_pg_decode_plan(const char *wire, LemoPgError *error);
void *lemo_pg_binding(const char *wire, LemoPgError *error);
void *lemo_pg_adapt_native_query(const LemoPgQuery *query, LemoPgError *error);
/* Observer private scalar uses slot as its positive expression ID. Analysis handles
 * expose only their independent wire; ordinary plan field readers return no fields. */
void *lemo_pg_adapt_native_analysis(const LemoPgQuery *query, LemoPgError *error);
void *lemo_pg_native_analysis_result(const char *wire, LemoPgError *error);
uint32_t lemo_pg_native_analysis_field_count(const void *result);
uint32_t lemo_pg_native_analysis_expression_count(const void *result);
int lemo_pg_native_analysis_field(const void *result,uint32_t index,LemoPgField *out,const char **kernel_type,int *has_public_type);
int lemo_pg_native_analysis_expression(const void *result,uint32_t index,LemoPgField *out,const char **kernel_type,int *has_public_type);
void lemo_pg_native_analysis_result_free(void *result);
/* Successful trace-only startup intervals; no SQL or owned payload is logged. */
uint64_t lemo_pg_startup_clock_ns(void);
typedef struct LemoPgStartupCost {uint64_t wall_ns,cpu_ns;} LemoPgStartupCost;
LemoPgStartupCost lemo_pg_startup_cost_begin(void);
void lemo_pg_startup_cost_end(const char *phase,LemoPgStartupCost begin,uint64_t requested_bytes,uint32_t slots,uint32_t used);
void lemo_pg_startup_phase(const char *phase,uint64_t begin,uint32_t sources,uint32_t blocks);
void *lemo_pg_describe_native_start(const char *endpoint,const char *principal,const char *wire,LemoPgError *error);
void *lemo_pg_describe_native_plan_start(const char *endpoint,const char *principal,const void *request,LemoPgError *error);
int lemo_pg_native_signature(const char *cached, const void *bound, LemoPgError *error);
void *lemo_pg_delete_plan(const char *query,const char *target,const char *field,int64_t value,int updating,LemoPgError *error);
void *lemo_pg_insert_plan(const char *query, const char *target, const char *partitions, LemoPgError *error);
const char *lemo_pg_plan_wire(const void *plan);
const char *lemo_pg_source_name(const void *plan);
const char *lemo_pg_source_table_id(const void *plan);
uint32_t lemo_pg_field_count(const void *plan);
int lemo_pg_field(const void *plan, uint32_t index, LemoPgField *out);
void lemo_pg_plan_free(void *plan);
/* Async RPC handles are created only in a backend after fork. poll never calls
 * PG; free waits for one bounded transport operation. */
void *lemo_pg_read_context_start(const char *endpoint, const char *principal,
                                   const char *const *sources, uint32_t count, LemoPgError *error);
/* Read-only distributed planning; never submits a Query or contacts Workers.
 * Success is bounded plan text; errors retain their planning SQLSTATE. */
void *lemo_pg_explain_start(const char *endpoint, const char *wire, const char *principal,
                             uint32_t partitions, LemoPgError *error);
int lemo_pg_rpc_poll(void *rpc, const char **response, LemoPgError *error);
/* Borrowed, level-triggered completion fd. Do not read/close; valid until free.
 * Readability follows future value/exception publication; poll remains authority. */
int lemo_pg_rpc_wait_fd(const void *rpc);
void lemo_pg_rpc_free(void *rpc);
int lemo_pg_new_identity(char *out,uint32_t capacity,LemoPgError *error);
typedef struct LemoPgPartitionField {
    uint32_t source_id;
    int day;
} LemoPgPartitionField;
void *lemo_pg_projection(const char *endpoint,const char *key,const char *previous,const char *revision,
                         const char *snapshot,LemoPgError *error);
void *lemo_pg_ddl_start(const char *endpoint,const char *principal,const char *source,const char *action,
    const char *origin,const char *mapping,const char *operation,const char *table_id,
    const char *column,uint32_t type,uint32_t precision,uint32_t scale,int drop_table,uint32_t namespace_identity,uint32_t owner_identity,const LemoPgField *columns,uint32_t count,uint32_t partition_source,int partition_day,const LemoPgPartitionField *partition_fields,uint32_t partition_count,LemoPgError *error);
void *lemo_pg_ddl_reply(void *rpc,LemoPgError *error);
uint32_t lemo_pg_ddl_count(const void *reply);
const char *lemo_pg_ddl_text(const void *reply,uint32_t index,uint32_t field);
uint32_t lemo_pg_ddl_create_namespace(const void *reply,uint32_t index);
uint32_t lemo_pg_ddl_create_owner(const void *reply,uint32_t index);
int lemo_pg_ddl_create_superseded(const void *reply,uint32_t index);
void *lemo_pg_ddl_binding(const void *reply,uint32_t index,int result,LemoPgError *error);
void lemo_pg_ddl_free(void *reply);
void *lemo_pg_context(const char *wire, LemoPgError *error);
uint32_t lemo_pg_context_count(const void *context);
const char *lemo_pg_context_binding(const void *context, uint32_t index);
void lemo_pg_context_free(void *context);
void *lemo_pg_session_start(const char *endpoint, const char *wire, const char *principal,
                             uint32_t partitions, uint32_t rows, uint32_t bytes, LemoPgError *error);
void *lemo_pg_read_session_start(const char *endpoint, const char *wire, const char *principal,
    uint32_t partitions, uint32_t rows, uint32_t bytes, uint32_t retain_ms, LemoPgError *error);
void *lemo_pg_write_session_start(const char *endpoint, const char *wire, const char *principal,
    const char *scope, const char *operation, uint32_t partitions, uint32_t rows, uint32_t bytes, LemoPgError *error);
void *lemo_pg_write_receipt_start(const char *endpoint, const char *principal,
    const char *scope, const char *operation, LemoPgError *error);
int lemo_pg_session_wait_fd(const void *session); /* Readiness hint; poll owns state. */
int lemo_pg_session_poll(void *session, LemoPgError *error); /* 0 wait, 1 batch, -1 error */
uint32_t lemo_pg_session_rows(const void *session);
uint64_t lemo_pg_session_affected(const void *session);
const char *lemo_pg_session_operation(const void *session);
/* Synchronized read; once assigned, borrowed ID is immutable until free. */
const char *lemo_pg_session_query_id(void *session);
int lemo_pg_session_end(const void *session);
int lemo_pg_session_cell(const void *session, uint32_t row, uint32_t column,
                          const char **value, uint32_t *bytes); /* -1 invalid, 0 NULL, 1 value */
void lemo_pg_session_next(void *session);
void lemo_pg_session_free(void *session);
#ifdef __cplusplus
}
#endif
#endif
