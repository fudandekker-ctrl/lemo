#pragma once
#include "cspark/frontend/pg_bridge.h"

// Historical plan construction for compatibility fixtures only.
extern "C" {
typedef enum CsparkPgOperatorKind {CSPARK_PG_OP_INPUT,CSPARK_PG_OP_FILTER,CSPARK_PG_OP_PROJECT,
    CSPARK_PG_OP_AGGREGATE,CSPARK_PG_OP_INNER_JOIN,CSPARK_PG_OP_UNION_ALL,CSPARK_PG_OP_SORT,CSPARK_PG_OP_LIMIT,CSPARK_PG_OP_LEFT_JOIN,CSPARK_PG_OP_RIGHT_JOIN,CSPARK_PG_OP_FULL_JOIN,CSPARK_PG_OP_ANTI_JOIN,CSPARK_PG_OP_RIGHT_ANTI_JOIN,CSPARK_PG_OP_INTERSECT,CSPARK_PG_OP_INTERSECT_ALL,CSPARK_PG_OP_EXCEPT,CSPARK_PG_OP_EXCEPT_ALL,CSPARK_PG_OP_WINDOW_AGGREGATE,CSPARK_PG_OP_WINDOW_RANK,CSPARK_PG_OP_WINDOW_ROWS,CSPARK_PG_OP_WINDOW_RANGE,CSPARK_PG_OP_SCALAR_SUBQUERY,CSPARK_PG_OP_SEMI_JOIN,CSPARK_PG_OP_MARK_SUBQUERY,CSPARK_PG_OP_SHARED_ROOT,CSPARK_PG_OP_EMPTY,CSPARK_PG_OP_VALUES,CSPARK_PG_OP_EXISTS_SUBQUERY,CSPARK_PG_OP_INTEGER_SERIES,CSPARK_PG_OP_CORRELATED_SCALAR,CSPARK_PG_OP_UNIQUE,CSPARK_PG_OP_PROJECT_SET} CsparkPgOperatorKind;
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
}
