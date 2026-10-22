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
    CSPARK_PG_DATE, CSPARK_PG_DECIMAL, CSPARK_PG_AGGREGATE, CSPARK_PG_NUMERIC_WIDEN
} CsparkPgExprKind;
typedef struct CsparkPgExpr {
    CsparkPgExprKind kind;
    uint32_t type, relation, slot, children;
    const char *value;
    const struct CsparkPgExpr **args;
} CsparkPgExpr;
typedef struct CsparkPgOutput { const char *name; const CsparkPgExpr *expression; } CsparkPgOutput;
typedef struct CsparkPgQuery {
    uint32_t sources, outputs;
    int aggregation;
    const char **bindings; /* source_binding wire; repeated entries allow self Join */
    const char **aliases;
    const CsparkPgExpr *join, *filter, *group, *having;
    const CsparkPgOutput *target;
} CsparkPgQuery;
void *cspark_pg_binding(const char *wire, CsparkPgError *error);
void *cspark_pg_adapt(const CsparkPgQuery *query, CsparkPgError *error);
const char *cspark_pg_plan_wire(const void *plan);
const char *cspark_pg_source_name(const void *plan);
uint32_t cspark_pg_field_count(const void *plan);
int cspark_pg_field(const void *plan, uint32_t index, CsparkPgField *out);
void cspark_pg_plan_free(void *plan);
#ifdef __cplusplus
}
#endif
#endif
