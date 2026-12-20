/* Session-local reuse for the simple Query protocol. PG owns all query
 * dependencies, locks and invalidation. No execution handles live here. */
#include "internal.h"
#include <access/transam.h>
#include <catalog/namespace.h>
#include <catalog/pg_proc.h>
#include <nodes/queryjumble.h>
#include <storage/sinval.h>
#include <tcop/tcopprot.h>
#include <utils/acl.h>
#include <utils/backend_status.h>
#include <utils/plancache.h>
#include <utils/resowner.h>

#define MAX_PLAN_BYTES (512 * 1024)

typedef struct SimplePlanEntry {
    CachedPlanSource *source;
    uint64 invalidations;
    char *endpoint;
    int partitions;
    bool query_id_enabled;
} SimplePlanEntry;

static SimplePlanEntry entries[16];
static unsigned next_slot;
static bool reuse_enabled;

void lemo_pg_register_plan_reuse(void) {
    DefineCustomBoolVariable("lemo.query_plan_reuse",
        "Reuse eligible simple SELECT plans in this backend.", NULL,
        &reuse_enabled, true, PGC_USERSET, 0, NULL, NULL, NULL);
}

/* Deliberately exclude search-path-dependent tables, type input functions
 * (including dates), parameters, row locking and utility statements. */
static bool unsupported_syntax(Node *node, int *tables) {
    if (!node) return false;
    switch (nodeTag(node)) {
        case T_SelectStmt: {
            SelectStmt *s = (SelectStmt *)node;
            if (s->op != SETOP_NONE || s->intoClause || s->withClause || s->lockingClause ||
                s->valuesLists || s->windowClause || s->limitCount || s->limitOffset) return true;
            break;
        }
        case T_RangeVar: {
            RangeVar *r = (RangeVar *)node;
            if (!r->schemaname || r->catalogname || ++*tables > 16) return true;
            break;
        }
        case T_A_Const: {
            A_Const *c = (A_Const *)node;
            return c->isnull || !IsA(&c->val, Integer);
        }
        case T_FuncCall: {
            FuncCall *f = (FuncCall *)node;
            if (f->over || list_length(f->funcname) != 1) return true;
            break;
        }
        case T_A_Expr: {
            A_Expr *e = (A_Expr *)node;
            if (e->kind != AEXPR_OP || list_length(e->name) != 1) return true;
            break;
        }
        case T_SortBy:
            if (((SortBy *)node)->useOp) return true;
            break;
        case T_ColumnRef:
        case T_Alias:
        case T_JoinExpr:
        case T_List:
        case T_ResTarget:
        case T_RangeSubselect:
        case T_BoolExpr:
        case T_NullTest:
            break;
        default:
            return true;
    }
    return raw_expression_tree_walker(node, unsupported_syntax, tables);
}

static bool eligible_relations(Query *q, int *tables) {
    ListCell *cell;
    if (q->commandType != CMD_SELECT || q->hasRowSecurity || q->hasModifyingCTE ||
        q->hasTargetSRFs || q->hasSubLinks || q->rowMarks || q->cteList || q->setOperations)
        return false;
    foreach(cell, q->rtable) {
        RangeTblEntry *r = lfirst_node(RangeTblEntry, cell);
        if (r->rtekind == RTE_SUBQUERY) {
            /* PG preserves the original relid when expanding a view. */
            if (OidIsValid(r->relid) || !eligible_relations(r->subquery, tables)) return false;
        } else if (r->rtekind == RTE_RELATION) {
            if (r->relkind != RELKIND_FOREIGN_TABLE || !lemo_pg_mapped(r->relid) ||
                !*lemo_pg_mapped_table_id(r->relid) ||
                object_aclcheck(NamespaceRelationId, get_rel_namespace(r->relid),
                                GetUserId(), ACL_USAGE) != ACLCHECK_OK) return false;
            ++*tables;
        } else if (r->rtekind != RTE_JOIN) return false;
    }
    if (!q->externalFunctionChecksSet) return false;
    foreach(cell, q->externalFunctionChecks) {
        Oid function = lfirst_oid(cell);
        if (function >= FirstNormalObjectId || get_func_namespace(function) != PG_CATALOG_NAMESPACE ||
            func_volatile(function) != PROVOLATILE_IMMUTABLE) return false;
    }
    return true;
}

static void drop_entry(SimplePlanEntry *e) {
    CachedPlanSource *source = e->source;
    e->source = NULL;
    if (source) DropCachedPlan(source);
}

List *lemo_pg_simple_plan(RawStmt *raw, const char *text) {
    int tables = 0, mapped = 0;
    const uint64 epoch = SharedInvalidMessageCounter;
    List *queries, *plans;
    CachedPlanSource *source;
    SimplePlanEntry *e;
    if (!reuse_enabled || lemo_pg_control_command || IsTransactionBlock() ||
        XactIsoLevel != XACT_READ_COMMITTED || !lemo_master_endpoint || !*lemo_master_endpoint ||
        strlen(text) > 8192 || unsupported_syntax(raw->stmt, &tables) || !tables)
        return NIL;
    for (size_t i = 0; i < lengthof(entries); ++i) {
        CachedPlan *plan;
        e = &entries[i];
        source = e->source;
        if (!source || strcmp(source->query_string, text)) continue;
        /* A new overload or a namespace grant can affect name resolution
         * without invalidating a previously selected object. Decline on
         * any intervening shared invalidation, even for unrelated DDL. */
        if (e->invalidations != epoch || !equal(source->raw_parse_tree, raw) || !CachedPlanIsValid(source) ||
            source->rewriteRoleId != GetUserId() || e->partitions != lemo_partition_count ||
            e->query_id_enabled != IsQueryIdEnabled() || strcmp(e->endpoint, lemo_master_endpoint) ||
            !SearchPathMatchesCurrentEnvironment(source->search_path) ||
            epoch != SharedInvalidMessageCounter) {
            drop_entry(e);
            return NIL;
        }
        /* Transient reference protected by the ResourceOwner even on ERROR.
         * As on the ordinary path, MessageContext outlives this Portal. */
        plan = GetCachedPlan(source, NULL, CurrentResourceOwner, NULL);
        if (epoch != SharedInvalidMessageCounter || list_length(plan->stmt_list) != 1 ||
            !linitial_node(PlannedStmt, plan->stmt_list)->externalExecution ||
            !eligible_relations(linitial_node(Query, source->query_list), &mapped) || mapped != tables ||
            epoch != SharedInvalidMessageCounter || MemoryContextMemAllocated(plan->context, true) > MAX_PLAN_BYTES) {
            ReleaseCachedPlan(plan, CurrentResourceOwner);
            drop_entry(e);
            return NIL;
        }
        plans = copyObject(plan->stmt_list);
        ReleaseCachedPlan(plan, CurrentResourceOwner);
        pgstat_report_query_id(linitial_node(PlannedStmt, plans)->queryId, false);
        return plans;
    }
    /* First execution uses the original analyzed tree including this
     * command's source hints. CompleteCachedPlan copies it without those
     * hints. PG builds the generic plan lazily on the first repeat. */
    source = CreateCachedPlan(raw, text, CMDTAG_SELECT);
    queries = pg_analyze_and_rewrite_fixedparams(raw, text, NULL, 0, NULL);
    if (list_length(queries) != 1 || !eligible_relations(linitial_node(Query, queries), &mapped) ||
        mapped != tables)
        return pg_plan_queries(queries, text, CURSOR_OPT_PARALLEL_OK, NULL);
    CompleteCachedPlan(source, queries, NULL, NULL, 0, NULL, NULL, CURSOR_OPT_PARALLEL_OK, false);
    plans = pg_plan_queries(queries, text, CURSOR_OPT_PARALLEL_OK, NULL);
    if (epoch != SharedInvalidMessageCounter || list_length(plans) != 1 ||
        !linitial_node(PlannedStmt, plans)->externalExecution ||
        MemoryContextMemAllocated(source->context, true) > MAX_PLAN_BYTES) return plans;
    e = &entries[next_slot++ % lengthof(entries)];
    drop_entry(e);
    e->endpoint = MemoryContextStrdup(source->context, lemo_master_endpoint);
    e->partitions = lemo_partition_count;
    e->query_id_enabled = IsQueryIdEnabled();
    e->invalidations = epoch;
    SaveCachedPlan(source);
    e->source = source;
    return plans;
}
