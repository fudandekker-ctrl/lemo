#include "postgres.h"
#include "catalog/pg_namespace_d.h"
#include "catalog/pg_type_d.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "nodes/nodeFuncs.h"
#include "nodes/parsenodes.h"
#include "nodes/plannodes.h"
#include "optimizer/planner.h"
#include "parser/analyze.h"
#include "parser/parser.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/json.h"
#include "utils/lsyscache.h"
PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(cspark_export);
static void quoted(StringInfo b, const char *s) { escape_json(b, s); }
static void type_json(StringInfo b, Oid t, int32 mod) {
    const char *name;
    switch (t) {
    case INT4OID:
        name = "int32";
        break;
    case INT8OID:
        name = "int64";
        break;
    case BOOLOID:
        name = "boolean";
        break;
    case TEXTOID:
        name = "text";
        break;
    case DATEOID:
        name = "date";
        break;
    case NUMERICOID:
        name = "numeric";
        break;
    default:
        ereport(ERROR, (errmsg("PG bridge unsupported type: %u", t)));
    }
    appendStringInfoString(b, "{\"name\":");
    quoted(b, name);
    if (t == NUMERICOID) {
        if (mod >= 4)
            ereport(ERROR, (errmsg("PG bridge bounded numeric unsupported")));
        appendStringInfoString(b, ",\"precision\":null,\"scale\":null");
    }
    appendStringInfoChar(b, '}');
}
static List *input_targets = NIL;
static void expr(StringInfo b, Node *n);
static void args(StringInfo b, List *l) {
    ListCell *c;
    bool first = true;
    appendStringInfoChar(b, '[');
    foreach (c, l) {
        if (!first)
            appendStringInfoChar(b, ',');
        first = false;
        expr(b, lfirst(c));
    }
    appendStringInfoChar(b, ']');
}
static void expr(StringInfo b, Node *n) {
    Oid t;
    if (IsA(n, Var) && ((Var *)n)->varno == OUTER_VAR) {
        Var *v = (Var *)n;
        TargetEntry *entry;
        if (v->varlevelsup || v->varattno <= 0 || v->varattno > list_length(input_targets))
            ereport(ERROR, (errmsg("PG bridge invalid child slot")));
        entry = list_nth(input_targets, v->varattno - 1);
        if (!IsA(entry->expr, Var) || ((Var *)entry->expr)->varno != 1 ||
            exprType((Node *)entry->expr) != v->vartype)
            ereport(ERROR, (errmsg("PG bridge unsupported child expression")));
        expr(b, (Node *)entry->expr);
        return;
    }
    t = exprType(n);
    appendStringInfoString(b, "{\"type\":");
    type_json(b, t, exprTypmod(n));
    if (IsA(n, Var)) {
        Var *v = (Var *)n;
        if (v->varattno <= 0 || v->varlevelsup || v->varno != 1)
            ereport(ERROR, (errmsg("PG bridge unsupported column reference")));
        appendStringInfo(b, ",\"kind\":\"column\",\"field_id\":%d", v->varattno);
    } else if (IsA(n, Const)) {
        Const *c = (Const *)n;
        appendStringInfoString(b, ",\"kind\":\"literal\",\"value\":");
        if (c->constisnull)
            appendStringInfoString(b, "null");
        else {
            Oid out;
            bool var;
            getTypeOutputInfo(c->consttype, &out, &var);
            quoted(b, OidOutputFunctionCall(out, c->constvalue));
        }
    } else if (IsA(n, OpExpr)) {
        OpExpr *o = (OpExpr *)n;
        char *name = get_opname(o->opno);
        if (get_func_namespace(o->opfuncid) != PG_CATALOG_NAMESPACE)
            ereport(ERROR, (errmsg("PG bridge non-builtin operator")));
        if (!name || (strcmp(name, "=") && strcmp(name, ">") && strcmp(name, "<") &&
                      strcmp(name, ">=") && strcmp(name, "<=") && strcmp(name, "<>")))
            ereport(ERROR, (errmsg("PG bridge unsupported operator")));
        appendStringInfoString(b, ",\"kind\":\"operator\",\"name\":");
        quoted(b, name);
        appendStringInfoString(b, ",\"null_behavior\":\"strict\",\"args\":");
        args(b, o->args);
    } else if (IsA(n, Aggref)) {
        Aggref *a = (Aggref *)n;
        List *values = NIL;
        ListCell *c;
        char *name = get_func_name(a->aggfnoid);
        if (get_func_namespace(a->aggfnoid) != PG_CATALOG_NAMESPACE)
            ereport(ERROR, (errmsg("PG bridge non-builtin aggregate")));
        if (!name || strcmp(name, "sum") || a->aggdistinct || a->aggorder || a->aggfilter ||
            a->aggsplit != AGGSPLIT_SIMPLE)
            ereport(ERROR, (errmsg("PG bridge unsupported aggregate")));
        foreach (c, a->args)
            values = lappend(values, ((TargetEntry *)lfirst(c))->expr);
        if (list_length(values) != 1 ||
            (exprType(linitial(values)) != INT4OID && exprType(linitial(values)) != INT8OID))
            ereport(ERROR, (errmsg("PG bridge unsupported sum input")));
        appendStringInfoString(b, ",\"kind\":\"aggregate\",\"name\":\"sum\",\"ignores_nulls\":true,"
                                  "\"empty_result\":null,\"args\":");
        args(b, values);
    } else if (IsA(n, BoolExpr)) {
        BoolExpr *v = (BoolExpr *)n;
        appendStringInfoString(b, ",\"kind\":\"boolean\",\"name\":");
        quoted(b, v->boolop == AND_EXPR ? "and" : v->boolop == OR_EXPR ? "or" : "not");
        appendStringInfoString(b, ",\"args\":");
        args(b, v->args);
    } else if (IsA(n, NullTest)) {
        NullTest *v = (NullTest *)n;
        if (v->argisrow)
            ereport(ERROR, (errmsg("PG bridge row null test unsupported")));
        appendStringInfoString(b, ",\"kind\":\"null_test\",\"name\":");
        quoted(b, v->nulltesttype == IS_NULL ? "is_null" : "is_not_null");
        appendStringInfoString(b, ",\"args\":[");
        expr(b, (Node *)v->arg);
        appendStringInfoChar(b, ']');
    } else
        ereport(ERROR, (errmsg("PG bridge unsupported expression node: %d", (int)nodeTag(n))));
    appendStringInfoChar(b, '}');
}
static void targets(StringInfo b, List *l) {
    ListCell *c;
    bool first = true;
    appendStringInfoChar(b, '[');
    foreach (c, l) {
        TargetEntry *e = lfirst(c);
        if (e->resjunk)
            ereport(ERROR, (errmsg("PG bridge junk output unsupported")));
        if (!first)
            appendStringInfoChar(b, ',');
        first = false;
        appendStringInfo(b, "{\"output_id\":%d,\"nullable\":true,\"name\":", e->resno);
        quoted(b, e->resname ? e->resname : "?column?");
        appendStringInfoString(b, ",\"expression\":");
        expr(b, (Node *)e->expr);
        appendStringInfoChar(b, '}');
    }
    appendStringInfoChar(b, ']');
}
Datum cspark_export(PG_FUNCTION_ARGS) {
    char *sql = text_to_cstring(PG_GETARG_TEXT_PP(0));
    List *raw = pg_parse_query(sql), *queries;
    Query *q;
    PlannedStmt *p;
    Plan *scan;
    RangeTblEntry *r;
    StringInfoData b, check;
    ListCell *c;
    if (list_length(raw) != 1)
        ereport(ERROR, (errmsg("PG bridge requires one query")));
    queries = pg_analyze_and_rewrite_fixedparams(linitial(raw), sql, NULL, 0, NULL);
    if (list_length(queries) != 1)
        ereport(ERROR, (errmsg("PG bridge rewrite unsupported")));
    q = linitial(queries);
    if (q->commandType != CMD_SELECT || q->hasSubLinks || q->cteList || q->setOperations ||
        q->groupClause || q->havingQual || q->sortClause || q->limitCount || q->limitOffset ||
        q->distinctClause || q->windowClause || q->rowMarks || q->resultRelation ||
        list_length(q->rtable) != 1 || list_length(q->jointree->fromlist) != 1)
        ereport(ERROR, (errmsg("PG bridge unsupported query shape")));
    r = linitial(q->rtable);
    if (r->rtekind != RTE_RELATION ||
        strcmp(get_rel_name(r->relid), text_to_cstring(PG_GETARG_TEXT_PP(2))) ||
        strcmp(get_namespace_name(get_rel_namespace(r->relid)), text_to_cstring(PG_GETARG_TEXT_PP(1))))
        ereport(ERROR, (errmsg("PG bridge unknown catalog mapping")));
    /* Check bound expressions BEFORE planner folding can hide unsupported functions. */
    if (q->hasAggs) {
        foreach (c, q->targetList) {
            TargetEntry *entry = lfirst(c);
            if (!IsA(entry->expr, Aggref))
                ereport(ERROR, (errmsg("PG bridge aggregate outputs must be SUM")));
        }
    }
    input_targets = NIL;
    initStringInfo(&check);
    targets(&check, q->targetList);
    if (q->jointree->quals)
        expr(&check, q->jointree->quals);
    p = pg_plan_query(q, sql, 0, NULL);
    scan = p->planTree;
    if (IsA(scan, Agg)) {
        Agg *a = (Agg *)scan;
        if (a->aggstrategy != AGG_PLAIN || a->numCols || a->plan.qual)
            ereport(ERROR, (errmsg("PG bridge grouped aggregate unsupported")));
        scan = outerPlan(scan);
    }
    if (!IsA(scan, SeqScan) || scan->lefttree || scan->righttree || p->subplans ||
        ((SeqScan *)scan)->scan.scanrelid != 1)
        ereport(ERROR, (errmsg("PG bridge unsupported plan node: %d", (int)nodeTag(scan))));
    input_targets = scan->targetlist;
    initStringInfo(&b);
    appendStringInfoString(&b, "{\"format\":\"cspark-pg\",\"version\":1,\"catalog\":{\"schema\":");
    quoted(&b, get_namespace_name(get_rel_namespace(r->relid)));
    appendStringInfoString(&b, ",\"table\":");
    quoted(&b, get_rel_name(r->relid));
    appendStringInfoString(&b, "},\"semantics\":{\"null_logic\":\"sql_three_valued\",\"nullable_policy\":"
                              "\"conservative\",\"numeric\":\"postgres_exact_unbounded\"},\"relation\":{\"kind\":");
    quoted(&b, IsA(p->planTree, Agg) ? "aggregate" : "project");
    appendStringInfoString(&b, ",\"outputs\":");
    targets(&b, p->planTree->targetlist);
    appendStringInfoString(&b, ",\"input\":{\"kind\":\"scan\",\"filter\":");
    args(&b, scan->qual);
    appendStringInfoString(&b, "}}}");
    /* Attribute slots are resolved to stable field IDs by the checked adapter. */
    foreach (c, p->rtable) {
        RangeTblEntry *entry = lfirst(c);
        if (entry->rtekind != RTE_RELATION)
            ereport(ERROR, (errmsg("PG bridge residual range table unsupported")));
    }
    PG_RETURN_TEXT_P(cstring_to_text(b.data));
}
