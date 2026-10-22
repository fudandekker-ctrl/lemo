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
#include "utils/array.h"
#include "utils/json.h"
#include "utils/lsyscache.h"
PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(cspark_export);
PG_FUNCTION_INFO_V1(cspark_export_multi);
static bool multi_mode = false;
static Plan *expression_plan = NULL;
static int relation_ids[4];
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
static Plan *input_plan = NULL;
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
    if (multi_mode && IsA(n, Var) && (((Var *)n)->varno == OUTER_VAR || ((Var *)n)->varno == INNER_VAR)) {
        Var *v = (Var *)n;
        Plan *saved = expression_plan;
        Plan *child = expression_plan ? (v->varno == OUTER_VAR ? outerPlan(expression_plan) : innerPlan(expression_plan)) : NULL;
        TargetEntry *entry;
        if (!child || v->varlevelsup || v->varattno <= 0 || v->varattno > list_length(child->targetlist))
            ereport(ERROR, (errmsg("PG bridge invalid relational child slot")));
        entry = list_nth(child->targetlist, v->varattno - 1);
        if (exprType((Node *)entry->expr) != v->vartype)
            ereport(ERROR, (errmsg("PG bridge relational child type mismatch")));
        expression_plan = child;
        expr(b, (Node *)entry->expr);
        expression_plan = saved;
        return;
    }
    if (!multi_mode && IsA(n, Var) && ((Var *)n)->varno == OUTER_VAR) {
        Var *v = (Var *)n;
        TargetEntry *entry;
        Plan *saved = input_plan;
        if (!input_plan || v->varlevelsup || v->varattno <= 0 || v->varattno > list_length(input_plan->targetlist))
            ereport(ERROR, (errmsg("PG bridge invalid child slot")));
        entry = list_nth(input_plan->targetlist, v->varattno - 1);
        if (!IsA(entry->expr, Var) || exprType((Node *)entry->expr) != v->vartype)
            ereport(ERROR, (errmsg("PG bridge unsupported child expression")));
        input_plan = outerPlan(input_plan);
        expr(b, (Node *)entry->expr);
        input_plan = saved;
        return;
    }
    t = exprType(n);
    appendStringInfoString(b, "{\"type\":");
    type_json(b, t, exprTypmod(n));
    if (IsA(n, Var)) {
        Var *v = (Var *)n;
        if (v->varattno <= 0 || v->varlevelsup || (!multi_mode && v->varno != 1) || (multi_mode && (v->varno >= 4 || !relation_ids[v->varno])))
            ereport(ERROR, (errmsg("PG bridge unsupported column reference")));
        appendStringInfo(b, ",\"kind\":\"column\",\"field_id\":%d", v->varattno);
        if (multi_mode) appendStringInfo(b, ",\"relation_id\":%d", relation_ids[v->varno]);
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
    } else if (IsA(n, FuncExpr)) {
        FuncExpr *f = (FuncExpr *)n;
        if (f->funcformat != COERCE_IMPLICIT_CAST || f->funcresulttype != NUMERICOID ||
            get_func_namespace(f->funcid) != PG_CATALOG_NAMESPACE || list_length(f->args) != 1 ||
            (exprType(linitial(f->args)) != INT4OID && exprType(linitial(f->args)) != INT8OID))
            ereport(ERROR, (errmsg("PG bridge unsupported function/cast")));
        appendStringInfoString(b, ",\"kind\":\"numeric_widen\",\"args\":");
        args(b, f->args);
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
        if (!name || (strcmp(name, "sum") && strcmp(name, "count") && strcmp(name, "min") && strcmp(name, "max")) ||
            a->aggdistinct || a->aggorder || a->aggfilter || a->aggsplit != AGGSPLIT_SIMPLE)
            ereport(ERROR, (errmsg("PG bridge unsupported aggregate")));
        foreach (c, a->args)
            values = lappend(values, ((TargetEntry *)lfirst(c))->expr);
        if (a->aggstar) {
            if (strcmp(name, "count") || values)
                ereport(ERROR, (errmsg("PG bridge invalid star aggregate")));
            name = "count_star";
        } else {
            Oid argument;
            if (list_length(values) != 1 || !IsA(linitial(values), Var))
                ereport(ERROR, (errmsg("PG bridge aggregate requires column")));
            argument = exprType(linitial(values));
            if (!strcmp(name, "sum") && argument != INT4OID && argument != INT8OID)
                ereport(ERROR, (errmsg("PG bridge unsupported SUM input")));
            if ((!strcmp(name, "min") || !strcmp(name, "max")) &&
                argument != INT4OID && argument != INT8OID && argument != DATEOID && argument != TEXTOID)
                ereport(ERROR, (errmsg("PG bridge unsupported MIN/MAX input")));
        }
        appendStringInfoString(b, ",\"kind\":\"aggregate\",\"name\":");
        quoted(b, name);
        appendStringInfo(b, ",\"ignores_nulls\":%s,\"empty_result\":%s,\"args\":",
                         a->aggstar ? "false" : "true", !strncmp(name,"count",5) ? "0" : "null");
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
    int output = 0;
    appendStringInfoChar(b, '[');
    foreach (c, l) {
        TargetEntry *e = lfirst(c);
        if (e->resjunk)
            continue;
        if (!first)
            appendStringInfoChar(b, ',');
        first = false;
        appendStringInfo(b, "{\"output_id\":%d,\"nullable\":true,\"name\":", ++output);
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
    Plan *scan, *aggregation = NULL;
    bool extended = false;
    RangeTblEntry *r;
    StringInfoData b, check;
    ListCell *c;
    multi_mode = false;
    if (list_length(raw) != 1)
        ereport(ERROR, (errmsg("PG bridge requires one query")));
    /* Capability gate on the real PG parse tree, before analyze can erase ONLY
       and table-column aliases. Binding/planning still belong entirely to PG. */
    if (IsA(((RawStmt *)linitial(raw))->stmt, SelectStmt)) {
        SelectStmt *select = (SelectStmt *)((RawStmt *)linitial(raw))->stmt;
        ListCell *from;
        foreach (from, select->fromClause) {
            Node *node = lfirst(from);
            if (IsA(node, RangeVar)) {
                RangeVar *range = (RangeVar *)node;
                if (!range->inh || (range->alias && range->alias->colnames))
                    ereport(ERROR, (errmsg("PG bridge ONLY/table column aliases unsupported")));
            }
        }
    }
    queries = pg_analyze_and_rewrite_fixedparams(linitial(raw), sql, NULL, 0, NULL);
    if (list_length(queries) != 1)
        ereport(ERROR, (errmsg("PG bridge rewrite unsupported")));
    q = linitial(queries);
    if (q->commandType != CMD_SELECT || q->hasSubLinks || q->cteList || q->setOperations ||
        list_length(q->groupClause) > 1 || q->groupingSets || q->sortClause || q->limitCount || q->limitOffset ||
        q->distinctClause || q->windowClause || q->rowMarks || q->resultRelation ||
        list_length(q->rtable) != 1 || list_length(q->jointree->fromlist) != 1)
        ereport(ERROR, (errmsg("PG bridge unsupported query shape")));
    r = linitial(q->rtable);
    if (r->rtekind != RTE_RELATION ||
        strcmp(get_rel_name(r->relid), text_to_cstring(PG_GETARG_TEXT_PP(2))) ||
        strcmp(get_namespace_name(get_rel_namespace(r->relid)), text_to_cstring(PG_GETARG_TEXT_PP(1))))
        ereport(ERROR, (errmsg("PG bridge unknown catalog mapping")));
    /* Validate analyzed expressions before folding can hide unsupported functions. */
    if (q->groupClause && !q->hasAggs)
        ereport(ERROR, (errmsg("PG bridge grouping requires aggregates")));
    input_plan = NULL;
    initStringInfo(&check);
    foreach (c, q->targetList) {
        TargetEntry *entry = lfirst(c);
        expr(&check, (Node *)entry->expr);
        if (q->hasAggs && !entry->resjunk && !IsA(entry->expr,Aggref) && !(q->groupClause && IsA(entry->expr,Var)))
            ereport(ERROR, (errmsg("PG bridge unsupported aggregate output")));
        if (!entry->resjunk && IsA(entry->expr,Aggref) && strcmp(get_func_name(((Aggref *)entry->expr)->aggfnoid),"sum"))
            extended = true;
    }
    if (q->jointree->quals) expr(&check, q->jointree->quals);
    if (q->havingQual) expr(&check, q->havingQual);
    extended = extended || q->groupClause || q->havingQual || (q->hasAggs && list_length(q->targetList)>1);
    p = pg_plan_query(q, sql, 0, NULL);
    scan = p->planTree;
    if (IsA(scan, Agg)) {
        Agg *a = (Agg *)scan;
        aggregation = scan;
        if ((a->aggstrategy != AGG_PLAIN && a->aggstrategy != AGG_HASHED && a->aggstrategy != AGG_SORTED) || a->numCols > 1 || a->aggsplit != AGGSPLIT_SIMPLE)
            ereport(ERROR, (errmsg("PG bridge grouped aggregate unsupported")));
        scan = outerPlan(scan);
        if (IsA(scan, Sort)) scan = outerPlan(scan);
    }
    if (!IsA(scan, SeqScan) || scan->lefttree || scan->righttree || p->subplans ||
        ((SeqScan *)scan)->scan.scanrelid != 1)
        ereport(ERROR, (errmsg("PG bridge unsupported plan node: %d", (int)nodeTag(scan))));
    input_plan = aggregation ? outerPlan(aggregation) : NULL;
    initStringInfo(&b);
    appendStringInfoString(&b, "{\"format\":\"cspark-pg\",\"version\":");
    appendStringInfo(&b, "%d,\"catalog\":{\"schema\":", extended ? 2 : 1);
    quoted(&b, get_namespace_name(get_rel_namespace(r->relid)));
    appendStringInfoString(&b, ",\"table\":");
    quoted(&b, get_rel_name(r->relid));
    appendStringInfoString(&b, "},\"semantics\":{\"null_logic\":\"sql_three_valued\",\"nullable_policy\":"
                              "\"conservative\",\"numeric\":\"postgres_exact_unbounded\"},\"relation\":{\"kind\":");
    quoted(&b, IsA(p->planTree, Agg) ? "aggregate" : "project");
    appendStringInfoString(&b, ",\"outputs\":");
    targets(&b, p->planTree->targetlist);
    if (extended) {
        Agg *a;
        if (!aggregation) ereport(ERROR, (errmsg("PG bridge missing Agg")));
        a = (Agg *)aggregation;
        appendStringInfoString(&b, ",\"group\":");
        if (a->numCols) {
            Plan *child = outerPlan(aggregation);
            TargetEntry *entry = list_nth(child->targetlist, a->grpColIdx[0] - 1);
            Plan *saved = input_plan;
            input_plan = outerPlan(child);
            expr(&b, (Node *)entry->expr);
            input_plan = saved;
        } else appendStringInfoString(&b, "null");
        appendStringInfoString(&b, ",\"having\":");
        args(&b, aggregation->qual);
    }
    input_plan = NULL;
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

/* Multi-source export uses the actual planned tree. Slot references are resolved
 * in their owning Plan, preserving source identities even for self joins. */
static void check_from(Node *node) {
    if (IsA(node, RangeVar)) {
        RangeVar *range = (RangeVar *)node;
        if (!range->inh || (range->alias && range->alias->colnames))
            ereport(ERROR, (errmsg("PG bridge ONLY/table column aliases unsupported")));
    } else if (IsA(node, JoinExpr)) {
        JoinExpr *join = (JoinExpr *)node;
        if (join->jointype != JOIN_INNER || join->isNatural || join->usingClause)
            ereport(ERROR, (errmsg("PG bridge requires explicit inner equi Join")));
        check_from(join->larg);
        check_from(join->rarg);
    } else ereport(ERROR, (errmsg("PG bridge unsupported FROM node")));
}
static void collect_filters(StringInfo b, Plan *node, bool *first, HashJoin **join, int *scans) {
    ListCell *cell;
    if (!node) return;
    if (IsA(node, HashJoin)) {
        HashJoin *j = (HashJoin *)node;
        if (*join || j->join.jointype != JOIN_INNER || list_length(j->hashclauses) != 1)
            ereport(ERROR, (errmsg("PG bridge requires one inner equi Join key")));
        *join = j;
        expression_plan = node;
        foreach (cell, j->join.joinqual) {
            if (!*first) appendStringInfoChar(b, ',');
            *first = false; expr(b, lfirst(cell));
        }
    } else if (IsA(node, SeqScan)) {
        if (node->lefttree || node->righttree) ereport(ERROR, (errmsg("PG bridge malformed scan")));
        ++*scans;
    } else if (!IsA(node, Hash)) ereport(ERROR, (errmsg("PG bridge unsupported relational plan node: %d", (int)nodeTag(node))));
    expression_plan = node;
    foreach (cell, node->qual) {
        if (!*first) appendStringInfoChar(b, ',');
        *first = false; expr(b, lfirst(cell));
    }
    collect_filters(b, outerPlan(node), first, join, scans);
    collect_filters(b, innerPlan(node), first, join, scans);
}
Datum cspark_export_multi(PG_FUNCTION_ARGS) {
    char *sql = text_to_cstring(PG_GETARG_TEXT_PP(0));
    char *namespace = text_to_cstring(PG_GETARG_TEXT_PP(1));
    ArrayType *allowed = PG_GETARG_ARRAYTYPE_P(2);
    Datum *names;
    bool *nulls;
    int name_count, index = 0, sources = 0, scans = 0;
    List *raw = pg_parse_query(sql), *queries;
    ListCell *cell;
    Query *q;
    PlannedStmt *planned;
    Plan *root, *input;
    Agg *aggregation = NULL;
    HashJoin *join = NULL;
    StringInfoData out, check, filters;
    bool first = true;
    multi_mode = true; expression_plan = NULL; input_plan = NULL;
    memset(relation_ids, 0, sizeof(relation_ids));
    deconstruct_array(allowed, TEXTOID, -1, false, TYPALIGN_INT, &names, &nulls, &name_count);
    if (list_length(raw) != 1 || !IsA(((RawStmt *)linitial(raw))->stmt, SelectStmt))
        ereport(ERROR, (errmsg("PG bridge requires one SELECT")));
    foreach (cell, ((SelectStmt *)((RawStmt *)linitial(raw))->stmt)->fromClause) check_from(lfirst(cell));
    queries = pg_analyze_and_rewrite_fixedparams(linitial(raw), sql, NULL, 0, NULL);
    if (list_length(queries) != 1) ereport(ERROR, (errmsg("PG bridge rewrite unsupported")));
    q = linitial(queries);
    if (q->commandType != CMD_SELECT || q->hasSubLinks || q->cteList || q->setOperations ||
        list_length(q->groupClause) > 1 || q->groupingSets || q->sortClause || q->limitCount || q->limitOffset ||
        q->distinctClause || q->windowClause || q->rowMarks || q->resultRelation || list_length(q->rtable) > 3)
        ereport(ERROR, (errmsg("PG bridge unsupported relational query shape")));
    foreach (cell, q->rtable) {
        RangeTblEntry *r = lfirst(cell);
        ++index;
        if (r->rtekind == RTE_JOIN) {
            if (r->jointype != JOIN_INNER) ereport(ERROR, (errmsg("PG bridge outer Join unsupported")));
        } else if (r->rtekind == RTE_RELATION) {
            bool found = false;
            int i;
            for (i = 0; i < name_count; ++i) if (!nulls[i] && !strcmp(get_rel_name(r->relid), TextDatumGetCString(names[i]))) found = true;
            if (!found || strcmp(get_namespace_name(get_rel_namespace(r->relid)), namespace))
                ereport(ERROR, (errmsg("PG bridge unknown relational catalog mapping")));
            relation_ids[index] = ++sources;
        } else ereport(ERROR, (errmsg("PG bridge unsupported relational source")));
    }
    /* Reuse the established exporter for a single registered relation. */
    if (sources == 1 && list_length(q->rtable) == 1) {
        RangeTblEntry *r = linitial(q->rtable);
        multi_mode = false;
        return DirectFunctionCall3(cspark_export, PG_GETARG_DATUM(0), PG_GETARG_DATUM(1), CStringGetTextDatum(get_rel_name(r->relid)));
    }
    if (sources != 2 || q->havingQual || (q->groupClause && !q->hasAggs)) ereport(ERROR, (errmsg("PG bridge requires two Join sources")));
    initStringInfo(&check);
    foreach (cell, q->targetList) {
        TargetEntry *entry = lfirst(cell);
        expr(&check, (Node *)entry->expr);
        if (!entry->resjunk && !IsA(entry->expr, Var) && !IsA(entry->expr, Aggref))
            ereport(ERROR, (errmsg("PG bridge unsupported relational output")));
    }
    if (q->jointree->quals) expr(&check, q->jointree->quals);
    foreach (cell, q->jointree->fromlist) if (IsA(lfirst(cell), JoinExpr)) {
        JoinExpr *j = lfirst(cell);
        if (j->quals) expr(&check, j->quals);
    }
    planned = pg_plan_query(q, sql, 0, NULL);
    if (planned->subplans) ereport(ERROR, (errmsg("PG bridge subplans unsupported")));
    root = planned->planTree; input = root;
    if (IsA(root, Agg)) {
        aggregation = (Agg *)root;
        if (aggregation->numCols > 1 || aggregation->aggsplit != AGGSPLIT_SIMPLE || root->qual)
            ereport(ERROR, (errmsg("PG bridge unsupported Join aggregation")));
        input = outerPlan(root);
        if (IsA(input, Sort)) input = outerPlan(input);
    }
    initStringInfo(&filters);
    collect_filters(&filters, input, &first, &join, &scans);
    if (!join || scans != 2) ereport(ERROR, (errmsg("PG bridge missing planned Join/scans")));
    initStringInfo(&out);
    appendStringInfoString(&out, "{\"format\":\"cspark-pg\",\"version\":3,\"sources\":[");
    index = 0; first = true;
    foreach (cell, planned->rtable) {
        RangeTblEntry *r = lfirst(cell);
        ++index;
        if (r->rtekind != RTE_RELATION) continue;
        if (index >= 4 || !relation_ids[index]) ereport(ERROR, (errmsg("PG bridge changed relation identity")));
        if (!first) appendStringInfoChar(&out, ','); first = false;
        appendStringInfo(&out, "{\"relation_id\":%d,\"schema\":", relation_ids[index]); quoted(&out, namespace);
        appendStringInfoString(&out, ",\"table\":"); quoted(&out, get_rel_name(r->relid));
        appendStringInfoString(&out, ",\"alias\":"); quoted(&out, r->eref->aliasname); appendStringInfoChar(&out, '}');
    }
    appendStringInfoString(&out, "],\"relation\":{\"kind\":"); quoted(&out, aggregation ? "aggregate" : "project");
    appendStringInfoString(&out, ",\"outputs\":"); expression_plan = root; targets(&out, root->targetlist);
    appendStringInfoString(&out, ",\"group\":");
    if (aggregation && aggregation->numCols) {
        Plan *child = outerPlan(root);
        TargetEntry *entry = list_nth(child->targetlist, aggregation->grpColIdx[0] - 1);
        expression_plan = child; expr(&out, (Node *)entry->expr);
    } else appendStringInfoString(&out, "null");
    appendStringInfoString(&out, ",\"input\":{\"kind\":\"inner_join\",\"condition\":");
    expression_plan = (Plan *)join; expr(&out, linitial(join->hashclauses));
    appendStringInfo(&out, ",\"filter\":[%s]}}}", filters.data);
    PG_RETURN_TEXT_P(cstring_to_text(out.data));
}
