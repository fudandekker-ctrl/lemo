#include "cspark/sql.hpp"
#include "cspark/expression.hpp"
#include <algorithm>
#include <cctype>
#include <set>
#include <stdexcept>
#include <charconv>
#include "pg_query.h"
#include "protobuf/pg_query.pb-c.h"

static_assert(PG_VERSION_NUM == 170004, "Update and validate the PG AST adapter before changing parser versions");

namespace cspark {
namespace {
[[noreturn]] void fail(const std::string &message) { throw std::runtime_error("SQL planner: " + message); }
std::string lower(std::string s) {
    for (auto &c : s) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    return s;
}
bool identifier(const std::string &s) {
    if (s.empty() || !(std::isalpha(static_cast<unsigned char>(s[0])) || s[0] == '_')) return false;
    return std::all_of(s.begin(), s.end(), [](unsigned char c) { return std::isalnum(c) || c == '_'; });
}
struct Column { std::string qualifier, name; };
struct Selection { Column column; std::string aggregate, alias; bool star = false; Expression argument; };
using Node = PgQuery__Node;
void require(bool condition, const std::string &message) { if (!condition) fail(message); }
bool is(const Node *node, PgQuery__Node__NodeCase kind) { return node && node->node_case == kind; }
std::string node_string(const Node *node) {
    require(is(node, PG_QUERY__NODE__NODE_STRING), "expected name");
    return node->string->sval;
}
struct Parsed {
    PgQueryProtobufParseResult raw{};
    PgQuery__ParseResult *tree = nullptr;
    explicit Parsed(const std::string &sql) {
        require(sql.size() <= 65536 && sql.find('\0') == std::string::npos, "invalid SQL length or embedded NUL");
        raw = pg_query_parse_protobuf(sql.c_str());
        if (raw.error) {
            const std::string message = raw.error->message;
            pg_query_free_protobuf_parse_result(raw);
            fail(message);
        }
        tree = pg_query__parse_result__unpack(nullptr, raw.parse_tree.len,
                                            reinterpret_cast<const uint8_t *>(raw.parse_tree.data));
        if (!tree) { pg_query_free_protobuf_parse_result(raw); fail("cannot decode PostgreSQL AST"); }
    }
    ~Parsed() { pg_query__parse_result__free_unpacked(tree, nullptr); pg_query_free_protobuf_parse_result(raw); }
    Parsed(const Parsed &) = delete;
    Parsed &operator=(const Parsed &) = delete;
};
class Binder {
    Parsed parsed_;
    const TableCatalog &tables_;
    std::string left_name_, right_name_, left_alias_, right_alias_;
    bool join_ = false;
    Column column(const Node *node) {
        require(is(node, PG_QUERY__NODE__NODE_COLUMN_REF), "expected column reference");
        const auto &c = *node->column_ref;
        require(c.n_fields == 1 || c.n_fields == 2, "unsupported column qualification");
        return c.n_fields == 1 ? Column{{}, node_string(c.fields[0])} :
                                Column{node_string(c.fields[0]), node_string(c.fields[1])};
    }
    bool star(const Node *node) {
        return is(node, PG_QUERY__NODE__NODE_COLUMN_REF) && node->column_ref->n_fields == 1 &&
            is(node->column_ref->fields[0], PG_QUERY__NODE__NODE_A_STAR);
    }
    void relation(const Node *node, std::string &table, std::string &alias) {
        require(is(node, PG_QUERY__NODE__NODE_RANGE_VAR), "only base table references are supported");
        const auto &r = *node->range_var;
        require(!*r.catalogname && !*r.schemaname && r.inh, "qualified tables or ONLY are unsupported");
        require(!r.alias || !r.alias->n_colnames, "column aliases on tables are unsupported");
        table = r.relname; alias = r.alias ? r.alias->aliasname : table;
    }
    Expression bound_column(const Column &c) const {
        if (!join_) {
            if (!c.qualifier.empty() && c.qualifier != left_alias_) fail("unknown qualifier " + c.qualifier);
            return bind_column(1, "s", table(left_name_).schema, c.name);
        }
        if (c.qualifier.empty()) fail("join columns must be qualified");
        if (c.qualifier == left_alias_) return bind_column(1, "l", table(left_name_).schema, c.name);
        if (c.qualifier == right_alias_) return bind_column(2, "r", table(right_name_).schema, c.name);
        fail("unknown qualifier " + c.qualifier);
    }
    Expression operand(const Node *node, unsigned depth = 0) {
        require(depth < 128, "operand nesting exceeds 128");
        if (is(node, PG_QUERY__NODE__NODE_TYPE_CAST)) {
            const auto &c = *node->type_cast;
            require(c.type_name && c.type_name->n_names == 1 && node_string(c.type_name->names[0]) == "date" &&
                    !c.type_name->n_typmods && !c.type_name->n_array_bounds && !c.type_name->setof && !c.type_name->pct_type,
                    "only DATE literal casts are supported");
            require(is(c.arg, PG_QUERY__NODE__NODE_A_CONST) && !c.arg->a_const->isnull &&
                    c.arg->a_const->val_case == PG_QUERY__A__CONST__VAL_SVAL, "DATE cast requires string literal");
            return date_expression(c.arg->a_const->sval->sval);
        }
        if (is(node, PG_QUERY__NODE__NODE_A_EXPR)) {
            const auto &e = *node->a_expr;
            require(e.kind == PG_QUERY__A__EXPR__KIND__AEXPR_OP && e.n_name == 1 && e.lexpr && e.rexpr,
                    "only binary numeric arithmetic supported");
            const auto op = node_string(e.name[0]);
            require(op == "*" || op == "+" || op == "-", "unsupported arithmetic operator");
            auto left = operand(e.lexpr, depth+1), right = operand(e.rexpr, depth+1);
            return op == "*" ? multiply_expression(left, right) : add_expression(left, right, op == "-");
        }
        if (is(node, PG_QUERY__NODE__NODE_COLUMN_REF)) return bound_column(column(node));
        require(is(node, PG_QUERY__NODE__NODE_A_CONST), "only columns and BIGINT literals are supported in comparisons");
        const auto &value = *node->a_const;
        if (value.isnull) return null_expression();
        if (value.val_case == PG_QUERY__A__CONST__VAL_IVAL) return integer_expression(value.ival->ival);
        require(value.val_case == PG_QUERY__A__CONST__VAL_FVAL, "unsupported literal type");
        const std::string text = value.fval->fval;
        if (text.find('.') != std::string::npos) return decimal_expression(text);
        int64_t integer;
        const auto parsed = std::from_chars(text.data(), text.data() + text.size(), integer);
        require(parsed.ec == std::errc{} && parsed.ptr == text.data() + text.size(), "literal must fit BIGINT");
        return integer_expression(integer);
    }
    Expression predicate(const Node *node, unsigned depth = 0) {
        require(depth < 128, "expression nesting exceeds 128");
        if (is(node, PG_QUERY__NODE__NODE_BOOL_EXPR)) {
            const auto &b = *node->bool_expr;
            require((b.boolop == PG_QUERY__BOOL_EXPR_TYPE__AND_EXPR || b.boolop == PG_QUERY__BOOL_EXPR_TYPE__OR_EXPR) &&
                    b.n_args >= 2, "only AND/OR boolean operations are supported");
            std::vector<Expression> children;
            for (size_t i = 0; i < b.n_args; ++i) children.push_back(predicate(b.args[i], depth + 1));
            return boolean_expression(b.boolop == PG_QUERY__BOOL_EXPR_TYPE__AND_EXPR ? ExpressionKind::And : ExpressionKind::Or, children);
        }
        if (is(node, PG_QUERY__NODE__NODE_NULL_TEST)) {
            const auto &n = *node->null_test;
            require(!n.argisrow && (n.nulltesttype == PG_QUERY__NULL_TEST_TYPE__IS_NULL ||
                    n.nulltesttype == PG_QUERY__NULL_TEST_TYPE__IS_NOT_NULL), "unsupported null test");
            return null_test_expression(operand(n.arg), n.nulltesttype == PG_QUERY__NULL_TEST_TYPE__IS_NOT_NULL);
        }
        require(is(node, PG_QUERY__NODE__NODE_A_EXPR), "unsupported predicate");
        const auto &e = *node->a_expr;
        if (e.kind == PG_QUERY__A__EXPR__KIND__AEXPR_BETWEEN) {
            require(e.lexpr && is(e.rexpr, PG_QUERY__NODE__NODE_LIST) && e.rexpr->list->n_items == 2,
                    "invalid BETWEEN bounds");
            auto value = operand(e.lexpr);
            return boolean_expression(ExpressionKind::And, {
                comparison_expression(">=", value, operand(e.rexpr->list->items[0])),
                comparison_expression("<=", value, operand(e.rexpr->list->items[1]))});
        }
        require(e.kind == PG_QUERY__A__EXPR__KIND__AEXPR_OP && e.n_name == 1 && e.lexpr && e.rexpr,
                "unsupported comparison expression");
        const auto op = node_string(e.name[0]);
        require(op == "=" || op == "<>" || op == "<" || op == ">" || op == "<=" || op == ">=", "unsupported comparison operator");
        return comparison_expression(op, operand(e.lexpr), operand(e.rexpr));
    }
    const TableDefinition &table(const std::string &name) const {
        auto found = tables_.find(name);
        require(found != tables_.end() && (!found->second.files.empty() || !found->second.object_uris.empty() || found->second.empty_source), "unknown or empty table " + name);
        validate_schema(found->second.schema);
        return found->second;
    }
public:
    Binder(const std::string &text, const TableCatalog &tables) : parsed_(text), tables_(tables) {}
    LogicalPlan bind() {
        require(parsed_.tree->n_stmts == 1, "exactly one statement is required");
        const auto *root = parsed_.tree->stmts[0]->stmt;
        return bind_select(root);
    }
    BoundInsert bind_insert() {
        require(parsed_.tree->n_stmts == 1, "exactly one statement is required");
        const auto *root = parsed_.tree->stmts[0]->stmt;
        require(is(root, PG_QUERY__NODE__NODE_INSERT_STMT), "expected INSERT statement");
        const auto &insert = *root->insert_stmt;
        require(insert.relation && !insert.on_conflict_clause && !insert.n_returning_list && !insert.with_clause &&
            insert.override == PG_QUERY__OVERRIDING_KIND__OVERRIDING_NOT_SET, "unsupported INSERT clause");
        const auto &relation = *insert.relation;
        require(!*relation.catalogname && !*relation.schemaname && relation.inh && !relation.alias,
            "qualified, ONLY or aliased INSERT target unsupported");
        const auto found = tables_.find(relation.relname);
        require(found != tables_.end(), "unknown INSERT target");
        const auto &target = found->second;
        validate_schema(target.schema);
        require(target.snapshot && !target.snapshot->table_id.empty() && target.snapshot->catalog_revision > 0 &&
            !target.snapshot->metadata_uri.empty(), "INSERT target requires pinned Catalog snapshot");
        for (const auto &field : target.schema) require(field.id <= INT32_MAX, "INSERT target field ID exceeds signed int");
        require(!insert.n_cols || insert.n_cols == target.schema.size(), "INSERT must supply all target columns");
        BoundInsert bound{relation.relname, target.schema, *target.snapshot, bind_select(insert.select_stmt), {}};
        require(bound.input.output_schema.size() == target.schema.size(), "INSERT column count mismatch");
        bound.input_ordinals.resize(target.schema.size());
        std::set<std::string> assigned;
        for (size_t i = 0; i < target.schema.size(); ++i) {
            std::string name = target.schema[i].name;
            if (insert.n_cols) {
                const auto *node = insert.cols[i];
                require(is(node, PG_QUERY__NODE__NODE_RES_TARGET) && !node->res_target->n_indirection &&
                    !node->res_target->val, "unsupported INSERT target column");
                name = node->res_target->name;
            }
            require(assigned.insert(name).second, "duplicate INSERT target column");
            const auto field = std::find_if(target.schema.begin(), target.schema.end(), [&](const auto &column) { return column.name == name; });
            require(field != target.schema.end(), "unknown INSERT target column");
            require(field->type == bound.input.output_schema[i].type, "INSERT type mismatch; implicit casts unsupported");
            bound.input_ordinals[static_cast<size_t>(field - target.schema.begin())] = i;
        }
        return bound;
    }
    LogicalPlan bind_select(const Node *root) {
        require(is(root, PG_QUERY__NODE__NODE_SELECT_STMT), "only SELECT input is supported");
        const auto &select = *root->select_stmt;
        require(!select.n_distinct_clause && !select.into_clause && !select.group_distinct && !select.having_clause &&
                !select.n_window_clause && !select.n_values_lists && !select.n_sort_clause && !select.limit_offset &&
                !select.limit_count && !select.n_locking_clause && !select.with_clause &&
                select.op == PG_QUERY__SET_OPERATION__SETOP_NONE && !select.all && !select.larg && !select.rarg,
                "unsupported SELECT clause");
        require(select.n_from_clause == 1 && select.n_target_list > 0 && select.n_target_list <= 1024,
                "SELECT requires one source and 1..1024 targets");
        LogicalPlan logical;
        const auto *source = select.from_clause[0];
        join_ = is(source, PG_QUERY__NODE__NODE_JOIN_EXPR);
        if (join_) {
            const auto &j = *source->join_expr;
            require(j.jointype == PG_QUERY__JOIN_TYPE__JOIN_INNER && !j.is_natural && !j.n_using_clause &&
                    !j.alias && !j.join_using_alias, "only INNER JOIN ON is supported");
            relation(j.larg, left_name_, left_alias_); relation(j.rarg, right_name_, right_alias_);
            require(left_alias_ != right_alias_, "join aliases must differ");
            require(is(j.quals, PG_QUERY__NODE__NODE_A_EXPR), "join needs equality predicate");
            const auto &e = *j.quals->a_expr;
            require(e.kind == PG_QUERY__A__EXPR__KIND__AEXPR_OP && e.n_name == 1 && node_string(e.name[0]) == "=",
                    "only equi join is supported");
            logical.join_condition = comparison_expression("=", bound_column(column(e.lexpr)), bound_column(column(e.rexpr)));
        } else relation(source, left_name_, left_alias_);
        logical.relations.push_back({1, left_name_, left_alias_, table(left_name_)});
        if (join_) logical.relations.push_back({2, right_name_, right_alias_, table(right_name_)});
        std::vector<Selection> selected;
        for (size_t i = 0; i < select.n_target_list; ++i) {
            const auto *node = select.target_list[i];
            require(is(node, PG_QUERY__NODE__NODE_RES_TARGET) && !node->res_target->n_indirection, "unsupported SELECT target");
            const auto &target = *node->res_target;
            Selection item; item.alias = target.name;
            if (star(target.val)) item.star = true;
            else if (is(target.val, PG_QUERY__NODE__NODE_FUNC_CALL)) {
                const auto &call = *target.val->func_call;
                require(call.n_funcname == 1 && !call.n_agg_order && !call.agg_filter && !call.over &&
                        !call.agg_within_group && !call.agg_distinct && !call.func_variadic,
                        "unsupported function modifier");
                item.aggregate = node_string(call.funcname[0]);
                require(item.aggregate == "sum" || item.aggregate == "count", "unsupported function");
                require(call.agg_star ? call.n_args == 0 : call.n_args == 1, "unsupported function arguments");
                item.star = call.agg_star;
                if (!item.star) {
                    item.argument = operand(call.args[0]);
                    if (is(call.args[0], PG_QUERY__NODE__NODE_COLUMN_REF)) item.column = column(call.args[0]);
                }
            } else item.column = column(target.val);
            selected.push_back(std::move(item));
        }
        if (select.where_clause) logical.filter = predicate(select.where_clause);
        require(select.n_group_clause <= 1, "only one grouping column is supported");
        if (select.n_group_clause) logical.group_key = bound_column(column(select.group_clause[0]));
        for (const auto &item : selected) {
            if (item.star && item.aggregate.empty()) {
                require(!join_ && selected.size() == 1 && item.alias.empty(), "star only supported for single-table scan");
                for (const auto &field : logical.relations[0].definition.schema)
                    logical.projections.push_back({field.name, bound_column({{}, field.name}), AggregateFunction::None});
                continue;
            }
            require(!item.star || item.aggregate == "count", "only COUNT accepts star");
            const auto expression = item.star ? Expression{} : (item.argument ? item.argument : bound_column(item.column));
            const auto aggregate = item.aggregate.empty() ? AggregateFunction::None :
                (item.aggregate == "sum" ? AggregateFunction::Sum : AggregateFunction::Count);
            auto name = item.alias;
            if (name.empty()) name = aggregate == AggregateFunction::None ? item.column.name :
                item.aggregate + "(" + (item.star ? "*" : (item.column.name.empty() ? expression_sql(expression) : (item.column.qualifier.empty() ? "" : item.column.qualifier + ".") + item.column.name)) + ")";
            logical.projections.push_back({name, expression, aggregate});
        }
        for (const auto &projection : logical.projections) {
            const auto type = projection.aggregate == AggregateFunction::Sum ? sum_type(projection.expression->type) :
                (projection.aggregate == AggregateFunction::Count ? DataType{} : projection.expression->type);
            const bool nullable = projection.aggregate == AggregateFunction::Count ? false :
                (projection.aggregate == AggregateFunction::Sum ? true : projection.expression->nullable);
            logical.output_schema.push_back({static_cast<uint32_t>(logical.output_schema.size() + 1), projection.name, type, nullable});
        }
        validate_logical_plan(logical);
        return logical;
    }
};
}
LogicalPlan bind_sql(const std::string &sql, const TableCatalog &tables) {
    for (const auto &entry : tables) if (!identifier(entry.first) || entry.first != lower(entry.first))
        fail("catalog names must be lowercase unquoted identifiers");
    return Binder(sql, tables).bind();
}
BoundInsert bind_insert_sql(const std::string &sql, const TableCatalog &tables) {
    for (const auto &entry : tables) if (!identifier(entry.first) || entry.first != lower(entry.first))
        fail("catalog names must be lowercase unquoted identifiers");
    return Binder(sql, tables).bind_insert();
}
InsertPlan compile_insert_sql(const std::string &sql, const TableCatalog &tables, uint32_t partitions, JoinStrategy strategy) {
    const auto bound = bind_insert_sql(sql, tables);
    auto plan = lower_logical_plan(bound.input, partitions, strategy);
    require(plan.result_sql == "SELECT * FROM input", "INSERT requires fully lowered SELECT result");
    const auto source = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &stage) { return stage.id == plan.result_stage; });
    require(source != plan.stages.end() && !partitions_output(source->operation), "invalid INSERT result stage");
    uint32_t id = 0;
    for (const auto &stage : plan.stages) { require(stage.id < UINT32_MAX, "stage ID overflow"); id = std::max(id, stage.id + 1); }
    std::string projection = "SELECT ";
    for (size_t i = 0; i < bound.target_schema.size(); ++i) {
        if (i) projection += ',';
        projection += sql_identifier(bound.input.output_schema[bound.input_ordinals[i]].name) + " AS " + sql_identifier(bound.target_schema[i].name);
    }
    projection += " FROM input";
    PlanStage sink{id, TaskOperation::WriteTable, source->output_schema, bound.target_schema, projection, {}};
    for (const auto &task : source->tasks)
        sink.tasks.push_back({task.id, {{ {}, ProducerPartition{source->id, task.id, task.output_partition} }}, task.output_partition, 0});
    plan.stages.push_back(std::move(sink)); plan.result_stage = id;
    validate_plan(plan);
    return {bound.target_table, bound.target_schema, bound.target_snapshot, std::move(plan)};
}
ExecutionPlan compile_sql(const std::string &sql, const TableCatalog &tables, uint32_t partitions, JoinStrategy strategy) {
    return lower_logical_plan(bind_sql(sql, tables), partitions, strategy);
}
} // namespace cspark
