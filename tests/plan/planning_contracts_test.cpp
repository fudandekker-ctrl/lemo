#include "../legacy_planning_api.hpp"
#include "cspark/common/expression.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/table/table.hpp"
#include <functional>
#include <iostream>
#include <unistd.h>

using namespace cspark;
namespace fs = std::filesystem;
namespace {
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
void rejects(const std::function<void()> &action) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("invalid binding accepted");
}
// Exercise the retained physical Join API without introducing another SQL binder.
LogicalPlan join_fixture(const TableCatalog &tables, const std::string &left, const std::string &right) {
    LogicalPlan plan;
    plan.relations = {{1,left,"l",tables.at(left)},{2,right,"r",tables.at(right)}};
    auto key=bind_column(1,"l",tables.at(left).schema,"user_id");
    plan.join_condition=comparison_expression("=",key,bind_column(2,"r",tables.at(right).schema,"user_id"));
    auto value=bind_column(2,"r",tables.at(right).schema,"amount");
    plan.projections={{"id",key},{"value",value}};
    plan.output_schema={{1,"id",key->type,key->nullable},{2,"value",value->type,value->nullable}};
    return plan;
}


PlanExpression ref(const ColumnField &field) {
    return {BoundExprKind::Column, field.type, field.id, {}, {}};
}
BoundPlan projection_fixture(const std::string &name, const TableDefinition &table,
    const std::vector<std::pair<uint32_t, std::string>> &fields, PlanExpression predicate) {
    auto plan = legacy_source_binding(name, table);
    auto &project = plan.nodes.back(); project.id = 3; project.input = 2; project.outputs.clear();
    for (const auto &selected : fields) {
        const auto field = std::find_if(table.schema.begin(), table.schema.end(),
            [&](const auto &f) { return f.id == selected.first; });
        if (field == table.schema.end()) throw std::runtime_error("unknown fixture field");
        auto output = *field; output.id = project.outputs.size() + 1; output.name = selected.second;
        project.outputs.push_back({output, ref(*field)});
    }
    BoundPlanNode filter; filter.id = 2; filter.input = 1; filter.kind = BoundNodeKind::Filter;
    filter.predicate = std::move(predicate); plan.nodes.insert(plan.nodes.begin() + 1, filter);
    validate_bound_plan(plan); return plan;
}
BoundPlan join_bound_fixture(const TableCatalog &tables, const std::string &left, const std::string &right) {
    BoundPlan bound; bound.format_version = 3; bound.relational = join_fixture(tables, left, right);
    for (auto &relation : bound.relational->relations) {
        const auto snapshot = relation.definition.snapshot;
        relation.definition = TableDefinition({}, relation.definition.schema); relation.definition.snapshot = snapshot;
    }
    validate_bound_plan(bound); return bound;
}
BoundPlan grouped_sum_fixture(const std::string &name, const TableDefinition &table) {
    auto plan = legacy_source_binding(name, table); plan.format_version = 2;
    auto &root = plan.nodes.back(); root.kind = BoundNodeKind::AggregateSet;
    root.group = PlanOutput{{100, "__group", {}, true}, ref(table.schema[0])};
    root.aggregates = {{BoundAggregateFunction::Sum, {101, "__sum", {TypeKind::Decimal,38,0}, true}, ref(table.schema[1])}};
    root.outputs = {{{1, "user_id", {}, true}, {BoundExprKind::Column, {}, 100, {}, {}}},
                   {{2, "total", {TypeKind::Decimal,38,0}, true}, {BoundExprKind::Column, {TypeKind::Decimal,38,0}, 101, {}, {}}}};
    validate_bound_plan(plan); return plan;
}

}
int main() {
    const auto root = fs::temp_directory_path() / ("cspark-frontend-" + std::to_string(getpid()));
    try {
        const Schema schema{{11, "value\"quoted", {}, true}, {27, "other", {}, false},
                            {49, "text", {TypeKind::Varchar}, true}};
        validate_schema(schema);
        auto left = bind_column(1, "src", schema, "value\"quoted");
        auto right = bind_column(2, "src2", schema, "value\"quoted");
        check(left->column_id == right->column_id && left->relation_id != right->relation_id,
              "self join lost relation identity");
        check(left->nullable && left->type == DataType{}, "column type/nullability lost");
        auto comparison = comparison_expression(">=", left, integer_expression(10));
        check(comparison->nullable && comparison->type == DataType{TypeKind::Boolean}, "comparison typing failed");
        {
            auto a=cast_expression(decimal_expression("12.34"),{TypeKind::Decimal,38,2});
            auto b=cast_expression(decimal_expression("12.341"),{TypeKind::Decimal,38,3});
            auto c=comparison_expression("<",a,b);
            check(c->children[0]->type==DataType{TypeKind::Decimal,38,3} && c->children[1]->type==c->children[0]->type,"comparison exceeded native maximum DECIMAL width");
            auto nullable=comparison_expression("=",null_expression({TypeKind::Decimal,38,2}),b);
            check(nullable->nullable && nullable->type==DataType{TypeKind::Boolean},"wide comparison NULL contract");
        }
        auto test = null_test_expression(left, true);
        check(!test->nullable, "IS NOT NULL can never return NULL");
        rejects([&] { comparison_expression("=", left, bind_column(1, "src", schema, "text")); });
        rejects([&] { boolean_expression(ExpressionKind::And, {left, comparison}); });
        rejects([&] { bind_column(1, "src", schema, "missing"); });
        rejects([&] { auto invalid = schema; invalid[1].id = 11; validate_schema(invalid); });
        rejects([&] { auto invalid = schema; invalid[1].name = invalid[0].name; validate_schema(invalid); });
        rejects([&] { type_sql({TypeKind::Decimal, 39, 0}); });
        rejects([&] { type_sql({TypeKind::Decimal, 10, 11}); });
        check(type_sql({TypeKind::Date}) == "DATE" && type_sql({TypeKind::Integer}) == "INTEGER", "new SQL types");
        rejects([&] { date_expression("1900-02-29"); });
        rejects([&] { date_expression("2024-02-30"); });
        rejects([&] { date_expression("2024-01-01' OR true"); });
        check(expression_sql(date_expression("2000-02-29")) == "DATE '2000-02-29'", "leap date");
        rejects([&] { decimal_expression("1.2e3"); });
        rejects([&] { multiply_expression(decimal_expression("0.00000000000000000001"), decimal_expression("0.00000000000000000001")); });
        const auto product = multiply_expression(decimal_expression("1.25"), decimal_expression("0.06"));
        check(product->type == DataType{TypeKind::Decimal,6,4} && sum_type(product->type) == DataType{TypeKind::Decimal,38,4}, "decimal scale lost");
        DuckDBExecutor executor((root / "spill").string());
        const auto wide_product = multiply_expression(decimal_expression("9999999999999.99"), decimal_expression("99.99"));
        int64_t wide_equal = 0;
        executor.query("SELECT CAST((" + expression_sql(wide_product) + " = 999899999999999.0001::DECIMAL(38,4)) AS BIGINT)",
            [&](duckdb_data_chunk chunk) { wide_equal = *static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0))); return true; });
        check(wide_equal == 1, "wide multiplication overflowed or rounded a representable result");
        const auto product_overflow = multiply_expression(decimal_expression("12345678901234567890.00"), decimal_expression("12345678901234567890.00"));
        rejects([&] { executor.query("SELECT " + expression_sql(product_overflow)); });
        const auto overflow_add = add_expression(decimal_expression("9999999999999999999999999999999999999.0"), integer_expression(1));
        rejects([&] { executor.query("SELECT " + expression_sql(overflow_add)); });
        rejects([&] { add_expression(date_expression("2000-01-01"), integer_expression(1)); });
        auto expression = boolean_expression(ExpressionKind::Or, {comparison, null_test_expression(left, false)});
        int64_t rows = 0;
        executor.query("SELECT COUNT(*)::BIGINT FROM (VALUES (NULL::BIGINT),(5),(10),(20)) src(\"value\"\"quoted\") WHERE " +
                       expression_sql(expression), [&](duckdb_data_chunk chunk) {
            rows = *static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0)));
            return true;
        });
        check(rows == 3, "typed expression changed NULL/boolean/quoted identifier semantics");
        TableCatalog catalog{{"t", {root / "source.parquet"}}};
        const auto &raw = catalog.at("t").schema;
        const PlanExpression condition{BoundExprKind::Or, {TypeKind::Boolean}, 0, {}, {
            {BoundExprKind::Compare, {TypeKind::Boolean}, 0, ">", {ref(raw[1]), {BoundExprKind::Integer, {}, 0, "10", {}}}},
            {BoundExprKind::IsNull, {TypeKind::Boolean}, 0, {}, {ref(raw[1])}}}};
        auto plan = lower_bound_plan(projection_fixture("t", catalog.at("t"), {{raw[0].id, "user_id"}}, condition), catalog, 4);
        check(plan.stages[0].local_plan && plan.stages[0].local_plan->inputs[0].schema == raw_schema(), "physical plan lost schema");
        auto malformed = plan; malformed.stages[0].local_plan->nodes.back().schema[0].id = 0;
        rejects([&] { validate_plan(malformed); });
        const auto self_join = join_bound_fixture(catalog,"t","t");
        check(self_join.relational->relations.size() == 2, "self Join identities lost");
        check(!lower_bound_plan(self_join,catalog).stages.empty(), "self Join did not lower");
        rejects([&] { lower_bound_plan(legacy_source_binding("t",catalog.at("t")),catalog,4,JoinStrategy::BroadcastRight); });
        TableCatalog typed{{"items", TableDefinition({root / "items.parquet"},
            {{5, "id", {}, false}, {8, "label", {TypeKind::Varchar}, true}})}};
        const auto logical = projection_fixture("items", typed.at("items"), {{8, "title"}, {5, "id"}},
            {BoundExprKind::Compare, {TypeKind::Boolean}, 0, ">=", {ref(typed.at("items").schema[0]), {BoundExprKind::Integer, {}, 0, "10", {}}}});
        check(logical.nodes.back().outputs[0].field.type == DataType{TypeKind::Varchar} &&
              !logical.nodes.back().outputs[1].field.nullable, "source constraints lost");
        check(logical.nodes.back().outputs[0].expression.field_id == 8 &&
              logical.nodes.back().outputs[1].expression.field_id == 5, "stable IDs lost");
        const auto typed_plan = lower_bound_plan(logical,typed);
        typed["items"].schema[0].name = "changed";
        validate_bound_plan(logical);
        check(logical.source_schema[0].name == "id", "bound plan aliases catalog state");
        rejects([&] { lower_bound_plan(logical,typed); });
        rejects([&] { sum_type({TypeKind::Varchar}); });
        const auto broadcast = lower_logical_plan(join_fixture(catalog,"t","t"),4,JoinStrategy::BroadcastRight);
        const auto data = root / "typed 'input'.parquet", empty = root / "empty.parquet", bad = root / "bad.parquet";
        executor.query("COPY (SELECT 1::BIGINT AS id, 'text'::VARCHAR AS label, TRUE AS enabled, 1.25::DECIMAL(12,2) AS price) TO " + sql_string(data.string()) + " (FORMAT PARQUET)");
        executor.query("COPY (SELECT * FROM read_parquet(" + sql_string(data.string()) + ") WHERE false) TO " + sql_string(empty.string()) + " (FORMAT PARQUET)");
        const auto floating = root / "floating.parquet";
        executor.query("COPY (SELECT 1::DOUBLE AS id) TO " + sql_string(floating.string()) + " (FORMAT PARQUET)");
        const auto double_source = discover_parquet_table({floating});
        check(double_source.schema.size()==1 && double_source.schema[0].type==DataType{TypeKind::Double}, "DOUBLE source discovery lost type");
        const auto timestamp=root/"timestamp.parquet";
        executor.query("COPY (SELECT TIMESTAMP '2026-10-24 00:00:00' AS id) TO " + sql_string(timestamp.string()) + " (FORMAT PARQUET)");
        check(discover_parquet_table({timestamp}).schema[0].type==DataType{TypeKind::Timestamp},"TIMESTAMP source discovery lost type");
        executor.query("COPY (SELECT '2026-10-24 00:00:00.123456789'::TIMESTAMP_NS AS id) TO " + sql_string(bad.string()) + " (FORMAT PARQUET)");
        auto discovered = discover_parquet_table({data, empty, data});
        check(discovered.files.size() == 3 && discovered.schema.size() == 4 && discovered.schema[0].nullable &&
              discovered.schema[1].type == DataType{TypeKind::Varchar} &&
              discovered.schema[2].type == DataType{TypeKind::Boolean} &&
              discovered.schema[3].type == DataType{TypeKind::Decimal,12,2}, "schema discovery lost types or duplicate files");
        check(discovered.statistics && discovered.statistics->rows == 2 &&
            discovered.statistics->data_bytes == fs::file_size(data) * 2 + fs::file_size(empty), "statistics lost bag multiplicity or empty file bytes");
        TableStatistics overflow{UINT64_MAX, 0};
        rejects([&] { add_statistics(overflow, {1, 0}); });
        TableCatalog automatic{{"probe", {root / "source.parquet"}}, {"build", {root / "source.parquet"}}};
        auto has_exchange=[](const ExecutionPlan &plan,ExchangeKind kind) {
            for(const auto &stage:plan.stages)for(const auto &exchange:stage.exchanges)if(exchange.kind==kind)return true;
            return false;
        };
        auto result_tasks=[](const ExecutionPlan &plan) {
            return std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id==plan.result_stage;})->tasks.size();
        };
        auto choose = [&] { return lower_logical_plan(join_fixture(automatic,"probe","build"),16,JoinStrategy::Auto); };
        check(has_exchange(choose(),ExchangeKind::Hash), "missing statistics broadcast");
        automatic["build"].statistics = TableStatistics{100000, 8388608};
        check(has_exchange(choose(),ExchangeKind::Broadcast) &&
            describe_plan(choose()).find("right_stored_bytes=8388608") != std::string::npos, "auto threshold or EXPLAIN wrong");
        check(has_exchange(lower_logical_plan(join_fixture(automatic,"probe","build"),16),ExchangeKind::Broadcast),
            "default logical entry bypassed Auto");
        check(has_exchange(lower_bound_plan(join_bound_fixture(automatic,"probe","build"),automatic,16),ExchangeKind::Broadcast),
            "bound plan entry bypassed Auto");
        check(has_exchange(lower_bound_plan(join_bound_fixture(automatic,"probe","build"),automatic,16,JoinStrategy::Shuffle),ExchangeKind::Hash),
            "explicit Shuffle selection ignored");
        automatic["build"].statistics->rows = 100001;
        check(has_exchange(choose(),ExchangeKind::Hash), "row cap ignored");
        automatic["build"].statistics = TableStatistics{1, 8388609};
        check(has_exchange(choose(),ExchangeKind::Hash), "byte cap ignored");
        automatic["build"].statistics = TableStatistics{1, 8388608};
        automatic["probe"].files.assign(9, root / "source.parquet");
        check(has_exchange(choose(),ExchangeKind::Hash), "broadcast transfer cap ignored");
        automatic["probe"].files.resize(8);
        check(has_exchange(choose(),ExchangeKind::Broadcast), "transfer boundary rejected");
        automatic["probe"].files.resize(9, root / "source.parquet");
        auto capped_fanout = lower_logical_plan(join_fixture(automatic,"probe","build"),8,JoinStrategy::Auto);
        check(has_exchange(capped_fanout,ExchangeKind::Broadcast) &&
              result_tasks(capped_fanout) == 8 &&
              describe_plan(capped_fanout).find("probe_tasks=8") != std::string::npos,
              "Auto counted source files instead of actual probe partitions");
        automatic["build"].statistics = TableStatistics{1, (64ULL * 1024 * 1024) / 9};
        check(has_exchange(choose(),ExchangeKind::Broadcast) &&
              result_tasks(choose()) == 9, "rounded transfer boundary rejected");
        ++automatic["build"].statistics->data_bytes;
        check(has_exchange(choose(),ExchangeKind::Hash),
              "one-byte excess over rounded broadcast transfer budget accepted");
        automatic["build"].statistics = TableStatistics{1, UINT64_MAX};
        check(has_exchange(choose(),ExchangeKind::Hash),
              "extreme stored bytes overflowed Auto decision");
        rejects([&] { discover_parquet_table({bad}); });
        rejects([&] { discover_parquet_table({data, root / "missing"}); });
        const auto reordered = root / "reordered.parquet";
        executor.query("COPY (SELECT label,id,enabled,price FROM read_parquet(" + sql_string(data.string()) + ")) TO " + sql_string(reordered.string()) + " (FORMAT PARQUET)");
        rejects([&] { discover_parquet_table({data, reordered}); });
        auto aggregate_physical = lower_bound_plan(grouped_sum_fixture("t",catalog.at("t")), catalog, 4);
        // Recovery preserves the bound graph, including exact schemas and pinned snapshots.
        const std::string recovery_query = "query-quoted\"\\identity";
        auto pinned = typed_plan;
        pinned.snapshots = {{"table-1", 17, "s3://bucket/metadata/v17.json", INT64_MAX}};
        pinned.strategy_reason = "fixed snapshot\nwith quoted \"reason\"";
        pinned.stages[0].tasks[0].inputs = {{ {}, {}, "s3://bucket/data/part.parquet", false }};
        auto hdfs = pinned; hdfs.stages[0].tasks[0].inputs[0].uri = "hdfs://namenode:9870/warehouse/part.parquet";
        auto empty_plan = pinned; empty_plan.stages[0].tasks[0].inputs = {{{}, {}, {}, true}};
        for (const auto &original : {plan, typed_plan, aggregate_physical, broadcast,
                                    pinned, hdfs, empty_plan,
                                    scan_plan({root / "source.parquet"}), aggregate_plan({root / "source.parquet"}),
                                    inner_join_plan({root / "a.parquet"}, {root / "b.parquet"})}) {
            const auto wire = encode_plan(original, recovery_query);
            const auto restored = decode_plan(wire, recovery_query);
            check(encode_plan(restored, recovery_query) == wire && describe_plan(restored) == describe_plan(original),
                  "saved plan lost graph/schema/snapshot information");
        }
        for (const auto &normal : {scan_plan({root / "source.parquet"}), aggregate_plan({root / "source.parquet"}),
                                  inner_join_plan({root / "a.parquet"}, {root / "b.parquet"})}) {
            check(encode_plan(normal,recovery_query).find("CSPARK_EXECUTION_PLAN 3\n") == 0,
                  "default entry retained legacy execution format");
            for (const auto &stage : normal.stages)
                check(stage.local_plan && stage.operation == TaskOperation::LocalPlan && stage.legacy.local_sql.empty(),
                      "default entry retained computation SQL");
        }
        const auto checkpoint = root / "execution.plan";
        save_plan(checkpoint, pinned, recovery_query);
        check(encode_plan(load_plan(checkpoint, recovery_query), recovery_query) == encode_plan(pinned, recovery_query),
              "durable plan differs from bound plan");
        rejects([&] { save_plan(checkpoint, pinned, recovery_query); });
        rejects([&] { load_plan(checkpoint, "another-query"); });
        const auto wire = encode_plan(pinned, recovery_query);
        rejects([&] { decode_plan(wire + "unexpected", recovery_query); });
        rejects([&] { decode_plan(wire.substr(0, wire.size() / 2), recovery_query); });
        rejects([&] { decode_plan(wire + std::string(1, '\0'), recovery_query); });
        rejects([&] { decode_plan(std::string(8 * 1024 * 1024 + 1, ' '), recovery_query); });
        const auto corrupt = [&](std::string value, const std::string &from, const std::string &to) {
            const auto pos = value.find(from); check(pos != std::string::npos, "missing corruption target");
            value.replace(pos, from.size(), to); rejects([&] { decode_plan(value, recovery_query); });
        };
        corrupt(wire, "CSPARK_EXECUTION_PLAN 3", "CSPARK_EXECUTION_PLAN 4");
        corrupt(wire, "partitions ", "partitions -");
        corrupt(wire, "stages 1", "stages 10001");
        corrupt(wire, "local_plan", "unknown_operation");
        corrupt(wire, "result 0", "result 4294967296");
        corrupt(wire, "snapshot ", "snapshot unquoted");
        auto edge_wire = encode_plan(aggregate_physical, recovery_query);
        const auto producer_pos=edge_wire.find("producer ");
        check(producer_pos!=std::string::npos,"missing producer reference");
        corrupt(edge_wire,edge_wire.substr(producer_pos,edge_wire.find(' ',producer_pos+9)-producer_pos),"producer 999");
        auto cycle = aggregate_physical;
        cycle.stages[0].tasks[0].inputs = {{{}, ProducerPartition{0, 0, 0}, {}, false}};
        rejects([&] { encode_plan(cycle, recovery_query); });
        TaskSpec hash_task;
        hash_task.identity = {"hash-protocol", 0, 0, 0};
        hash_task.operation = TaskOperation::HashProject;
        hash_task.inputs = {{root / "source.parquet", 1}};
        hash_task.output_directory = root / "hash-output";
        // Keep the v1 compatibility codec check as an explicit legacy contract.
        hash_task.legacy.local_sql = "SELECT user_id AS __group,CAST(SUM(amount) AS DECIMAL(38,0)) AS __state0 FROM input GROUP BY user_id";
        hash_task.legacy.input_schema = raw_schema();
        hash_task.legacy.output_schema = {{1,"__group",{},true},{2,"__state0",{TypeKind::Decimal,38,0},true}};
        hash_task.legacy.partition_key = "__group";
        hash_task.legacy.partition_count = 4;
        const auto encoded = encode_task_spec(hash_task);
        const auto decoded = decode_task_spec(encoded);
        check(decoded.legacy.partition_key == "__group" && decoded.legacy.output_schema == hash_task.legacy.output_schema,
              "hash partition contract lost on wire");
        hash_task.legacy.partition_key = "missing";
        rejects([&] { encode_task_spec(hash_task); });
        auto wrong_rule = encoded;
        const auto rule_pos = wrong_rule.find("duckdb_hash_2_0_0");
        check(rule_pos != std::string::npos, "missing pinned hash rule");
        wrong_rule.replace(rule_pos, 17, "unrecognized_hash");
        rejects([&] { decode_task_spec(wrong_rule); });
        std::cout << "PASS column identity, type checks, nullable expressions, owned plan lowering and physical schema validation\n";
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n'; return 1;
    }
    fs::remove_all(root);
}
