#include "cspark/worker/local_plan.hpp"
#include "cspark/executor/executor.hpp"
#include <filesystem>
#include <iostream>
#include <unistd.h>

namespace {
void require(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
cspark::Expression column(uint32_t input, const cspark::ColumnField &field) {
    return std::make_shared<const cspark::BoundExpression>(cspark::BoundExpression{
        cspark::ExpressionKind::Column, field.type, field.nullable, input, field.id, {}, field.name, 0, {}});
}
}
int main() {
    using namespace cspark;
    namespace fs = std::filesystem;
    const auto directory = fs::temp_directory_path() / ("cspark-local-adapter-" + std::to_string(getpid()));
    try {
        fs::create_directories(directory);
        DuckDBExecutor executor((directory / "spill").string());
        const auto left_file = (directory / "left.parquet").string();
        const auto right_file = (directory / "right.parquet").string();
        executor.query("COPY (SELECT k::BIGINT k FROM (VALUES (1),(1),(2),(NULL)) t(k)) TO " + sql_string(left_file) + " (FORMAT PARQUET)");
        executor.query("COPY (SELECT k::BIGINT k FROM (VALUES (1),(1),(3),(NULL)) t(k)) TO " + sql_string(right_file) + " (FORMAT PARQUET)");
        const Schema schema{{17, "k", {}, true}};
        LocalPlan plan; plan.inputs = {{3, schema}, {7, schema}};
        LocalPlanNode left; left.id = 10; left.input_port = 3; left.schema = schema;
        LocalPlanNode right = left; right.id = 20; right.input_port = 7;
        LocalPlanNode join; join.id = 30; join.kind = LocalNodeKind::InnerJoin;
        join.children = {10, 20}; join.schema = {{91, "joined", {}, true}};
        join.expressions = {column(0, schema[0])};
        join.predicate = comparison_expression("=", column(0, schema[0]), column(1, schema[0]));
        LocalPlanNode aggregate; aggregate.id = 40; aggregate.kind = LocalNodeKind::Aggregate;
        aggregate.children = {30}; aggregate.schema = {{92, "total", {TypeKind::Decimal, 38, 0}, true}};
        aggregate.aggregates = {{LocalAggregateKind::Sum, column(0, join.schema[0])}};
        plan.nodes = {aggregate, right, join, left}; plan.outputs = {{5, 30, true}, {9, 40, true}};
        const auto decoded = decode_local_plan(encode_local_plan(plan));
        std::vector<LocalInputBinding> inputs{{3, {left_file}, false}, {7, {right_file}, false}};
        require(executor.query(bind_local_output(decoded, inputs, 5)).rows == 4, "typed join duplicate/NULL bag semantics");
        std::string sum;
        executor.query(bind_local_output(decoded, inputs, 9), [&](duckdb_data_chunk chunk) {
            sum = reinterpret_cast<duckdb::DataChunk *>(chunk)->GetValue(0, 0).ToString(); return true;
        });
        require(sum == "4", "typed Join then SUM");
        inputs[1] = {7, {}, true};
        require(executor.query(bind_local_output(decoded, inputs, 5)).rows == 0, "typed empty join");
        bool null = false;
        executor.query(bind_local_output(decoded, inputs, 9), [&](duckdb_data_chunk chunk) {
            null = reinterpret_cast<duckdb::DataChunk *>(chunk)->GetValue(0, 0).IsNull(); return true;
        });
        require(null, "typed empty Join then SUM");
        auto projected = decoded;
        LocalPlanNode project; project.id = 50; project.kind = LocalNodeKind::Project;
        project.children = {30}; project.schema = {{93, "twice", {}, true}};
        project.expressions = {add_expression(column(0, join.schema[0]), column(0, join.schema[0]))};
        project.schema[0].type = project.expressions[0]->type;
        projected.nodes.push_back(project); projected.outputs.push_back({11, 50, true});
        inputs[1] = {7, {right_file}, false};
        int64_t total = 0;
        executor.query(bind_local_output(projected, inputs, 11), [&](duckdb_data_chunk chunk) {
            for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row)
                total += reinterpret_cast<duckdb::DataChunk *>(chunk)->GetValue(0, row).GetValue<int64_t>();
            return true;
        });
        require(total == 8, "typed arithmetic function binding");
        auto grouped = decoded;
        grouped.nodes[0].expressions = {column(0, join.schema[0])};
        grouped.nodes[0].schema.insert(grouped.nodes[0].schema.begin(), join.schema[0]);
        require(executor.query(bind_local_output(grouped, inputs, 9)).rows == 1, "typed grouped aggregate");
        auto united = decoded;
        LocalPlanNode unite; unite.id = 60; unite.kind = LocalNodeKind::UnionAll;
        unite.children = {10,20}; unite.schema = schema;
        united.nodes.push_back(unite); united.outputs.push_back({12,60,true});
        require(executor.query(bind_local_output(united, inputs, 12)).rows == 8, "typed UnionAll bag semantics");
        bool rejected = false;
        try { bind_local_output(decoded, {{3, {left_file}, false}, {3, {right_file}, false}}, 5); }
        catch (const std::invalid_argument &) { rejected = true; }
        require(rejected, "duplicate runtime port binding");
        require(executor.query("SELECT 42").rows == 1, "adapter cleanup");
        std::cout << "PASS typed local Worker adapter: multiple ports, Join/SUM, NULL, empty, duplicates\n";
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; fs::remove_all(directory); return 1; }
    fs::remove_all(directory);
}
