/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "cspark/spark_task/scan.hpp"
#include "cspark/spark_task/region.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/limit.hpp"
#include "cspark/execution/joins/cartesian_product_exec.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/executor/native_plan.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <filesystem>
#include <iostream>
#include <unistd.h>
#include <algorithm>

namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
namespace v = e::datasources::v2;
namespace d = duckdb;
namespace fs = std::filesystem;
using Checked = std::shared_ptr<const cspark::TaskComputationBase>;
using Rows = std::vector<std::string>;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Function> void rejects(Function function, const std::string &expected) {
    try { function(); }
    catch (const std::exception &error) {
        check(std::string(error.what()).find(expected) != std::string::npos, "unexpected scan binding error"); return;
    }
    throw std::runtime_error("expected scan binding failure: " + expected);
}
struct Directory {
    fs::path path;
    Directory() {
        auto name = (fs::temp_directory_path()/"cspark-spark-scan-XXXXXX").string();
        auto created = mkdtemp(name.data()); if (!created) throw std::runtime_error("private scan directory"); path = created;
    }
    ~Directory() { std::error_code error; fs::remove_all(path, error); }
};
// This fixture supplies planning metadata only. Real Parquet reading below goes
// through the production Task codec and restore_native_task, never this object.
class Scan final : public c::Scan {
public:
    explicit Scan(c::PlanSchema schema) : schema_(std::move(schema)) {}
    c::PlanSchema read_schema() const override { return schema_; }
private:
    const c::PlanSchema schema_;
};
class Table final : public c::Table {
public:
    explicit Table(c::PlanSchema schema) : schema_(std::move(schema)) {}
    std::string name() const override { return "task_boundary_fixture"; }
    c::PlanSchema schema() const override { return schema_; }
    std::set<c::TableCapability> capabilities() const override { return {}; }
private:
    const c::PlanSchema schema_;
};
struct Boundary {
    std::shared_ptr<const v::BatchScanExec> scan;
    cspark::NativeTaskSource source;
    std::vector<uint32_t> mapping;
};
Boundary boundary(uint32_t port) {
    e::SparkPlan::Attributes output;
    for (const auto *name : {"logical_key", "logical_value", "logical_again"})
        output.push_back(std::make_shared<c::AttributeReference>(name, d::LogicalType::BIGINT, true));
    c::PlanSchema schema{{{"logical_key", d::LogicalType::BIGINT, true, {}, {}},
        {"logical_value", d::LogicalType::BIGINT, true, {}, {}},
        {"logical_again", d::LogicalType::BIGINT, true, {}, {}}}};
    auto scan = std::make_shared<v::BatchScanExec>(output, std::make_shared<Scan>(schema),
        e::SparkPlan::Expressions{}, std::nullopt, std::make_shared<Table>(schema));
    cspark::NativeTaskSource source{port, "same-table@snapshot-11",
        {{11, "raw_value", {}, true}, {27, "raw_key", {}, true},
         {41, "unused", {cspark::TypeKind::Varchar}, true}}};
    return {std::move(scan), std::move(source), {1, 0, 1}};
}
Checked compile(const e::SparkPlan::Ptr &root, const std::vector<Boundary> &boundaries, bool local_pipeline = true) {
    d::DuckDB database(nullptr); d::Connection connection(database);
    auto owner = d::Binder::CreateBinder(*connection.context);
    cspark::NativeTaskRegionOptions options;
    options.allocate_index = [&] { return owner->GenerateTableIndex(); };
    std::vector<cspark::NativeTaskInputBinding> inputs;
    std::vector<cspark::NativeTaskSource> sources;
    for (const auto &binding : boundaries) {
        sources.push_back(binding.source);
        inputs.push_back({binding.scan, [&, binding](d::Connection &target, const cspark::NativeTaskIndexAllocator &) {
            return cspark::compile_native_scan_input(target, *binding.scan, binding.source, *owner, binding.mapping);
        }});
    }
    cspark::NativeLogicalPlan plan;
    plan.root = cspark::compile_native_task_region(connection, root, inputs, options);
    plan.root->ResolveOperatorTypes(); plan.types = plan.root->types;
    cspark::Schema output;
    for (const auto &attribute : root->output()) {
        plan.names.emplace_back(attribute->name());
        output.push_back({static_cast<uint32_t>(output.size() + 1), attribute->name(),
            cspark::encode_duckdb_storage_type(attribute->data_type()), attribute->nullable()});
    }
    auto fragment = local_pipeline ? cspark::serialize_native_local_pipeline_fragment(connection, plan) :
        cspark::serialize_native_fragment(connection, plan);
    return cspark::finalize_native_task_fragment(fragment, std::move(sources), std::move(output));
}
e::SparkPlan::Ptr pipeline(const Boundary &input) {
    const auto columns = input.scan->output();
    auto filtered = std::make_shared<e::FilterExec>(std::make_shared<c::IsNotNull>(columns[0]), input.scan);
    auto project = std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
        std::make_shared<c::Alias>(columns[1], "value"),
        std::make_shared<c::Alias>(columns[2], "again"),
        std::make_shared<c::Alias>(columns[0], "key")}, filtered);
    return std::make_shared<e::LocalLimitExec>(10000, project);
}
std::string row(const d::DataChunk &chunk, d::idx_t index) {
    std::string value;
    for (d::idx_t column = 0; column < chunk.ColumnCount(); ++column) {
        if (column) value += '|'; const auto item = chunk.GetValue(column, index);
        value += item.IsNull() ? "NULL" : item.ToString();
    }
    return value;
}
Rows execute(const Checked &checked, const std::vector<cspark::NativeFileInput> &inputs) {
    d::DuckDB database(nullptr); d::Connection worker(database);
    auto root = cspark::restore_native_task(worker, checked->fragment(), inputs, {}, checked);
    auto result = worker.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
    if (result->HasError()) result->ThrowError();
    Rows rows;
    while (auto chunk = result->Fetch())
        for (d::idx_t i = 0; i < chunk->size(); ++i) rows.push_back(row(*chunk, i));
    if (result->HasError()) result->ThrowError();
    std::sort(rows.begin(), rows.end()); return rows;
}
void write(d::Connection &connection, const fs::path &path, const std::string &query) {
    auto result = connection.Query("COPY (" + query + ") TO " + d::Value(path.string()).ToSQLString() + " (FORMAT PARQUET)");
    if (result->HasError()) result->ThrowError();
}
void fixed_partitions_and_replay(const Directory &directory) {
    d::DuckDB writer_database(nullptr); d::Connection writer(writer_database);
    const auto first = directory.path/"first.parquet", second = directory.path/"second.parquet";
    write(writer, first, "SELECT * FROM (VALUES (10::BIGINT,1::BIGINT,'x'::VARCHAR),(20,2,'y'),(NULL,3,'z')) t(raw_value,raw_key,unused)");
    write(writer, second, "SELECT * FROM (VALUES (20::BIGINT,2::BIGINT,'y'::VARCHAR),(30,4,'z'),(40,NULL,'a')) t(raw_value,raw_key,unused)");
    const auto input = boundary(1); const auto checked = compile(pipeline(input), {input});
    check(checked->fragment().sources.size() == 1 && checked->fragment().sources[0].schema.size() == 3,
        "full physical source schema survives projected/repeated logical output mapping");
    check(checked->fragment().payload.find(directory.path.string()) == std::string::npos,
        "data paths do not enter the compiled computation payload");
    Rows rows = execute(checked, {{1, {first.string()}, false, {}}});
    auto tail = execute(checked, {{1, {second.string()}, false, {}}});
    rows.insert(rows.end(), tail.begin(), tail.end()); std::sort(rows.begin(), rows.end());
    Rows expected{"10|1|1", "20|2|2", "NULL|3|3", "20|2|2", "30|4|4"}; std::sort(expected.begin(), expected.end());
    check(rows == expected, "two selected source partitions preserve duplicates/NULLs/column order through the full Task codec");
    check(execute(checked, {{1, {first.string()}, false, {}}}) == execute(checked, {{1, {first.string()}, false, {}}}),
        "new Worker connections replay the same immutable payload and fixed input");
    auto doubled = execute(checked, {{1, {first.string(), first.string()}, false, {}}});
    auto one = execute(checked, {{1, {first.string()}, false, {}}}); auto twice = one;
    twice.insert(twice.end(), one.begin(), one.end()); std::sort(twice.begin(), twice.end());
    check(doubled == twice, "repeated file occurrences are not deduplicated by path");
    check(execute(checked, {{1, {}, true, {}}}).empty(), "typed empty input produces no phantom rows");
    const auto bad = directory.path/"bad-schema.parquet";
    write(writer, bad, "SELECT 1::BIGINT wrong");
    rejects([&] { execute(checked, {{1, {bad.string()}, false, {}}}); }, "schema");
    rejects([&] { execute(checked, {{1, {(directory.path/"absent.parquet").string()}, false, {}}}); }, "file");
    rejects([&] { execute(checked, {{1, {first.string()}, false, {}}, {1, {second.string()}, false, {}}}); }, "duplicate native file input");
    rejects([&] { execute(checked, {}); }, "invalid native file input");
    // Different physical objects, same table identity and schema, separate ports.
    const auto left = boundary(1), right = boundary(2);
    auto product = std::make_shared<e::joins::CartesianProductExec>(left.scan, right.scan);
    // This fixture explicitly supplies complete local input domains to the
    // generic Single fragment. It does not choose any production Gather/Task.
    e::ProjectExec::NamedList occurrence_outputs;
    for (const auto &attribute : product->output())
        occurrence_outputs.push_back(std::make_shared<c::Alias>(attribute,
            "occurrence_" + std::to_string(occurrence_outputs.size())));
    auto repeated = compile(std::make_shared<e::ProjectExec>(occurrence_outputs, product), {left, right}, false);
    const auto result = execute(repeated, {{1, {first.string()}, false, {}}, {2, {first.string()}, false, {}}});
    check(result.size() == 9 && repeated->fragment().sources[0].identity == repeated->fragment().sources[1].identity,
        "same source identity retains two independent occurrence ports and native Binder index domains");
}
void binding_contracts() {
    auto input = boundary(1); d::DuckDB database(nullptr); d::Connection connection(database), foreign(database);
    auto owner = d::Binder::CreateBinder(*connection.context);
    rejects([&] { cspark::compile_native_scan_input(connection, *input.scan, input.source, *owner); }, "type or nullability");
    rejects([&] { cspark::compile_native_scan_input(connection, *input.scan, input.source, *owner, {1}); }, "mapping width");
    rejects([&] { cspark::compile_native_scan_input(connection, *input.scan, input.source, *owner, {1, 0, 3}); }, "outside its schema");
    rejects([&] { cspark::compile_native_scan_input(foreign, *input.scan, input.source, *owner, input.mapping); }, "another connection");
    auto wrong = input.source; wrong.schema[0].nullable = true;
    wrong.schema[0].type = cspark::encode_duckdb_storage_type(d::LogicalType::VARCHAR);
    rejects([&] { cspark::compile_native_scan_input(connection, *input.scan, wrong, *owner, input.mapping); }, "type or nullability");
}
void cancellation(const Directory &directory) {
    d::DuckDB database(nullptr); d::Connection writer(database);
    const auto file = directory.path/"cancel.parquet";
    write(writer, file, "SELECT i::BIGINT raw_value,i::BIGINT raw_key,'unused'::VARCHAR unused FROM range(9000) t(i)");
    const auto input = boundary(1); const auto checked = compile(pipeline(input), {input});
    auto executor = std::make_shared<cspark::DuckDBExecutor>((directory.path/"cancel-engine").string());
    cspark::DuckDBPlan plan{[checked, path = file.string()](d::Connection &connection) {
        return cspark::restore_native_task(connection, checked->fragment(), {{1, {path}, false, {}}}, {}, checked);
    }};
    auto stream = cspark::NativeQueryStream::open(executor, plan);
    check(bool(stream->fetch()), "native scan Task produces a real batch before cancellation");
    executor->request_cancel();
    bool cancelled = false;
    try { while (stream->fetch()) {} } catch (const cspark::Cancelled &) { cancelled = true; }
    check(cancelled, "existing executor cancellation terminates the restored native scan Task");
    stream.reset();
    check(executor->query("SELECT 42").rows == 1, "cancelled native scan releases the execution connection");
}
}
int main() {
    try {
        Directory directory;
        fixed_partitions_and_replay(directory);
        binding_contracts();
        cancellation(directory);
        std::cout << "native Scan proxy Task pipeline passed\n"; return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
