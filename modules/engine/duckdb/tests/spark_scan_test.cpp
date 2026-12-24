#include "gtest_runner.hpp"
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
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/spark_task/scan.hpp"
#include "lemo/spark_task/region.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/plan/source_inputs.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/joins/cartesian_product_exec.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/executor/native_plan.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <filesystem>
#include <iostream>
#include <unistd.h>
#include <algorithm>

namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
namespace v = e::datasources::v2;
namespace d = duckdb;
namespace fs = std::filesystem;
using lemo::test::planning_node;using lemo::test::planning_cast;
using Checked = std::shared_ptr<const lemo::TaskComputationBase>;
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
        auto name = (fs::temp_directory_path()/"lemo-spark-scan-XXXXXX").string();
        auto created = mkdtemp(name.data()); if (!created) throw std::runtime_error("private scan directory"); path = created;
    }
    ~Directory() { std::error_code error; fs::remove_all(path, error); }
};
// This fixture supplies planning metadata only. Real Parquet reading below goes
// through the production Task codec and restore_native_task, never this object.
class Scan final : public c::Scan {
    struct GCArgs{std::tuple<c::QualifiedNative<c::PlanSchema>> fields;};friend struct c::NodeFactory<Scan>;
    static GCArgs prepare(e::PlanningOwnerAccess &,c::PlanSchema schema){return {{c::qualify_native(std::move(schema))}};}
public:
    Scan(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::Scan(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{c::Scan::Trace(visitor);fields_.Trace(visitor);}
    c::PlanSchema read_schema() const override { return fields_.get<0>().get(); }
private:c::PlanningFields<c::QualifiedNative<c::PlanSchema>> fields_;
};
class Table final : public c::Table {
    struct GCArgs{std::tuple<c::QualifiedNative<c::PlanSchema>> fields;};friend struct c::NodeFactory<Table>;
    static GCArgs prepare(e::PlanningOwnerAccess &,c::PlanSchema schema){return {{c::qualify_native(std::move(schema))}};}
public:
    Table(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::Table(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{c::Table::Trace(visitor);fields_.Trace(visitor);}
    std::string name() const override { return "task_boundary_fixture"; }
    c::PlanSchema schema() const override { return fields_.get<0>().get(); }
    std::set<c::TableCapability> capabilities() const override { return {}; }
private:c::PlanningFields<c::QualifiedNative<c::PlanSchema>> fields_;
};
struct Boundary {
    e::PlanningBorrow<const v::BatchScanExec> scan;
    lemo::NativeTaskSource source;
    std::vector<uint32_t> mapping;
};
Boundary boundary(uint32_t port) {
    e::SparkPlan::Attributes output;
    for (const auto *name : {"logical_key", "logical_value", "logical_again"})
        output.push_back(planning_node<c::AttributeReference>(name, d::LogicalType::BIGINT, true));
    c::PlanSchema schema{{{"logical_key", d::LogicalType::BIGINT, true, {}, {}},
        {"logical_value", d::LogicalType::BIGINT, true, {}, {}},
        {"logical_again", d::LogicalType::BIGINT, true, {}, {}}}};
    auto scan = planning_node<v::BatchScanExec>(output, planning_node<Scan>(schema),
        e::SparkPlan::Expressions{}, std::nullopt, planning_node<Table>(schema));
    lemo::NativeTaskSource source{port, "same-table@snapshot-11",
        {{11, "raw_value", {}, true}, {27, "raw_key", {}, true},
         {41, "unused", {lemo::StorageTypeId::Varchar}, true}}};
    return {std::move(scan), std::move(source), {1, 0, 1}};
}
Checked compile(const e::SparkPlan::Ptr &root, const std::vector<Boundary> &boundaries, bool local_pipeline = true) {
    d::DuckDB database(nullptr); d::Connection connection(database);
    auto owner = d::Binder::CreateBinder(*connection.context);
    lemo::NativeTaskRegionOptions options;
    options.allocate_index = [&] { return owner->GenerateTableIndex(); };
    std::vector<lemo::NativeTaskInputBinding> inputs;
    std::vector<lemo::NativeTaskSource> sources;
    for (const auto &binding : boundaries) {
        sources.push_back(binding.source);
        inputs.push_back({binding.scan, [&, binding](d::Connection &target, const lemo::NativeTaskIndexAllocator &) {
            return lemo::compile_native_scan_input(target, *binding.scan, binding.source, *owner, binding.mapping);
        }});
    }
    lemo::NativeLogicalPlan plan;
    plan.root = lemo::compile_native_task_region(connection, root, inputs, options);
    plan.root->ResolveOperatorTypes(); plan.types = plan.root->types;
    lemo::StorageSchema output;
    for (const auto &attribute : root->output()) {
        plan.names.emplace_back(attribute->name());
        output.push_back({static_cast<uint32_t>(output.size() + 1), attribute->name(),
            lemo::encode_duckdb_storage_type(attribute->data_type()), attribute->nullable()});
    }
    auto fragment = local_pipeline ? lemo::serialize_native_local_pipeline_fragment(connection, plan) :
        lemo::serialize_native_fragment(connection, plan);
    return lemo::finalize_native_task_fragment(fragment, std::move(sources), std::move(output));
}
e::SparkPlan::Ptr pipeline(const Boundary &input) {
    const auto columns = input.scan->output();
    auto filtered = planning_node<e::FilterExec>(planning_node<c::IsNotNull>(columns[0]), input.scan);
    auto project = planning_node<e::ProjectExec>(e::ProjectExec::NamedList{
        planning_node<c::Alias>(columns[1], "value"),
        planning_node<c::Alias>(columns[2], "again"),
        planning_node<c::Alias>(columns[0], "key")}, filtered);
    return planning_node<e::LocalLimitExec>(10000, project);
}
std::string row(const d::DataChunk &chunk, d::idx_t index) {
    std::string value;
    for (d::idx_t column = 0; column < chunk.ColumnCount(); ++column) {
        if (column) value += '|'; const auto item = chunk.GetValue(column, index);
        value += item.IsNull() ? "NULL" : item.ToString();
    }
    return value;
}
Rows execute(const Checked &checked, const std::vector<lemo::NativeFileInput> &inputs) {
    d::DuckDB database(nullptr); d::Connection worker(database);
    auto root = lemo::restore_native_task(worker, checked->fragment(), inputs, {}, checked);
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
    auto product = planning_node<e::joins::CartesianProductExec>(left.scan, right.scan);
    // This fixture explicitly supplies complete local input domains to the
    // generic Single fragment. It does not choose any production Gather/Task.
    e::ProjectExec::NamedList occurrence_outputs;
    for (const auto &attribute : product->output())
        occurrence_outputs.push_back(planning_node<c::Alias>(attribute,
            "occurrence_" + std::to_string(occurrence_outputs.size())));
    auto repeated = compile(planning_node<e::ProjectExec>(occurrence_outputs, product), {left, right}, false);
    const auto result = execute(repeated, {{1, {first.string()}, false, {}}, {2, {first.string()}, false, {}}});
    check(result.size() == 9 && repeated->fragment().sources[0].identity == repeated->fragment().sources[1].identity,
        "same source identity retains two independent occurrence ports and native Binder index domains");
}
void binding_contracts() {
    auto input = boundary(1); d::DuckDB database(nullptr); d::Connection connection(database), foreign(database);
    auto owner = d::Binder::CreateBinder(*connection.context);
    rejects([&] { lemo::compile_native_scan_input(connection, *input.scan, input.source, *owner); }, "type or nullability");
    rejects([&] { lemo::compile_native_scan_input(connection, *input.scan, input.source, *owner, {1}); }, "mapping width");
    rejects([&] { lemo::compile_native_scan_input(connection, *input.scan, input.source, *owner, {1, 0, 3}); }, "outside its schema");
    rejects([&] { lemo::compile_native_scan_input(foreign, *input.scan, input.source, *owner, input.mapping); }, "another connection");
    auto wrong = input.source; wrong.schema[0].nullable = true;
    wrong.schema[0].type = lemo::encode_duckdb_storage_type(d::LogicalType::VARCHAR);
    rejects([&] { lemo::compile_native_scan_input(connection, *input.scan, wrong, *owner, input.mapping); }, "type or nullability");
}
void cancellation(const Directory &directory) {
    d::DuckDB database(nullptr); d::Connection writer(database);
    const auto file = directory.path/"cancel.parquet";
    write(writer, file, "SELECT i::BIGINT raw_value,i::BIGINT raw_key,'unused'::VARCHAR unused FROM range(9000) t(i)");
    const auto input = boundary(1); const auto checked = compile(pipeline(input), {input});
    auto executor = std::make_shared<lemo::DuckDBExecutor>((directory.path/"cancel-engine").string());
    lemo::DuckDBPlan plan{[checked, path = file.string()](d::Connection &connection) {
        return lemo::restore_native_task(connection, checked->fragment(), {{1, {path}, false, {}}}, {}, checked);
    }};
    auto stream = lemo::NativeQueryStream::open(executor, plan);
    check(bool(stream->fetch()), "native scan Task produces a real batch before cancellation");
    executor->request_cancel();
    bool cancelled = false;
    try { while (stream->fetch()) {} } catch (const lemo::Cancelled &) { cancelled = true; }
    check(cancelled, "existing executor cancellation terminates the restored native scan Task");
    stream.reset();
    check(executor->query("SELECT 42").rows == 1, "cancelled native scan releases the execution connection");
}
namespace p = lemo::physical;
Boundary fixed_boundary(uint32_t port, const lemo::TableDefinition &fixed,
        lemo::NativeFixedSplitProvider split = {}) {
    lemo::BoundRelation descriptor{9, "orders", "o", fixed};
    descriptor.definition.files.clear(); descriptor.definition.object_uris.clear();
    descriptor.definition.file_statistics.clear(); descriptor.definition.file_row_groups.clear();
    auto access=c::CurrentAccess::get();
    auto builder=split?lemo::make_native_fixed_read_builder(access,{{"orders",fixed}},std::move(split)):
        lemo::make_native_fixed_read_builder(access,{{"orders",fixed}});
    auto table=planning_node<lemo::NativeQueryTable>(descriptor,std::move(builder));
    auto relation = c::DataSourceRelation::create(access,table);
    auto scan = table->new_scan_builder(c::CaseInsensitiveStringMap())->build();
    return {planning_node<v::BatchScanExec>(relation->output(), scan, e::SparkPlan::Expressions{},
        std::nullopt, table), {port, "orders@fixed-snapshot", scalar_storage_schema(fixed.schema)}, {}};
}

e::SparkPlan::Ptr fixed_pipeline(const Boundary &input) {
    const auto columns = input.scan->output();
    auto filtered = planning_node<e::FilterExec>(planning_node<c::IsNotNull>(columns[1]), input.scan);
    return planning_node<e::ProjectExec>(e::ProjectExec::NamedList{
        planning_node<c::Alias>(columns[0], "value"),
        planning_node<c::Alias>(columns[1], "again"),
        planning_node<c::Alias>(columns[1], "key")}, filtered);
}
lemo::PlanTask fixed_task_input(const c::InputPartition::Ptr &partition, uint32_t port) {
    const auto fixed = planning_cast<const lemo::NativeFixedInputPartition>(partition);
    check(bool(fixed), "real fixed Scan must publish NativeFixedInputPartition");
    const auto &owner = *fixed->input();
    lemo::PlanTask task;
    p::append_fixed_source_inputs(task.inputs, task.input_ports,
        {owner.ranges(), owner.definition().empty_source}, fixed->partition(), owner.definition().parquet_read_schema, port);
    return task;
}
// Mirrors the existing Worker storage-location and input-port assembly. Every
// location/range comes exclusively from the selected PlanInput; no catalog or
// footer lookup is performed here. StorageScanSession is the production URI
// adapter, not a test filename parser or alternate file discovery path.
std::vector<lemo::NativeFileInput> worker_inputs(const lemo::PlanTask &task, lemo::DuckDBExecutor &executor) {
    std::vector<std::string> uris;
    for (const auto &input : task.inputs) uris.push_back(input.uri);
    lemo::StorageScanSession storage(executor, uris);
    std::vector<lemo::NativeFileInput> result;
    for (const auto &port : task.input_ports) {
        lemo::NativeFileInput input; input.port = port.port; bool first = true;
        for (auto index : port.inputs) {
            const auto &selected = task.inputs.at(index);
            check(!selected.producer && !selected.shuffle, "fixed-source fixture cannot consume a producer dependency");
            check(first || input.parquet_read_schema == selected.parquet_read_schema, "mixed file read contracts");
            input.parquet_read_schema = selected.parquet_read_schema; first = false;
            if (!selected.empty) {
                input.locations.push_back(storage.location(selected.uri));
                input.ranges.push_back(selected.range);
            }
        }
        input.empty = input.locations.empty(); result.push_back(std::move(input));
    }
    return result;
}
void source_input_append_contracts() {
    std::vector<p::SourceRange> ranges{{"relative/../source.parquet", p::ReadRange{10,20}},
        {"s3://bucket/key", {}}, {"file:///kept/../verbatim.parquet", p::ReadRange{0,100}}};
    const lemo::StorageSchema schema{{71,"retained",{},true}};
    lemo::PlanTask task; task.inputs.push_back({}); task.inputs[0].empty = true;
    task.input_ports.push_back({42,{0}});
    p::append_fixed_source_inputs(task.inputs, task.input_ports, {ranges,false},
        {99,{{2,p::ReadRange{30,40}},{0,{}},{1,{}}}}, schema, 7);
    check(task.inputs.size() == 4 && task.input_ports.size() == 2 && task.input_ports[0].port == 42 &&
        task.input_ports[1].port == 7 && task.input_ports[1].inputs == std::vector<uint32_t>({1,2,3}) &&
        task.input_ports[1].kind == lemo::PartitionReadKind::Source,
        "append changed existing vectors, native port or slice occurrence order");
    check(task.inputs[1].uri == "file:///kept/../verbatim.parquet" && task.inputs[1].range->begin == 30 &&
        task.inputs[1].range->end == 40 && task.inputs[2].uri == "file://" + fs::absolute("relative/../source.parquet").lexically_normal().string() &&
        task.inputs[2].range->begin == 10 && task.inputs[2].range->end == 20 && task.inputs[3].uri == "s3://bucket/key" &&
        !task.inputs[3].range && task.inputs[1].parquet_read_schema == schema && task.inputs[3].parquet_read_schema == schema,
        "append changed verbatim URI/local normalization, range precedence or read-schema facts");
    const auto old_inputs = task.inputs.size(), old_ports = task.input_ports.size();
    bool out_of_range = false;
    try { p::append_fixed_source_inputs(task.inputs, task.input_ports, {ranges,false}, {0,{{1,{}},{99,{}}}}, schema, 8); }
    catch (const std::out_of_range &) { out_of_range = true; }
    check(out_of_range && task.inputs.size() == old_inputs + 1 && task.input_ports.size() == old_ports,
        "append changed original range.at exception or partial append/publication order");
    ranges.clear();
    p::append_fixed_source_inputs(task.inputs, task.input_ports, {ranges,true}, {0,{}}, schema, 0);
    check(task.input_ports.back().port == 0 && task.input_ports.back().inputs == std::vector<uint32_t>({uint32_t(task.inputs.size()-1)}) &&
        task.inputs.back().empty && task.inputs.back().uri.empty() && !task.inputs.back().range && task.inputs.back().parquet_read_schema == schema,
        "typed empty input changed its schema, selected port or one-input contract");
}
void real_fixed_partitions_to_tasks(const Directory &directory) {
    d::DuckDB writer_database(nullptr); d::Connection writer(writer_database);
    const auto first = directory.path/"fixed-first.parquet", second = directory.path/"fixed-second.parquet";
    for (unsigned file = 0; file < 2; ++file) {
        const auto path = file ? second : first;
        const auto sql = "COPY (SELECT CASE WHEN i%3=0 THEN NULL ELSE i*10+" + std::to_string(file*100000) +
            " END::BIGINT raw_value,CASE WHEN i%11=0 THEN NULL ELSE i+" + std::to_string(file*5000) +
            " END::BIGINT raw_key,'unused'::VARCHAR unused FROM range(5000) t(i)) TO " +
            lemo::sql_string(path.string()) + " (FORMAT PARQUET,ROW_GROUP_SIZE 2048)";
        auto result = writer.Query(sql); if (result->HasError()) result->ThrowError();
    }
    auto actual = lemo::discover_parquet_table({first,second,first});
    actual.snapshot = lemo::SourceSnapshot{"table-uuid",11,"hdfs://nn/metadata-11.json",19};
    Rows expected;
    for (unsigned file : {0U,1U,0U}) for (unsigned i = 0; i < 5000; ++i) if (i%11) {
        const auto key = std::to_string(i+file*5000);
        expected.push_back((i%3 ? std::to_string(i*10+file*100000) : "NULL") + "|" + key + "|" + key);
    }
    std::sort(expected.begin(), expected.end());
    lemo::DuckDBExecutor storage_executor((directory.path/"fixed-storage").string());
    for (unsigned mode = 0; mode < 3; ++mode) {
        auto access=c::CurrentAccess::get();
        auto split=lemo::NativeFixedSplitProvider::make(access,mode,[](e::PlanningOwnerAccess &,const unsigned &mode,p::SourcePartitionDomain domain) {
            if (mode == 0) return p::fixed_source_domain_partitions(domain);
            if (mode == 1) return p::parquet_source_domain_partitions(domain, 1);
            return p::pack_source_domain_partitions(domain, p::fixed_source_domain_partitions(domain), UINT64_MAX, 0);
        });
        const auto input = fixed_boundary(1, actual, split);
        const auto checked = compile(fixed_pipeline(input), {input}, false);
        check(checked->fragment().payload.find(directory.path.string()) == std::string::npos,
            "selected file paths entered the compiled native payload");
        const auto &partitions = input.scan->input_partitions();
        check(mode == 0 ? partitions.size() == 3 : mode == 1 ? partitions.size() >= 6 : partitions.size() == 1,
            "real fixed policy did not retain file occurrences, row groups or packed slices");
        Rows rows;
        for (const auto &partition : partitions) {
            const auto selected = fixed_task_input(partition, 1);
            auto files = worker_inputs(selected, storage_executor);
            check(files.size() == 1 && files[0].port == 1 && !files[0].empty &&
                files[0].locations.size() == selected.inputs.size(), "Worker input assembly lost selected source slices");
            if (mode == 1) check(selected.inputs.front().range.has_value(), "fixed rowgroup range was lost before Worker restore");
            auto output = execute(checked, files);
            check(output == execute(checked, worker_inputs(selected, storage_executor)),
                "selected immutable PlanInput failed replay on a new Worker connection");
            rows.insert(rows.end(), output.begin(), output.end());
        }
        std::sort(rows.begin(), rows.end());
        check(rows == expected, "real NativeFixedInputPartition to PlanInput to native Task lost rows, NULLs, range coverage or repeated occurrences");
    }
    // Actual duplicate Scan occurrences use independent native ports. This
    // explicit small complete-input fixture does not select production Tasks.
    const auto small = directory.path/"fixed-occurrence.parquet";
    write(writer, small, "SELECT * FROM (VALUES (10::BIGINT,1::BIGINT,'x'::VARCHAR),(20,2,'y'),(NULL,3,'z')) t(raw_value,raw_key,unused)");
    const auto repeated_table = lemo::discover_parquet_table({small});
    const auto left = fixed_boundary(1, repeated_table), right = fixed_boundary(2, repeated_table);
    auto product = planning_node<e::joins::CartesianProductExec>(left.scan, right.scan);
    e::ProjectExec::NamedList names;
    for (const auto &attribute : product->output())
        names.push_back(planning_node<c::Alias>(attribute, "fixed_occurrence_" + std::to_string(names.size())));
    const auto repeated = compile(planning_node<e::ProjectExec>(names, product), {left,right}, false);
    auto repeated_selected = fixed_task_input(left.scan->input_partitions().front(), 1);
    const auto right_partition = planning_cast<const lemo::NativeFixedInputPartition>(right.scan->input_partitions().front());
    const auto &right_owner = *right_partition->input();
    p::append_fixed_source_inputs(repeated_selected.inputs, repeated_selected.input_ports,
        {right_owner.ranges(), right_owner.definition().empty_source}, right_partition->partition(),
        right_owner.definition().parquet_read_schema, 2);
    check(repeated_selected.input_ports.size() == 2 && repeated_selected.input_ports[0].inputs == std::vector<uint32_t>({0}) &&
        repeated_selected.input_ports[1].inputs == std::vector<uint32_t>({1}) && repeated_selected.inputs[0].uri == repeated_selected.inputs[1].uri,
        "same table occurrences lost their distinct native input ports or append offsets");
    Rows repeated_expected;
    for (const auto &a : {"10|1|x", "20|2|y", "NULL|3|z"})
        for (const auto &b : {"10|1|x", "20|2|y", "NULL|3|z"}) repeated_expected.push_back(std::string(a)+"|"+b);
    std::sort(repeated_expected.begin(), repeated_expected.end());
    check(execute(repeated, worker_inputs(repeated_selected, storage_executor)) == repeated_expected &&
        repeated->fragment().sources[0].identity == repeated->fragment().sources[1].identity,
        "actual duplicate Scan occurrences merged source identity, ports or rows");
    auto empty = actual; empty.files.clear(); empty.file_statistics.clear(); empty.file_row_groups.clear(); empty.empty_source = true;
    const auto input = fixed_boundary(1, empty); const auto checked = compile(fixed_pipeline(input), {input}, false);
    check(input.scan->input_partitions().size() == 1, "fixed typed empty must retain one input partition");
    const auto selected = fixed_task_input(input.scan->input_partitions()[0], 1);
    check(selected.inputs.size() == 1 && selected.inputs[0].empty && selected.inputs[0].uri.empty(),
        "fixed typed empty invented a file location");
    check(execute(checked, worker_inputs(selected, storage_executor)).empty(), "typed empty native Task produced phantom rows");
}
void fixed_partition_cancellation(const Directory &directory) {
    d::DuckDB database(nullptr); d::Connection writer(database);
    const auto file = directory.path/"fixed-cancel.parquet";
    write(writer, file, "SELECT i::BIGINT raw_value,i::BIGINT raw_key,'unused'::VARCHAR unused FROM range(9000) t(i)");
    const auto actual = lemo::discover_parquet_table({file});
    const auto input = fixed_boundary(1, actual); const auto checked = compile(fixed_pipeline(input), {input}, false);
    const auto selected = fixed_task_input(input.scan->input_partitions().front(), 1);
    auto executor = std::make_shared<lemo::DuckDBExecutor>((directory.path/"fixed-cancel-engine").string());
    auto files = worker_inputs(selected, *executor);
    lemo::DuckDBPlan plan{[checked, files](d::Connection &connection) {
        return lemo::restore_native_task(connection, checked->fragment(), files, {}, checked);
    }};
    auto stream = lemo::NativeQueryStream::open(executor, plan);
    check(bool(stream->fetch()), "fixed partition Task must produce a real batch before cancellation");
    executor->request_cancel(); bool cancelled = false;
    try { while (stream->fetch()) {} } catch (const lemo::Cancelled &) { cancelled = true; }
    check(cancelled, "cancellation did not terminate the Task built from selected PlanInput");
    stream.reset();
    check(executor->query("SELECT 42").rows == 1, "cancelled fixed input did not release the native connection");
    check(execute(checked, files).size() == 9000, "cancelled attempt changed immutable partition replay");
}

}

static int run_contract() {
    try {
        lemo::test::initialize_planner_conf();lemo::test::physical::owner_run([]{
            Directory directory;
            fixed_partitions_and_replay(directory);
            binding_contracts();
            cancellation(directory);
            source_input_append_contracts();
            real_fixed_partitions_to_tasks(directory);
            fixed_partition_cancellation(directory);
        });
        std::cout << "native Scan proxy Task pipeline passed\n"; return 0;
    } catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
}

TEST(SparkNativeScan, FixedSourceBindingAndInputRegistration) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
