#include "gtest_runner.hpp"
#include "lemo/common/async_log.hpp"
#include "lemo/common/query_trace.h"
#include <duckdb/main/database.hpp>
#include <unistd.h>
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/plan/fixed_statistics.hpp"
#include "lemo/native_planning/fixed_input.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/native_planning/catalyst_analyzer_read.hpp"
#include "lemo/native_planning/catalyst_optimizer_read.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/execution/in_subquery_exec.hpp"
#include "lemo/execution/subquery_exec.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning_subquery.hpp"
#include "lemo/execution/datasources/v2/group_based_row_level_operation_scan_planning.hpp"
#include "lemo/execution/datasources/v2/write_preparation.hpp"
#include "lemo/catalyst/analysis/rewrite_update_table.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/in.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/row_level_predicate_commands.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/v2_write_commands.hpp"
#include "lemo/catalyst/util/row_level_projections.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/duckdb/local_relation_data.hpp"
#include "lemo/duckdb/planning_connection.hpp"
#include "lemo/catalyst/connector/read/supports_report_statistics.hpp"
#include "lemo/catalyst/connector/read/supports_runtime_v2_filtering.hpp"
#include "lemo/catalyst/connector/write/row_level_operation_table.hpp"
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include "lemo/catalyst/optimizer/cost_based_join_reorder.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include <cppgc/member.h>
#include <cppgc/visitor.h>
#include <limits>
#include <cstdlib>
#include <iostream>
#include <sstream>
#include "../../catalyst/tests/planner_conf_fixture.hpp"

// Exact test-only weak field: cppgc 12.4.254.21 / 8ab91836885699b9ef686c3a30df4778501ef7d1.
// visitor.h:85-103 registers
// HandleWeak, and visitor.h:407-411 clears an unmarked target through ClearFromGC.
// No generic weak codec or production weak-handle API is introduced.
namespace lemo::catalyst {
template<> struct PlanningFieldTraits<cppgc::WeakMember<const ::lemo::NativeFixedInput>> {
    static constexpr bool allowed=true;
    static void trace(cppgc::Visitor *visitor,const cppgc::WeakMember<const ::lemo::NativeFixedInput> &value){visitor->Trace(value);}
    static void pin_into(PlanningOwnerAccess &access,const cppgc::WeakMember<const ::lemo::NativeFixedInput> &){(void)access.frame_stamp();}
};
}

namespace {
using namespace lemo;
namespace c = catalyst;
namespace p = physical;
namespace v = execution::datasources::v2;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Function> void rejects(Function function, const std::string &message) {
    try { function(); }
    catch (const std::exception &error) {
        if (std::string(error.what()).find(message) == std::string::npos) throw;
        return;
    }
    throw std::runtime_error("expected fixed scan failure: " + message);
}
template<class Function> void source_error(Function function, const std::string &code) {
    try { function(); }
    catch (const NativeQueryPlanningError &error) {
        check(error.phase == "source_binding" && error.code == code, "fixed scan changed source error identity"); return;
    }
    throw std::runtime_error("expected fixed source failure: " + code);
}
struct Temporary {
    std::filesystem::path path;
    bool success = false;
    Temporary() {
        auto pattern = (std::filesystem::temp_directory_path() / "lemo-fixed-scan-XXXXXX").string();
        if (!mkdtemp(pattern.data())) throw std::runtime_error("cannot create fixed scan fixture directory");
        path = pattern;
    }
    ~Temporary() {
        if (success) { std::error_code error; std::filesystem::remove_all(path, error); }
        else std::cerr << "fixed scan fixture retained: " << path << '\n';
    }
};
BoundRelation descriptor(const TableDefinition &table) {
    BoundRelation result{9, "orders", "o", table};
    result.definition.files.clear(); result.definition.object_uris.clear();
    result.definition.file_statistics.clear(); result.definition.file_row_groups.clear();
    return result;
}
template<class T,class... Args>auto make(Args &&...args){auto access=c::CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const c::PlanningBorrow<U> &value){auto access=c::CurrentAccess::get();return access.template cast<T>(value);}
class Counter final:public execution::PlanningHeapObject{
    struct GCArgs{std::tuple<unsigned>fields;};friend struct c::NodeFactory<Counter>;
    static GCArgs prepare(c::PlanningOwnerAccess &){return {std::tuple<unsigned>(0)};}
public:
    Counter(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    unsigned &value()const{return fields_.get<0>();}
private:mutable c::PlanningFields<unsigned>fields_;
};
class InputLifetimeObserver final:public execution::PlanningHeapObject{
    using Weak=cppgc::WeakMember<const NativeFixedInput>;
    struct GCArgs{std::tuple<Weak>fields;};friend struct c::NodeFactory<InputLifetimeObserver>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,c::PlanningBorrow<const NativeFixedInput> input){
        const auto member=access.member(input); // Same-heap checked before the official strong-to-weak conversion.
        return {std::tuple<Weak>(Weak(member))};
    }
public:
    InputLifetimeObserver(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
    bool alive()const{auto checked=local_self<InputLifetimeObserver>();(void)checked;return bool(fields_.get<0>());}
private:c::PlanningFields<Weak>fields_;
};
using Count=c::PlanningBorrow<const Counter>;
using CountCaptures=std::tuple<Count>;
NativeFixedSplitProvider fixed_split(c::PlanningOwnerAccess &access,Count count){
    return NativeFixedSplitProvider::make(access,CountCaptures(count),
        [](c::PlanningOwnerAccess &,const CountCaptures &captures,p::SourcePartitionDomain domain){
            ++std::get<0>(captures)->value();return p::fixed_source_domain_partitions(domain);
        });
}
c::PlanningBorrow<const NativeFixedInputPartition> fixed_partition(const c::InputPartition::Ptr &partition) {
    auto result = cast<const NativeFixedInputPartition>(partition);
    check(bool(result), "fixed batch did not publish its typed native partition"); return result;
}
c::PlanningBorrow<const v::BatchScanExec> physical_scan(const c::PlanningBorrow<const NativeQueryTable> &table) {
    auto scan = table->new_scan_builder(c::CaseInsensitiveStringMap())->build();
    execution::SparkPlan::Attributes output;
    const auto schema=scan->read_schema();
    for (const auto &field : schema.fields)
        output.push_back(make<c::AttributeReference>(field.name, field.data_type, field.nullable, field.metadata));
    return make<v::BatchScanExec>(std::move(output), scan, execution::SparkPlan::Expressions{},
        std::optional<c::SortOrder::Ordering>{}, table);
}
TableDefinition synthetic_table() {
    TableDefinition table({"never-opened.parquet"}, {{23,"key",{},false}, {71,"optional",{LogicalTypeId::Varchar},true}});
    table.snapshot = SourceSnapshot{"uuid", 3, "hdfs://nn/metadata-3.json", 42};
    return table;
}
class FixedReplacementWriter final : public c::connector::WriteBuilder {
    using Scan = cppgc::Member<const c::Scan>;
    using GCArgs = Scan;
    friend struct c::NodeFactory<FixedReplacementWriter>;
    static Scan prepare(c::PlanningOwnerAccess &access, c::Scan::Ptr scan) { return access.member(scan); }
public:
    FixedReplacementWriter(c::PlanningOwnerAccess &access, Scan &&scan) noexcept
        : WriteBuilder(access), scan_(std::move(scan)) {}
    c::Scan::Ptr scan() const { return c::CurrentAccess::get().local(scan_); }
    c::connector::Write::Ptr build() const override;
    void Trace(cppgc::Visitor *visitor) const override { visitor->Trace(scan_); }
private:
    const Scan scan_;
};
class FixedReplacementWrite final : public c::connector::Write {
    using Scan = cppgc::Member<const c::Scan>;
    using GCArgs = Scan;
    friend struct c::NodeFactory<FixedReplacementWrite>;
    static Scan prepare(c::PlanningOwnerAccess &access, c::Scan::Ptr scan) { return access.member(scan); }
public:
    FixedReplacementWrite(c::PlanningOwnerAccess &access, Scan &&scan) noexcept
        : Write(access), scan_(std::move(scan)) {}
    c::Scan::Ptr scan() const { return c::CurrentAccess::get().local(scan_); }
    void Trace(cppgc::Visitor *visitor) const override { visitor->Trace(scan_); }
private:
    const Scan scan_;
};
c::connector::Write::Ptr FixedReplacementWriter::build() const {
    return make<FixedReplacementWrite>(scan());
}
class FixedDeltaOperation final : public c::connector::SupportsDelta {
    struct GCArgs {};
    friend struct c::NodeFactory<FixedDeltaOperation>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    FixedDeltaOperation(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : SupportsDelta(access) {}
    Command command() const override { return Command::UPDATE; }
    c::PlanningBorrow<const c::ScanBuilder> new_scan_builder(const c::CaseInsensitiveStringMap &) const override {
        throw std::logic_error("delta scan should not use the group replacement source");
    }
    c::connector::DeltaWriteBuilder::Ptr new_delta_write_builder(c::connector::LogicalWriteInfo::Ptr) const override {
        throw std::logic_error("fixed scan fixture has no delta writer");
    }
    References row_id() const override { return {}; }
};
void fixed_replacement_scan(c::PlanningOwnerAccess &access) {
    const auto actual = synthetic_table();
    const auto relation = descriptor(actual);
    const auto read = make_native_fixed_read_builder(access, {{"orders", actual}});
    const auto write = FixedGroupWriteBuilder::make(access, std::tuple<>(),
        [](c::PlanningOwnerAccess &access, const std::tuple<> &, const BoundRelation &source,
                c::connector::RowLevelOperation::Command command, c::Scan::Ptr scan,
                c::PlanningBorrow<const NativeFixedInput> input,
                c::connector::LogicalWriteInfo::Ptr info) -> c::connector::WriteBuilder::Ptr {
            check(source.table == "orders" && source.definition.snapshot &&
                source.definition.snapshot->snapshot_id == 42 && !info->query_id().empty() &&
                info->schema().fields.size() == source.definition.schema.size(),
                "fixed group writer lost its write information or fixed snapshot");
            if (input)
                check(command == c::connector::RowLevelOperation::Command::UPDATE && scan &&
                    input->table_name() == "orders" &&
                    input->definition().files == std::vector<std::filesystem::path>{"never-opened.parquet"},
                    "fixed group writer lost its exact replacement files");
            else
                check(!scan, "eliminated target scan must not carry a file inventory");
            return c::NodeFactory<FixedReplacementWriter>::make(access, scan);
        });
    const auto builder = make_fixed_group_operation_builder(access, read, write);
    const auto plain = make<NativeQueryTable>(relation, read);
    check(!cast<const c::SupportsRowLevelOperations>(plain), "ordinary fixed scan advertised row operations");
    auto unpinned = relation;
    unpinned.definition.snapshot.reset();
    rejects([&] { make<NativeRowLevelQueryTable>(unpinned, read, builder); }, "pinned source");
    const auto target = make<NativeRowLevelQueryTable>(relation, read, builder);
    const auto info = make<c::connector::RowLevelOperationInfoImpl>(
        c::connector::RowLevelOperation::Command::UPDATE, c::CaseInsensitiveStringMap{});
    const auto operation = target->new_row_level_operation_builder(info)->build();
    const auto wrapped = make<c::connector::RowLevelOperationTable>(target, operation);
    const auto source = native_scan_source(wrapped);
    check(source && access.same_identity(source, target), "replacement scan lost the original fixed source");
    const auto write_info = make<c::connector::LogicalWriteInfoImpl>("replace-1", target->schema(),
        c::CaseInsensitiveStringMap{});
    rejects([&] { wrapped->new_write_builder(write_info); }, "configured scan");
    const auto scan_builder = wrapped->new_scan_builder(info->options());
    rejects([&] { wrapped->new_write_builder(write_info); }, "configured scan");
    const auto scan = scan_builder->build();
    check(scan_builder->build() == scan, "fixed group scan was rebuilt after its first configuration");
    validate_native_fixed_scan(*scan, source->relation());
    const auto writer = cast<const FixedReplacementWriter>(wrapped->new_write_builder(write_info));
    check(writer && writer->scan() == scan, "group writer did not receive the actual configured scan");
    auto stale = relation;
    stale.definition.snapshot->snapshot_id += 1;
    source_error([&] { validate_native_fixed_scan(*scan, stale); }, "stale_source_snapshot");
    const auto delta = make<c::connector::RowLevelOperationTable>(target, make<FixedDeltaOperation>());
    check(!native_scan_source(delta), "delta wrapper passed group replacement scan admission");

    const auto key = make<c::AttributeReference>("key", duckdb::LogicalType::BIGINT, false);
    const auto optional = make<c::AttributeReference>("optional", duckdb::LogicalType::VARCHAR, true);
    const auto input = make<c::DataSourceRelation>(target, c::LogicalPlan::Attributes{key, optional});
    const auto assignment = make<c::Assignment>(key, make<c::Literal>(duckdb::Value::BIGINT(9)));
    const auto keep_optional = make<c::Assignment>(optional, optional);
    const auto update = make<c::UpdateTable>(input, c::MergeAction::Assignments{assignment, keep_optional},
        std::optional<c::Expression::Ptr>{c::Literal::true_literal()});
    const auto replace = cast<const c::ReplaceData>(make<c::RewriteUpdateTable>()->apply(update));
    check(replace && !replace->write(), "aligned UPDATE did not produce unconfigured ReplaceData");
    const auto local = make<c::LocalRelation>(replace->query()->output());
    const auto without_scan = cast<const c::ReplaceData>(
        make<v::WritePreparation>()->apply(replace->with_new_query(local)));
    check(bool(without_scan), "WritePreparation lost the empty replacement command");
    check(!without_scan->write() && without_scan->query() == local,
        "file-only preparation leaves the replacement query unconfigured");

    const auto merge_info = make<c::connector::RowLevelOperationInfoImpl>(
        c::connector::RowLevelOperation::Command::MERGE, c::CaseInsensitiveStringMap{});
    const auto merge_operation = target->new_row_level_operation_builder(merge_info)->build();
    const auto merge_table = make<c::connector::RowLevelOperationTable>(target, merge_operation);
    const auto merge_relation = make<c::DataSourceRelation>(merge_table, input->output());
    const auto slots = replace->query()->output();
    const auto inserted = make<c::Project>(c::Project::ProjectList{
        make<c::Alias>(make<c::Literal>(duckdb::Value::INTEGER(c::RowDeltaUtils::WRITE_OPERATION)),
            slots.at(0)->name(), slots.at(0)->expr_id()),
        make<c::Alias>(make<c::Literal>(duckdb::Value::BIGINT(9)),
            slots.at(1)->name(), slots.at(1)->expr_id()),
        make<c::Alias>(make<c::Literal>(duckdb::Value(duckdb::LogicalType::VARCHAR)),
            slots.at(2)->name(), slots.at(2)->expr_id())}, make<c::OneRowRelation>());
    const auto merge = cast<const c::ReplaceData>(replace->with_new_table(merge_relation));
    const auto insert_only = merge->with_new_query(inserted);
    const auto planned_insert = cast<const c::ReplaceData>(make<v::WritePreparation>()->apply(insert_only));
    check(planned_insert && !planned_insert->write() && planned_insert->query() == inserted &&
        planned_insert->operation()->command() == c::connector::RowLevelOperation::Command::MERGE,
        "scan-free MERGE lost its nonempty insertion query");
    const auto prepared = make<v::GroupBasedRowLevelOperationScanPlanning>()->apply(replace);
    const auto planned = cast<const c::ReplaceData>(make<v::WritePreparation>()->apply(prepared));
    check(bool(planned), "WritePreparation lost the fixed replacement command");
    const auto planned_scan = cast<const c::DataSourceScanRelation>(planned->query()->children()[0]);
    check(!planned->write() && planned_scan && planned == prepared,
        "file-only preparation preserves the group scan without constructing a connector write");
}
void real_catalog_and_lifetimes() {
    Temporary temporary;execution::PlanningHeapHost host;
    execution::PlanningRoot<const NativeFixedInput> input_root;
    execution::PlanningRoot<const InputLifetimeObserver> observer_root;
    const auto first = temporary.path / "first.parquet", second = temporary.path / "second.parquet";
    auto retained_root=host.export_root([&](c::PlanningOwnerAccess &access){
        TableDefinition actual;
        {
            DuckDBExecutor metadata((temporary.path / "metadata-spill").string());
            for (const auto &file : {first, second})
                metadata.query("COPY (SELECT i AS key, CASE WHEN i%3=0 THEN NULL ELSE i::VARCHAR END AS optional FROM range(5000) t(i)) TO " +
                    sql_string(file.string()) + " (FORMAT PARQUET, ROW_GROUP_SIZE 2048)");
            actual = discover_parquet_table({first, second, first});
        }
        actual.snapshot = SourceSnapshot{"uuid", 3, "hdfs://nn/metadata-3.json", 42};
        const auto relation = descriptor(actual);
        auto calls=make<Counter>();
        auto split=NativeFixedSplitProvider::make(access,CountCaptures(calls),
            [](c::PlanningOwnerAccess &,const CountCaptures &captures,p::SourcePartitionDomain domain){
                ++std::get<0>(captures)->value();return p::parquet_source_domain_partitions(domain,1);
            });
        TableCatalog original{{"orders", actual}};
        auto provider = make_native_fixed_read_builder(access,original, split);
        auto table = make<NativeQueryTable>(relation, provider);
        check(table->capabilities().count(c::TableCapability::BATCH_READ) == 1, "real provider did not install batch capability");
        auto one = table->new_scan_builder(c::CaseInsensitiveStringMap({{"PaTh","ignored://override"}}));
        auto two = table->new_scan_builder(c::CaseInsensitiveStringMap());
        check(one != two, "duplicate occurrences reused a builder");
        original.clear(); actual.files.clear(); actual.schema.clear();
        // A fixed metadata provider must neither hold a connection nor open files.
        // Remove the original files after the real footer facts have been pinned.
        std::filesystem::remove_all(temporary.path);
        auto scan_one = one->build(), scan_two = two->build();
        check(scan_one != scan_two && calls->value() == 0, "scan build selected partitions or merged occurrences");
        const auto schema = scan_one->read_schema();
        check(schema.fields.size() == 2 && schema.fields[0].name == "key" && schema.fields[0].data_type == duckdb::LogicalType::BIGINT &&
            schema.fields[1].name == "optional" && schema.fields[1].data_type == duckdb::LogicalType::VARCHAR && schema.fields[1].nullable,
            "fixed scan changed typed output metadata");
        auto batch = scan_one->to_batch();
        check(batch == scan_one->to_batch() && calls->value() == 0, "to_batch changed identity or split eagerly");
        auto partitions = batch->plan_input_partitions();
        auto retained = fixed_partition(partitions.front());
        auto owner = retained->input();
        check(owner->table_name() == "orders" && owner->definition().files.size() == 3 && owner->ranges().size() == 3 &&
            owner->ranges()[0].location == owner->ranges()[2].location && owner->definition().snapshot->snapshot_id == 42 &&
            owner->definition().schema[0].id == relation.definition.schema[0].id,
            "fixed input lost original catalog facts, field IDs or repeated occurrences");
        p::validate_source_domain_partitions({owner->ranges(), false}, [&] {
            std::vector<p::PhysicalSourcePartition> result;
            for (const auto &part : partitions) {
                auto typed = fixed_partition(part);
                check(typed->input() == owner && typed->preferred_locations().empty(), "partitions lost shared input ownership");
                result.push_back(typed->partition());
            }
            return result;
        }());
        check(partitions.size() == owner->ranges()[0].row_groups.size() * 3 && partitions.size() >= 6 && calls->value() == 1,
            "real two-file/repeated-occurrence row-group split differs from fixed policy");
        auto other = scan_two->to_batch()->plan_input_partitions();
        check(other.front() != partitions.front() && calls->value() == 2, "duplicate occurrence incorrectly reused a Batch partition attempt");
        observer_root=access.export_root(make<InputLifetimeObserver>(owner));
        return retained;
    });
    host.collect();
    host.invoke([&](c::PlanningOwnerAccess &access){
        auto retained=access.borrow(retained_root);
        check(access.borrow(observer_root)->alive() && retained->input()->definition().files.front()==first,
            "InputPartition did not retain its immutable fixed input after provider/Scan release");
        input_root=access.export_root(retained->input());
    });
    retained_root.reset();host.collect();
    host.invoke([&](c::PlanningOwnerAccess &access){
        check(access.borrow(observer_root)->alive() && access.borrow(input_root)->definition().files.front()==first,
            "explicit input owner unexpectedly lost its lifetime");
    });
    input_root.reset();host.collect();
    host.invoke([&](c::PlanningOwnerAccess &access){
        check(!access.borrow(observer_root)->alive(),"released input left an unowned fixed descriptor alive");
    });
    observer_root.reset();host.collect();host.close();
    temporary.success = true;
}
c::PlanningBorrow<const c::DataSourceScanRelation> statistics_scan(TableDefinition actual, Count splits = {}, FixedCostCatalog costs = {}) {
    auto access=c::CurrentAccess::get();if(!splits)splits=make<Counter>();
    auto relation=descriptor(actual);
    auto provider = make_native_fixed_read_builder(access, {{"orders", actual}}, fixed_split(access, splits),
        false, {}, std::move(costs));
    auto table=make<NativeQueryTable>(relation,provider);
    auto scan=table->new_scan_builder(c::CaseInsensitiveStringMap())->build();
    auto logical=c::DataSourceRelation::create(access,table);
    return make<c::DataSourceScanRelation>(logical,scan,logical->output());
}
FixedColumnCosts key_costs(const TableDefinition &source) {
    FixedColumnCosts costs{*source.snapshot, *source.selected_file_rows, {}, {}};
    for (const auto &path : source.files) costs.files.push_back(path.string());
    const auto &key = source.schema.front();
    NdvIdentity id{costs.snapshot.table_id, costs.snapshot.metadata_uri, "whole-table",
                   key.id, {LogicalTypeId::BigInt}, "approx_count_distinct", duckdb::DuckDB::LibraryVersion()};
    costs.columns.emplace(key.id, FixedColumnCosts::Counts{{id, 9}, 4});
    return costs;
}

struct ScanTraceScope {
    int previous;
    explicit ScanTraceScope(bool enabled) : previous(lemo_query_trace_exchange(enabled)) {}
    ~ScanTraceScope() { lemo_query_trace_exchange(previous); }
};

// Drain outside the planning owner, including on assertion failure.
struct ScanLog {
    std::ostringstream output;
    std::streambuf *previous;
    ScanLog() { drain_logging(); previous = std::clog.rdbuf(output.rdbuf()); }
    ~ScanLog() { drain_logging(); std::clog.rdbuf(previous); }
    std::vector<std::string> records() const {
        drain_logging();
        std::vector<std::string> result;
        std::istringstream lines(output.str());
        for (std::string line; std::getline(lines, line);)
            if (line.find(R"("event":"fixed_scan_statistics")") != line.npos) result.push_back(line);
        return result;
    }
};

TEST(FixedScan, OptionalStatisticsKeepEstimatesSeparateAndRejectStaleCoverage) {
    auto table = synthetic_table();
    const auto missing = fixed_statistics(table);
    EXPECT_FALSE(missing.summary.rows);
    EXPECT_FALSE(missing.summary.stored_bytes);
    EXPECT_FALSE(missing.summary.estimated_rows);
    EXPECT_FALSE(missing.facts);
    EXPECT_FALSE(missing.costs);
    table.selected_file_rows = 0;
    EXPECT_EQ(fixed_statistics(table).summary.estimated_rows, 0u);
    EXPECT_FALSE(fixed_statistics(table).summary.rows);
    table.selected_file_rows = 16;
    auto costs = key_costs(table);
    EXPECT_EQ(fixed_statistics(table, &costs).costs, &costs);
    ++costs.snapshot.catalog_revision;
    EXPECT_FALSE(fixed_statistics(table, &costs).costs);
    --costs.snapshot.catalog_revision;
    costs.files.push_back(costs.files.front());
    EXPECT_FALSE(fixed_statistics(table, &costs).costs);
    table.statistics = TableStatistics{0, 42};
    const auto exact = fixed_statistics(table, &costs);
    EXPECT_EQ(exact.summary.rows, 0u);
    EXPECT_EQ(exact.summary.stored_bytes, 42u);
    EXPECT_FALSE(exact.summary.estimated_rows);
    EXPECT_FALSE(exact.costs);
    ASSERT_TRUE(exact.facts);
    EXPECT_TRUE(exact.facts->columns.empty());
}

TEST(FixedScan, TraceManifestStatisticsAndRejectMismatchedCosts) {
    ScanLog log;
    execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        const auto splits = make<Counter>();
        auto table = synthetic_table();
        table.schema.front().type = {LogicalTypeId::BigInt};
        table.schema.front().nullable = true;
        table.selected_file_rows = 16;
        auto costs = key_costs(table);
        const auto scan = statistics_scan(table, splits, {{"orders", costs}});
        c::StatisticsOptions options;
        options.cbo_enabled = true;
        for (const bool enabled : {false, true}) {
            ScanTraceScope trace(enabled);
            const auto stats = scan->compute_stats(options);
            EXPECT_EQ(stats.row_count, c::BigInt(16));
            EXPECT_EQ(stats.size_in_bytes, c::BigInt(16 * c::EstimationUtils::get_size_per_row(scan->output())));
            const auto counts = stats.attribute_stats.get(*scan->output().front());
            ASSERT_TRUE(counts);
            EXPECT_EQ(counts->distinct_count, c::BigInt(9));
            EXPECT_EQ(counts->null_count, c::BigInt(4));
        }
        ScanTraceScope trace(true);
        ++costs.snapshot.catalog_revision;
        const auto rejected = statistics_scan(table, splits, {{"orders", costs}})->compute_stats(options);
        EXPECT_EQ(rejected.row_count, c::BigInt(16));
        EXPECT_EQ(rejected.attribute_stats.size(), 0u);
        EXPECT_EQ(splits->value(), 0u);
    });
    const auto records = log.records();
    ASSERT_EQ(records.size(), 2u);
    for (const auto fragment : {R"("source":"orders")", R"("rows":16,)", R"("rows_source":"selected-file-rows")",
            R"("bytes_source":"rows-times-read-width")", R"("columns_source":"whole-table-costs")",
            R"("null_count_columns":1)", R"("min_max_columns":0)", R"("ndv_columns":1)"})
        EXPECT_NE(records[0].find(fragment), std::string::npos) << records[0];
    EXPECT_EQ(records[0].find("column_reason"), std::string::npos);
    EXPECT_NE(records[1].find(R"("column_reason":"cost-input-mismatch")"), std::string::npos);
    EXPECT_NE(records[1].find(R"("ndv_columns":0)"), std::string::npos);
}

TEST(FixedScan, TraceOnlyAcceptedTableFacts) {
    ScanLog log;
    execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        ScanTraceScope trace(true);
        auto table = synthetic_table();
        table.schema.front().type = {LogicalTypeId::BigInt};
        table.statistics = TableStatistics{5, 98765};
        auto &column = table.statistics->columns[23];
        column.type = table.schema.front().type;
        column.null_count = 0;
        column.minimum = 51234;
        column.maximum = 51237;
        column.distinct_count = 5; // Four possible values. Reject only this metric.
        column.ndv_evidence = column.null_evidence = column.range_evidence =
            {StatisticsOrigin::FullScan, StatisticsUnavailable::None};
        c::StatisticsOptions options;
        options.default_size_in_bytes = 321;
        const auto scan = statistics_scan(table);
        const auto stats = scan->compute_stats(options);
        EXPECT_EQ(stats.row_count, c::BigInt(5));
        EXPECT_EQ(stats.size_in_bytes, c::BigInt(321));
        const auto counts = stats.attribute_stats.get(*scan->output().front());
        ASSERT_TRUE(counts);
        EXPECT_FALSE(counts->distinct_count);
        EXPECT_EQ(counts->null_count, c::BigInt(0));
        EXPECT_TRUE(counts->has_min_max_stats());
    });
    const auto records = log.records();
    ASSERT_EQ(records.size(), 1u);
    for (const auto fragment : {R"("rows_source":"table-statistics")", R"("bytes_source":"default")",
            R"("bytes_reason":"no-logical-size")", R"("column_reason":"invalid-metadata")",
            R"("null_count_columns":1)", R"("min_max_columns":1)", R"("ndv_columns":0)"})
        EXPECT_NE(records[0].find(fragment), std::string::npos) << records[0];
    for (const auto fragment : {"logical_bytes", ":98765", ":51234", ":51237", "never-opened.parquet"})
        EXPECT_EQ(records[0].find(fragment), std::string::npos);
}

TEST(FixedScan, TraceMissingFooterNdvAlongsideUsableCountsAndRange) {
    ScanLog log;
    execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        ScanTraceScope trace(true);
        auto table = synthetic_table();
        table.schema.front().type = {LogicalTypeId::BigInt};
        table.statistics = TableStatistics{5, 100};
        auto &key = table.statistics->columns[23];
        key.type = table.schema.front().type;
        key.null_count = 0;
        key.minimum = 1;
        key.maximum = 4;
        key.null_evidence = key.range_evidence = {StatisticsOrigin::ParquetFooter, StatisticsUnavailable::None};
        key.ndv_evidence = {StatisticsOrigin::ParquetFooter, StatisticsUnavailable::RequiresScan};
        const auto scan = statistics_scan(table);
        const auto stats = scan->compute_stats(c::StatisticsOptions{});
        const auto counts = stats.attribute_stats.get(*scan->output().front());
        ASSERT_TRUE(counts);
        EXPECT_FALSE(counts->distinct_count);
        EXPECT_EQ(counts->null_count, c::BigInt(0));
        EXPECT_TRUE(counts->has_min_max_stats());
        // A later invalid value must take precedence over the missing NDV.
        auto &other = table.statistics->columns[71];
        other.type = table.schema.back().type;
        other.null_count = 6;
        other.null_evidence = key.null_evidence;
        EXPECT_EQ(statistics_scan(table)->compute_stats(c::StatisticsOptions{}).attribute_stats.size(), 1u);
    });
    const auto records = log.records();
    ASSERT_EQ(records.size(), 2u);
    for (const auto fragment : {R"("column_metric":"ndv")", R"("column_reason":"requires-scan")",
            R"("null_count_columns":1)", R"("min_max_columns":1)", R"("ndv_columns":0)"})
        EXPECT_NE(records[0].find(fragment), std::string::npos) << records[0];
    EXPECT_NE(records[1].find(R"("column_metric":"null-count")"), std::string::npos);
    EXPECT_NE(records[1].find(R"("column_reason":"invalid-null-count")"), std::string::npos);
}

TEST(FixedScan, TraceDistinguishesZeroUnknownAndOverflow) {
    ScanLog log;
    execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        ScanTraceScope trace(true);
        auto table = synthetic_table();
        c::StatisticsOptions options;
        options.default_size_in_bytes = 321;
        EXPECT_FALSE(statistics_scan(table)->compute_stats(options).row_count);
        table.selected_file_rows = 0;
        EXPECT_EQ(statistics_scan(table)->compute_stats(options).size_in_bytes, c::BigInt(0));
        table.selected_file_rows = INT64_MAX;
        const auto overflow = statistics_scan(table)->compute_stats(options);
        EXPECT_EQ(overflow.row_count, c::BigInt(INT64_MAX));
        EXPECT_EQ(overflow.size_in_bytes, c::BigInt(321));
        table.selected_file_rows = UINT64_MAX;
        EXPECT_FALSE(statistics_scan(table)->compute_stats(options).row_count);
    });
    const auto records = log.records();
    ASSERT_EQ(records.size(), 4u);
    EXPECT_NE(records[0].find(R"("rows_reason":"missing-file-rows")"), std::string::npos);
    EXPECT_EQ(records[0].find(R"("rows":)"), std::string::npos);
    EXPECT_NE(records[1].find(R"("rows":0,)"), std::string::npos);
    EXPECT_NE(records[1].find(R"("logical_bytes":0,)"), std::string::npos);
    EXPECT_NE(records[2].find(R"("bytes_reason":"size-overflow")"), std::string::npos);
    EXPECT_EQ(records[2].find("logical_bytes"), std::string::npos);
    EXPECT_NE(records[3].find(R"("rows_reason":"row-count-overflow")"), std::string::npos);
}

TEST(FixedScan, BindWholeTableCostsOnlyToMatchingInputs) {
    execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        auto table = synthetic_table();
        table.schema.front().type = {LogicalTypeId::BigInt};
        table.schema.front().nullable = true;
        table.selected_file_rows = 16;
        const auto costs = key_costs(table);
        c::StatisticsOptions options;
        options.cbo_enabled = true;
        const auto scan = statistics_scan(table, {}, {{"orders", costs}});
        const auto stats = scan->stats(options);
        const auto attr = scan->output().front();
        const auto counts = stats.attribute_stats.get(*attr);
        ASSERT_TRUE(counts);
        EXPECT_EQ(counts->distinct_count, c::BigInt(9));
        EXPECT_EQ(counts->null_count, c::BigInt(4));
        EXPECT_FALSE(counts->min);
        EXPECT_FALSE(counts->max);
        const auto unknown = [&](FixedColumnCosts changed) {
            const auto result = statistics_scan(table, {}, {{"orders", changed}})->stats(options);
            EXPECT_EQ(result.row_count, c::BigInt(16));
            EXPECT_EQ(result.attribute_stats.size(), 0u);
        };
        auto other = costs;
        ++other.snapshot.catalog_revision;
        unknown(other);
        other = costs;
        other.files.push_back(other.files.front());
        unknown(other);
        other = costs;
        other.columns.at(23).ndv.identity.version += "-stale";
        unknown(other);
        other = costs;
        other.columns.at(23).ndv.value = 13;
        unknown(other);
        other.columns.at(23).ndv.value = 0;
        other.columns.at(23).nulls = 16;
        unknown(other);
        table.statistics = TableStatistics{16, 0};
        auto &column = table.statistics->columns[23];
        column.type = {LogicalTypeId::BigInt};
        column.distinct_count = 5;
        column.null_count = 3;
        column.ndv_evidence = column.null_evidence = {StatisticsOrigin::FullScan, StatisticsUnavailable::None};
        const auto exact = statistics_scan(table, {}, {{"orders", costs}});
        const auto exact_stats = exact->stats(options);
        const auto facts = exact_stats.attribute_stats.get(*exact->output().front());
        ASSERT_TRUE(facts);
        EXPECT_EQ(facts->distinct_count, c::BigInt(5));
        EXPECT_EQ(facts->null_count, c::BigInt(3));
    });
}

TEST(FixedScan, ManifestCostsRetainReadWidthAndMergeOnlyCompatibleNdv) {
    ScanLog log;
    execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        ScanTraceScope trace(true);
        auto table = synthetic_table();
        table.schema.front().type = {LogicalTypeId::BigInt};
        table.schema.front().nullable = true;
        table.selected_file_rows = 16;
        auto costs = key_costs(table);
        costs.manifest = {{23, {LogicalTypeId::BigInt}, 4, -3, 12}, {71, {LogicalTypeId::Varchar}, 0, {}, {}}};
        c::StatisticsOptions options;
        options.cbo_enabled = true;
        const auto compute = [&] {
            const auto scan = statistics_scan(table, {}, {{"orders", costs}});
            return scan->compute_stats(options);
        };
        const auto scan = statistics_scan(table, {}, {{"orders", costs}});
        const auto stats = scan->compute_stats(options);
        EXPECT_EQ(stats.row_count, c::BigInt(16));
        EXPECT_EQ(stats.size_in_bytes, c::BigInt(16 * c::EstimationUtils::get_size_per_row(scan->output())));
        const auto key = stats.attribute_stats.get(*scan->output().front());
        ASSERT_TRUE(key);
        EXPECT_EQ(key->distinct_count, c::BigInt(9));
        EXPECT_EQ(key->null_count, c::BigInt(4));
        EXPECT_EQ(key->min, duckdb::Value::BIGINT(-3));
        EXPECT_EQ(key->max, duckdb::Value::BIGINT(12));
        const auto text = stats.attribute_stats.get(*scan->output().back());
        ASSERT_TRUE(text);
        EXPECT_EQ(text->null_count, c::BigInt(0));
        EXPECT_FALSE(text->distinct_count);
        costs.columns.at(23).nulls = 3;
        const auto conflict = statistics_scan(table, {}, {{"orders", costs}});
        const auto counts = conflict->compute_stats(options).attribute_stats.get(*conflict->output().front());
        ASSERT_TRUE(counts);
        EXPECT_FALSE(counts->distinct_count);
        EXPECT_EQ(counts->null_count, c::BigInt(4));
        costs.columns.clear();
        EXPECT_EQ(compute().attribute_stats.size(), 2u);
        costs.files.push_back(costs.files.front());
        EXPECT_EQ(compute().attribute_stats.size(), 0u);
    });
    const auto records = log.records();
    ASSERT_EQ(records.size(), 4u);
    EXPECT_NE(records[0].find(R"("columns_source":"manifest-and-ndv")"), std::string::npos);
    EXPECT_NE(records[1].find(R"("column_reason":"conflicting-null-counts")"), std::string::npos);
    EXPECT_NE(records[2].find(R"("columns_source":"manifest")"), std::string::npos);
    EXPECT_NE(records[3].find(R"("column_reason":"cost-input-mismatch")"), std::string::npos);
}

TEST(FixedScan, NullFilteredManifestStringsKeepUnknownNdvThroughFullOuterJoin) {
    execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        auto table = synthetic_table();
        table.selected_file_rows = 5;
        FixedColumnCosts input{*table.snapshot, 5, {"never-opened.parquet"}, {}};
        input.manifest = {{71, {LogicalTypeId::Varchar}, 2, {}, {}}};
        const auto filtered = [&] {
            const auto scan = statistics_scan(table, {}, {{"orders", input}});
            return make<c::Filter>(make<c::IsNull>(scan->output().back()), scan);
        };
        const auto left = filtered(), right = filtered();
        c::StatisticsOptions options;
        options.cbo_enabled = true;
        const auto stats = left->stats(options);
        ASSERT_EQ(stats.row_count, c::BigInt(2));
        const auto key = stats.attribute_stats.get(*left->output().back());
        ASSERT_TRUE(key);
        EXPECT_FALSE(key->distinct_count);
        duckdb::DuckDB database(nullptr);
        duckdb::Connection connection(database);
        CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
        const auto condition = compiler.bind_equality(make<c::EqualTo>(left->output().back(), right->output().back()));
        const auto join = make<c::Join>(left, right, make<c::FullOuter>(), condition, c::JoinHint::NONE);
        EXPECT_EQ(join->stats(options).row_count, c::BigInt(4));
    });
}

TEST(FixedScan, EstimateJoinAndFiltersWithCountsButNoRange) {
    execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        auto table = synthetic_table();
        table.schema.front().type = {LogicalTypeId::BigInt};
        table.schema.front().nullable = true;
        table.selected_file_rows = 16;
        FixedCostCatalog costs{{"orders", key_costs(table)}};
        const auto left = statistics_scan(table, {}, costs);
        const auto right = statistics_scan(table, {}, costs);
        const auto key = left->output().front();
        duckdb::DuckDB database(nullptr);
        duckdb::Connection connection(database);
        CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
        c::StatisticsOptions options;
        options.cbo_enabled = true;
        const auto estimate_join = [&](const c::LogicalPlan::Ptr &other) {
            auto condition = compiler.bind_equality(make<c::EqualTo>(key, other->output().front()));
            return make<c::Join>(left, other, make<c::Inner>(), condition, c::JoinHint::NONE)->stats(options);
        };
        const auto joined = estimate_join(right);
        EXPECT_EQ(joined.row_count, c::BigInt(29)); // ceil(16 * 16 / 9)
        const auto counts = joined.attribute_stats.get(*key);
        ASSERT_TRUE(counts);
        EXPECT_EQ(counts->distinct_count, c::BigInt(9));
        EXPECT_EQ(counts->null_count, c::BigInt(0));
        EXPECT_FALSE(counts->min);
        EXPECT_FALSE(counts->max);

        const auto one = make<c::Literal>(duckdb::Value::BIGINT(1));
        const auto two = make<c::Literal>(duckdb::Value::BIGINT(2));
        const auto equal = compiler.bind_equality(make<c::EqualTo>(key, one));
        EXPECT_EQ(make<c::Filter>(equal, left)->stats(options).row_count, c::BigInt(2));
        const auto in = compiler.bind_in(make<c::In>(key, c::Expression::Children{one, two, one}));
        EXPECT_EQ(make<c::Filter>(in, left)->stats(options).row_count, c::BigInt(4));
        const auto other_key = right->output().front();
        const auto match = compiler.bind_equality(make<c::EqualTo>(other_key, two));
        EXPECT_EQ(estimate_join(make<c::Filter>(match, right)).row_count, c::BigInt(4));
        EXPECT_EQ(estimate_join(make<c::Filter>(make<c::IsNull>(other_key), right)).row_count, c::BigInt(0));
    });
}

void fixed_statistics_and_cbo() {
    auto access=c::CurrentAccess::get();
    auto actual = synthetic_table();
    TableStatistics facts; facts.rows = 41; facts.data_bytes = 987654;
    actual.statistics = facts;
    auto splits=make<Counter>();
    auto scan = statistics_scan(actual, splits);
    // The actual native Scan reports its fixed whole-source snapshot, not the
    // caller's subsequently mutated catalog or a partition's local row count.
    actual.statistics->rows = 999;
    const auto *reporter=dynamic_cast<const c::SupportsReportStatistics *>(&*scan->scan());
    check(reporter && reporter->estimate_statistics().num_rows == std::optional<int64_t>(41) &&
        !reporter->estimate_statistics().size_in_bytes && splits->value() == 0,
        "fixed reporter must retain immutable rows without reusing stored bytes or splitting");
    c::StatisticsOptions options; options.cbo_enabled = true; options.default_size_in_bytes = 321;
    auto stats = scan->stats(options);
    check(stats.row_count == std::optional<c::BigInt>(41) && stats.size_in_bytes == c::BigInt(321) &&
        stats.attribute_stats.size() == 0 && !stats.is_runtime, "fixed scan statistics must reach real Catalyst leaf");
    auto clone = cast<const c::DataSourceScanRelation>(scan->clone());
    check(clone && clone->scan() == scan->scan() && clone->output() == scan->output() &&
        clone->stats(options).row_count == std::optional<c::BigInt>(41), "fixed scan clone lost source/output statistics identity");
    auto changed_options = options; changed_options.default_size_in_bytes = 654;
    check(scan->stats(changed_options).size_in_bytes == c::BigInt(321), "fixed stats cache must keep first options");
    scan->invalidate_stats_cache();
    check(scan->stats(changed_options).size_in_bytes == c::BigInt(654), "fixed stats invalidation must refresh default bytes");
    for (unsigned variant = 0; variant < 5; ++variant) {
        auto source = synthetic_table(); source.statistics = facts;
        if (variant == 0) source.statistics.reset();
        if (variant == 1) source.statistics->rows_known = false;
        if (variant == 2) source.statistics->rows = uint64_t(std::numeric_limits<int64_t>::max()) + 1;
        if (variant == 3) source.statistics->rows = 0;
        if (variant == 4) source.statistics->rows = std::numeric_limits<int64_t>::max();
        const auto value = statistics_scan(source)->compute_stats(options);
        check(value.size_in_bytes == c::BigInt(321), "stored bytes must never become Catalyst logical bytes");
        if (variant < 3) check(!value.row_count, "missing/unknown/overflow rows must stay unknown");
        else check(value.row_count == std::optional<c::BigInt>(c::BigInt(source.statistics->rows)),
            "zero and maximum representable rows must retain exact values");
    }
    // Compare with the LP's physical widths, including variable-width heap metadata.
    const auto width = c::EstimationUtils::get_size_per_row(scan->output());
    auto pinned = synthetic_table();
    for (const uint64_t rows : {uint64_t(0), uint64_t(41), uint64_t(INT64_MAX), UINT64_MAX}) {
        pinned.selected_file_rows = rows;
        const auto estimated = statistics_scan(pinned, splits)->compute_stats(options);
        check(estimated.size_in_bytes == (rows <= 41 ? c::BigInt(width * rows) : c::BigInt(321)),
            "manifest estimates must use read widths and fall back on overflow");
        check(rows <= uint64_t(INT64_MAX) ? estimated.row_count == c::BigInt(rows) : !estimated.row_count,
            "file counts must stay in the signed statistics domain");
    }
    auto left_source = synthetic_table(); left_source.statistics = facts;
    auto middle_source = left_source; middle_source.statistics->rows = 3;
    auto right_source = left_source; right_source.statistics->rows = 7;
    auto left = statistics_scan(left_source), middle = statistics_scan(middle_source), right = statistics_scan(right_source);
    duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
    CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
    auto first_condition = compiler.bind_equality(make<c::EqualTo>(left->output()[0], middle->output()[0]));
    auto second_condition = compiler.bind_equality(make<c::EqualTo>(middle->output()[0], right->output()[0]));
    auto inner = make<c::Join>(left, middle, make<c::Inner>(), first_condition, c::JoinHint::NONE);
    auto original = make<c::Join>(inner, right, make<c::Inner>(), second_condition, c::JoinHint::NONE);
    auto searches=make<Counter>();
    c::CostBasedJoinReorderOptions cbo; cbo.join_reorder_enabled = true; cbo.star_schema.statistics = options;
    cbo.debug_log=c::PlanningClosure<void(const std::string &)>::make(access,CountCaptures(searches),
        [](c::PlanningOwnerAccess &,const CountCaptures &captures,const std::string &){++std::get<0>(captures)->value();});
    auto optimized = make<c::CostBasedJoinReorder>(cbo)->apply(original);
    check(searches->value() == 1 && optimized->output() == original->output(),
        "three real fixed Scan LPs must enter original CBO search and preserve ordered output identity");
    unsigned leaves = 0, left_leaves = 0, middle_leaves = 0, right_leaves = 0;
    optimized->foreach([&](const c::LogicalPlan::Ptr &node) {
        if (auto leaf = cast<const c::DataSourceScanRelation>(node)) {
            ++leaves;
            left_leaves += leaf->scan() == left->scan();
            middle_leaves += leaf->scan() == middle->scan();
            right_leaves += leaf->scan() == right->scan();
            check(leaf->scan() == left->scan() || leaf->scan() == middle->scan() || leaf->scan() == right->scan(),
                "CBO must retain the actual fixed scan objects");
        }
    });
    check(leaves == 3 && left_leaves == 1 && middle_leaves == 1 && right_leaves == 1,
        "CBO must retain each of the three original fixed source occurrences exactly once");
    right_source.statistics->rows_known = false;
    auto unknown = statistics_scan(right_source);
    auto unknown_condition = compiler.bind_equality(make<c::EqualTo>(middle->output()[0], unknown->output()[0]));
    auto conservative = make<c::Join>(inner, unknown, make<c::Inner>(), unknown_condition, c::JoinHint::NONE);
    searches->value() = 0;
    auto unchanged = make<c::CostBasedJoinReorder>(cbo)->apply(conservative);
    check(searches->value() == 0 && unchanged->fast_equals(*conservative), "unknown real scan rows must conservatively disable CBO search");
    check(splits->value() == 0, "statistics and CBO must not materialize source partitions");
}
void fixed_validation() {
    auto access=c::CurrentAccess::get();
    const auto actual = synthetic_table(); const auto relation = descriptor(actual);
    auto calls=make<Counter>();
    auto split=fixed_split(access,calls);
    source_error([&] { make_native_fixed_read_builder(access,{})(relation, c::CaseInsensitiveStringMap()); }, "unresolved_source");
    for (unsigned field = 0; field < 4; ++field) {
        auto wrong = actual;
        if (field == 0) wrong.snapshot->table_id += "-other";
        if (field == 1) ++wrong.snapshot->catalog_revision;
        if (field == 2) wrong.snapshot->metadata_uri += ".other";
        if (field == 3) ++wrong.snapshot->snapshot_id;
        source_error([&] { make_native_fixed_read_builder(access,{{"orders", wrong}}, split)(relation, c::CaseInsensitiveStringMap()); }, "stale_source_snapshot");
    }
    auto wrong = actual; wrong.schema[0].id = 99;
    source_error([&] { make_native_fixed_read_builder(access,{{"orders", wrong}}, split)(relation, c::CaseInsensitiveStringMap()); }, "stale_source_signature");
    wrong = actual;
    std::swap(wrong.schema.at(0).id, wrong.schema.at(1).id);
    source_error([&] { make_native_fixed_read_builder(access,{{"orders", wrong}}, split)(relation, c::CaseInsensitiveStringMap()); }, "stale_source_signature");
    wrong = actual; wrong.snapshot.reset();
    source_error([&] { make_native_fixed_read_builder(access,{{"orders", wrong}}, split)(relation, c::CaseInsensitiveStringMap()); }, "stale_source_signature");
    wrong = actual; wrong.files.clear();
    source_error([&] { make_native_fixed_read_builder(access,{{"orders", wrong}}, split)(relation, c::CaseInsensitiveStringMap()); }, "unsupported_source");
    check(calls->value() == 0, "invalid snapshot/schema/source reached the split policy");
    rejects([&] { make_native_fixed_read_builder(access,{{"orders", actual}}, {}); }, "split provider");
    wrong = actual; wrong.empty_source = true;
    source_error([&] { make_native_fixed_read_builder(access,{{"orders", wrong}})(relation, c::CaseInsensitiveStringMap()); }, "unsupported_source");
    auto table = make<NativeQueryTable>(relation, make_native_fixed_read_builder(access,{{"orders", actual}},split));
    auto source = c::DataSourceRelation::create(access, table);
    auto sampled = make<c::Sample>(0.0,0.5,false,17,source);
    duckdb::DuckDB database;
    duckdb::Connection connection(database);
    validate_native_analyzer_read_plan(connection, sampled);
    validate_native_optimizer_read_plan(connection, sampled, c::OptimizerReadPhase::Before);
    auto prepared = make<c::DataSourceScanRelation>(source,
        table->new_scan_builder(c::CaseInsensitiveStringMap())->build(), source->output());
    auto prepared_sample = make<c::Sample>(0.0, 0.5, false, 17, prepared);
    validate_native_optimizer_read_plan(connection, prepared_sample, c::OptimizerReadPhase::After);
    rejects([&] { validate_native_optimizer_read_plan(connection, sampled, c::OptimizerReadPhase::After); },
        "unprepared DataSourceRelation");
    for (auto phase : {c::OptimizerReadPhase::Before, c::OptimizerReadPhase::After}) {
        auto input = phase == c::OptimizerReadPhase::Before ? c::LogicalPlan::Ptr(source) : c::LogicalPlan::Ptr(prepared);
        auto replacement = make<c::Sample>(0.0, 0.5, true, 17, input);
        rejects([&] { validate_native_optimizer_read_plan(connection, replacement, phase); },
            "native read Sample requires its qualified Bernoulli parameters");
    }
    check(calls->value() == 0, "Sample admission must not plan or read source partitions");
}
void fixed_pruned_read_domain() {
    auto actual = synthetic_table();
    actual.files = {"/fixed/kept.parquet", "/fixed/excluded.parquet", "/fixed/kept.parquet"};
    actual.object_uris.clear();
    const NativeFixedCatalogValue fixed({{"orders", actual}});
    const auto same_snapshot = [&](const TableDefinition &definition) {
        const auto &snapshot = *actual.snapshot;
        return definition.snapshot && definition.snapshot->table_id == snapshot.table_id &&
            definition.snapshot->catalog_revision == snapshot.catalog_revision &&
            definition.snapshot->metadata_uri == snapshot.metadata_uri &&
            definition.snapshot->snapshot_id == snapshot.snapshot_id;
    };
    auto selected = make<NativeFixedInput>(fixed, "orders", std::set<std::string>{"/fixed/excluded.parquet"});
    const auto domain = selected->read_domain();
    check(same_snapshot(selected->definition()) && selected->definition().files == actual.files &&
        !domain.empty && domain.ranges.size() == 2, "pruning must preserve the pinned identity and file multiplicity");
    const auto splits = p::fixed_source_domain_partitions(domain);
    p::validate_source_domain_partitions(domain, splits);
    for (const auto &split : splits) {
        const auto partition = make<NativeFixedInputPartition>(selected, split);
        const auto uris = native_fixed_uri_input(*partition, 0).resolve_locations([](const auto &value) { return value; });
        check(uris.locations == std::vector<std::string>{"file:///fixed/kept.parquet"} && !uris.empty,
            "native inputs must contain only the selected fixed file");
    }
    auto empty = make<NativeFixedInput>(fixed, "orders",
        std::set<std::string>{"/fixed/kept.parquet", "/fixed/excluded.parquet"});
    const auto empty_domain = empty->read_domain();
    const auto empty_splits = p::fixed_source_domain_partitions(empty_domain);
    p::validate_source_domain_partitions(empty_domain, empty_splits);
    check(empty_domain.empty && empty_splits.size() == 1 && empty_splits.front().slices.empty() &&
        !empty->definition().empty_source && same_snapshot(empty->definition()),
        "pruned empty domain must keep a typed empty slot and the original snapshot");
    rejects([&] { make<NativeFixedInput>(fixed, "orders", std::set<std::string>{"/fixed/foreign.parquet"}); },
        "location outside the pinned source");
}
class FixedPruningMembership final : public execution::InSubqueryRuntime {
    struct GCArgs {};
    friend struct c::NodeFactory<FixedPruningMembership>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    FixedPruningMembership(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : InSubqueryRuntime(access) {}
    execution::CollectedSubqueryResult::Ptr select_values(execution::CollectedSubqueryResult::Ptr rows,
            const duckdb::LogicalType &, bool) const override { return rows; }
    execution::SubqueryResultBroadcast::Ptr broadcast(execution::CollectedSubqueryResult::Ptr) const override { return {}; }
    c::PlanningBorrow<const c::InSet> make_in_set(c::Expression::Ptr key,
            execution::CollectedSubqueryResult::Ptr rows) const override {
        check(rows && rows->types().size() == 1 && rows->types()[0] == key->data_type(),
            "fixed pruning fixture requires completed keys of the scan column type");
        std::vector<duckdb::Value> keys;
        if (rows->row_count()) {
            native_local_relation_data(*rows->data())->for_each_chunk([&](const duckdb::DataChunk &batch) {
                for (duckdb::idx_t i = 0; i < batch.size(); ++i) keys.push_back(batch.GetValue(0, i));
            });
        }
        return make<c::InSet>(key, c::LiteralValueSet(std::move(keys)));
    }
};
void fixed_runtime_pruning(LogicalTypeId key_kind) {
    auto access = c::CurrentAccess::get();
    auto actual = synthetic_table();
    actual.files = {"/fixed/one.parquet", "/fixed/two.parquet", "/fixed/unknown.parquet"};
    actual.selected_file_rows = 100;
    actual.schema.front().type = {key_kind};
    actual.schema.push_back({72, "business_id", {key_kind}, false});
    const auto *field = &actual.schema.front();
    const auto relation = descriptor(actual);
    NativeFixedPartitionCatalog values{{"orders", {field->id, *actual.snapshot,
        {{"file:///fixed/one.parquet", 1}, {"file:///fixed/two.parquet", 2}}}}};
    auto split = fixed_split(access, make<Counter>());
    auto build = make_native_fixed_read_builder(access, {{"orders", actual}}, split, true, values,
        {{"orders", key_costs(actual)}});
    auto scan = cast<const c::SupportsRuntimeV2Filtering>(build(relation, c::CaseInsensitiveStringMap())->build());
    auto other = cast<const c::SupportsRuntimeV2Filtering>(build(relation, c::CaseInsensitiveStringMap())->build());
    check(scan && other, "fixed scans must expose runtime filtering");
    const auto refs = scan->filter_attributes();
    check(refs.size() == 1 && refs[0]->field_names() == std::vector<std::string>{field->name},
        "fixed scan must advertise only its pinned integer partition field");
    const bool integer = key_kind == LogicalTypeId::Integer;
    const auto supported = integer ? duckdb::Value::INTEGER(2) : duckdb::Value::BIGINT(2);
    const auto wrong = integer ? duckdb::Value::BIGINT(2) : duckdb::Value::INTEGER(2);
    auto wrong_key = make<c::connector::LiteralValue>(wrong, c::AnnotatedType(wrong.type()));
    other->filter({make<c::connector::filter::PredicateValue>("IN",
        c::connector::Expression::Children{refs[0], wrong_key})});
    auto key = make<c::connector::LiteralValue>(supported, c::AnnotatedType(supported.type()));
    auto predicate = make<c::connector::filter::PredicateValue>("IN", c::connector::Expression::Children{refs[0], key});
    scan->filter({predicate});
    const auto *report = dynamic_cast<const c::SupportsReportStatistics *>(&*scan);
    check(report && !report->estimate_statistics().num_rows && !report->estimate_statistics().size_in_bytes &&
        report->estimate_statistics().column_stats.empty(),
        "runtime filtering cannot retain statistics for excluded files");
    const auto locations = [](const auto &partitions) {
        std::vector<std::string> result;
        for(const auto &partition:partitions) {
            const auto input=native_fixed_uri_input(*fixed_partition(partition),0)
                .resolve_locations([](const auto &value){return value;});
            check(!input.empty,"runtime pruning published an unexpected empty partition");
            result.insert(result.end(),input.locations.begin(),input.locations.end());
        }
        return result;
    };
    const std::vector<std::string> selected_locations{"file:///fixed/two.parquet","file:///fixed/unknown.parquet"};
    const std::vector<std::string> original_locations{"file:///fixed/one.parquet","file:///fixed/two.parquet","file:///fixed/unknown.parquet"};
    const auto parts = scan->to_batch()->plan_input_partitions();
    check(locations(parts)==selected_locations,"runtime pruning changed effective selected file multiplicities");
    const auto part = fixed_partition(parts.at(0));
    check(parts.size() == 2 && part->input() == validate_native_fixed_scan(*scan, relation) &&
        part->input()->definition().files == actual.files && part->input()->ranges().at(0).location == "/fixed/two.parquet" &&
        part->input()->ranges().at(1).location == "/fixed/unknown.parquet",
        "runtime filtering must replan the selected domain while preserving pinned table facts");
    check(locations(other->to_batch()->plan_input_partitions()) == original_locations,
        "runtime-filtered scan state must not leak into another scan occurrence");
    auto table = make<NativeQueryTable>(relation, build);
    auto logical = c::DataSourceRelation::create(access, table);
    auto logical_scan = make<c::DataSourceScanRelation>(
        logical, table->new_scan_builder(c::CaseInsensitiveStringMap())->build(), logical->output());
    auto build_scan = statistics_scan(actual);
    auto make_pruning = [&](bool broadcast_only, c::Expression::Ptr key) {
        auto predicate = make<c::DynamicPruningSubquery>(key, build_scan,
            c::Expression::Children{build_scan->output().front()}, std::vector<int32_t>{0}, broadcast_only);
        return make<c::Filter>(predicate, logical_scan);
    };
    duckdb::DuckDB database;
    duckdb::Connection connection(database);
    const auto validate = [&](c::LogicalPlan::Ptr plan) {
        validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::After);
    };
    validate(make_pruning(false, logical_scan->output().front()));
    rejects([&] { validate(make_pruning(true, logical_scan->output().front())); }, "matching single uncorrelated INTEGER or BIGINT keys");
    rejects([&] { validate(make_pruning(false, logical_scan->output()[1])); }, "matching single uncorrelated INTEGER or BIGINT keys");
    const auto business_id = logical_scan->output().back();
    rejects([&] { validate(make_pruning(false, business_id)); }, "not a declared runtime partition field");
    const auto disguised = make<c::AttributeReference>(field->name, business_id->data_type(), business_id->nullable())
        ->with_expr_id(business_id->expr_id());
    rejects([&] { validate(make_pruning(false, disguised)); }, "name does not match its scan output identity");
    auto renamed_output = logical_scan->output();
    renamed_output.front() = make<c::AttributeReference>("renamed_partition", renamed_output.front()->data_type(),
        renamed_output.front()->nullable())->with_expr_id(renamed_output.front()->expr_id());
    renamed_output.back() = disguised;
    auto renamed_scan = make<c::DataSourceScanRelation>(logical, logical_scan->scan(), renamed_output);
    auto renamed_pruning = make<c::DynamicPruningSubquery>(disguised, build_scan,
        c::Expression::Children{build_scan->output().front()}, std::vector<int32_t>{0}, false);
    rejects([&] { validate(make<c::Filter>(renamed_pruning, renamed_scan)); }, "name does not match its connector field");
    const auto base = physical_scan(table);
    const auto attr = base->output().front();
    const auto owner = NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
    duckdb::vector<duckdb::LogicalType> key_types{supported.type()};
    duckdb::DataChunk chunk;
    chunk.Initialize(duckdb::Allocator::DefaultAllocator(), key_types);
    chunk.SetCardinality(1);
    chunk.SetValue(0, 0, supported);
    const auto completed_data = catalyst_local_relation_data(std::make_shared<NativeLocalRelationData>(
        owner, key_types, std::vector<std::reference_wrapper<duckdb::DataChunk>>{chunk}));
    const auto completed = make<execution::CollectedPlanResult>(completed_data);
    const auto completed_subquery = make<execution::SubqueryExec>("one-pruning-key", base);
    const auto completed_membership = make<execution::InSubqueryExec>(attr, completed_subquery, c::ExprId(84),
        make<FixedPruningMembership>(), true, execution::SubqueryResultBroadcast::Ptr{}, completed);
    const auto completed_scan = make<v::BatchScanExec>(base->output(), base->scan(),
        execution::SparkPlan::Expressions{make<c::DynamicPruningExpression>(completed_membership)}, std::nullopt, table);
    const auto completed_parts = completed_scan->input_partitions();
    check(locations(completed_parts)==selected_locations,"completed pruning changed effective selected inputs");
    check(completed_parts.size() == 2 &&
        fixed_partition(completed_parts[0])->input()->ranges().at(0).location == "/fixed/two.parquet" &&
        fixed_partition(completed_parts[1])->input()->ranges().at(1).location == "/fixed/unknown.parquet",
        "a completed integer pruning key must flow through IN translation into the physical scan");

    auto subquery = make<execution::SubqueryExec>("empty-pruning", base);
    const auto unfinished_membership = make<execution::InSubqueryExec>(attr, subquery, c::ExprId(82),
        make<FixedPruningMembership>(), true);
    const auto unfinished_scan = make<v::BatchScanExec>(base->output(), base->scan(),
        execution::SparkPlan::Expressions{make<c::DynamicPruningExpression>(unfinished_membership)},
        std::nullopt, table);
    rejects([&] { (void)unfinished_scan->input_partitions(); }, "InSubqueryExec has not finished");
    check(unfinished_scan->selected_scan() == base->scan(),
        "an unfinished pruning subquery must not publish a filtered scan");
    const auto membership = make<execution::InSubqueryExec>(attr, subquery, c::ExprId(83),
        make<FixedPruningMembership>(), true, execution::SubqueryResultBroadcast::Ptr{},
        execution::CollectedPlanResult::empty({attr}));
    const auto pruning = make<c::DynamicPruningExpression>(membership);
    auto filtered = make<v::BatchScanExec>(base->output(), base->scan(),
        execution::SparkPlan::Expressions{pruning}, std::nullopt, table);
    auto unfiltered = cast<const v::BatchScanExec>(filtered->map_expressions([&](const auto &expression) -> c::Expression::Ptr {
        if (expression == pruning) return make<c::DynamicPruningExpression>(c::Literal::true_literal());
        return expression;
    }));
    const auto filtered_parts = filtered->input_partitions();
    check(locations(filtered_parts)==std::vector<std::string>{"file:///fixed/unknown.parquet"},
        "empty pruning keys changed the unknown-file read domain");
    check(filtered_parts.size() == 1 && fixed_partition(filtered_parts.front())->input()->ranges().front().location ==
        "/fixed/unknown.parquet" && filtered->selected_scan() != filtered->scan(),
        "physical runtime filtering must select its own domain");
    check(unfiltered && unfiltered->scan() == filtered->scan(),
        "disabling pruning in a physical copy retains its original scan");
    const auto unfiltered_parts = unfiltered->input_partitions();
    check(locations(unfiltered_parts)==original_locations,"disabled pruning changed effective original inputs");
    check(unfiltered_parts.size() == actual.files.size(),
        "a physical copy with pruning disabled retains the original split count");
    std::vector<std::filesystem::path> unfiltered_files;
    for (const auto &range : fixed_partition(unfiltered_parts.front())->input()->ranges()) {
        unfiltered_files.push_back(range.location);
    }
    check(unfiltered_files == actual.files,
        "a physical copy with pruning disabled retains every original file after its sibling filters");
}
void empty_and_retry() {
    auto access=c::CurrentAccess::get();
    auto actual = synthetic_table(); const auto relation = descriptor(actual);
    auto empty = actual; empty.files.clear(); empty.empty_source = true;
    auto empty_table = make<NativeQueryTable>(relation, make_native_fixed_read_builder(access,{{"orders", empty}}));
    auto empty_scan = physical_scan(empty_table);
    const auto &parts = empty_scan->input_partitions();
    check(parts.size() == 1 && fixed_partition(parts[0])->partition().slices.empty() &&
        fixed_partition(parts[0])->input()->ranges().empty() && empty_scan->output().size() == 2 &&
        !empty_scan->output()[0]->nullable(), "typed empty source changed its one-partition/output contract");
    auto mapped = actual;
    mapped.parquet_read_schema = scalar_storage_schema(actual.schema);
    auto mapped_table = make<NativeQueryTable>(descriptor(mapped),
        make_native_fixed_read_builder(access, {{"orders", mapped}}));
    auto mapped_scan = physical_scan(mapped_table);
    check(mapped_scan->output()[0]->nullable(),
        "field-ID mapping alone cannot prove non-null scan output");
    auto mapped_partition = fixed_partition(mapped_scan->input_partitions().front());
    check(mapped_partition->input()->definition().parquet_read_schema == scalar_storage_schema(actual.schema) &&
        !mapped_partition->input()->definition().parquet_read_schema[0].nullable,
        "conservative scan nullability changed the required Parquet field contract");
    auto count=make<Counter>();
    auto split=NativeFixedSplitProvider::make(access,CountCaptures(count),
        [](c::PlanningOwnerAccess &,const CountCaptures &captures,p::SourcePartitionDomain domain){
            auto count=std::get<0>(captures);++count->value();
            if(count->value()==1)throw std::runtime_error("policy actual failure");
            if(count->value()==2)return std::vector<p::PhysicalSourcePartition>{};
            if(count->value()==3)return std::vector<p::PhysicalSourcePartition>{{0,{{0,{}}}},{1,{{0,{}}}}};
            return p::fixed_source_domain_partitions(domain);
        });
    auto table = make<NativeQueryTable>(relation, make_native_fixed_read_builder(access,{{"orders", actual}}, split));
    auto scan = physical_scan(table);
    rejects([&] { scan->input_partitions(); }, "policy actual failure");
    rejects([&] { scan->input_partitions(); }, "source partition count");
    rejects([&] { scan->input_partitions(); }, "whole exactly once");
    check(scan->input_partitions().size() == 1 && count->value() == 4, "failed attempts published partial input or suppressed retry");
    const auto first = scan->input_partitions().front();
    check(scan->input_partitions().front() == first && count->value() == 4, "execution owner did not cache the successful partition identity");
    actual.file_statistics["never-opened.parquet"].rows = 20;
    actual.file_row_groups["never-opened.parquet"] = {{0,10,5}, {10,10,5}};
    for (unsigned failure = 0; failure < 3; ++failure) {
        using FailureCapture=std::tuple<unsigned>;
        auto invalid=NativeFixedSplitProvider::make(access,FailureCapture(failure),
            [](c::PlanningOwnerAccess &,const FailureCapture &captures,p::SourcePartitionDomain){
            const auto failure=std::get<0>(captures);
            std::vector<p::PhysicalSourcePartition> result{{0, {{0, p::ReadRange{0, 10}}}}};
            if (failure == 1) result.push_back({1, {{0, p::ReadRange{0, 10}}}});
            if (failure == 2) result.push_back({1, {{0, p::ReadRange{10, 15}}}});
            return result;
        });
        auto invalid_table = make<NativeQueryTable>(relation, make_native_fixed_read_builder(access,{{"orders", actual}}, invalid));
        const auto message = failure == 0 ? "missing tail" : failure == 1 ? "gap or overlap" : "fixed row group";
        rejects([&] { physical_scan(invalid_table)->input_partitions(); }, message);
    }
}
}

TEST(FixedScan, CatalogAndLifetimes) {
    real_catalog_and_lifetimes();
}

TEST(FixedScan, RejectContradictoryNdvWithoutLosingNullCount) {
    execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        auto table = synthetic_table();
        table.statistics = TableStatistics{5, 0};
        auto &column = table.statistics->columns[71];
        column.type = {LogicalTypeId::Varchar};
        column.null_count = 3;
        column.ndv_evidence = column.null_evidence = {StatisticsOrigin::FullScan, StatisticsUnavailable::None};
        for (auto value : {0u, 2u, 3u}) {
            column.distinct_count = value;
            auto scan = statistics_scan(table);
            const auto *reporter = dynamic_cast<const c::SupportsReportStatistics *>(&*scan->scan());
            ASSERT_NE(reporter, nullptr);
            const auto stats = reporter->estimate_statistics();
            const auto &reported = stats.column_stats.at({"optional"});
            EXPECT_EQ(reported.null_count, 3);
            EXPECT_EQ(reported.distinct_count, value == 2 ? std::optional<int64_t>(2) : std::nullopt);
        }
    });
}

TEST(FixedScan, StatisticsAndCbo) {
    execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) { fixed_statistics_and_cbo(); });
}

TEST(FixedScan, Validation) {
    execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) { fixed_validation(); });
}

TEST(FixedScan, PrunedReadDomain) {
    execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) { fixed_pruned_read_domain(); });
}

TEST(FixedScan, BigIntRuntimePruning) {
    ScanLog log;
    execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        ScanTraceScope trace(true);
        fixed_runtime_pruning(LogicalTypeId::BigInt);
    });
    const auto records = log.records();
    ASSERT_FALSE(records.empty());
    EXPECT_NE(records.front().find(R"("rows_reason":"runtime-pruned")"), std::string::npos);
    EXPECT_EQ(records.front().find(R"("rows":)"), std::string::npos);
    EXPECT_NE(records.front().find(R"("ndv_columns":0)"), std::string::npos);
}

TEST(FixedScan, IntegerRuntimePruning) {
    execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) { fixed_runtime_pruning(LogicalTypeId::Integer); });
}

TEST(FixedScan, EmptyAndRetry) {
    execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) { empty_and_retry(); });
}

TEST(FixedScan, ReplacementScan) {
    execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &access) { fixed_replacement_scan(access); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    if (argc == 2) {
        const std::string mode = argv[1];
        if (mode == "--runtime-pruning") {
            testing::GTEST_FLAG(filter) = "FixedScan.PrunedReadDomain:FixedScan.BigIntRuntimePruning:FixedScan.IntegerRuntimePruning";
        } else {
            return 1;
        }
    } else if (argc != 1) {
        return 1;
    }
    return RUN_ALL_TESTS();
}
