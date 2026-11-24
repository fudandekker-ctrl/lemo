#include "../planning_fixture.hpp"
#include "../execution/managed_physical_fixture.hpp"
#include "../catalyst/planner_conf_fixture.hpp"
#include "cspark/spark_task/local_table_scan.hpp"
#include "cspark/spark_task/region.hpp"
#include "cspark/native_planning/catalyst_local_relation.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/limit.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_column_data_get.hpp>
#include <iostream>
#include <limits>

// Fixed Spark 4.0.1 LocalTableScanExec.scala / LocalRelation.scala descriptors;
// DuckDB 2.0.0 LogicalColumnDataGet -> PhysicalColumnDataScan owns row execution.
// SQL below creates test snapshots/reference results only; production lowering
// slices/copies native batches and never replans input SQL or evaluates rows.
namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
namespace d = duckdb;
using cspark::test::planning_node;
using cspark::test::planning_cast;
using LP = c::LogicalPlan::Ptr;
using PP = e::SparkPlan::Ptr;
using Attrs = e::SparkPlan::Attributes;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *text) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected LocalTableScan rejection");
}
class Planner final : public e::SparkPlanner {
    struct GCArgs{};friend struct c::NodeFactory<Planner>;
    static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    Planner(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:SparkPlanner(access){}
    std::vector<StrategyPtr> strategies() const override { return {planning_node<e::BasicOperators>()}; }
};
// Unknown storage metadata is representable by the LP, but cannot be decoded
// by this native adapter. This fixture has no scan/value/stream implementation.
class UnknownData final : public c::LocalRelationData {
    struct GCArgs{};friend struct c::NodeFactory<UnknownData>;
    static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    UnknownData(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:LocalRelationData(access){}
    uint64_t row_count() const override { return 0; }
    const d::vector<d::LogicalType> &types() const override {
        static const d::vector<d::LogicalType> values{d::LogicalType::INTEGER,d::LogicalType::VARCHAR};return values;
    }
    bool equals(const LocalRelationData &other) const override { return this == &other; }
};
e::PlanningBorrow<const c::LocalRelationData> snapshot(const cspark::NativePlanningConnection &owner, const std::string &sql) {
    auto result = owner.get()->Query(sql); if (result->HasError()) result->ThrowError();
    std::vector<d::unique_ptr<d::DataChunk>> owned;
    while (auto chunk = result->Fetch()) owned.push_back(std::move(chunk));
    std::vector<std::reference_wrapper<d::DataChunk>> refs;
    for (auto &chunk : owned) refs.emplace_back(*chunk);
    return cspark::catalyst_local_relation_data(std::make_shared<cspark::NativeLocalRelationData>(owner, result->GetTypes(), refs));
}
auto execute(d::Connection &connection, d::unique_ptr<d::LogicalOperator> plan) {
    plan->ResolveOperatorTypes(); auto result = connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(plan)));
    result->Complete(); if (result->HasError()) result->ThrowError(); return result;
}
void same_rows(d::QueryResult &actual, d::QueryResult &expected) {
    if (expected.HasError()) expected.ThrowError();
    check(actual.RowCount() == expected.RowCount() && actual.ColumnCount() == expected.ColumnCount(), "scan result width and cardinality match native SQL reference");
    // Test result inspection only; no implementation row computation.
    for (d::idx_t row = 0; row < actual.RowCount(); ++row)
        for (d::idx_t column = 0; column < actual.ColumnCount(); ++column)
            check(d::Value::NotDistinctFrom(actual.Collection().GetValue(column,row), expected.Collection().GetValue(column,row)),
                "scan preserves exact values, NULLs, duplicate multiplicity and input order");
}
const std::string rows = "SELECT * FROM (VALUES (0::INTEGER,'b'::VARCHAR),(1,NULL),(2,'a'),(3,'a'),(4,NULL),(5,'z'),(6,'b'),(7,'b')) t(k,v)";
Attrs attributes() { return {planning_node<c::AttributeReference>("k",d::LogicalType::INTEGER), planning_node<c::AttributeReference>("v",d::LogicalType::VARCHAR)}; }
void planning_and_slices() {
    d::DuckDB source_db(nullptr), target_db(nullptr);
    auto owner = cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(source_db)); d::Connection target(target_db);
    const auto output = attributes(); auto data = snapshot(owner, rows);
    auto logical = planning_node<c::LocalRelation>(output, data);
    auto planner = planning_node<Planner>();
    auto scan = planning_cast<const e::LocalTableScanExec>(planner->plan(logical).next());
    check(scan && scan->children().empty() && scan->rows() == data && !scan->get_stream() && scan->row_count() == 8 &&
        scan->output() == output && scan->logical_link() == logical, "real BasicOperators recursively plans permanent LocalTableScan fields and logical link");
    auto copied = planning_cast<const e::LocalTableScanExec>(scan->clone());
    check(copied && copied->rows() == data && copied->output() == output && copied->id() != scan->id() &&
        copied->fast_equals(*scan) && copied->hash_code() == scan->hash_code() && copied->same_result(*scan), "scan copy/canonical identity retain owned data and output bindings");
    auto fresh_lp = planning_cast<const c::LocalRelation>(logical->new_instance());
    auto fresh = planner->plan(fresh_lp).next();
    check(!fresh->fast_equals(*scan) && fresh->same_result(*scan), "fresh ExprIds normalize for identical local data");
    auto other_data = snapshot(owner, rows + " LIMIT 7");
    auto different = planning_node<e::LocalTableScanExec>(output, other_data);
    check(!scan->same_result(*different), "canonical identity distinguishes collection contents/cardinality");
    for (uint64_t offset : {uint64_t(0), uint64_t(4)}) {
        auto native = cspark::compile_native_local_table_scan(target,*scan,offset,4,d::TableIndex(100));
        auto *get = dynamic_cast<d::LogicalColumnDataGet *>(native.get());
        check(get && get->collection && get->collection->Count() == 4 && get->GetColumnBindings().size() == 2,
            "native scan owns only selected Task slice with original two-column layout");
        auto actual = execute(target,std::move(native));
        auto expected = target.Query(rows + " LIMIT 4 OFFSET " + std::to_string(offset)); same_rows(*actual,*expected);
    }
    auto alias = planning_node<c::Alias>(output[1],"renamed");
    auto project = planning_node<c::Project>(c::Project::ProjectList{output[0],alias},logical);
    auto filter = planning_node<c::Filter>(planning_node<c::IsNotNull>(alias->to_attribute()),project);
    auto limited = planning_node<c::LocalLimit>(planning_node<c::Literal>(d::Value::INTEGER(3)),filter);
    auto physical = planner->plan(limited).next();
    e::PlanningBorrow<const e::LocalTableScanExec> boundary;
    physical->foreach([&](const PP &node) { if (auto local = planning_cast<const e::LocalTableScanExec>(node)) boundary = local; });
    check(bool(boundary) && !physical->exists([](const PP &node) { return dynamic_cast<const e::PlanLater *>(&*node) != nullptr; }),
        "real BasicOperators plans complete Project Filter LocalLimit tree without custom relation strategy");
    for (uint64_t offset : {uint64_t(0),uint64_t(4),uint64_t(8)}) {
        uint64_t next_index = 1000; int builds = 0;
        cspark::NativeTaskRegionOptions options; options.allocate_index = [&] { return d::TableIndex(next_index++); };
        const auto count = offset == 8 ? uint64_t(0) : uint64_t(4);
        cspark::NativeTaskInputBinding binding{boundary,[&,offset,count](d::Connection &connection,const cspark::NativeTaskIndexAllocator &allocate) {
            ++builds; return cspark::compile_native_local_table_scan(connection,*boundary,offset,count,allocate());
        }};
        auto native = cspark::compile_native_task_region(target,physical,{binding},options);
        auto *cursor = native.get();
        for (auto kind : {d::LogicalOperatorType::LOGICAL_PROJECTION,d::LogicalOperatorType::LOGICAL_LIMIT,
                d::LogicalOperatorType::LOGICAL_FILTER,d::LogicalOperatorType::LOGICAL_PROJECTION}) {
            check(cursor->type == kind && cursor->children.size() == 1, "scan consumer Project Filter LocalLimit forms one continuous native tree"); cursor = cursor->children[0].get();
        }
        check(cursor->type == d::LogicalOperatorType::LOGICAL_CHUNK_GET && builds == 1, "region consumes exactly one native scan input occurrence");
        auto actual = execute(target,std::move(native));
        auto expected = target.Query("SELECT k,v FROM (" + rows + " LIMIT " + std::to_string(count) + " OFFSET " + std::to_string(offset) + ") slice WHERE v IS NOT NULL LIMIT 3");
        same_rows(*actual,*expected);
    }
    auto empty = execute(target,cspark::compile_native_local_table_scan(target,*scan,3,0,d::TableIndex(100)));
    check(empty->RowCount() == 0 && empty->ColumnCount() == 2,"interior empty slice preserves typed empty schema");
    rejects([&] { cspark::compile_native_local_table_scan(target,*scan,9,0,d::TableIndex(100)); },"slice");
    rejects([&] { cspark::compile_native_local_table_scan(target,*scan,8,1,d::TableIndex(100)); },"slice");
    rejects([&] { cspark::compile_native_local_table_scan(target,*scan,1,std::numeric_limits<uint64_t>::max(),d::TableIndex(100)); },"slice");
    rejects([&] { scan->execute(); },"native RDD backend unavailable");
    auto unknown = planning_node<UnknownData>();
    auto unknown_scan=planning_node<e::LocalTableScanExec>(output,unknown);
    rejects([&] { cspark::compile_native_local_table_scan(target,*unknown_scan,0,0,d::TableIndex(100)); },"unported LocalRelation data provider");
    rejects([&] { auto invalid=planning_node<e::LocalTableScanExec>(Attrs{output[0]},data); },"width mismatch");
    auto wrong = planning_node<c::AttributeReference>("wrong",d::LogicalType::BIGINT);
    rejects([&] { auto invalid=planning_node<e::LocalTableScanExec>(Attrs{wrong,output[1]},data); },"type mismatch");
    auto no_rows=planning_node<e::LocalTableScanExec>(output);
    check(execute(target,cspark::compile_native_local_table_scan(target,*no_rows,0,0,d::TableIndex(100)))->RowCount()==0,
        "null collection means typed empty data without source owner");
    auto zero_columns=planning_node<e::LocalTableScanExec>(Attrs{});
    rejects([&] { cspark::compile_native_local_table_scan(target,*zero_columns,0,0,d::TableIndex(100)); },"zero-column");
}
void independent_target_ownership() {
    d::DuckDB target_db(nullptr); d::Connection target(target_db);
    d::unique_ptr<d::LogicalOperator> detached;
    std::weak_ptr<d::Connection> old_owner;
    {
        d::DuckDB source_db(nullptr);
        e::PlanningHeapHost source_host;
        source_host.invoke([&](e::PlanningOwnerAccess &){
            auto owner = cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(source_db)); old_owner = owner.get();
            const std::string long_rows = "SELECT k, repeat(v,80) AS v FROM (" + rows + ") source";
            auto data = snapshot(owner,long_rows);
            auto scan=planning_node<e::LocalTableScanExec>(attributes(),data);
            detached = cspark::compile_native_local_table_scan(target,*scan,1,6,d::TableIndex(101));
        });
        source_host.collect();source_host.close();
    }
    check(old_owner.expired(),"native scan holds no source connection or collection owner");
    auto actual = execute(target,std::move(detached));
    auto expected = target.Query("SELECT k, repeat(v,80) AS v FROM (" + rows + ") source LIMIT 6 OFFSET 1"); same_rows(*actual,*expected);
}
void chunk_spanning_slices() {
    d::DuckDB source_db(nullptr), target_db(nullptr);
    auto owner = cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(source_db)); d::Connection target(target_db);
    const std::string sql = "SELECT i::INTEGER AS k, CASE WHEN i%7=0 THEN NULL ELSE repeat('chunk',20) END AS v FROM range(5003) t(i) ORDER BY i";
    auto scan=planning_node<e::LocalTableScanExec>(attributes(),snapshot(owner,sql));
    for (const auto &slice : std::vector<std::pair<uint64_t,uint64_t>>{{1997,120},{2117,2000}}) {
        auto native = cspark::compile_native_local_table_scan(target,*scan,slice.first,slice.second,d::TableIndex(102));
        auto *get = dynamic_cast<d::LogicalColumnDataGet *>(native.get());
        check(get && get->collection->Count() == slice.second, "chunk-spanning input retains only explicit selected count");
        auto actual = execute(target,std::move(native));
        auto expected = target.Query(sql + " LIMIT " + std::to_string(slice.second) + " OFFSET " + std::to_string(slice.first));
        same_rows(*actual,*expected);
    }
}
} // namespace
int main() {
    try { cspark::test::initialize_planner_conf();cspark::test::physical::owner_run([]{planning_and_slices();}); independent_target_ownership(); cspark::test::physical::owner_run([]{chunk_spanning_slices();}); std::cout << "Native LocalTableScan slice/ownership contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
