#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/spark_task/range.hpp"
#include "lemo/native_planning/range.hpp"
#include "lemo/spark_task/region.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <iostream>
#include <limits>

// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// RangeExec non-codegen BigInt bounds and DataFrameRangeSuite signed steps,
// sparse partitions and extreme endpoints. DuckDB 2.0.0 range.cpp supplies
// all actual rows. This fixture selects Tasks explicitly, not a scheduler.
namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
namespace d = duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action,const char *text) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected native Range refusal");
}
auto execute(d::Connection &connection,d::unique_ptr<d::LogicalOperator> plan) {
    auto result = connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(plan)));
    result->Complete(); if (result->HasError()) result->ThrowError(); return result;
}
void setting(d::Connection &connection,const char *sql) {
    auto result = connection.Query(sql); result->Complete(); if (result->HasError()) result->ThrowError();
}
auto compile(d::Connection &connection,const e::PlanningBorrow<const e::RangeExec> &range,int32_t partition) {
    return lemo::compile_native_range(connection,*range,partition,{d::TableIndex(10),d::TableIndex(11),d::TableIndex(12)});
}
void rows(d::QueryResult &actual,const std::vector<int64_t> &expected) {
    check(actual.ColumnCount()==1 && actual.GetTypes()[0]==d::LogicalType::BIGINT && actual.RowCount()==expected.size(),"native Range row count/schema");
    for (size_t i=0;i<expected.size();++i)
        check(actual.Collection().GetValue(0,i).GetValue<int64_t>()==expected[i],"native Range values retain step order");
}
void native_partitions() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    setting(connection,"SET threads=4");
    for (const char *flag : {"SET preserve_insertion_order=true","SET preserve_insertion_order=false"}) {
        setting(connection,flag);
        auto positive=planning_node<e::RangeExec>(planning_node<c::Range>(3,15,3,2));
        auto first=compile(connection,positive,0);
        auto *cursor=first.get();
        for (auto kind : {d::LogicalOperatorType::LOGICAL_ORDER_BY,d::LogicalOperatorType::LOGICAL_GET,
                d::LogicalOperatorType::LOGICAL_PROJECTION}) {
            check(cursor->type==kind && cursor->children.size()==1,"Range is one native Order/Get/constant projection tree");
            cursor=cursor->children[0].get();
        }
        check(cursor->type==d::LogicalOperatorType::LOGICAL_DUMMY_SCAN,"parameters are computed by DuckDB from one native seed row");
        rows(*execute(connection,std::move(first)),{3,6}); rows(*execute(connection,compile(connection,positive,1)),{9,12});
        auto down=planning_node<e::RangeExec>(planning_node<c::Range>(-3,-8,-2,2));
        rows(*execute(connection,compile(connection,down,0)),{-3}); rows(*execute(connection,compile(connection,down,1)),{-5,-7});
        auto sparse=planning_node<e::RangeExec>(planning_node<c::Range>(0,3,1,5));
        for (int p=0;p<5;++p) rows(*execute(connection,compile(connection,sparse,p)),
            p==1?std::vector<int64_t>{0}:p==3?std::vector<int64_t>{1}:p==4?std::vector<int64_t>{2}:std::vector<int64_t>{});
        constexpr auto low=std::numeric_limits<int64_t>::min(), high=std::numeric_limits<int64_t>::max();
        auto up_extreme=planning_node<e::RangeExec>(planning_node<c::Range>(low,high,high,1));
        rows(*execute(connection,compile(connection,up_extreme,0)),{low,-1,high-1});
        auto down_extreme=planning_node<e::RangeExec>(planning_node<c::Range>(high,low,low,1));
        rows(*execute(connection,compile(connection,down_extreme,0)),{high,-1});
        auto saturated_up=planning_node<e::RangeExec>(planning_node<c::Range>(high-2,high,3,1));
        rows(*execute(connection,compile(connection,saturated_up,0)),{high-2});
        auto saturated_down=planning_node<e::RangeExec>(planning_node<c::Range>(low+2,low,-3,1));
        rows(*execute(connection,compile(connection,saturated_down,0)),{low+2});
        auto large=planning_node<e::RangeExec>(planning_node<c::Range>(0,10003,1,3));
        std::vector<int64_t> combined;
        for (int p=0;p<3;++p) {
            const auto bounds=large->partition_bounds(p);std::vector<int64_t> expected;
            for (auto i=bounds.start;i<bounds.end;++i) expected.push_back(i);
            rows(*execute(connection,compile(connection,large,p)),expected);
            combined.insert(combined.end(),expected.begin(),expected.end());
        }
        check(combined.size()==10003 && combined.front()==0 && combined.back()==10002,"explicit Tasks cover a multi-batch range exactly once");
    }
    setting(connection,"SET preserve_insertion_order=true");
    auto range=planning_node<e::RangeExec>(planning_node<c::Range>(8,0,-1,1));auto detached=compile(connection,range,0);
    setting(connection,"SET preserve_insertion_order=false");
    rows(*execute(connection,std::move(detached)),{8,7,6,5,4,3,2,1});
}
// DuckDB owns the reservoir and its tuples-seen counter; this fixture feeds
// multiple native batches and verifies the metadata adapter, not an RNG oracle.
void range_sampling_batches() {
    d::DuckDB database(nullptr);d::Connection connection(database);
    lemo::NativeRangeSampleSpec spec;spec.partitions=1;spec.sample_size=7;spec.seed=19;spec.keys={{0,false,false}};
    lemo::NativeRangeSampleState state(*connection.context,spec,0);
    auto input=connection.Query("SELECT create_sort_key(range, 'ASC NULLS LAST', ''::VARCHAR, 'ASC NULLS LAST') FROM range(10003)");
    if(input->HasError())input->ThrowError();
    while(auto batch=input->Fetch())state.append(*batch);
    size_t sampled=0;
    while(auto batch=state.next()) {
        check(batch->ColumnCount()==3,"Range sample metadata width");
        for(d::idx_t row=0;row<batch->size();++row) {
            check(batch->GetValue(0,row).GetValue<int32_t>()==0 &&
                batch->GetValue(2,row).GetValue<int64_t>()==10003 && !batch->GetValue(1,row).IsNull(),
                "bounded reservoir lost exact input count or source split zero");
            ++sampled;
        }
    }
    check(sampled==7 && !state.next(),"reservoir must drain exactly k occurrences once");
    lemo::NativeRangeSampleState empty(*connection.context,spec,0);
    check(!empty.next(),"empty input invented a sample");
    spec.resample=true;spec.sample_size=0;spec.fraction=1;
    lemo::NativeRangeSampleState bernoulli(*connection.context,spec,0);
    auto duplicates=connection.Query("SELECT 'same'::BLOB FROM range(3)");
    if(duplicates->HasError())duplicates->ThrowError();
    auto batch=duplicates->Fetch();auto metadata=bernoulli.decorate(*batch);batch.reset();
    check(metadata->size()==3 && metadata->GetValue(1,2).GetValue<std::string>()=="same",
        "metadata must retain duplicate occurrences and referenced key buffer");
    lemo::NativeRangeMapSpec map;map.input_partitions=1;map.buckets=3;map.keys={{0,false,false}};
    map.bounds={"b","d"};
    auto keys=connection.Query("SELECT i::BIGINT, k::BLOB FROM (VALUES (0,'a'),(1,'b'),(2,'c'),(3,'d'),(4,'z')) t(i,k)");
    if(keys->HasError())keys->ThrowError();auto routed=keys->Fetch();
    d::Vector sidecar(d::LogicalType::BIGINT,routed->size());
    lemo::route_native_range_map_batch(*routed,1,map,sidecar);
    const std::vector<int64_t> expected{0,0,1,1,2};
    for(size_t row=0;row<expected.size();++row)check(sidecar.GetValue(row).GetValue<int64_t>()==expected[row],
        "Range upper bounds must be inclusive");
    map.buckets=1;map.bounds.clear();lemo::route_native_range_map_batch(*routed,1,map,sidecar);
    for(size_t row=0;row<expected.size();++row)check(sidecar.GetValue(row).GetValue<int64_t>()==0,
        "single actual reducer must route all keys to zero");
}
class Planner final : public e::SparkPlanner {
    struct GCArgs{};friend struct c::NodeFactory<Planner>;
    static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    Planner(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:SparkPlanner(access){}
    std::vector<StrategyPtr> strategies() const override { return {planning_node<e::BasicOperators>()}; }
};
void region_and_refusals() {
    d::DuckDB database(nullptr);d::Connection connection(database);
    auto logical=planning_node<c::Range>(0,20,2,3);auto id=logical->output()[0];
    auto alias=planning_node<c::Alias>(id,"renamed");
    auto project=planning_node<c::Project>(c::Project::ProjectList{alias},logical);
    auto filter=planning_node<c::Filter>(planning_node<c::IsNotNull>(alias->to_attribute()),project);
    auto limit=planning_node<c::LocalLimit>(planning_node<c::Literal>(d::Value::INTEGER(2)),filter);
    auto planner=planning_node<Planner>();auto physical=planner->plan(limit).next();
    e::PlanningBorrow<const e::RangeExec> boundary;
    physical->foreach([&](const e::SparkPlan::Ptr &node) { if (auto found=planning_cast<const e::RangeExec>(node)) boundary=found; });
    check(bool(boundary) && boundary->num_slices()==3,"planner preserves explicitly selected distributed Range");
    uint64_t next=100;lemo::NativeTaskRegionOptions options;options.allocate_index=[&] { return d::TableIndex(next++); };
    lemo::NativeTaskInputBinding binding{boundary,[&](d::Connection &target,const lemo::NativeTaskIndexAllocator &allocate) {
        const auto seed=allocate(),parameters=allocate(),output=allocate();
        return lemo::compile_native_range(target,*boundary,1,{seed,parameters,output});
    }};
    rows(*execute(connection,lemo::compile_native_task_region(connection,physical,{binding},options)),{6,8});
    options.allocate_index=[] { return d::TableIndex(100); };
    rejects([&] { lemo::compile_native_task_region(connection,physical,{binding},options); },"colliding index");
    rejects([&] { lemo::compile_native_range(connection,*boundary,0,{d::TableIndex(1),d::TableIndex(1),d::TableIndex(2)}); },"distinct");
    rejects([&] { compile(connection,boundary,3); },"index");
    auto empty=planning_node<e::RangeExec>(planning_node<c::Range>(4,0,1,3));rejects([&] { compile(connection,empty,0); },"Empty Range");
    auto streaming=planning_node<e::RangeExec>(planning_node<c::Range>(0,10,1,1,c::Range::get_output_attrs(),true));
    rejects([&] { compile(connection,streaming,0); },"streaming");
    auto wrong=planning_node<c::AttributeReference>("wrong",d::LogicalType::INTEGER,false);
    auto wrong_type=planning_node<e::RangeExec>(planning_node<c::Range>(0,10,1,1,c::LogicalPlan::Attributes{wrong}));
    rejects([&] { compile(connection,wrong_type,0); },"BIGINT");
    constexpr auto low=std::numeric_limits<int64_t>::min(),high=std::numeric_limits<int64_t>::max();
    auto too_large=planning_node<e::RangeExec>(planning_node<c::Range>(low,high,1,1));rejects([&] { compile(connection,too_large,0); },"signed ordinal");
    auto split=planning_node<e::RangeExec>(planning_node<c::Range>(low,high,1,3));
    for (int32_t partition = 0; partition < split->num_slices(); ++partition)
        check(bool(compile(connection,split,partition)),
            "each Range slice remains compilable when the total exceeds the signed ordinal capacity");
    const auto negative_split = planning_node<e::RangeExec>(planning_node<c::Range>(high,low,-1,3));
    for (int32_t partition = 0; partition < negative_split->num_slices(); ++partition)
        check(bool(compile(connection,negative_split,partition)),
            "descending Range slices must use their own signed ordinal capacity");
}
} // namespace

TEST(SparkNativeRange, NativePartitions) {
    lemo::test::physical::owner_run([] {
        native_partitions();
    });
}

TEST(SparkNativeRange, RegionAndRefusals) {
    lemo::test::physical::owner_run([] {
        region_and_refusals();
    });
}

TEST(SparkNativeRange, RangeSamplingBatches) {
    lemo::test::physical::owner_run([] {
        range_sampling_batches();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
