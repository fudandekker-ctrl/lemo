#include "../planning_fixture.hpp"
#include "../execution/managed_physical_fixture.hpp"
#include "../catalyst/planner_conf_fixture.hpp"
#include "cspark/spark_task/range.hpp"
#include "cspark/spark_task/region.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <iostream>
#include <limits>

// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// RangeExec non-codegen BigInt bounds and DataFrameRangeSuite signed steps,
// sparse partitions and extreme endpoints. DuckDB 2.0.0 range.cpp supplies
// all actual rows. This fixture selects Tasks explicitly, not a scheduler.
namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
namespace d = duckdb;
using cspark::test::planning_node;
using cspark::test::planning_cast;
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
    return cspark::compile_native_range(connection,*range,partition,{d::TableIndex(10),d::TableIndex(11),d::TableIndex(12)});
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
    uint64_t next=100;cspark::NativeTaskRegionOptions options;options.allocate_index=[&] { return d::TableIndex(next++); };
    cspark::NativeTaskInputBinding binding{boundary,[&](d::Connection &target,const cspark::NativeTaskIndexAllocator &allocate) {
        const auto seed=allocate(),parameters=allocate(),output=allocate();
        return cspark::compile_native_range(target,*boundary,1,{seed,parameters,output});
    }};
    rows(*execute(connection,cspark::compile_native_task_region(connection,physical,{binding},options)),{6,8});
    options.allocate_index=[] { return d::TableIndex(100); };
    rejects([&] { cspark::compile_native_task_region(connection,physical,{binding},options); },"colliding index");
    rejects([&] { cspark::compile_native_range(connection,*boundary,0,{d::TableIndex(1),d::TableIndex(1),d::TableIndex(2)}); },"distinct");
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
    check(bool(compile(connection,split,1)),"BigInt total beyond int64 remains supported when selected native partition is within ordinal capacity");
}
} // namespace
int main() {
    try { cspark::test::initialize_planner_conf();cspark::test::physical::owner_run([]{native_partitions();region_and_refusals();});std::cout<<"Native Range Task input contracts passed\n";return 0; }
    catch (const std::exception &error) { std::cerr<<error.what()<<'\n';return 1; }
}
