#include "gtest_runner.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include <iostream>
#include <limits>

// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// basicLogicalOperators.scala:892-1115; basicPhysicalOperators.scala:416-678;
// DataFrameRangeSuite (whole suite inspected), LogicalPlanSuite:125-150,
// SQLConf.scala:3028-3046. This file asserts permanent planning/partition
// descriptors only, never a C++ row generator or distributed runtime surrogate.
namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
namespace d = duckdb;
using LP = c::LogicalPlan::Ptr;
using PP = e::SparkPlan::Ptr;
template<class T, class... Args> auto make_node(Args &&...args) {
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *text) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected explicit Range contract rejection");
}
constexpr int64_t low = std::numeric_limits<int64_t>::min();
constexpr int64_t high = std::numeric_limits<int64_t>::max();
class Planner final : public e::SparkPlanner {
    struct GCArgs { std::tuple<std::optional<int32_t>> fields; };
    friend struct lemo::catalyst::NodeFactory<Planner>;
    static GCArgs prepare(lemo::execution::PlanningOwnerAccess &, std::optional<int32_t> value = {}) { return {{value}}; }
public:
    Planner(lemo::execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SparkPlanner(access), fields_(std::move(args.fields)) {}
    std::vector<StrategyPtr> strategies() const override { return {make_node<e::BasicOperators>(fields_.get<0>())}; }
    void Trace(cppgc::Visitor *visitor) const override { SparkPlanner::Trace(visitor); fields_.Trace(visitor); }
private:
    c::PlanningFields<std::optional<int32_t>> fields_;
};
void bounds(const e::RangeExec &range, int32_t partition, int64_t start, int64_t end, int64_t step) {
    auto actual = range.partition_bounds(partition);
    check(actual.start == start && actual.end == end && actual.step == step, "partition bounds match pinned Spark BigInt ordinal margins");
}
void logical_contracts() {
    auto range = make_node<c::Range>(3,15,3,2);
    auto id = range->output().at(0);
    check(id->name() == "id" && id->data_type() == d::LogicalType::BIGINT && !id->nullable() && range->children().empty(), "default Range is a leaf with a nonnullable BIGINT id");
    check(range->num_elements() == 4 && range->max_rows() == 4 && range->max_rows_per_partition() == 2,
        "positive Range count and per-partition ceiling retain source values");
    check(range->output_ordering()[0]->child() == id && range->output_ordering()[0]->direction() == c::SortDirection::ascending(), "positive step exposes ascending id ordering");
    auto fresh = c::CurrentAccess::get().cast<const c::Range>(range->new_instance());
    check(fresh && fresh->output()[0]->expr_id() != id->expr_id() && fresh->same_result(*range) && !fresh->fast_equals(*range), "newInstance refreshes output ExprId and canonical identity normalizes it");
    auto copied = c::CurrentAccess::get().cast<const c::Range>(range->clone());
    check(copied && copied->fast_equals(*range) && copied->hash_code() == range->hash_code() && copied->num_slices() == 2, "logical Range copy retains all source constructor fields");
    auto streaming = make_node<c::Range>(3,15,3,2,range->output(),true);
    check(streaming->is_streaming() && !streaming->same_result(*range), "streaming constructor field remains part of Range identity");
    auto descending = make_node<c::Range>(-3,-8,-2,1);
    check(descending->num_elements() == 3 && descending->output_ordering()[0]->direction() == c::SortDirection::descending(), "negative step exposes descending order with exclusive-end count");
    check(make_node<c::Range>(0,100,1,3)->max_rows_per_partition() == 34 && make_node<c::Range>(0,100,1,4)->max_rows_per_partition() == 25,
        "SPARK-35231 ceiling division matches explicit three/four-way split");
    check(make_node<c::Range>(0,100)->max_rows_per_partition() == 100, "absent slice count leaves source total upper bound");
    check(make_node<c::Range>(1,-2,1)->num_elements() == -3 && make_node<c::Range>(1,-2,1)->max_rows() == -3,
        "source numElements for wrong direction is negative rather than normalized to zero");
    check(make_node<c::Range>(-10,-9,-20)->num_elements() == 0 && make_node<c::Range>(7,7,-1)->num_elements() == 0, "zero count includes short wrong-direction quotient and equal endpoints");
    const c::BigInt unsigned_span("18446744073709551615");
    auto huge = make_node<c::Range>(low,high,1,3);
    check(huge->num_elements() == unsigned_span && !huge->max_rows() && huge->max_rows_per_partition() == int64_t(6148914691236517205LL), "BigInt count crosses int64 while per-slice ceiling can remain representable");
    check(make_node<c::Range>(high,low,-1)->num_elements() == unsigned_span && !make_node<c::Range>(high,low,-1)->max_rows(), "reverse signed-endpoint difference also remains BigInt");
    rejects([&] { auto invalid = make_node<c::Range>(0,3,0); }, "step cannot be 0");
    auto stat = range->compute_stats({}); auto column = stat.attribute_stats.get(*id);
    check(stat.size_in_bytes == 32 && stat.row_count == c::BigInt(4) && column && column->distinct_count == c::BigInt(4) &&
        column->null_count == c::BigInt(0) && column->avg_len == 8 && column->max_len == 8 && !column->histogram &&
        column->min->GetValue<int64_t>() == 3 && column->max->GetValue<int64_t>() == 12, "Range statistics derive exact bytes/count/min/max/distinct without sampling rows");
    auto down_stats = descending->compute_stats({}); auto down = down_stats.attribute_stats.get(*descending->output()[0]);
    check(down && down->min->GetValue<int64_t>() == -7 && down->max->GetValue<int64_t>() == -3, "descending stats min/max reflect generated extrema");
    auto huge_stats = huge->compute_stats({}); auto huge_column = huge_stats.attribute_stats.get(*huge->output()[0]);
    check(huge_stats.size_in_bytes == unsigned_span * 8 && huge_stats.row_count == unsigned_span && huge_column &&
        huge_column->distinct_count == unsigned_span && !huge_column->min && !huge_column->max, "unrepresentable count keeps BigInt stats and declines int64 extrema");
    c::StatisticsOptions histograms;
    check(!histograms.histogram_enabled && histograms.histogram_num_bins == 254, "SQLConf histogram defaults remain explicit query options");
    histograms.histogram_enabled = true;
    check(range->compute_stats(histograms).attribute_stats.get(*id)->histogram->bins.size()==254,
        "Range accepts the existing default histogram bin count without sampling rows");
    auto zero = make_node<c::Range>(1,1)->compute_stats(histograms);
    check(zero.size_in_bytes == 0 && zero.row_count == c::BigInt(0) && zero.attribute_stats.size() == 0, "zero count retains early empty statistics even when histogram is enabled");
}
void rendering_contracts() {
    const auto implicit=make_node<c::Range>(0,10);
    check(implicit->to_sql()=="SELECT id AS `id` FROM range(0, 10, 1)" && implicit->simple_string()=="Range (0, 10, step=1)",
        "source SQL reconstruction and simpleString omit absent numSlices");
    const auto explicit_range=make_node<c::Range>(3,15,3,2);
    check(explicit_range->to_sql()=="SELECT id AS `id` FROM range(3, 15, 3, 2)" &&
        explicit_range->simple_string(0)=="Range (3, 15, step=3, splits=Some(2))" &&
        explicit_range->simple_string(100)==explicit_range->simple_string(0),
        "source rendering keeps raw SQL slice count and Option representation in simpleString, independent of maxFields");
    const auto first=make_node<c::AttributeReference>("renamed.col",d::LogicalType::BIGINT,false);
    const auto ignored=make_node<c::AttributeReference>("ignored",d::LogicalType::BIGINT,false);
    const auto renamed=make_node<c::Range>(-3,-8,-2,-1,c::LogicalPlan::Attributes{first,ignored});
    check(renamed->to_sql()=="SELECT id AS `renamed.col` FROM range(-3, -8, -2, -1)" &&
        renamed->simple_string()=="Range (-3, -8, step=-2, splits=Some(-1))",
        "SQL reconstruction follows source output.head rather than enumerating or qualifying output columns");
    const auto fresh=c::CurrentAccess::get().cast<const c::Range>(renamed->new_instance());
    const auto copied=c::CurrentAccess::get().cast<const c::Range>(renamed->clone());
    check(fresh->to_sql()==renamed->to_sql() && copied->to_sql()==renamed->to_sql() &&
        fresh->simple_string()==renamed->simple_string(),"rendering does not expose fresh ExprIds or alter clone identity");
    const auto quoted=make_node<c::AttributeReference>("a`b",d::LogicalType::BIGINT,false);
    check(make_node<c::Range>(0,1,1,std::optional<int32_t>{},c::LogicalPlan::Attributes{quoted})->to_sql()==
        "SELECT id AS `a`b` FROM range(0, 1, 1)","source raw head-name interpolation remains reconstruction text, not an executable quoting API");
    const auto empty=make_node<c::Range>(0,0,1,std::optional<int32_t>{},c::LogicalPlan::Attributes{});
    check(empty->simple_string()=="Range (0, 0, step=1)","simpleString does not read output.head even for a zero-column descriptor");
    bool missing_output=false;
    try { (void)empty->to_sql(); } catch(const std::out_of_range &) { missing_output=true; }
    check(missing_output,"SQL reconstruction requires a first output, matching the source head boundary");
    const auto extreme=make_node<c::Range>(low,high,low,INT32_MAX);
    check(extreme->to_sql()=="SELECT id AS `id` FROM range(-9223372036854775808, 9223372036854775807, -9223372036854775808, 2147483647)",
        "reconstruction preserves signed endpoint, step and INTEGER slice boundaries");
}
void histogram_contracts() {
    // BasicStatsEstimationSuite.scala:45-179 provides these independent bins.
    struct Case {int64_t start,end,step;double rows;std::vector<c::HistogramBin> bins;};
    const std::vector<Case> cases{
        {1,5,1,4,{{1,2,2},{2,3,1},{3,4,1}}},
        {-4,5,2,5,{{-4,-2,2},{-2,2,2},{2,4,1}}},
        {-10,-20,-2,5,{{-18,-16,2},{-16,-12,2},{-12,-10,1}}},
        {-10,-20,-3,4,{{-19,-16,2},{-16,-13,1},{-13,-10,1}}},
        {7,8,1,1,{{7,7,1},{7,7,1},{7,7,1}}},
        {1,-2,1,-3,{{1,1,1},{1,1,1},{1,1,1}}},
        {low,high,high,3,{{double(low),double(low),1},{double(low),-1,1},{-1,double(high-1),1}}},
        {high,low,low,2,{{-1,-1,1},{-1,double(high),1},{double(high),double(high),1}}}};
    for(const auto &item:cases)for(bool cbo:{false,true}) {
        c::StatisticsOptions options;options.cbo_enabled=cbo;options.histogram_enabled=true;options.histogram_num_bins=3;
        const auto range=make_node<c::Range>(item.start,item.end,item.step);
        const auto stat=range->stats(options);const auto column=stat.attribute_stats.get(*range->output()[0]);
        check(column && column->histogram && column->histogram->height==item.rows/3 && column->histogram->bins==item.bins &&
            stat.row_count==range->num_elements() && stat.size_in_bytes==range->num_elements()*8,
            "both real statistics visitors retain source Range bins, count and bytes");
        const auto fresh=c::CurrentAccess::get().cast<const c::Range>(range->new_instance());
        const auto copied=fresh->stats(options).attribute_stats.get(*fresh->output()[0]);
        check(copied && copied->histogram==column->histogram,"newInstance recomputes equal histogram facts for its independent output identity");
        options.histogram_enabled=false;options.histogram_num_bins=0;
        check(!range->compute_stats(options).attribute_stats.get(*range->output()[0])->histogram,
            "disabled histogram ignores unused bin configuration and retains a conservative plan");
    }
    c::StatisticsOptions options;options.histogram_enabled=true;options.histogram_num_bins=2;
    const auto saturated=make_node<c::Range>(0,int64_t(INT32_MAX)+1)->compute_stats(options);
    const auto narrow=saturated.attribute_stats.iterator()[0].second.histogram;
    check(narrow && narrow->height==1073741824.0 && narrow->bins==std::vector<c::HistogramBin>{{0,1073741823,1073741824},{1073741823,2147483646.0,1073741823}},
        "source percentile conversion saturates at INTEGER max before subtracting one");
    for(int64_t step:{int64_t(1),int64_t(-1)}) {
        options.histogram_num_bins=3;
        const auto range=make_node<c::Range>(step>0?low:high,step>0?high:low,step);
        const auto stat=range->compute_stats(options);const auto column=stat.attribute_stats.get(*range->output()[0]);
        const auto edge=double(step>0?int64_t(-9223372034707292162LL):int64_t(-9223372034707292161LL));
        check(column && column->histogram && !column->min && !column->max &&
            column->histogram->height==double(18446744073709551616.0)/3 && column->histogram->bins==
                std::vector<c::HistogramBin>{{double(low),edge,INT32_MAX},{edge,edge,1},{edge,edge,1}},
            "wide count keeps absent extrema and source long wrapping/INTEGER-saturated histogram positions");
    }
    const auto negative=make_node<c::Range>(high,low,1)->compute_stats(options);
    const auto negative_column=negative.attribute_stats.iterator()[0].second;
    const auto negative_edge=double(int64_t(-9223372034707292162LL));
    check(negative.row_count==c::BigInt("-18446744073709551615") && negative_column.histogram &&
        negative_column.histogram->height==-18446744073709551616.0/3 && negative_column.histogram->bins==
            std::vector<c::HistogramBin>{{double(high),negative_edge,1},{negative_edge,negative_edge,1},{negative_edge,negative_edge,1}},
        "negative source counts retain saturated-to-MIN and wrapping INTEGER subtraction instead of C++ overflow");
    for(int32_t bins:{int32_t(-1),int32_t(0),int32_t(1),INT32_MAX}) {
        options.histogram_num_bins=bins;
        rejects([&]{make_node<c::Range>(0,10)->compute_stats(options);},"Range histogram");
        const auto empty=make_node<c::Range>(0,0)->compute_stats(options);
        check(empty.row_count==c::BigInt(0) && empty.attribute_stats.size()==0,"zero count returns before unused histogram option validation");
    }
}
void physical_contracts() {
    auto logical = make_node<c::Range>(3,15,3,2);
    auto range = make_node<e::RangeExec>(logical);
    check(range->range() == logical && range->num_slices() == 2 && range->num_elements() == 4 && !range->is_empty_range() &&
        range->output() == logical->output() && range->expressions().empty(), "physical Range retains logical constructor as a non-expression source field");
    auto partitioning = c::CurrentAccess::get().cast<const c::RangePartitioning>(range->output_partitioning());
    check(partitioning && partitioning->num_partitions() == 2 && partitioning->ordering()[0]->child() == logical->output()[0], "multi-slice Range advertises source RangePartitioning");
    bounds(*range,0,3,9,3); bounds(*range,1,9,15,3);
    auto single = make_node<e::RangeExec>(make_node<c::Range>(-3,-8,-2,1));
    check(dynamic_cast<const c::SinglePartition *>(single->output_partitioning().operator->()), "explicit one-slice nonempty Range declares SinglePartition");
    bounds(*single,0,-3,-9,-2);
    auto sparse = make_node<e::RangeExec>(make_node<c::Range>(0,3,1,5));
    check(sparse->num_slices() == 5 && sparse->output_partitioning()->num_partitions() == 5, "numSlices greater than count keeps empty per-slice ranges");
    bounds(*sparse,0,0,0,1);bounds(*sparse,1,0,1,1);bounds(*sparse,2,1,1,1);bounds(*sparse,3,1,2,1);bounds(*sparse,4,2,3,1);
    auto reverse_sparse = make_node<e::RangeExec>(make_node<c::Range>(1,-2,-2,6));
    bounds(*reverse_sparse,0,1,1,-2);bounds(*reverse_sparse,2,1,-1,-2);bounds(*reverse_sparse,5,-1,-3,-2);
    auto across = make_node<e::RangeExec>(make_node<c::Range>(-9000000000000000000LL,9000000000000000000LL,1000000000000000000LL,3));
    bounds(*across,0,-9000000000000000000LL,-3000000000000000000LL,1000000000000000000LL);
    bounds(*across,1,-3000000000000000000LL,3000000000000000000LL,1000000000000000000LL);
    bounds(*across,2,3000000000000000000LL,9000000000000000000LL,1000000000000000000LL);
    auto positive_overflow = make_node<e::RangeExec>(make_node<c::Range>(high-2,high,3,1));bounds(*positive_overflow,0,high-2,high,3);
    auto negative_overflow = make_node<e::RangeExec>(make_node<c::Range>(low+2,low,-3,1));bounds(*negative_overflow,0,low+2,low,-3);
    auto extreme_up = make_node<e::RangeExec>(make_node<c::Range>(low,high,high,1));
    check(extreme_up->num_elements() == 3, "extreme positive step retains three elements");bounds(*extreme_up,0,low,high,high);
    auto extreme_down = make_node<e::RangeExec>(make_node<c::Range>(high,low,low,1));
    check(extreme_down->num_elements() == 2, "Long.MinValue step retains two elements");bounds(*extreme_down,0,high,low,low);
    for (auto empty : {make_node<c::Range>(0,0,1,3),make_node<c::Range>(1,-2,1,3),make_node<c::Range>(-10,-9,-20,3)}) {
        auto descriptor = make_node<e::RangeExec>(empty);
        check(descriptor->is_empty_range() && dynamic_cast<const c::UnknownPartitioning *>(descriptor->output_partitioning().operator->()) &&
            descriptor->output_partitioning()->num_partitions() == 0, "empty direction/count has independent Unknown0 physical declaration");
        rejects([&] { descriptor->partition_bounds(0); }, "Empty Range");
    }
    rejects([&] { range->partition_bounds(-1); }, "index");rejects([&] { range->partition_bounds(2); }, "index");
    auto invalid_count = make_node<c::Range>(0,10,1,0);
    auto invalid_slices = make_node<e::RangeExec>(invalid_count);
    check(invalid_slices->num_slices() == 0, "LP/PP construction does not invent a source numSlices assertion");
    rejects([&] { invalid_slices->partition_bounds(0); }, "positive numSlices");
    rejects([&] { invalid_count->max_rows_per_partition(); }, "zero");
    auto no_explicit = make_node<c::Range>(0,10);
    rejects([&] { auto missing = make_node<e::RangeExec>(no_explicit); }, "leafNodeDefaultParallelism");
    auto configured = make_node<e::RangeExec>(no_explicit,7);
    auto copy = c::CurrentAccess::get().cast<const e::RangeExec>(configured->clone());
    check(copy && copy->num_slices() == 7 && copy->range() == no_explicit && copy->id() != configured->id() &&
        copy->fast_equals(*configured) && copy->hash_code() == configured->hash_code() && copy->same_result(*configured), "physical copy preserves fallback snapshot without adding it to source Product identity");
    auto another_snapshot = make_node<e::RangeExec>(no_explicit,3);
    check(configured->fast_equals(*another_snapshot) && configured->hash_code() == another_snapshot->hash_code() && configured->same_result(*another_snapshot),
        "query fallback is not an extra logical Range Product field");
    auto fresh_lp = c::CurrentAccess::get().cast<const c::Range>(logical->new_instance());
    auto fresh_pp = make_node<e::RangeExec>(fresh_lp);
    check(fresh_pp->same_result(*range) && !fresh_pp->fast_equals(*range), "RangeExec canonicalization normalizes retained logical output ExprIds");
    rejects([&] { range->execute(); }, "native RDD backend unavailable");
}
void planning() {
    auto explicit_range = make_node<c::Range>(0,20,2,4);
    auto direct = make_node<e::BasicOperators>()->apply(explicit_range);
    check(direct.size() == 1 && dynamic_cast<const e::RangeExec *>(direct[0].operator->()), "real BasicOperators selects Range without a default when count is explicit");
    auto explicit_invalid_fallback = make_node<e::BasicOperators>(0)->apply(explicit_range);
    check(c::CurrentAccess::get().cast<const e::RangeExec>(explicit_invalid_fallback[0])->num_slices() == 4, "explicit slice count never reads an unused fallback snapshot");
    auto default_range = make_node<c::Range>(0,20);
    rejects([&] { make_node<e::BasicOperators>()->apply(default_range); }, "leafNodeDefaultParallelism");
    auto planner = make_node<Planner>(6);
    auto id = default_range->output()[0];auto alias = make_node<c::Alias>(id,"renamed");
    auto projected = make_node<c::Project>(c::Project::ProjectList{alias},default_range);
    auto filtered = make_node<c::Filter>(make_node<c::IsNotNull>(alias->to_attribute()),projected);
    auto physical = planner->plan(filtered).next();
    e::PlanningBorrow<const e::RangeExec> range;
    physical->foreach([&](const PP &node) { if (auto found = c::CurrentAccess::get().cast<const e::RangeExec>(node)) range = found; });
    check(range && range->range() == default_range && range->num_slices() == 6 && range->logical_link() == default_range &&
        !physical->exists([](const PP &node) { return dynamic_cast<const e::PlanLater *>(node.operator->()) != nullptr; }), "managed BasicOperators-only SparkPlanner resolves Project Filter Range and propagates configured parallelism");
    check(make_node<e::exchange::EnsureRequirements>()->apply(physical) == physical && e::exchange::ValidateRequirements::validate(*physical) &&
        physical->output_partitioning()->num_partitions() == 6, "legal multi-slice Range consumer retains parallelism without a Gather");
}
} // namespace

TEST(SparkRangePlanning, LogicalContracts) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) { logical_contracts(); });
    host.collect();
    host.close();
}

TEST(SparkRangePlanning, RenderingContracts) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) { rendering_contracts(); });
    host.collect();
    host.close();
}

TEST(SparkRangePlanning, HistogramContracts) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) { histogram_contracts(); });
    host.collect();
    host.close();
}

TEST(SparkRangePlanning, PhysicalContracts) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) { physical_contracts(); });
    host.collect();
    host.close();
}

TEST(SparkRangePlanning, Planning) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) { planning(); });
    host.collect();
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
