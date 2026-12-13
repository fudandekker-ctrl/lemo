#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/analysis/resolve_update_event_time_watermark_column.hpp"
#include "lemo/catalyst/analysis/eliminate_event_time_watermark.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/plans/logical/event_time_watermark.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
namespace c=lemo::catalyst;
namespace d=duckdb;
using LP=c::LogicalPlan::Ptr;
void check(bool value,const char *message) { if(!value)throw std::runtime_error(message); }
d::interval_t interval(int64_t micros) { return {0,0,micros}; }
struct Fixture {
    c::AttributePtr a=make_node<c::AttributeReference>("a",d::LogicalType::TIMESTAMP);
    c::AttributePtr b=make_node<c::AttributeReference>("b",d::LogicalType::TIMESTAMP);
    c::EventTimeWatermark::NodeId id{};
    lemo::execution::PlanningBorrow<const c::LocalRelation> leaf(bool streaming=true) {
        return make_node<c::LocalRelation>(c::LogicalPlan::Attributes{a,b},nullptr,streaming);
    }
    lemo::execution::PlanningBorrow<const c::EventTimeWatermark> watermark(LP child,int64_t micros=10000000) {
        return make_node<c::EventTimeWatermark>(id,a,interval(micros),std::move(child));
    }
    lemo::execution::PlanningBorrow<const c::UpdateEventTimeWatermarkColumn> update(LP child,std::optional<d::interval_t> delay={}) {
        return make_node<c::UpdateEventTimeWatermarkColumn>(b,delay,std::move(child));
    }
};
class Host final:public c::Analyzer {
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<Host>;static GCArgs prepare(lemo::execution::PlanningOwnerAccess &access){return {prepare_base(access,{},configuration_snapshot())};}
public:Host(lemo::execution::PlanningOwnerAccess &access,GCArgs &&args)noexcept:Analyzer(access,std::move(args.base)){}
protected:
    bool is_view(const std::vector<std::string> &) const override { throw c::UnsupportedAnalysisPath("fixture has no view catalog"); }
    std::vector<Batch> batches() const override {
        // Isolated source rule in the original Resolution strategy, followed
        // by the real original final batch; not a reduced default Analyzer.
        return {{"Resolution",analyzer_fixed_point(),{make_node<c::ResolveUpdateEventTimeWatermarkColumn>()}},
            remove_watermark_for_batch_query_batch()};
    }
private:
    static c::AnalyzerSettings configuration_snapshot() { c::AnalyzerSettings result;result.rule_executor.testing=true;return result; }
};
void first_delay_and_boundaries() {
    Fixture f;auto rule=make_node<c::ResolveUpdateEventTimeWatermarkColumn>();auto leaf=f.leaf();auto watermark=f.watermark(leaf);auto input=f.update(watermark);
    auto result=lemo::execution::CurrentAccess::get().cast<const c::UpdateEventTimeWatermarkColumn>(rule->apply(input));
    check(result&&result->delay()&&result->delay().value().micros==10000000&&result->event_time()==f.b&&result->child()==watermark,"copies source delay, preserving target event-time and child identity");
    const auto output=result->output();
    check(output.at(1)->metadata().get<int64_t>(c::EventTimeWatermark::delay_key)==10000&&!output.at(0)->metadata().contains(c::EventTimeWatermark::delay_key),"real node consumer moves watermark metadata to requested column");
    check(rule->apply(result)==result,"existing delay is not overwritten and reaches fixed point");
    auto already=f.update(watermark,interval(0));check(rule->apply(already)==already,"Some zero delay is not empty");
    auto unresolved=make_node<c::UnresolvedRelation>(std::vector<std::string>{"unresolved"});
    auto waiting=f.update(f.watermark(unresolved));check(!waiting->children_resolved()&&rule->apply(waiting)==waiting,"source waits for childrenResolved before collecting watermark");
    auto unresolved_target=make_node<c::UnresolvedAttribute>(std::vector<std::string>{"target"});
    auto unresolved_node=make_node<c::UpdateEventTimeWatermarkColumn>(unresolved_target,std::nullopt,watermark);
    check(!unresolved_node->resolved()&&lemo::execution::CurrentAccess::get().cast<const c::UpdateEventTimeWatermarkColumn>(rule->apply(unresolved_node))->delay().has_value(),"source guard checks child resolution, not whole node resolution");
    auto analyzed=f.update(leaf);analyzed->set_analyzed();check(rule->apply(analyzed)==analyzed,"source analyzed subtree boundary");
    // The traversal collects every ordinary child before selecting the first,
    // without matching the watermark attribute to the newly requested column.
    auto outer=f.watermark(watermark,20000000);auto nested=lemo::execution::CurrentAccess::get().cast<const c::UpdateEventTimeWatermarkColumn>(rule->apply(f.update(outer)));
    check(nested->delay().value().micros==20000000,"source preorder chooses outer watermark before inner");
    Fixture other;auto right=other.watermark(other.leaf(),30000000);
    auto join=make_node<c::Join>(watermark,right,make_node<c::Inner>());
    auto joined=lemo::execution::CurrentAccess::get().cast<const c::UpdateEventTimeWatermarkColumn>(rule->apply(f.update(join)));
    check(joined->delay().value().micros==10000000,"source left-to-right ordinary child order defines head delay");
    auto reversed=make_node<c::Join>(right,watermark,make_node<c::Inner>());
    check(lemo::execution::CurrentAccess::get().cast<const c::UpdateEventTimeWatermarkColumn>(rule->apply(f.update(reversed)))->delay().value().micros==30000000,"head choice follows changed plan order");
    auto negative=f.watermark(leaf,-2000);
    check(lemo::execution::CurrentAccess::get().cast<const c::UpdateEventTimeWatermarkColumn>(rule->apply(f.update(negative)))->delay().value().micros==-2000,"rule copies raw native interval without adding delay qualification");
}
void missing_watermark_error_and_composition() {
    Fixture f;auto rule=make_node<c::ResolveUpdateEventTimeWatermarkColumn>();auto leaf=f.leaf();
    c::Origin origin;origin.line=7;origin.start_position=3;
    auto missing=c::CurrentOrigin::with_origin(origin,[&]{return f.update(leaf);});
    try { rule->apply(missing);throw std::runtime_error("missing source watermark analysis error"); }
    catch(const c::AnalysisException &e) {
        check(e.condition=="CANNOT_ASSIGN_EVENT_TIME_COLUMN_WITHOUT_WATERMARK"&&e.sql_state=="42611"&&e.parameters.empty(),"fixed source error class/state/empty parameters");
        check(e.origin.line==origin.line&&e.origin.start_position==origin.start_position,"error uses failing node CurrentOrigin");
    }
    auto query=make_node<c::Project>(c::Project::ProjectList{make_node<c::Alias>(make_node<c::Exists>(f.watermark(leaf)),"exists")},leaf);
    check(query->resolved(),"subquery scope fixture is resolved");
    try { rule->apply(f.update(query));throw std::runtime_error("subquery watermark escaped its scope"); }
    catch(const c::AnalysisException &e) { check(e.condition=="CANNOT_ASSIGN_EVENT_TIME_COLUMN_WITHOUT_WATERMARK","collect does not borrow watermarks from expression subquery plans"); }
    auto with_delay=f.update(leaf,interval(5));check(rule->apply(with_delay)==with_delay,"already populated delay needs no new upstream watermark");
    auto stream=f.update(f.watermark(leaf));auto result=lemo::execution::CurrentAccess::get().cast<const c::UpdateEventTimeWatermarkColumn>(make_node<Host>()->execute(stream));
    check(result&&result->delay()&&result->delay().value().micros==10000000&&result->is_streaming(),"real Analyzer fixed-point rule and final Once retain streaming metadata");
    auto batch=f.watermark(f.leaf(false));check(make_node<Host>()->execute(batch)==batch->child(),"same original final batch still eliminates resolved batch watermark");
}
}

TEST(CatalystResolveUpdateWatermark, FirstDelayAndBoundaries) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](lemo::execution::PlanningOwnerAccess &) { first_delay_and_boundaries(); });
}

TEST(CatalystResolveUpdateWatermark, MissingWatermarkErrorAndComposition) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](lemo::execution::PlanningOwnerAccess &) { missing_watermark_error_and_composition(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
