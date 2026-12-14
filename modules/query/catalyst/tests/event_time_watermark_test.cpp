#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/plans/logical/event_time_watermark.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/analysis/eliminate_event_time_watermark.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <limits>
#include <iostream>
namespace {
namespace c=lemo::catalyst;
namespace d=duckdb;
using LP=c::LogicalPlan::Ptr;
template<class T,class... Args>auto make(Args&&...args){auto access=c::CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto as(c::PlanningBorrow<U> value){auto access=c::CurrentAccess::get();return access.cast<const T>(value);}
void check(bool value,const char *message) { if(!value)throw std::runtime_error(message); }
template<class F> void rejects(F action,const char *message) {
    try { action(); } catch(const std::exception &e) { if(std::string(e.what()).find(message)!=std::string::npos)return;throw; }
    throw std::runtime_error("missing expected rejection");
}
d::interval_t interval(int32_t months=0,int32_t days=0,int64_t micros=0) { return {months,days,micros}; }
struct Fixture {
    c::AttributePtr event=make<c::AttributeReference>("ts",d::LogicalType::TIMESTAMP,false,
        c::MetadataBuilder().put("keep",std::string("event")).build(),c::ExprId(10),std::vector<std::string>{"input"});
    c::AttributePtr old=make<c::AttributeReference>("old",d::LogicalType::TIMESTAMP,true,
        c::MetadataBuilder().put(c::EventTimeWatermark::delay_key,int64_t(7)).put("keep",true).build());
    c::AttributePtr plain=make<c::AttributeReference>("value",d::LogicalType::INTEGER);
    c::LogicalPlan::Attributes attrs{event,old,plain};
    c::EventTimeWatermark::NodeId id{};
    Fixture() { id[0]=1;id[15]=2; }
    c::PlanningBorrow<const c::LocalRelation> leaf(bool streaming=false) { return make<c::LocalRelation>(attrs,nullptr,streaming); }
    c::PlanningBorrow<const c::EventTimeWatermark> watermark(LP child) { return make<c::EventTimeWatermark>(id,event,interval(0,0,10000000),std::move(child)); }
};
class Host final:public c::Analyzer {
private:
    struct GCArgs{BaseGCArgs base;};
    friend struct c::NodeFactory<Host>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,c::AnalyzerSettings settings={}){
        return {prepare_base(access,c::PlanningBorrow<const c::CatalogManager>{},std::move(settings))};
    }
public:
    Host(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:Analyzer(access,std::move(args.base)){}
    Batch watermark_batch() const { return remove_watermark_for_batch_query_batch(); }
protected:
    bool is_view(const std::vector<std::string> &) const override { throw c::UnsupportedAnalysisPath("watermark fixture has no catalog"); }
    std::vector<Batch> batches() const override { return {remove_watermark_for_batch_query_batch()}; }
};
void metadata_and_source_delay() {
    check(c::EventTimeWatermark::get_delay_ms(interval())==0,"source zero interval duration");
    check(c::EventTimeWatermark::get_delay_ms(interval(1))==31LL*86400000,"source watermark metadata uses 31-day months");
    check(c::EventTimeWatermark::get_delay_ms(interval(1,-30))==86400000,"source month/day composition");
    check(c::EventTimeWatermark::get_delay_ms(interval(0,0,1))==0&&c::EventTimeWatermark::get_delay_ms(interval(0,0,-1001))==-1,"source TimeUnit truncates submillisecond magnitude toward zero");
    rejects([]{c::EventTimeWatermark::get_delay_ms(interval(std::numeric_limits<int32_t>::max()));},"overflow");
    rejects([]{c::EventTimeWatermark::get_delay_ms(interval(0,std::numeric_limits<int32_t>::max()));},"overflow");
    rejects([]{c::EventTimeWatermark::get_delay_ms(interval(0,1,std::numeric_limits<int64_t>::max()));},"overflow");
    Fixture f;auto leaf=f.leaf();auto node=f.watermark(leaf);const auto attrs=node->output();
    check(attrs.size()==3&&attrs[0]->metadata().get<int64_t>(c::EventTimeWatermark::delay_key)==10000,"metadata records delay milliseconds");
    check(attrs[0]->expr_id()==f.event->expr_id()&&attrs[0]->data_type()==f.event->data_type()&&attrs[0]->qualifier()==f.event->qualifier()&&!attrs[0]->nullable()&&attrs[0]->metadata().get<std::string>("keep")=="event","metadata replacement preserves attribute identity/type/qualifier/nullable/other metadata");
    check(!attrs[1]->metadata().contains(c::EventTimeWatermark::delay_key)&&attrs[1]->metadata().get<bool>("keep")&&attrs[2]==f.plain,"old watermark removed and ordinary columns shared");
    auto equivalent=f.event->with_name("renamed");
    auto semantic=c::EventTimeWatermark::update_event_time_column(f.attrs,42,equivalent);
    check(semantic.at(0)->metadata().get<int64_t>(c::EventTimeWatermark::delay_key)==42,"new event-time identification uses semantic equality");
    auto none=make<c::UpdateEventTimeWatermarkColumn>(f.event,std::nullopt,leaf);
    check(none->output()==f.attrs,"None delay forwards original metadata");
    auto zero=make<c::UpdateEventTimeWatermarkColumn>(f.event,interval(),leaf);
    check(zero->output().at(0)->metadata().get<int64_t>(c::EventTimeWatermark::delay_key)==0&&!none->fast_equals(*zero),"Some zero differs from absent delay");
    auto clone=as<c::EventTimeWatermark>(node->clone());
    check(clone->fast_equals(*node)&&clone->node_id()==f.id&&clone->delay().micros==10000000,"ordinary clone preserves permanent node identity and delay");
    auto another=f.id;another[1]=3;
    check(!node->fast_equals(*make<c::EventTimeWatermark>(another,f.event,node->delay(),leaf)),"node UUID participates in structural identity");
    auto other_event=make<c::EventTimeWatermark>(f.id,f.old,node->delay(),leaf);
    check(!node->fast_equals(*other_event),"event-time expression participates in structural identity");
    auto changed=node->transform_expressions([&](const c::Expression::Ptr &expression)->std::optional<c::Expression::Ptr>{
        return expression==f.event?std::optional<c::Expression::Ptr>(f.old):std::nullopt;
    });
    auto changed_node=as<c::EventTimeWatermark>(changed);
    check(changed_node&&changed_node->event_time()==f.old&&changed_node->output().at(1)->metadata().get<int64_t>(c::EventTimeWatermark::delay_key)==10000&&!changed_node->output().at(0)->metadata().contains(c::EventTimeWatermark::delay_key),"expression rewrite switches target attribute and recomputes metadata");
    auto months=make<c::EventTimeWatermark>(f.id,f.event,interval(1),leaf);
    auto days=make<c::EventTimeWatermark>(f.id,f.event,interval(0,31),leaf);
    check(!months->fast_equals(*days),"equal watermark duration does not replace component-based interval identity");
    check(node->tree_pattern_bits().contains_pattern(c::TreePattern::EVENT_TIME_WATERMARK)&&none->tree_pattern_bits().contains_pattern(c::TreePattern::UPDATE_EVENT_TIME_WATERMARK_COLUMN),"two exact source intrinsic patterns");
    check(node->to_json().find("\"nodeId\":\"")!=std::string::npos,"node metadata JSON represents UUID as a string");
}
void source_elimination_and_original_batch() {
    Fixture f;auto rule=make<c::EliminateEventTimeWatermark>();auto batch=f.leaf();auto streaming=f.leaf(true);
    auto batch_watermark=f.watermark(batch);check(rule->apply(batch_watermark)==batch,"SPARK-46064 removes resolved batch watermark");
    auto stream_watermark=f.watermark(streaming);check(rule->apply(stream_watermark)==stream_watermark,"resolved streaming input retains watermark");
    auto unknown=make<c::UnresolvedRelation>(std::vector<std::string>{"streamingTable"});
    auto waiting=f.watermark(unknown);check(!unknown->resolved()&&!unknown->is_streaming()&&rule->apply(waiting)==waiting,"SPARK-46064 unresolved nonstreaming flag is not enough to eliminate watermark");
    auto resolved_stream=waiting->with_new_children({streaming});check(rule->apply(resolved_stream)==resolved_stream,"subsequent resolution to streaming retains watermark");
    auto resolved_batch=waiting->with_new_children({batch});check(rule->apply(resolved_batch)==batch,"subsequent resolution to batch permits removal");
    auto already=f.watermark(batch);already->set_analyzed();check(rule->apply(already)==already,"source AnalysisHelper analyzed subtree protection");
    auto standalone=make<c::UpdateEventTimeWatermarkColumn>(f.event,std::nullopt,batch);
    check(rule->apply(standalone)==standalone,"source EVENT_TIME_WATERMARK pruning does not broaden to standalone Update pattern");
    auto nested=make<c::UpdateEventTimeWatermarkColumn>(f.event,interval(),batch_watermark);
    // Source resolveOperators is top-down: a replacement root is not rematched
    // in the same pass. Preserve this behavior rather than inventing a loop.
    auto once=rule->apply(nested);check(once==batch_watermark&&rule->apply(once)==batch,"source update branch and top-down one-pass replacement");
    auto nested_stream=make<c::UpdateEventTimeWatermarkColumn>(f.event,interval(),stream_watermark);
    check(rule->apply(nested_stream)==nested_stream,"streaming Update and Watermark both retained");
    c::AnalyzerSettings settings;settings.rule_executor.testing=true;auto host=make<Host>(settings);auto source_batch=host->watermark_batch();
    check(source_batch.name=="Remove watermark for batch query"&&source_batch.strategy.kind==Host::Strategy::Kind::Once&&source_batch.rules.size()==1&&bool(as<c::EliminateEventTimeWatermark>(source_batch.rules[0])),"source Analyzer Once batch contains real rule");
    check(host->execute(batch_watermark)==batch&&host->execute(stream_watermark)==stream_watermark,"real Analyzer/RuleExecutor consumes batch and retains streaming counterexample");
    rejects([&]{rule->apply(nullptr);},"null EliminateEventTimeWatermark");
}
}

TEST(CatalystEventTimeWatermark, MetadataAndSourceDelay) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) { metadata_and_source_delay(); });
    host.close();
}

TEST(CatalystEventTimeWatermark, SourceEliminationAndOriginalBatch) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) { source_elimination_and_original_batch(); });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
