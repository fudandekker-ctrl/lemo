#include "native_runtime_statistics.hpp"
#include "lemo/cli/native_aqe_task_plan.hpp"
#include "lemo/cli/native_adaptive_spark_plan.hpp"
#include "lemo/cli/native_source_replan.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/execution/collect_metrics_exec.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/native_preparations.hpp"
#include "lemo/execution/reuse/reuse_exchange_and_subquery.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include <algorithm>
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/adaptive/invalid_aqe_plan_exception.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include "lemo/execution/exchange/exchange.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include <set>
#include <map>
#include <functional>

namespace lemo {
namespace e = execution;
namespace a = execution::adaptive;
namespace c = catalyst;
class InstalledBroadcastRuntime final : public a::BroadcastExchangeRuntime {
public:
    explicit InstalledBroadcastRuntime(e::PlanningObjectIdentity exchange) : exchanges_{std::move(exchange)} {}
    a::NativeMaterializationSignal signal() const override { return signal_; }
    a::NativeMaterializationSignal submit_broadcast_job(const BroadcastPtr &exchange) override {
        verify(exchange);
        return signal_;
    }
    void cancel_broadcast_job(const BroadcastPtr &exchange,const std::string &) override {
        verify(exchange);
        cancelled_=true;
    }
    c::Statistics runtime_statistics(const BroadcastPtr &exchange) const override {
        verify(exchange);
        if (!statistics_) throw std::logic_error("Broadcast statistics require a selected build output");
        // AttributeMap is callback-local even when empty. Retain only native
        // facts and reconstruct the Catalyst view in the requesting frame.
        return statistics_->for_exchange(exchange);
    }
    void add_view(e::PlanningObjectIdentity exchange) { exchanges_.push_back(std::move(exchange)); }
    void complete(uint64_t bytes,uint64_t rows) {
        if (cancelled_ || statistics_) throw std::logic_error("invalid Broadcast build completion");
        statistics_ = native_aqe_detail::RuntimeStatistics{bytes, rows};
    }
private:
    void verify(const BroadcastPtr &exchange) const {
        if (std::none_of(exchanges_.begin(),exchanges_.end(),[&](const auto &identity) {
                return e::CurrentAccess::get().matches_identity(identity,exchange);
            }))
            throw std::invalid_argument("Broadcast runtime requires its installed Exchange");
    }
    std::vector<e::PlanningObjectIdentity> exchanges_;
    a::NativeMaterializationSignal signal_=a::NativeMaterializationSignal::create();
    std::optional<native_aqe_detail::RuntimeStatistics> statistics_;
    bool cancelled_=false;
};
}
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<InstalledBroadcastRuntime>> {
    static auto prepare(std::shared_ptr<InstalledBroadcastRuntime> value) { return value; }
    static void validate(const std::shared_ptr<InstalledBroadcastRuntime> &value) {
        if (!value) throw std::invalid_argument("missing installed Broadcast runtime");
    }
};
}
namespace lemo {
namespace {
template<class Binding>
bool owns_broadcast(e::PlanningOwnerAccess &access, const Binding &binding,
        e::PlanningBorrow<const e::exchange::BroadcastExchangeLike> exchange) {
    return access.local(binding.exchange)==exchange ||
        std::any_of(binding.views.begin(),binding.views.end(),[&](const auto &view) { return access.local(view)==exchange; });
}
// An installed Broadcast owns its submitted read layout. Accept only reader
// views over the exact original Shuffle stages under unchanged operators.
e::SparkPlan::Ptr installed_broadcast_input_view(e::PlanningOwnerAccess &access, const e::SparkPlan::Ptr &original,
        const e::SparkPlan::Ptr &proposed,
        const std::function<bool(e::SparkPlan::Ptr,e::PlanningBorrow<const a::BroadcastQueryStageExec>)> &installed_broadcast,
        const std::function<bool(e::SparkPlan::Ptr,e::PlanningBorrow<const a::ShuffleQueryStageExec>)> &installed_shuffle) {
    if (original == proposed) return proposed;
    const auto expected=original->output(),actual=proposed->output();
    if (expected.size()!=actual.size() || !std::equal(expected.begin(),expected.end(),actual.begin(),
            [](const auto &left,const auto &right) { return left->fast_equals(*right); })) return {};
    if (const auto stage=access.cast<const a::BroadcastQueryStageExec>(proposed))
        return installed_broadcast(original,stage) ? proposed : e::SparkPlan::Ptr{};
    if (const auto stage=access.cast<const a::ShuffleQueryStageExec>(proposed))
        return installed_shuffle(original,stage) ? proposed : e::SparkPlan::Ptr{};
    if (const auto read = access.cast<const a::AQEShuffleReadExec>(proposed)) {
        // This installed writer has not admitted a new Task domain. Keep its
        // original read while preserving newly created Stage publications.
        return access.cast<const a::ShuffleQueryStageExec>(original) && read->child() == original ?
            original : e::SparkPlan::Ptr{};
    }
    const auto original_children = original->children();
    const auto proposed_children = proposed->children();
    if (original->node_name() != proposed->node_name() || original_children.empty() ||
            original_children.size() != proposed_children.size() ||
            !proposed->with_new_children(e::SparkPlan::Children(original_children.begin(),original_children.end()))->fast_equals(*original)) return {};
    e::SparkPlan::Children children;
    bool changed=false;
    for (size_t i = 0; i < original_children.size(); ++i) {
        const auto child=installed_broadcast_input_view(access,original_children[i],proposed_children[i],installed_broadcast,installed_shuffle);
        if (!child) return {};
        changed|=child!=proposed_children[i];children.push_back(child);
    }
    return changed ? proposed->make_copy(std::move(children)) : proposed;
}

// Bind by actual lowering lineage and child position. A deep-cloned Exchange
// inside an ancestor region is never resolved by canonical name or hash.
e::SparkPlan::Ptr bind_source_lineage(e::PlanningOwnerAccess &access, e::PlanningRDD::Ptr source,
        const NativeResultPlanBinding &lowered, const ExecutionPlan &definition, std::vector<NativeShuffleQueryStageBinding> &bindings,
        NativeSourceShuffleStageRegistry::Ptr registry = {}) {
    std::map<const NativeBatchPlanningRDD *,e::SparkPlan::Ptr> memo;
    std::set<const NativeBatchPlanningRDD *> active;
    const std::function<e::SparkPlan::Ptr(e::PlanningRDD::Ptr)> visit = [&](e::PlanningRDD::Ptr source) -> e::SparkPlan::Ptr {
        if (auto sql = access.cast<const e::SQLPlanningRDD>(source))
            return visit(sql->sql_rdd());
        auto native = access.cast<const NativeBatchPlanningRDD>(source);
        if (!native) throw std::invalid_argument("source AQE requires actual native planning lineage");
        const auto identity=&*native;
        if(auto previous=memo.find(identity);previous!=memo.end())return previous->second;
        if(!active.insert(identity).second)throw std::invalid_argument("source lineage contains a cycle");
        const auto finish=[&](e::SparkPlan::Ptr plan) { active.erase(identity);memo.emplace(identity,plan);return plan; };
        auto region = native->region();
        if (auto reader = access.cast<const NativeShuffledPlanningRDD>(native)) {
            auto exchange = access.cast<const e::exchange::ShuffleExchangeLike>(region);
            if (!exchange || (!reader->hash_binding() && !is_source_round_robin_rebalance(access,exchange)))
                throw std::invalid_argument("source coalescing lineage requires its original qualified Shuffle Exchange");
            if (!exchange->child()->fast_equals(*reader->parent()->region()))
                throw std::invalid_argument("source Hash child differs from its actual lowered parent");
            auto child = visit(reader->parent());
            auto binding = lowered.source_shuffle_plan(access,reader,definition);
            bindings.push_back(binding);
            const bool nested = child->exists([&](const auto &node) {
                return bool(access.cast<const e::exchange::ShuffleExchangeLike>(node));
            });
            // A producer with no upstream Shuffle needs no source child rewrite.
            // Keep its original Exchange even if narrow RDD views cloned regions.
            return finish(registry && nested ? registry->with_source_child(exchange,child) : region);
        }
        const auto inputs = native->inputs();
        const auto children = region->children();
        if (children.size() != inputs.size())
            throw std::invalid_argument("source lineage does not have an exact physical child mapping");
        e::SparkPlan::Children replacements;
        for (size_t i = 0; i < children.size(); ++i) {
            if (!children[i]->fast_equals(*inputs[i]->region()))
                throw std::invalid_argument("source lineage physical child differs from actual lowered input");
            replacements.push_back(visit(inputs[i]));
        }
        // make_copy is intentional: with_new_children may retain equal cloned
        // children, which would discard the exact lowering-issued Exchange edge.
        const bool contains_shuffle = region->exists([&](const auto &node) {
            return bool(access.cast<const e::exchange::ShuffleExchangeLike>(node));
        });
        if (registry && contains_shuffle) if (auto collector=access.cast<const e::CollectMetricsExec>(region)) {
            if (replacements.size()!=1) throw std::invalid_argument("source metrics lineage requires its unary input");
            return finish(collector->with_native_input(replacements[0]));
        }
        return finish(!registry || !contains_shuffle || children.empty() ? region : region->make_copy(std::move(replacements)));
    };
    return visit(source);
}
}
NativeAdaptiveSparkPlanExec::GCArgs NativeAdaptiveSparkPlanExec::prepare(e::PlanningOwnerAccess &access,
        e::SparkPlan::Ptr input, a::AdaptiveExecutionContext::Ptr context, a::QueryStageIdGenerator::Ptr ids,
        NativeSourceShuffleStageRegistry::Ptr registry, NativeAdaptivePlanServices::Ptr services, bool columnar, bool subquery) {
    if (!services || (!registry && !services->owns_preparation_jobs()))
        throw std::invalid_argument("native adaptive controller requires its actual registry and complete execution services");
    return {prepare_base(access, input, context, ids, columnar, subquery), {access.member(registry), access.member(services)}};
}
NativeAdaptiveSparkPlanExec::NativePtr NativeAdaptiveSparkPlanExec::create(e::PlanningOwnerAccess &access,
        e::SparkPlan::Ptr input, a::AdaptiveExecutionContext::Ptr context, a::QueryStageIdGenerator::Ptr ids,
        NativeSourceShuffleStageRegistry::Ptr registry, NativeAdaptivePlanServices::Ptr services, bool columnar, bool subquery) {
    return c::NodeFactory<NativeAdaptiveSparkPlanExec>::make(access, input, context, ids, registry, services, columnar, subquery);
}
NativeSourceShuffleStageRegistry::Ptr NativeAdaptiveSparkPlanExec::registry() const {
    return e::CurrentAccess::get().local(native_fields_.get<0>());
}
NativeAdaptivePlanServices::Ptr NativeAdaptiveSparkPlanExec::services() const {
    return e::CurrentAccess::get().local(native_fields_.get<1>());
}
NativeAdaptivePlanServices::Ptr NativeAdaptiveSparkPlanExec::preparation_services() const {
    const auto owner = services();
    return owner->owns_preparation_jobs() ? owner : NativeAdaptivePlanServices::Ptr{};
}
void NativeAdaptiveSparkPlanExec::Trace(cppgc::Visitor *v) const {
    AdaptiveSparkPlanExec::Trace(v); native_fields_.Trace(v); pending_result_.Trace(v);
    for (const auto &pending : pending_shuffles_) pending.Trace(v);
    pending_reuse_.Trace(v);
    for (const auto &rejected : rejected_reuses_) rejected.Trace(v);
    for (const auto &binding : broadcast_bindings_) {
        v->Trace(binding.exchange);v->Trace(binding.outcome);
        for (const auto &submission : binding.submissions) v->Trace(submission);
        for (const auto &view : binding.views) v->Trace(view);
    }
}
void NativeAdaptiveSparkPlanExec::enable_result_admission() const {
    if (source_action_suspended() || provisional_result_plan())
        throw std::logic_error("Result admission must be configured before the source action");
    result_admission_enabled_ = true;
}
void NativeAdaptiveSparkPlanExec::enable_replan_admission() const {
    if (source_action_suspended()) throw std::logic_error("Replan admission must precede the source action");
    replan_admission_enabled_ = true;
}
bool NativeAdaptiveSparkPlanExec::defer_reoptimized_plan(e::SparkPlan::Ptr candidate) const {
    if (!replan_admission_enabled_) return false;
    auto access = e::CurrentAccess::get();
    const auto installed=executed_plan();
    if (!candidate->fast_equals(*installed) && candidate->exists([&](const auto &node) {
            const auto read=access.cast<const a::AQEShuffleReadExec>(node);
            return read && (read->is_local_read() || read->has_skewed_partition());
        })) return true;
    return !native_adaptive_task_plan(access,candidate)->fast_equals(*native_adaptive_task_plan(access,installed));
}
bool NativeAdaptiveSparkPlanExec::defer_result_stage(e::SparkPlan::Ptr before, e::SparkPlan::Ptr optimized) const {
    if (!result_admission_enabled_) return false;
    if (provisional_result_plan()) throw std::logic_error("source Result candidate already awaits admission");
    auto access = e::CurrentAccess::get();
    pending_result_.get<0>() = access.member(before);
    pending_result_.get<1>() = access.member(optimized);
    return true;
}
e::SparkPlan::Ptr NativeAdaptiveSparkPlanExec::provisional_result_plan() const {
    return e::CurrentAccess::get().local(pending_result_.get<1>());
}
void NativeAdaptiveSparkPlanExec::validate_result_candidate(e::SparkPlan::Ptr plan) const {
    auto candidate = provisional_result_plan();
    auto access = e::CurrentAccess::get();
    if (!plan || !candidate || !native_adaptive_task_plan(access,plan)->fast_equals(
            *native_adaptive_task_plan(access,candidate)))
        throw std::invalid_argument("native Result binding changed its source-selected computation");
}
e::SparkPlan::Ptr NativeAdaptiveSparkPlanExec::conservative_result_plan() const {
    return e::CurrentAccess::get().local(pending_result_.get<0>());
}
NativeAdaptiveSparkPlanExec::ActionProgress NativeAdaptiveSparkPlanExec::resolve_result_admission(
        bool installed, e::SparkPlan::Ptr conservative) const {
    auto candidate = provisional_result_plan();
    auto before = conservative_result_plan();
    if (!candidate || !before) throw std::logic_error("source Result has no provisional admission");
    if (!conservative) conservative = before;
    auto chosen = installed ? candidate : apply_post_stage_creation_rules(conservative,supports_columnar());
    auto progress = resume_prepared_result_stage(chosen,installed ? before : conservative);
    pending_result_.get<0>() = nullptr; pending_result_.get<1>() = nullptr;
    return progress;
}
void NativeAdaptiveSparkPlanExec::enable_shuffle_admission() const {
    if (source_action_suspended()) throw std::logic_error("Shuffle admission must precede the source action");
    shuffle_admission_enabled_ = true;
}
e::SparkPlan::Ptr NativeAdaptiveSparkPlanExec::provisional_shuffle_plan() const {
    auto access=e::CurrentAccess::get();
    return pending_shuffles_.empty()?e::SparkPlan::Ptr{}:access.local(pending_shuffles_.front().provisional);
}
e::SparkPlan::Ptr NativeAdaptiveSparkPlanExec::conservative_shuffle_plan() const {
    auto access=e::CurrentAccess::get();
    return pending_shuffles_.empty()?e::SparkPlan::Ptr{}:access.local(pending_shuffles_.front().before);
}
bool NativeAdaptiveSparkPlanExec::try_admit_single_partition_sort(e::SparkPlan::Ptr exchange) const {
    if (registry() || !services()->owns_preparation_jobs() || is_subquery() ||
            !source_action_suspended() || !result_admission_enabled_ ||
            pending_shuffles_.size() != 1 || pending_shuffles_.front().chosen ||
            provisional_result_plan() || provisional_replan_plan() || provisional_shuffle_plan() != exchange)
        return false;
    auto access = e::CurrentAccess::get();
    const auto range = access.cast<const e::exchange::ShuffleExchangeExec>(exchange);
    if (!range || !services()->range_preparation_required(range) ||
            range->child()->output_partitioning()->num_partitions() != 1) return false;
    const auto sort = access.cast<const e::SortExec>(executed_plan());
    if (!sort || !sort->global() || sort->test_spill_frequency() > 0 || sort->child() != conservative_shuffle_plan())
        return false;
    const auto required = required_distribution();
    if (!required || !access.cast<const c::UnspecifiedDistribution>(*required)) return false;
    return with_source_plan_scope([&] {
        // No Range Stage has been created. Keep the actual coalesced read and
        // certify its single partition without changing the original Hash route.
        const auto single = c::NodeFactory<e::CoalesceExec>::make(access, 1, range->child());
        const auto candidate = sort->with_new_children({single});
        try {
            const auto optimized = optimize_query_stage(candidate, true);
            if (!optimized->fast_equals(*candidate) ||
                    !e::exchange::ValidateRequirements::validate(*optimized, **required)) return false;
            const auto prepared = apply_post_stage_creation_rules(optimized, supports_columnar());
            if (!defer_result_stage(candidate, prepared)) return false;
        } catch (const a::InvalidAQEPlanException &) {
            return false;
        }
        pending_shuffles_.clear();
        return true;
    });
}
bool NativeAdaptiveSparkPlanExec::has_pending_shuffle_admission(uint32_t producer_stage) const {
    auto access = e::CurrentAccess::get();
    return std::any_of(pending_shuffles_.begin(),pending_shuffles_.end(),[&](const auto &pending) {
        auto exchange = access.cast<const e::exchange::ShuffleExchangeLike>(access.local(pending.before));
        return registry()->binding_for(exchange).producer_stage == producer_stage;
    });
}
NativeAdaptiveSparkPlanExec::StageReuseSelection NativeAdaptiveSparkPlanExec::select_stage_reuse(
        e::PlanningBorrow<const a::ExchangeQueryStageExec> existing,
        e::PlanningBorrow<const e::exchange::Exchange> exchange) const {
    auto access = e::CurrentAccess::get();
    const auto cached = access.cast<const a::ShuffleQueryStageExec>(existing);
    const auto reader = cached ? access.cast<const NativeShuffledPlanningRDD>(cached->read_source()) :
        e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
    const auto keys = reader ? access.cast<const NativeAggregatePlanningRDD>(reader->parent()) :
        e::PlanningBorrow<const NativeAggregatePlanningRDD>{};
    if (keys && keys->phase_binding()->distinct_role() == NativeCountDistinctRole::LocalKeys && exchange) {
        const auto actual=reader->region()->output(), visible=exchange->output();
        // GlobalKeys certifies the exact local producer, including ExprIds.
        // Until it admits an alias witness, keep this candidate's own Stage.
        if(actual.size()!=visible.size() || !std::equal(actual.begin(),actual.end(),visible.begin(),
                [](const auto &left,const auto &right){return left->fast_equals(*right);}))
            return StageReuseSelection::Create;
    }
    if (!registry()) return StageReuseSelection::Reuse;
    if (const auto broadcast = access.cast<const e::exchange::BroadcastExchangeLike>(exchange)) {
        const auto stage = access.cast<const a::BroadcastQueryStageExec>(existing);
        if (!stage || stage->broadcast() != broadcast) return StageReuseSelection::Create;
        // The first occurrence owns submission for this installed build.
        // A second occurrence waits for that outcome before creating its view.
        return stage->is_materialized() ? StageReuseSelection::Reuse : StageReuseSelection::Defer;
    }
    const auto shuffle = access.cast<const e::exchange::ShuffleExchangeLike>(exchange);
    if (!shuffle || !cached)
        throw e::UnsupportedQueryExecutionPath("native source reuse requires ordinary Hash Stage ownership");
    const auto before = registry()->binding_for(shuffle);
    const auto selected = registry()->binding_for(cached->shuffle());
    if (before.exchange_id == selected.exchange_id) return StageReuseSelection::Reuse;
    if (std::any_of(rejected_reuses_.begin(),rejected_reuses_.end(),[&](const auto &rejected) {
            return rejected.exchange==before.exchange_id && access.local(rejected.stage)==cached;
        })) return StageReuseSelection::Create;
    // Native profiles without graph admission keep their actual producer.
    // Source cache entries remain untouched, including the winning old Stage.
    if (!replan_admission_enabled_) return StageReuseSelection::Create;
    // The cache lookup checks producer -> consumer. A tagged occurrence
    // must additionally retain the exact producer reference in every Alias
    // for canonicalization, so a nullable widening cannot use this shortcut.
    if (!shuffle->can_supply_output(cached->shuffle()->output())) return StageReuseSelection::Create;
    if (pending_reoptimized_plan()) return StageReuseSelection::Defer;
    const auto key=cached->plan()->canonicalized();
    if (context()->find_stage(key)!=existing)
        throw std::logic_error("source reuse choice is not the actual cached Stage");
    (void)registry()->replan_input(cached,context());
    bool replaced=false;
    std::map<const e::SparkPlan *,e::SparkPlan::Ptr> memo;
    const std::function<e::SparkPlan::Ptr(e::SparkPlan::Ptr)> replace = [&](e::SparkPlan::Ptr node) -> e::SparkPlan::Ptr {
        if (auto previous=memo.find(&*node);previous!=memo.end()) return previous->second;
        const auto source=access.cast<const e::exchange::ShuffleExchangeLike>(node);
        if (!source || registry()->binding_for(source).exchange_id!=before.exchange_id) {
            e::SparkPlan::Children children;
            bool changed=false;
            for (auto child:node->children()) {
                auto next=replace(child);changed|=next!=child;children.push_back(next);
            }
            auto result=node;
            if (changed) {
                if (auto collector=access.cast<const e::CollectMetricsExec>(node))
                    result=collector->with_native_input(children.at(0));
                else result=node->make_copy(std::move(children));
            }
            memo.emplace(&*node,result);return result;
        }
        replaced=true;
        // A source occurrence owns its logical link/tags. Its exact clone is
        // authenticated as an imported alias by the same candidate compiler;
        // never overwrite the cached producer's tags shared by other branches.
        const auto selected_shuffle=cached->shuffle();
        e::SparkPlan::Ptr producer=selected_shuffle->make_copy({selected_shuffle->child()});
        producer->copy_tags_from(*source);
        auto logical=source->get_tag_value(TEMP_LOGICAL_PLAN_TAG);
        if (!logical) if (auto own=source->logical_link()) logical=own;
        if (!logical) logical=source->collect_first<c::LogicalPlan::Ptr>([](const auto &node) -> std::optional<c::LogicalPlan::Ptr> {
            if (auto temporary=node->get_tag_value(TEMP_LOGICAL_PLAN_TAG)) return temporary;
            if (auto own=node->logical_link()) return own;
            return {};
        });
        if (!logical) throw std::logic_error("source reuse occurrence lost its logical link");
        producer->set_tag_value(e::SparkPlan::LOGICAL_PLAN_TAG,*logical);
        const auto actual=producer->output(), output=source->output();
        if (actual.size()!=output.size()) throw std::logic_error("source reuse changed its output width");
        e::ProjectExec::NamedList aliases;
        bool changed=false;
        for (size_t i=0;i<output.size();++i) {
            changed|=!actual[i]->fast_equals(*output[i]);
            auto alias=c::NodeFactory<c::Alias>::make(access,actual[i],output[i]->name(),output[i]->expr_id(),
                output[i]->qualifier(),std::optional<c::Metadata>(output[i]->metadata()));
            if (!alias->to_attribute()->fast_equals(*output[i]))
                throw std::logic_error("source reuse changed its output identity or type");
            aliases.push_back(alias);
        }
        if (changed) {
            producer=c::NodeFactory<e::ProjectExec>::make(access,std::move(aliases),producer);
            producer->copy_tags_from(*source);
            producer->set_tag_value(e::SparkPlan::LOGICAL_PLAN_TAG,*logical);
            producer->set_tag_value(e::reuse::ReuseExchangeAndSubquery::NATIVE_SHUFFLE_OCCURRENCE,true);
        }
        memo.emplace(&*node,producer);return producer;
    };
    // Generic TreeNode transforms may discard structurally equal replacements.
    // This is an exact producer-edge rewrite, so copies preserve pointer change.
    const auto candidate=replace(executed_plan());
    if (!replaced) throw std::logic_error("source reuse lost its actual installed occurrence");
    defer_stage_reuse_plan(candidate);
    pending_reuse_={before.exchange_id,access.member(key),access.member(cached)};
    // The discarded traversal has submitted no Stages. Its pending source
    // read decisions are regenerated from the installed graph after receipt.
    // Discard cached Broadcasts from this traversal that have no submission
    // yet, so the next traversal can actually start their shared build.
    for (const auto &binding : broadcast_bindings_)
        if (binding.submissions.empty()) context()->evict_stage(access.local(binding.outcome));
    pending_shuffles_.clear();
    return StageReuseSelection::Defer;
}
void NativeAdaptiveSparkPlanExec::validate_stage_reuse_selection() const {
    auto access=e::CurrentAccess::get();
    if (!pending_reuse_.stage) return;
    const auto stage=access.local(pending_reuse_.stage);
    if (!context()->session()->sql_conf()->exchange_reuse_enabled() ||
            context()->find_stage(access.local(pending_reuse_.key))!=stage)
        throw e::UnsupportedQueryExecutionPath("source Stage reuse choice changed before graph adoption");
    (void)registry()->replan_input(stage,context());
}
void NativeAdaptiveSparkPlanExec::close_stage_reuse_selection() const {
    if (pending_reuse_.stage) discard_reoptimized_plan();
    pending_reuse_={};rejected_reuses_.clear();
}
NativeAdaptiveSparkPlanExec::ActionProgress NativeAdaptiveSparkPlanExec::resolve_replan_admission(bool installed) const {
    if (pending_reuse_.stage) {
        if (installed) validate_stage_reuse_selection();
        else rejected_reuses_.push_back(pending_reuse_);
        pending_reuse_={};
    }
    return resume_reoptimized_plan(installed);
}
bool NativeAdaptiveSparkPlanExec::defer_shuffle_stage(e::SparkPlan::Ptr before,e::SparkPlan::Ptr optimized) const {
    if (!registry()) {
        if (!services()->range_preparation_required(optimized)) return false;
        auto access = e::CurrentAccess::get();
        pending_shuffles_.push_back({access.member(before), access.member(optimized), {}});
        return true;
    }
    if (!shuffle_admission_enabled_) return false;
    auto access = e::CurrentAccess::get();
    const auto domain = registry()->binding_for(access.cast<const e::exchange::ShuffleExchangeLike>(before)).exchange_id;
    for (const auto &pending : pending_shuffles_) {
        const auto exchange = access.cast<const e::exchange::ShuffleExchangeLike>(access.local(pending.before));
        // One actual shared cut can appear with distinct source reuse children.
        // Its first occurrence owns the receipt; later occurrences share the
        // issued runtime, with optional Stage reuse handled by source cache.
        if (registry()->binding_for(exchange).exchange_id == domain) return true;
    }
    if (pending_shuffles_.empty() && !optimized->exists([](const auto &node) {
            return bool(e::CurrentAccess::get().cast<const a::AQEShuffleReadExec>(node)); })) return false;
    // Once an earlier sibling suspended creation, retain the subsequent Hash
    // Exchanges in the same order even if they need only conservative admission.
    pending_shuffles_.push_back({access.member(before),access.member(optimized),{}});
    return true;
}
NativeAdaptiveSparkPlanExec::ActionProgress NativeAdaptiveSparkPlanExec::resolve_shuffle_admission(bool installed) const {
    auto access = e::CurrentAccess::get();
    if (pending_shuffles_.empty() || pending_shuffles_.front().chosen)
        throw std::logic_error("Shuffle has no unresolved front admission");
    auto &pending = pending_shuffles_.front();
    auto before = access.local(pending.before);
    auto chosen = installed ? access.local(pending.provisional) : apply_post_stage_creation_rules(before,before->supports_columnar());
    pending.chosen = access.member(chosen);
    return resume_prepared_shuffle_stage();
}
e::SparkPlan::Ptr NativeAdaptiveSparkPlanExec::prepared_shuffle_stage(e::SparkPlan::Ptr plan) const {
    auto access = e::CurrentAccess::get();
    if (!pending_shuffles_.empty() && pending_shuffles_.front().chosen &&
            access.local(pending_shuffles_.front().before)==plan) {
        auto chosen = access.local(pending_shuffles_.front().chosen);
        pending_shuffles_.erase(pending_shuffles_.begin());
        return chosen;
    }
    auto exchange = access.cast<const e::exchange::ShuffleExchangeLike>(plan);
    if (!exchange) return {};
    if (!registry()) return {};
    // Replay installed intervals or the submitted conservative domain, without a new
    // revision or changing the native Task domain of an attempted Stage.
    if (!registry()->has_admitted_shuffle(exchange)) return {};
    auto optimized = e::prepare_native_window_consumers(e::prepare_native_window_frames(
        AdaptiveSparkPlanExec::optimize_query_stage(exchange->child(),false)));
    auto restored = registry()->restore_admitted_shuffle(exchange,optimized);
    return apply_post_stage_creation_rules(restored,plan->supports_columnar());
}
bool NativeAdaptiveSparkPlanExec::can_restore_admitted_read(e::PlanningBorrow<const a::AQEShuffleReadExec> read) const {
    if (!registry()) { services()->validate_prepared_candidate(read); return true; }
    auto access = e::CurrentAccess::get();
    bool found = false, valid = true;
    const std::function<void(e::SparkPlan::Ptr,std::optional<uint32_t>)> visit =
        [&](e::SparkPlan::Ptr node,std::optional<uint32_t> consumer) {
            if (auto exchange=access.cast<const e::exchange::ShuffleExchangeLike>(node))
                consumer=registry()->binding_for(exchange).producer_stage;
            if (const auto stage=access.cast<const a::ShuffleQueryStageExec>(node)) {
                const auto owner=registry()->binding_for(stage->shuffle()).producer_stage;
                visit(stage->shuffle()->child(),owner);
                return;
            }
            if (node == read) {
                found=true;
                valid &= registry()->admits_intermediate_read(read,consumer);
            }
            for (auto child:node->children()) visit(child,consumer);
        };
    visit(executed_plan(),{});
    return found && valid;
}
int32_t NativeAdaptiveSparkPlanExec::runtime_default_parallelism() const {
    return services()->runtime_default_parallelism();
}
NativeAdaptiveSparkPlanExec::PhysicalRules NativeAdaptiveSparkPlanExec::preprocessing_rules() const {
    return services()->preprocessing_rules(context());
}
NativeAdaptiveSparkPlanExec::PhysicalRules NativeAdaptiveSparkPlanExec::query_stage_preparation_rules() const {
    auto rules = AdaptiveSparkPlanExec::query_stage_preparation_rules();
    rules.push_back(e::native_window_frame_preparation());
    rules.push_back(e::native_window_consumer_preparation());
    return rules;
}
e::SparkPlan::Ptr NativeAdaptiveSparkPlanExec::exchange_with_child(
        e::PlanningBorrow<const e::exchange::Exchange> plan,e::SparkPlan::Ptr child) const {
    auto shuffle = e::CurrentAccess::get().cast<const e::exchange::ShuffleExchangeLike>(plan);
    if (!registry()) return AdaptiveSparkPlanExec::exchange_with_child(plan,child);
    auto access=e::CurrentAccess::get();
    if (const auto broadcast=access.cast<const e::exchange::BroadcastExchangeLike>(plan)) {
        if (plan->child()==child) return plan;
        const bool installed = std::any_of(broadcast_bindings_.begin(),broadcast_bindings_.end(),[&](const auto &binding) {
            return owns_broadcast(access,binding,broadcast);
        });
        const auto known_broadcast = [&](e::SparkPlan::Ptr original,e::PlanningBorrow<const a::BroadcastQueryStageExec> stage) {
            const auto exchange=access.cast<const e::exchange::BroadcastExchangeLike>(original);
            if (!exchange) return false;
            return std::any_of(broadcast_bindings_.begin(),broadcast_bindings_.end(),[&](const auto &binding) {
                return owns_broadcast(access,binding,exchange) && owns_broadcast(access,binding,stage->broadcast()) &&
                    access.local(binding.outcome)==stage->outcome() && binding.runtime.get()==stage->runtime();
            });
        };
        const auto known_shuffle = [&](e::SparkPlan::Ptr original,e::PlanningBorrow<const a::ShuffleQueryStageExec> stage) {
            const auto exchange=access.cast<const e::exchange::ShuffleExchangeLike>(original);
            if (!exchange) return false;
            const auto expected=registry()->binding_for(exchange);
            const auto actual=registry()->replan_input(stage,context());
            return expected.exchange_id==actual.exchange_id && expected.producer_stage==actual.producer_stage &&
                expected.output_port==actual.output_port && expected.shuffle_id==actual.shuffle_id;
        };
        const auto input=installed ? installed_broadcast_input_view(access,plan->child(),child,known_broadcast,known_shuffle) : e::SparkPlan::Ptr{};
        if (input) {
            const auto view=access.cast<const e::exchange::BroadcastExchangeLike>(plan->make_copy({input}));
            if (!view) throw std::logic_error("installed Broadcast view changed its Exchange role");
            for (auto &binding : broadcast_bindings_) if (owns_broadcast(access,binding,broadcast)) {
                std::static_pointer_cast<InstalledBroadcastRuntime>(binding.runtime.get())->add_view(access.identity_key(view));
                binding.views.push_back(access.member(view));
                return view;
            }
            throw std::logic_error("installed Broadcast view lost its binding");
        }
    }
    if (!shuffle) throw e::UnsupportedQueryExecutionPath("native source child substitution requires an installed Exchange input");
    return registry()->with_source_child(shuffle,child);
}
e::SparkPlan::Ptr NativeAdaptiveSparkPlanExec::optimize_query_stage(e::SparkPlan::Ptr plan,bool is_final_stage) const {
    auto optimized = AdaptiveSparkPlanExec::optimize_query_stage(plan,is_final_stage);
    // The original producer EP has fixed mapper Tasks. A source read rewrite
    // below another Exchange requires its own native revision/admission;
    // preserve the conservative producer while retaining normal final gating.
    if (registry() && !is_final_stage && !shuffle_admission_enabled_ && optimized->exists([](const auto &node) {
            return bool(e::CurrentAccess::get().cast<const a::AQEShuffleReadExec>(node));
        })) return plan;
    return e::prepare_native_window_consumers(e::prepare_native_window_frames(optimized));
}
void NativeAdaptiveSparkPlanExec::validate_reoptimized_plan(e::SparkPlan::Ptr candidate) const {
    if (!registry()) { services()->validate_prepared_candidate(candidate); return; }
    auto access = e::CurrentAccess::get();
    const auto current = executed_plan();
    if (!candidate || !current) throw std::logic_error("native AQE replan requires current and candidate plans");
    std::vector<e::SparkPlan::Ptr> stages;
    current->foreach([&](const auto &node) {
        if (access.cast<const a::QueryStageExec>(node)) stages.push_back(node);
    });
    candidate->foreach([&](const auto &node) {
        if (access.cast<const a::QueryStageExec>(node) &&
                std::find(stages.begin(),stages.end(),node) == stages.end())
            throw std::logic_error("native AQE replan contains a foreign source Stage");
    });
    if (replan_admission_enabled_) {
        candidate->foreach([&](const auto &node) {
            if (auto exchange=access.cast<const e::exchange::Exchange>(node)) {
                if (access.cast<const e::exchange::BroadcastExchangeExec>(exchange)) return;
                const auto shuffle=access.cast<const e::exchange::ShuffleExchangeLike>(exchange);
                if (!shuffle || (!access.cast<const c::HashPartitioning>(shuffle->output_partitioning()) &&
                        !is_source_round_robin_rebalance(access,shuffle)))
                    throw a::InvalidAQEPlanException("native source graph replan requires qualified Shuffle Exchanges",candidate);
            }
        });
        return; // Lowering and installation precede adoption and Stage creation.
    }
    const auto before = native_adaptive_task_plan(access,current);
    const auto after = native_adaptive_task_plan(access,candidate);
    std::vector<e::SparkPlan::Ptr> exchanges;
    before->foreach([&](const auto &node) {
        if (access.cast<const e::exchange::Exchange>(node)) exchanges.push_back(node);
    });
    after->foreach([&](const auto &node) {
        if (access.cast<const e::exchange::Exchange>(node) &&
                std::find(exchanges.begin(),exchanges.end(),node) == exchanges.end())
            throw a::InvalidAQEPlanException("native AQE replan requires new Exchange lowering",candidate);
    });
    // Native EP currently changes only the ordinary Shuffle read domain.
    // EmptyRelationExec and other computation rewrites require fresh lowering;
    // equality alone cannot authenticate an optimizer-created Exchange.
    if (!after->fast_equals(*before))
        throw a::InvalidAQEPlanException("native AQE replan changes its lowered Task computation",candidate);
}
e::SparkPlan::Ptr NativeAdaptiveSparkPlanExec::apply_post_stage_creation_rules(e::SparkPlan::Ptr plan, bool columnar) const {
    auto result = services()->post_stage_creation(plan, columnar);
    if (!result) throw std::logic_error("native AQE post-stage services returned no plan");
    return result;
}
NativeAdaptiveSparkPlanExec::ShuffleStageRuntime NativeAdaptiveSparkPlanExec::shuffle_stage_runtime(
        e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> exchange) const {
    // Exact lowering identity is required. An optimizer-created Exchange needs
    // new native lowering proof, not a canonical-name alias to old EP output.
    if (!registry()) {
        auto runtime = services()->shuffle_runtime(exchange);
        return {std::move(runtime.runtime), runtime.outcome, runtime.read_source};
    }
    auto runtime = registry()->runtime_for(exchange);
    return {std::move(runtime.runtime), runtime.outcome, runtime.read_source};
}
NativeAdaptiveSparkPlanExec::BroadcastStageRuntime NativeAdaptiveSparkPlanExec::broadcast_stage_runtime(
        e::PlanningBorrow<const e::exchange::BroadcastExchangeLike> exchange) const {
    auto access=e::CurrentAccess::get();
    for (const auto &binding : broadcast_bindings_)
        if (owns_broadcast(access,binding,exchange))
            return {binding.runtime,access.local(binding.outcome)};
    auto runtime = services()->broadcast_runtime(exchange);
    return {std::move(runtime.runtime), runtime.outcome};
}
void NativeAdaptiveSparkPlanExec::install_broadcast_bindings(
        const NativeSourceReplanPrefix &prefix,const ExecutionPlanSnapshot &initial) const {
    auto access=e::CurrentAccess::get();
    for (const auto &binding : prefix.broadcast_bindings()) {
        const auto exchange=access.cast<const e::exchange::BroadcastExchangeLike>(access.borrow(binding.exchange));
        const auto &stages=prefix.definition()->plan().stages;
        const auto stage=std::find_if(stages.begin(),stages.end(),[&](const auto &value) { return value.id==binding.cut.producer; });
        if (!exchange || stage==stages.end() || initial.query()!=prefix.definition()->query())
            throw std::logic_error("installed Broadcast binding has a foreign Exchange or producer");
        auto runtime=std::make_shared<InstalledBroadcastRuntime>(access.identity_key(exchange));
        c::PlanningFailure::Ptr closed;
        try { throw std::runtime_error("query closed before installed Broadcast completed"); }
        catch (...) { closed=c::PlanningFailure::capture_current(access); }
        const auto outcome=a::MaterializationOutcome::from_signal(access,runtime->signal(),closed);
        std::vector<uint32_t> tasks;
        for (const auto &task : stage->tasks) tasks.push_back(task.id);
        std::sort(tasks.begin(),tasks.end());
        broadcast_bindings_.push_back({access.member(exchange),access.member(outcome),{},
            a::NativeBroadcastRuntime::make(c::qualify_native(std::move(runtime))),binding.payload,
            binding.cut.producer,binding.cut.port,binding.cut.exchange,std::move(tasks),initial.query(),initial.sha256(),{}});
    }
}
e::SparkPlan::Ptr NativeAdaptiveSparkPlanExec::with_installed_broadcast_child(
        e::PlanningBorrow<const e::exchange::BroadcastExchangeLike> exchange,e::SparkPlan::Ptr child) const {
    auto access=e::CurrentAccess::get();
    if (!std::any_of(broadcast_bindings_.begin(),broadcast_bindings_.end(),[&](const auto &binding) {
            return owns_broadcast(access,binding,exchange);
        })) throw std::invalid_argument("conservative Broadcast reconstruction requires an installed binding");
    return exchange_with_child(exchange,child);
}
std::optional<uint32_t> NativeAdaptiveSparkPlanExec::broadcast_output_port(uint32_t stage) const {
    for (const auto &binding : broadcast_bindings_)
        if (binding.producer==stage) return binding.port;
    return {};
}
void NativeAdaptiveSparkPlanExec::complete_broadcast(uint32_t stage,const std::string &query,const std::string &digest,
        uint64_t generation,std::vector<uint32_t> tasks,uint64_t bytes,uint64_t rows) const {
    auto access=e::CurrentAccess::get();
    for (const auto &binding : broadcast_bindings_) {
        if (binding.producer!=stage) continue;
        if (!generation || query!=binding.query || digest!=binding.digest || binding.submissions.empty())
            throw std::logic_error("Broadcast completion does not match an installed submission");
        std::sort(tasks.begin(),tasks.end());
        if (tasks!=binding.tasks) throw std::logic_error("Broadcast completion has an incomplete build domain");
        const auto outcome=access.local(binding.outcome);
        if (outcome->ready()) continue;
        std::static_pointer_cast<InstalledBroadcastRuntime>(binding.runtime.get())->complete(bytes,rows);
        auto producer=a::MaterializationProducerGuard::create(access,outcome);
        producer.success(a::NativeMaterializationResult::from(c::qualify_native(binding.payload)));
        for (const auto &submission : binding.submissions) access.local(submission)->deliver_ready();
    }
}
a::TableCacheQueryStageExec::Handler NativeAdaptiveSparkPlanExec::table_cache_materialization_handler() const {
    return services()->table_cache_materialization_handler();
}
void NativeAdaptiveSparkPlanExec::on_stage_submitted(a::StageMaterializationSubmission::Ptr submission) const {
    if (!registry()) { services()->register_submission(submission); return; }
    auto access=e::CurrentAccess::get();
    if (const auto stage=access.cast<const a::BroadcastQueryStageExec>(submission->stage())) {
        for (auto &binding : broadcast_bindings_) if (owns_broadcast(access,binding,stage->broadcast())) {
            if (access.local(binding.outcome)!=submission->outcome() || stage->runtime()!=binding.runtime.get())
                throw std::logic_error("foreign installed Broadcast submission");
            if (std::none_of(binding.submissions.begin(),binding.submissions.end(),[&](const auto &previous) {
                    return access.local(previous)==submission;
                })) binding.submissions.push_back(access.member(submission));
            if (submission->outcome()->ready()) submission->deliver_ready();
            return;
        }
    }
    if (access.cast<const a::ShuffleQueryStageExec>(submission->stage())) registry()->attach(submission);
    else services()->register_non_shuffle_submission(submission);
}
void NativeAdaptiveSparkPlanExec::handoff_result_read_recovery(a::StageMaterializationSubmission::Ptr record) const {
    auto access = e::CurrentAccess::get();
    if (result_read_recovery_ || !source_action_suspended() || !record || record->stage() != executed_plan() ||
            !access.cast<const a::ResultQueryStageExec>(executed_plan()))
        throw std::logic_error("native read recovery requires this controller's unique pending Result submission");
    registry()->handoff_result_reads(record,[&](e::SparkPlan::Ptr node) -> std::optional<std::pair<uint32_t,uint32_t>> {
        auto access=e::CurrentAccess::get();
        const auto stage=access.cast<const a::BroadcastQueryStageExec>(node);
        const auto exchange=stage ? stage->broadcast() : access.cast<const e::exchange::BroadcastExchangeLike>(node);
        if (!exchange) return {};
        for (const auto &binding : broadcast_bindings_) {
            if (!owns_broadcast(access,binding,exchange) || binding.submissions.empty()) continue;
            for (const auto &submission:binding.submissions) {
                const auto submitted=access.local(submission)->stage();
                if (submitted->is_materialized() && (!stage ||
                        (stage->is_materialized() && stage->outcome()==submitted->outcome() && stage->runtime()==binding.runtime.get())))
                    return std::make_pair(binding.cut,binding.producer);
            }
        }
        throw std::logic_error("Result handoff encountered a foreign or pending Broadcast Stage");
    });
    result_read_recovery_ = true;
}
void NativeAdaptiveSparkPlanExec::invalidate_result_reads() const {
    if (!result_read_recovery_) throw std::logic_error("native Result read recovery was not admitted");
    auto stages = registry()->invalidated_stages();
    stages.erase(std::remove_if(stages.begin(),stages.end(),[&](const auto &stage) { return shuffle_stage_retired(stage); }),stages.end());
    retire_result_read_outcomes(stages);
}
NativeAdaptiveSparkPlanExec::ActionProgress NativeAdaptiveSparkPlanExec::recover_invalidated_shuffles() const {
    auto stages = registry()->invalidated_stages();
    stages.erase(std::remove_if(stages.begin(), stages.end(), [&](const auto &stage) { return shuffle_stage_retired(stage); }), stages.end());
    if (stages.empty()) return provisional_replan_plan() ? resolve_replan_admission(false) : ActionProgress{};
    discard_reoptimized_plan();
    pending_reuse_={};rejected_reuses_.clear();
    if (!source_action_suspended()) throw std::logic_error("native Shuffle recovery requires an active suspended source action");
    for (auto stage : stages) {
        if (!executed_plan()->exists([&](const auto &node) {
                const auto visible = e::CurrentAccess::get().cast<const a::ShuffleQueryStageExec>(node);
                return visible && visible->outcome() == stage->outcome();
            }))
            registry()->preserve_historical_stage(stage,executed_plan());
    }
    retire_shuffle_stages(stages);
    pending_shuffles_.clear();
    pending_result_.get<0>() = nullptr; pending_result_.get<1>() = nullptr;
    auto progress = resume_after_shuffle_invalidation();
    auto all = progress;
    // A historical replacement may already be selected natively. Its newly
    // created source cell is settled from that authenticated snapshot and its
    // actual ready event is queued at registration. Drain those events now;
    // no second native completion is required and no network polling occurs.
    while (!progress.result && std::any_of(progress.submissions.begin(),progress.submissions.end(),[&](const auto &record) {
            return e::CurrentAccess::get().cast<const a::ShuffleQueryStageExec>(record->stage()) && record->future().ready();
        })) {
        progress = advance_final_plan_update();
        all.submissions.insert(all.submissions.end(),progress.submissions.begin(),progress.submissions.end());
        if (progress.result) all.result = progress.result;
    }
    return all;
}
e::PlanningBorrow<const a::AdaptiveSparkPlanExec> NativeAdaptiveSparkPlanExec::copy_with_input_plan(e::SparkPlan::Ptr input) const {
    auto access = e::CurrentAccess::get();
    // Source copies share query context and IDs, but never the old action's
    // handler, queue, publications or current-plan state.
    return create(access, input, context(), source_stage_ids(), registry(), services(), supports_columnar(), is_subquery());
}
e::PlanningBorrow<const a::AdaptiveSparkPlanExec> NativeAdaptiveSparkPlanExec::copy_with_plan_options(e::SparkPlan::Ptr input, bool columnar) const {
    auto access = e::CurrentAccess::get();
    return create(access, input, context(), source_stage_ids(), registry(), services(), columnar, is_subquery());
}
NativeAdaptiveSparkPlanExec::Ptr NativeAdaptiveSparkPlanExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("native AdaptiveSparkPlan is a source leaf");
    return copy_with_input_plan(input_plan());
}
NativeAdaptiveSparkPlanExec::Ptr NativeAdaptiveSparkPlanExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("native AdaptiveSparkPlan has no expression arguments");
    return copy_with_input_plan(input_plan());
}
e::PlanningRDD::Ptr NativeAdaptiveSparkPlanExec::do_execute() const {
    throw e::UnsupportedQueryExecutionPath("native adaptive controller must run through its nonblocking Result action driver");
}
NativeAdaptiveSparkPlanExec::NativePtr make_native_adaptive_spark_plan(e::PlanningOwnerAccess &access,
        const NativeRDDExecution &execution, e::SparkPlan::Ptr input, a::AdaptiveExecutionContext::Ptr context,
        std::shared_ptr<const ExecutionPlanSnapshot> definition, const NativeAQEControllerContext &controller,
        std::vector<NativeShuffleQueryStageBinding> bindings, NativeAdaptivePlanServices::Ptr services, e::PlanningRDD::Ptr source) {
    if (!definition || !services || !execution.query.native_job ||
            !execution.result_plan.matches(access, input, execution.query))
        throw std::invalid_argument("native adaptive factory requires its exact original lowered physical plan and execution definition");
    return make_native_adaptive_spark_plan(access, execution.result_plan, input, context, std::move(definition),
        controller, std::move(bindings), services, source);
}
NativeAdaptiveSparkPlanExec::NativePtr make_native_adaptive_spark_plan(e::PlanningOwnerAccess &access,
        const NativeResultPlanBinding &proof, e::SparkPlan::Ptr input, a::AdaptiveExecutionContext::Ptr context,
        std::shared_ptr<const ExecutionPlanSnapshot> definition, const NativeAQEControllerContext &controller,
        std::vector<NativeShuffleQueryStageBinding> bindings, NativeAdaptivePlanServices::Ptr services, e::PlanningRDD::Ptr source) {
    if (!definition || !services || !proof.matches_plan(access, input, definition->plan()))
        throw std::invalid_argument("native adaptive factory requires its original lowering and execution snapshot");
    if (source) {
        if (source->region() != input) throw std::invalid_argument("source lineage belongs to another lowered Result plan");
        std::vector<NativeShuffleQueryStageBinding> issued;
        (void)bind_source_lineage(access,source,proof,definition->plan(),issued);
        if (!bindings.empty()) {
            if (bindings.size() != issued.size()) throw std::invalid_argument("source bindings differ from lowering lineage");
            for (size_t i = 0; i < issued.size(); ++i)
                if (bindings[i].exchange != issued[i].exchange || bindings[i].exchange_id != issued[i].exchange_id ||
                        bindings[i].producer_stage != issued[i].producer_stage || bindings[i].shuffle_id != issued[i].shuffle_id ||
                        bindings[i].output_port != issued[i].output_port || bindings[i].buckets != issued[i].buckets ||
                        (bindings[i].reader && bindings[i].reader != issued[i].reader))
                    throw std::invalid_argument("source bindings are not the actual lowering-issued Exchange mapping");
        }
        bindings = std::move(issued);
    }
    auto ids = controller.ids(access, *definition);
    auto registry = NativeSourceShuffleStageRegistry::create(access, definition, std::move(bindings));
    if (source) {
        std::vector<NativeShuffleQueryStageBinding> issued;
        auto assembled = bind_source_lineage(access,source,proof,definition->plan(),issued,registry);
        if (!issued.empty()) input = assembled;
    }
    return NativeAdaptiveSparkPlanExec::create(access, input, context, ids, registry, services);
}
} // namespace lemo
