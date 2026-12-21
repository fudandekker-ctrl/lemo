#include "input_analysis.hpp"
#include "region_analysis.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <algorithm>
#include <functional>
#include <set>
#include <unordered_set>

namespace lemo::native_rdd_execution_detail {
InputAnalysis analyze_inputs(const e::PlanningBorrow<const NativeBatchPlanningRDD> &root,
        const std::vector<NativeRDDPath> &source_read_paths, bool capture_occurrences) {
    const auto conf=::lemo::sql::internal::SQLConf::get();
    AdaptiveShuffleReadPolicy read_policy;
    read_policy.enabled=conf->adaptive_execution_enabled();
    read_policy.coalesce=conf->coalesce_shuffle_partitions_enabled();
    read_policy.parallelism_first=conf->coalesce_partitions_parallelism_first();
    read_policy.advisory_bytes=uint64_t(conf->advisory_partition_size_in_bytes());
    read_policy.minimum_bytes=uint64_t(conf->coalesce_partitions_min_partition_size());
    e::PlanningBorrow<const NativeShuffledPlanningRDD> eligible_shuffle;
    auto candidate_root=root;
    bool deterministic_prefix=true;
    while(const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(candidate_root)) {
        if(!::lemo::is_native_projection(narrow->region()) &&
                !e::CurrentAccess::get().cast<const e::FilterExec>(narrow->region()))break;
        for(const auto &expression:narrow->region()->expressions())
            deterministic_prefix &= expression && expression->deterministic();
        candidate_root=narrow->parent();
    }
    const auto final=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(candidate_root);
    if(deterministic_prefix && final) {
        if(final->phase_binding()->phase()==c::AggregateMode::Final &&
                !final->phase_binding()->group_input_ordinals().empty()) {
            const auto shuffle=aggregate_shuffle_reader(final);
            const auto exchange=shuffle?e::CurrentAccess::get().cast<const e::exchange::ShuffleExchangeExec>(shuffle->actual_exchange()):e::PlanningBorrow<const e::exchange::ShuffleExchangeExec>{};
            // The first closed read domain has no per-Exchange advisory
            // override. Such overrides retain the original static reader.
            if(shuffle && shuffle->hash_binding() && exchange &&
                    exchange->shuffle_origin()==e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS &&
                    !exchange->advisory_partition_size() && conf->adaptive_apply_final_stage_shuffle_optimizations()) {
                validate_aggregate(final);eligible_shuffle=shuffle;
            }
        }
    }
    auto lineage = regions(root);
    std::vector<RequestedRead> requested_reads;
    require(source_read_paths.size() <= 10000,"source read occurrence capacity");
    std::set<NativeRDDPath> unique_read_paths;
    for (const auto &path : source_read_paths) {
        require(unique_read_paths.insert(path).second,"duplicate source read occurrence path");
        requested_reads.push_back(locate_read(root,lineage,path));
    }
    // Capture ordinary Hash read occurrences on the actual lowering tree.
    // Explicit source-replan cuts keep their original physical paths and clip
    // historical producer subtrees; optional captures never enable a read.
    NativeRDDPath read_path;
    const std::function<void(e::PlanningBorrow<const NativeBatchPlanningRDD>)> capture =
        [&](e::PlanningBorrow<const NativeBatchPlanningRDD> node) {
        if (unique_read_paths.count(read_path) || requested_reads.size() >= 10000) return;
        if (const auto reader = e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(node);
                reader && reader->hash_binding()) {
            auto requested = locate_read(root,lineage,read_path);
            requested.required = false;
            requested_reads.push_back(std::move(requested));
        }
        if (const auto join = e::CurrentAccess::get().cast<const NativeBroadcastJoinPlanningRDD>(node)) {
            for (uint32_t i=0;i<2;++i) {
                read_path.push_back(i);capture(join->logical_input(i==1));read_path.pop_back();
            }
            return;
        }
        const auto children = node->inputs();
        for (size_t i=0;i<children.size();++i) {
            const auto child = e::CurrentAccess::get().cast<const NativeBatchPlanningRDD>(children[i]);
            if (!child) continue;
            read_path.push_back(uint32_t(i));capture(child);read_path.pop_back();
        }
    };
    if (capture_occurrences && read_policy.enabled && read_policy.coalesce) capture(root);
    // Selected grouped Final and inherited Window input chains publish their
    // actual native field lineage. A Partial may retain an existing complete
    // Hash domain; an arbitrary map input still cannot acquire bucket lineage.
    std::unordered_set<const NativeBatchPlanningRDD *> keyed_sort_inputs, keyed_readers, keyed_finals, keyed_outputs;
    for(const auto &region:lineage) {
        const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(region.boundary);
        if(!aggregate || aggregate->phase_binding()->phase()!=c::AggregateMode::Final ||
                aggregate->phase_binding()->group_input_ordinals().empty())continue;
        const auto shuffle=aggregate_shuffle_reader(aggregate);
        if(!shuffle || !shuffle->hash_binding() || aggregate->parent()==shuffle)continue;
        validate_aggregate(aggregate);
        auto input=aggregate->parent();
        while(input!=shuffle) {
            const auto sorted=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(input);
            require(sorted && e::CurrentAccess::get().cast<const e::SortExec>(sorted->region()),
                "keyed Final input lineage requires its actual ordering-only Sort chain");
            keyed_sort_inputs.insert((input ? &*input : nullptr));input=sorted->parent();
        }
        keyed_readers.insert((shuffle ? &*shuffle : nullptr));
        // A SortAggregate may project away every visible ordering key. Its
        // merge still needs the real input bucket lineage, but the result then
        // has no ordered/Hash output tuple for a downstream consumer to inherit.
        if(!aggregate->phase_binding()->is_sort_aggregate() ||
            !aggregate->phase_binding()->output_ordering().empty())
            keyed_finals.insert((aggregate ? &*aggregate : nullptr));
    }
    // Inherited Window domains need actual native field lineage for every
    // computed producer, up to the original complete Shuffle read.
    std::unordered_set<const NativeBatchPlanningRDD *> window_inputs;
    std::function<void(e::PlanningBorrow<const NativeBatchPlanningRDD>)> retain_window_input;
    retain_window_input=[&](e::PlanningBorrow<const NativeBatchPlanningRDD> input) {
        if(!input || !window_inputs.insert(&*input).second)return;
        if(const auto reader=e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(input)) {
            if(reader->hash_binding())keyed_readers.insert(&*reader);
            return;
        }
        if(const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(input)) {
            if(e::CurrentAccess::get().cast<const e::SortExec>(narrow->region()))keyed_sort_inputs.insert(&*narrow);
            else keyed_outputs.insert(&*narrow);
            retain_window_input(narrow->parent());return;
        }
        if(const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(input)) {
            const auto phase=aggregate->phase_binding();
            const auto reader=phase->phase()==c::AggregateMode::Final
                ? aggregate_shuffle_reader(aggregate)
                : e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
            if(reader && reader->hash_binding()) {
                keyed_finals.insert(&*aggregate);retain_window_input(aggregate->parent());
            } else if(phase->inherits_group_hash()) {
                if(phase->phase()==c::AggregateMode::Partial)keyed_outputs.insert(&*aggregate);
                else keyed_finals.insert(&*aggregate);
                retain_window_input(aggregate->parent());
            }
            return;
        }
        if (const auto candidate = e::CurrentAccess::get().cast<const NativeWindowGroupLimitPlanningRDD>(input)) {
            // Both Final and a retained Partial preserve the input fields. Neither
            // proves bucket ownership without the actual upstream Hash read.
            if (!candidate->hash_reader()) retain_window_input(candidate->parent());
            return;
        }
        if(const auto previous=e::CurrentAccess::get().cast<const NativeWindowPlanningRDD>(input)) {
            if(!previous->window_binding()->direct_hash_input())retain_window_input(previous->parent());
            return; // Its own Window lineage is authenticated by the compiler.
        }
        if(const auto join=e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(input)) {
            keyed_outputs.insert(&*input);
            for(bool side:{false,true})if(join->computed_input(side))
                retain_window_input(side?join->right_input():join->left_input());
            return;
        }
        if(const auto join=e::CurrentAccess::get().cast<const NativeBroadcastJoinPlanningRDD>(input)) {
            if(!join->is_nested_loop() && !join->has_computed_keys()) {
                keyed_outputs.insert(&*input);retain_window_input(join->stream());
            }
        }
    };
    for(const auto &region:lineage)if(const auto window=e::CurrentAccess::get().cast<const NativeWindowPlanningRDD>(region.boundary))
        if(window->get_num_partitions()>1 && window->window_binding()->hash_binding() &&
                !window->window_binding()->direct_hash_input())
            retain_window_input(window->parent());
    // A local state Final consumes its actual Partial partitions. Seal the
    // inherited grouping fields along the prefix back to the real Hash source,
    // rather than relying only on SparkPlan partitioning metadata.
    for(const auto &region:lineage)if(const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(region.boundary)) {
        const auto phase=aggregate->phase_binding();
        if(phase->phase()==c::AggregateMode::Final && phase->local_partial_producer() && aggregate->get_num_partitions()>1) {
            validate_aggregate(aggregate);
            retain_window_input(aggregate->parent());
        }
        if(phase->phase()==c::AggregateMode::Complete && phase->inherits_group_hash()) {
            validate_aggregate(aggregate);retain_window_input(aggregate->parent());
        }
        // A global grouping merge (with or without ordinary aggregate states)
        // can inherit the complete Hash tuple. Seal both phases and their
        // actual source when EnsureRequirements omits a redundant Shuffle.
        if(phase->phase()==c::AggregateMode::PartialMerge && phase->distinct_key_merge() && phase->inherits_group_hash()) {
            validate_aggregate(aggregate);
            retain_window_input(aggregate);
        }
    }
    for(const auto &region:lineage)if(const auto join=e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(region.boundary)) {
        join->validate_inputs();
        if(!join->single_input_domain())for(bool side:{false,true})if(join->computed_input(side))
            retain_window_input(side?join->right_input():join->left_input());
    }
    return {root, std::move(read_policy), eligible_shuffle, std::move(lineage), std::move(requested_reads),
        std::move(keyed_sort_inputs), std::move(keyed_readers), std::move(keyed_finals), std::move(keyed_outputs)};
}
} // namespace lemo::native_rdd_execution_detail
