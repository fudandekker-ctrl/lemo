#include "lemo/spark_task/unary.hpp"
#include "lemo/execution/datasources/v2/merge_rows_exec.hpp"
#include "lemo/execution/sample_exec.hpp"
#include "lemo/spark_task/generate.hpp"
#include "lemo/execution/joins/full_outer_stage_exec.hpp"
#include "lemo/execution/replicate_rows_exec.hpp"
#include "lemo/execution/collect_metrics_exec.hpp"
#include "native_rdd_compile_internal.hpp"
#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/rdd_scan_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/common/cancelled.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/native_planning/fixed_input.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/sort_exec.hpp"
#include <unordered_set>
#include "lemo/catalyst/expressions/struct_field.hpp"
#include <limits>
#include <numeric>
namespace lemo {
namespace e = execution;
namespace c = catalyst;
namespace d = duckdb;
using namespace native_rdd_compile_detail;
std::vector<NativeRDDTaskInput> NativeBatchPlanningRDD::task_inputs() const {
    if(find_native_partition_input(*this))return {};
    Correspondence result;collect_correspondence(local_owner(*this),region(),result,true);return result;
}

void NativeBatchPlanningRDD::seal_for_execution() const { seal_for_execution(nullptr); }
void NativeBatchPlanningRDD::seal_for_execution(const NativeRDDCompiledRegion *prepared_inputless) const {
    auto access = e::CurrentAccess::get();
    (void)self();
    if (seal_state_ == SealState::Sealed) return;
    if (seal_state_ == SealState::Failed) c::PlanningFailure::rethrow(access, access.local(seal_failure_));
    if (seal_state_ == SealState::Sealing) throw std::logic_error("native RDD direct computation sealing is already in progress");
    seal_state_ = SealState::Sealing;
    try {
        const auto core = native_core();
        using Domain = NativeBatchRDD::DirectDomain;
        Domain domain = Domain::Shuffle;
        std::shared_ptr<const NativeRDDSealedCompute> capsule;
        std::vector<NativeFixedInputUris> inputs;
        std::shared_ptr<const NativeBatchRDD> boundary;
        auto expand_seed = self();
        const bool expanded = has_local_expand(*this);
        if (expanded) while (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(expand_seed))
            expand_seed = narrow->parent();
        const bool inputless_expand = expanded && (access.cast<const NativeRangePlanningRDD>(expand_seed) ||
            access.cast<const NativeLocalTablePlanningRDD>(expand_seed) || access.cast<const NativeOneRowPlanningRDD>(expand_seed) ||
            access.cast<const NativeEmptyPlanningRDD>(expand_seed));
        const auto source_topk=access.cast<const NativeTakeOrderedPlanningRDD>(self());
        if (inputless_expand || (source_topk && find_native_partition_input(*source_topk->parent())) || find_native_partition_input(*this) || find_native_one_row_input(*this) || inputless_empty_chain(*this) || dynamic_cast<const NativeLocalTablePlanningRDD *>(this) || dynamic_cast<const NativeRangePlanningRDD *>(this)) {
            NativeRDDCompiledRegion compiled;
            const bool complete_leaf_chain = find_native_one_row_input(*this) || inputless_empty_chain(*this) ||
                dynamic_cast<const NativeLocalTablePlanningRDD *>(this) || dynamic_cast<const NativeRangePlanningRDD *>(this);
            if (prepared_inputless && complete_leaf_chain) {
                require(prepared_inputless->output_layout && prepared_inputless->computation,
                    "native direct handoff requires its authenticated layout and computation");
                prepared_inputless->output_layout->validate_owner(*this);
                const auto schema = prepare_native_rdd_output_schema(*this);
                // Explicit EP storage may differ from the direct contract.
                if (prepared_inputless->output_layout->storage_schema() == schema) {
                    require(prepared_inputless->ports.empty() && prepared_inputless->source_port == 0 &&
                        prepared_inputless->computation->fragment().sources.empty(),
                        "native direct inputless handoff acquired external inputs");
                    compiled = *prepared_inputless;
                }
            }
            if (!compiled.computation) compiled = compile_native_rdd_region(*this);
            auto checked = std::move(compiled.computation);
            require(compiled.ports.empty() && compiled.source_port == 0 && checked->fragment().sources.empty(),
                "native inputless leaf computation fabricated external inputs");
            std::optional<uint32_t> recipe_partitions;
            if (const auto region = checked->region())
                for (const auto &node : region->nodes) if (node.partition_id) {
                    require(inputless_expand || native_range_value_input(*this),
                        "Region recipe direct binding requires its actual Expand or Range input");
                    recipe_partitions = uint32_t(get_num_partitions());
                }
            capsule = NativeRDDSealedCompute::prepare(std::move(checked), NativeRDDSealedCompute::Input::None,
                compiled.source_port, compiled.output_layout->storage_schema(), recipe_partitions);
            domain = recipe_partitions ? Domain::RegionRecipe :
                capsule->computation()->fragment().range_input ? Domain::Range :
                capsule->computation()->fragment().collection_partitions ? Domain::LocalCollection : Domain::Inputless;
        } else if (expanded && !access.cast<const NativeDataSourcePlanningRDD>(expand_seed)) {
            // A computed seed keeps its existing Worker-EP execution boundary.
            // One reachable file leaf does not prove one-to-one source splits
            // through Coalesce, Union, aggregation or selected Shuffle IO.
            domain = Domain::Shuffle; boundary = expand_seed->native_core();
        } else if (const auto window = find_native_window_input(*this)) {
            domain = Domain::Window; boundary = window->native_core();
        } else if (const auto coalesced = find_native_coalesced_input(*this)) {
            domain = Domain::Coalesced; boundary = coalesced->native_core();
        } else if (const auto union_rdd = find_native_union_input(*this)) {
            domain = Domain::Union; boundary = union_rdd->native_core();
        } else {
            const auto actual_inputs = task_inputs();
            // A single computed input is not a fixed-file boundary (for
            // example CollectLimit/TakeOrdered phases). Only the actual scan
            // boundary permits direct source binding; other domains retain
            // their existing Worker EP/selected Shuffle execution path.
            auto source_owner = self();
            for (;;) {
                if (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(source_owner)) source_owner = narrow->parent();
                else if (const auto aggregate = access.cast<const NativeAggregatePlanningRDD>(source_owner)) source_owner = aggregate->parent();
                else break;
            }
            const auto source = actual_inputs.size() == 1 && actual_inputs.front().owner == source_owner
                ? access.cast<const NativeDataSourcePlanningRDD>(source_owner) : nullptr;
            if (source && !source->cache_generation()) {
                const auto source_parts = source->partitions();
                const auto actual_parts = core->partitions();
                const auto fixed_parts = source->source_partitions();
                require(source_parts->size() == actual_parts->size() && source_parts->size() == fixed_parts.size(),
                    "native RDD direct source partition count differs from its actual core");
                for (size_t i = 0; i < source_parts->size(); ++i)
                    require(source_parts->at(i) == actual_parts->at(i) && source_parts->at(i)->index() == int32_t(i) &&
                        bool(std::dynamic_pointer_cast<const NativeSourceRDDPartition>(source_parts->at(i))),
                        "native RDD direct source partition identity differs from its actual core");
                auto compiled = compile_native_rdd_region(*this);
                inputs.reserve(fixed_parts.size());
                for (size_t i = 0; i < fixed_parts.size(); ++i)
                    inputs.push_back(native_fixed_uri_input(*fixed_parts[i], compiled.source_port));
                capsule = NativeRDDSealedCompute::prepare(std::move(compiled.computation), NativeRDDSealedCompute::Input::FixedSource,
                    compiled.source_port, compiled.output_layout->storage_schema());
                domain = Domain::FixedSource;
                boundary = source->native_core();
            }
        }
        // Publication owns only native values and the actual existing core.
        // No fallible work follows this single publication point.
        core->publish_direct_compute(domain, std::move(capsule), std::move(inputs), std::move(boundary));
        seal_state_ = SealState::Sealed;
    } catch (const std::bad_alloc &) {
        seal_state_ = SealState::Uninitialized; throw;
    } catch (const lemo::Cancelled &) {
        seal_state_ = SealState::Uninitialized; throw;
    } catch (...) {
        const auto original = std::current_exception();
        seal_state_ = SealState::Uninitialized;
        c::PlanningFailure::Ptr failure;
        try {
            failure = c::PlanningFailure::capture(access, original);
            seal_failure_ = access.member(failure);
        } catch (const std::bad_alloc &) { throw; }
        catch (const lemo::Cancelled &) { throw; }
        catch (...) { std::rethrow_exception(original); }
        seal_state_ = SealState::Failed;
        c::PlanningFailure::rethrow(access, failure);
    }
}

void NativeNarrowPlanningRDD::validate_input(e::SparkPlan::Ptr node, Ptr parent,
        NativeSortBinding::Ptr sort_binding, NativeLimitBinding::Ptr limit_binding,
        const std::shared_ptr<const NativeRDDPlanningServices> &services, const std::shared_ptr<SparkContext> &context) {
    auto access = e::CurrentAccess::get();
    if (const auto collector = access.cast<const e::CollectMetricsExec>(node)) {
        require(parent && parent->services() == services && parent->context() == context && !sort_binding && !limit_binding &&
            collector->child()->fast_equals(*parent->region()) && same_attributes(collector->child()->output(), parent->region()->output()),
            "CollectMetrics requires its actual same-query one-to-one parent");
        const auto layout = prepare_native_rdd_output_layout(parent);
        layout->validate_owner(*parent);
        return; // Kernel qualification is performed by the actual backend.
    }
    if(const auto full=access.cast<const e::joins::FullOuterStageExec>(node)) {
        const auto single=access.cast<const NativeShuffledPlanningRDD>(parent);
        require(single && !single->hash_binding() && !single->range_binding() && single->get_num_partitions()==1 &&
            access.cast<const c::SinglePartition>(single->region()->output_partitioning()) &&
            parent->services()==services && parent->context()==context && !sort_binding && !limit_binding &&
            full->child()->fast_equals(*parent->region()) && same_attributes(full->child()->output(),parent->region()->output()),
            "Full BNLJ phase requires its actual complete Single Shuffle parent");
        const auto layout=prepare_native_rdd_output_layout(parent);layout->validate_owner(*parent);
        require(full->output_ordering().empty() && access.cast<const c::SinglePartition>(full->output_partitioning()),
            "Full BNLJ phase changed its complete Single output domain");
        return;
    }
    if (const auto filter = access.cast<const e::FilterExec>(node); filter && parent)
        qualify_native_filter_nullability(*filter, *parent);
    if (is_merge_target_id_project(node)) {
        require(parent && parent->services() == services && parent->context() == context &&
            !sort_binding && !limit_binding && node->children()[0]->fast_equals(*parent->region()) &&
            same_attributes(node->children()[0]->output(), parent->region()->output()),
            "MERGE target ID requires its actual one-to-one input domain");
        auto layout = prepare_native_rdd_output_layout(parent);
        layout->validate_owner(*parent);
        return;
    }
    if (const auto merge = access.cast<const e::datasources::v2::MergeRowsExec>(node)) {
        require(!merge->output().empty(), "MergeRows requires a business output schema");
        require(parent && parent->services() == services && parent->context() == context &&
            !sort_binding && !limit_binding && merge->child()->fast_equals(*parent->region()) &&
            same_attributes(merge->child()->output(), parent->region()->output()),
            "MergeRows requires its actual complete same-query parent output");
        if (merge->check_cardinality())
            require(parent->region()->output_partitioning()->satisfies(*merge->required_child_distribution().front()),
                "MergeRows requires complete target row ID groups per Task");
        require(merge->references().subset_of(merge->child()->output_set()),
            "MergeRows action input is outside its child layout");
        const auto layout = prepare_native_rdd_output_layout(parent);
        layout->validate_owner(*parent);
        return;
    }
    if (parent && has_local_expand(*parent)) {
        require(node && (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node) ||
            (access.cast<const e::BaseLimitExec>(node) && limit_binding) ||
            (access.cast<const e::SortExec>(node) && sort_binding) || access.cast<const e::ExpandExec>(node) || access.cast<const e::ReplicateRowsExec>(node) || access.cast<const e::GenerateExec>(node)),
            "Expand requires an actual row-local consumer or certified Limit/Sort cutoff");
        for (const auto &expression : node->expressions())
            require(expression && expression->deterministic(), "Expand requires deterministic row-local consumers");
    }
    if (const auto sample = access.cast<const e::SampleExec>(node)) {
        require(parent && parent->services() == services && parent->context() == context &&
            !sort_binding && !limit_binding && sample->child()->fast_equals(*parent->region()) &&
            same_attributes(sample->output(), parent->region()->output()),
            "Sample requires its complete same-query input layout");
        auto source = parent;
        while (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(source)) {
            require(::lemo::is_native_projection(narrow->region()) || access.cast<const e::FilterExec>(narrow->region()),
                "Sample input currently requires deterministic P/F over a fixed scan");
            for (const auto &expression : narrow->region()->expressions())
                require(expression && expression->deterministic(), "Sample input has nondeterministic expressions");
            source = narrow->parent();
        }
        require(bool(access.cast<const NativeDataSourcePlanningRDD>(source)) && parent->get_num_partitions() >= 0,
            "Sample input currently requires a fixed scan");
        sample->validate_native_parameters(uint32_t(parent->get_num_partitions()));
        prepare_native_rdd_output_layout(parent)->validate_owner(*parent);
        return;
    }
    // Keep partition-sensitive consumers on the actual sampled occurrence domain.
    if (parent && native_sample_input(*parent)) {
        const auto sort = access.cast<const e::SortExec>(node);
        require(::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node) ||
            (sort && sort_binding && !sort->global() && sort->test_spill_frequency() <= 0) ||
            (access.cast<const e::LocalLimitExec>(node) && limit_binding),
            "Sample consumers require P/F, bound local Sort or LocalLimit");
    }
    if (const auto generate = access.cast<const e::GenerateExec>(node)) {
        require(parent && parent->services() == services && parent->context() == context &&
            !sort_binding && !limit_binding && node->children().size() == 1 &&
            node->children()[0]->fast_equals(*parent->region()) &&
            same_attributes(node->children()[0]->output(), parent->region()->output()),
            "Generate requires its actual complete same-query parent output");
        validate_native_collection_generate(*generate);
        const auto layout = prepare_native_rdd_output_layout(parent);
        layout->validate_owner(*parent);
        require(generate->output_ordering().empty() &&
            *generate->output_partitioning() == *parent->region()->output_partitioning(),
            "Generate changed its source partitioning or claimed output ordering");
        return;
    }
    if (const auto replicate = access.cast<const e::ReplicateRowsExec>(node)) {
        require(parent && parent->services() == services && parent->context() == context &&
            !sort_binding && !limit_binding && node->children().size() == 1 &&
            node->children()[0]->fast_equals(*parent->region()) &&
            same_attributes(node->children()[0]->output(), parent->region()->output()),
            "ReplicateRows requires its actual complete same-query parent output");
        const auto layout = prepare_native_rdd_output_layout(parent);
        layout->validate_owner(*parent);
        require(replicate->output_ordering().empty() && access.cast<const c::UnknownPartitioning>(replicate->output_partitioning()),
            "ReplicateRows cannot claim source ordering or distribution");
        return;
    }
    if (const auto expand = access.cast<const e::ExpandExec>(node)) {
        require(parent && parent->services() == services && parent->context() == context &&
            !expand->projections().empty() && !sort_binding && !limit_binding &&
            node->children().size() == 1 && node->children()[0]->fast_equals(*parent->region()) &&
            same_attributes(node->children()[0]->output(), parent->region()->output()),
            "Expand requires its actual complete same-query parent output");
        const auto topk = access.cast<const NativeTakeOrderedPlanningRDD>(parent);
        require(topk || access.cast<const NativeDataSourcePlanningRDD>(parent) || access.cast<const NativeNarrowPlanningRDD>(parent) ||
            access.cast<const NativeShuffledPlanningRDD>(parent) || access.cast<const NativeJoinPlanningRDD>(parent) ||
            access.cast<const NativeCartesianPlanningRDD>(parent) || access.cast<const NativeWindowPlanningRDD>(parent) ||
            access.cast<const NativeCollectLimitPlanningRDD>(parent) || access.cast<const NativeCollectTailPlanningRDD>(parent) ||
            access.cast<const NativeBroadcastJoinPlanningRDD>(parent) || access.cast<const NativeAggregatePlanningRDD>(parent) ||
            access.cast<const NativeLocalTablePlanningRDD>(parent) || access.cast<const NativeRangePlanningRDD>(parent) ||
            access.cast<const NativeOneRowPlanningRDD>(parent) || access.cast<const NativeEmptyPlanningRDD>(parent) ||
            access.cast<const NativeUnionPlanningRDD>(parent) || access.cast<const NativeCoalescedPlanningRDD>(parent),
            "Expand parent has no installed complete-output qualification");
        if (const auto window = access.cast<const NativeWindowPlanningRDD>(parent)) window->validate();
        if (topk) qualify_take_ordered_final_output(*topk);
        if (access.cast<const NativeCollectLimitPlanningRDD>(parent) || access.cast<const NativeCollectTailPlanningRDD>(parent))
            qualify_native_collection_final_output(*parent);
        const auto layout = prepare_native_rdd_output_layout(parent);
        layout->validate_owner(*parent);
        require(access.cast<const c::UnknownPartitioning>(expand->output_partitioning()) && expand->output_ordering().empty(),
            "Expand must not inherit its seed distribution or ordering");
        const auto output = expand->output();
        for (const auto &attribute : output)
            require(attribute && !native_value_codec_type(attribute->data_type()), "Expand requires direct native scalar output storage");
        for (const auto &projection : expand->projections()) {
            require(projection.size() == output.size(), "Expand projection width differs from output");
            for (size_t i = 0; i < projection.size(); ++i)
                require(projection[i] && projection[i]->resolved() && projection[i]->deterministic() &&
                    projection[i]->data_type().EqualsIncludingCollation(output[i]->data_type()) &&
                    c::same_type_annotations(projection[i]->type_annotations(), output[i]->type_annotations()) &&
                    (output[i]->nullable() || !projection[i]->nullable()), "Expand projection type/nullability is not qualified");
        }
        return; // Native compilation and Worker restoration revalidate no-throw projection fields.
    }
    const bool collection_final = access.cast<const NativeCollectLimitPlanningRDD>(parent) ||
        access.cast<const NativeCollectTailPlanningRDD>(parent);
    if (collection_final) {
        qualify_native_collection_final_output(*parent);
        require(node && (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node) ||
            (access.cast<const e::BaseLimitExec>(node) && limit_binding) ||
            (access.cast<const e::SortExec>(node) && sort_binding)),
            "native collection Final requires actual P/F or a bound Limit/Sort consumer");
        for (const auto &expression : node->expressions()) require(expression && expression->deterministic(),
            "native collection Final requires deterministic local consumers");
    }
    const auto topk = e::CurrentAccess::get().cast<const NativeTakeOrderedPlanningRDD>(parent);
    const auto coalesced = parent ? find_native_coalesced_input(*parent) : nullptr;
    const auto union_rdd = parent ? find_native_union_input(*parent) : nullptr;
    const auto window = parent ? find_native_window_input(*parent) : nullptr;
    if (window) {
        require(node && (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node) ||
            (access.cast<const e::BaseLimitExec>(node) && limit_binding) ||
            (access.cast<const e::SortExec>(node) && sort_binding)),
            "native Window requires actual P/F or a bound Limit/Sort consumer");
        for (const auto &expression : node->expressions()) require(expression && expression->deterministic(),
            "native Window requires deterministic consumers");
    }
    if (union_rdd) {
        require(node && (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node) ||
            (access.cast<const e::BaseLimitExec>(node) && limit_binding) ||
            (access.cast<const e::SortExec>(node) && sort_binding)),
            "native Union requires actual P/F or a bound Limit/Sort consumer");
        for (const auto &expression : node->expressions()) require(expression && expression->deterministic(),
            "native Union requires deterministic Project/Filter consumers");
    }
    if (coalesced) {
        require(node && (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node) ||
            (access.cast<const e::BaseLimitExec>(node) && limit_binding) ||
            (access.cast<const e::SortExec>(node) && sort_binding)),
            "native Coalesce requires actual P/F or a bound Limit/Sort consumer");
        for (const auto &expression : node->expressions()) require(expression && expression->deterministic(),
            "native Coalesce requires deterministic Project/Filter consumers");
    }
    if (topk) {
        require(node && (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node) ||
            (access.cast<const e::BaseLimitExec>(node) && limit_binding) ||
            (access.cast<const e::SortExec>(node) && sort_binding)),
            "native TopK Final requires actual P/F or a bound Limit/Sort consumer");
        qualify_take_ordered_final_output(*topk);
    }
    if(parent && access.cast<const NativeWindowGroupLimitPlanningRDD>(parent)) {
        require(node && (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node) ||
            (access.cast<const e::SortExec>(node) && sort_binding)) && !limit_binding,
            "WindowGroupLimit consumers require deterministic P/F or an authenticated Sort");
        for(const auto &expression:node->expressions())require(expression && expression->deterministic(),
            "WindowGroupLimit requires deterministic local consumers");
    }
    const auto partition_input=parent?find_native_partition_input(*parent):NativeBatchPlanningRDD::Ptr{};
    if(partition_input)if(const auto sort=access.cast<const e::SortExec>(node)) {
        require(!sort->sort_order().empty() && sort->test_spill_frequency()<=0 &&
            (!sort->global() || (parent->get_num_partitions()>0 &&
             parent->region()->output_partitioning()->satisfies(*sort->required_child_distribution()[0]))),
            "partition Sort requires ordering and its prepared distribution without Spark test-spill hooks");
        for(const auto &key:sort->sort_order()) {
            const auto ref=access.cast<const c::AttributeReference>(key->child());
            require(ref && !native_value_codec_type(ref->data_type()),"partition Sort requires direct scalar AttributeReference keys");
        }
    }
    if(partition_input && (access.cast<const NativeRangePlanningRDD>(partition_input) || partition_input->get_num_partitions()>0))
        require(node && (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node) || access.cast<const e::LocalLimitExec>(node) ||
            (access.cast<const e::GlobalLimitExec>(node) && parent->get_num_partitions()==1 &&
             access.cast<const c::SinglePartition>(parent->region()->output_partitioning())) ||
            (access.cast<const e::SortExec>(node) && sort_binding)) &&
            (!sort_binding || access.cast<const e::SortExec>(node)),
            "partition input requires P/F, LocalLimit, local Sort or actual Single GlobalLimit");
    if (parent && find_native_one_row_input(*parent))
        require(node && (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node) ||
            (access.cast<const e::BaseLimitExec>(node) && limit_binding) ||
            (access.cast<const e::SortExec>(node) && sort_binding)),
            "OneRowRelation requires actual P/F or a bound Limit/Sort consumer");
    if(parent && access.cast<const NativeCartesianPlanningRDD>(parent))
        // Sort/Limit consume the complete pair output via the existing typed
        // cutoff. They must not be replayed inside either map preparation.
        require(node && (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node) ||
            (access.cast<const e::BaseLimitExec>(node) && limit_binding) ||
            (access.cast<const e::SortExec>(node) && sort_binding)),
            "Cartesian requires actual P/F or a bound Limit/Sort consumer");
    require(node && parent &&
        (e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(parent) || e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(parent) ||
         e::CurrentAccess::get().cast<const NativeWindowGroupLimitPlanningRDD>(parent) || e::CurrentAccess::get().cast<const NativeCartesianPlanningRDD>(parent) || e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(parent) || e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(parent) || e::CurrentAccess::get().cast<const NativeBroadcastJoinPlanningRDD>(parent) ||
         e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(parent) ||
         (e::CurrentAccess::get().cast<const NativeLocalTablePlanningRDD>(parent)) || e::CurrentAccess::get().cast<const NativeRangePlanningRDD>(parent) ||
         e::CurrentAccess::get().cast<const NativeOneRowPlanningRDD>(parent) || e::CurrentAccess::get().cast<const NativeEmptyPlanningRDD>(parent) || topk || collection_final || coalesced || union_rdd || window) &&
        parent->services() == services && parent->context() == context,
        "native narrow backend requires its real same-query parent RDD");
}

} // namespace lemo
