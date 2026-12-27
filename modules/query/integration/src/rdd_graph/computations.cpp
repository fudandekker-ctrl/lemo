#include "lemo/execution/exchange/exchange.hpp"
#include "lemo/execution/adaptive/broadcast_query_stage_exec.hpp"
#include "lemo/spark_task/unary.hpp"
#include "lemo/execution/datasources/v2/merge_rows_exec.hpp"
#include "lemo/execution/sample_exec.hpp"
#include "lemo/catalyst/expressions/ranking_window_functions.hpp"
#include "lemo/execution/joins/full_outer_stage_exec.hpp"
#include "lemo/execution/query_execution_errors.hpp"
#include "../native_rdd_execution_internal.hpp"
#include "computation_records.hpp"
#include "input_analysis.hpp"
#include "read_domains.hpp"
#include "column_binding.hpp"
#include "lemo/common/compilation_diagnostic_scope.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/execution/replicate_rows_exec.hpp"
#include "lemo/execution/generate_exec.hpp"
#include "lemo/execution/collect_metrics_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/rdd_scan_exec.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/local_table_scan_exec.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/native_planning/aggregate_state_binding.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/native_planning/catalyst_aggregate_window.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/catalyst/plans/join_types.hpp"
#include <functional>
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include "lemo/native_planning/hash_contract.hpp"
#include "lemo/compilation/execution_regions.hpp"
#include "lemo/compilation/adaptive_plan.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/plan/source_inputs.hpp"
#include "lemo/plan/capacity.hpp"
#include "lemo/rdd/dependency.hpp"
#include <algorithm>
#include <chrono>
#include <exception>
#include <set>
#include <typeinfo>
#include <unordered_map>
#include <unordered_set>

namespace lemo::native_rdd_execution_detail {
namespace pc = p::compilation;
namespace {
// Keep a single clock cursor across all regions, including early continues.
// Per-region log records would perturb the work being measured.
class DescriptionTiming {
public:
    enum Phase {
        ColumnFacts, Boundary, Layout, InputColumns, Provenance, OutputColumns,
        Node, Validation, Partitions, Selection, Encoding, Special, Count
    };

    DescriptionTiming() noexcept = default;
    DescriptionTiming(const DescriptionTiming &) = delete;
    DescriptionTiming &operator=(const DescriptionTiming &) = delete;

    void enter(Phase next) noexcept {
        if (!enabled_) return;
        finish_phase();
        phase_ = next;
        if (next == Boundary) ++regions_;
    }

    ~DescriptionTiming() noexcept {
        if (!enabled_) return;
        finish_phase();
        log_planning_decision("native_read", "computation_description_timing", [&](LogRecord &record) {
            record.field("begin_steady_ns", begin_).field("duration_ns", previous_ - begin_)
                .field("completed", uint64_t(std::uncaught_exceptions() == exceptions_))
                .field("regions_started", regions_)
                .field("column_facts_ns", elapsed_[ColumnFacts])
                .field("boundary_ns", elapsed_[Boundary])
                .field("layout_ns", elapsed_[Layout])
                .field("input_columns_ns", elapsed_[InputColumns])
                .field("provenance_ns", elapsed_[Provenance])
                .field("output_columns_ns", elapsed_[OutputColumns])
                .field("node_ns", elapsed_[Node])
                .field("validation_ns", elapsed_[Validation])
                .field("partitions_ns", elapsed_[Partitions])
                .field("selection_ns", elapsed_[Selection])
                .field("encoding_ns", elapsed_[Encoding])
                .field("special_ns", elapsed_[Special]);
        });
    }

private:
    void finish_phase() noexcept {
        const auto now = ticks();
        elapsed_[phase_] += now - previous_;
        previous_ = now;
    }

    static uint64_t ticks() noexcept {
        using namespace std::chrono;
        return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();
    }
    const bool enabled_ = lemo_query_trace_enabled();
    const int exceptions_ = std::uncaught_exceptions();
    uint64_t elapsed_[Count]{};
    uint64_t regions_ = 0;
    Phase phase_ = ColumnFacts;
    const uint64_t begin_ = enabled_ ? ticks() : 0;
    uint64_t previous_ = begin_;
};

bool matches_default_output(const ComputationOutput &output, const NativeBatchPlanningRDD::Ptr &owner) {
    if (output.layout->owner() != owner) return false;
    // An explicit storage override may happen to equal the default. Compare it
    // against the independently prepared default instead of inferring its origin.
    if (!output.layout->is_default_storage())
        return output.schema == prepare_native_rdd_output_schema(*owner);
    output.layout->validate_owner(*owner);
    return output.schema == output.layout->storage_schema();
}
} // namespace
ComputationDescription describe_computations(const e::PlanningBorrow<const NativeBatchPlanningRDD> &root,
        const InputAnalysis &inputs, p::PlanIdentity identity, p::SessionId session,
        const std::optional<StorageSchema> &storage_output_schema, bool private_wide_integer_result) {
    ComputationDescription descriptions;
    const auto &lineage = inputs.lineage;
    const auto &keyed_sort_inputs = inputs.keyed_sort_inputs;
    const auto &keyed_readers = inputs.keyed_readers;
    const auto &keyed_finals = inputs.keyed_finals;
    const auto &keyed_outputs = inputs.keyed_outputs;
    auto &encodings = descriptions.encodings;
    auto &outputs = descriptions.outputs;
    auto &job_shuffles = descriptions.job_shuffles;
    auto &job_broadcasts = descriptions.job_broadcasts;
    auto &graph = descriptions.graph; graph.identity = identity; graph.session = session;
    graph.execution.partition_count = uint32_t(root->get_num_partitions());
    graph.execution.strategy_reason = "Spark SQLExecutionRDD native Source/Narrow/Union/Coalesce/Shuffle/Inner-LeftOuter-RightOuter-FullOuter-Semi-Anti-SHJ/Sort/Window/Partial-Final DAG / selected closed Task regions";
    uint64_t next_node = 1, next_dataset = 1, next_value = 1, next_region = 1, next_source = 1;
    uint32_t next_computation = 1, next_exchange = 1;
    DescriptionTiming timing;
    collect_column_facts(root,lineage,descriptions.column_facts,private_wide_integer_result);
    const auto &order_columns = descriptions.column_facts.order_columns;
    const ColumnSemantics column_semantics(descriptions.column_facts);
    const auto columns=[&](const e::SparkPlan::Attributes &attributes,const InputReferences &references, bool preserve_group_keys = false) {
        require(attributes.size()==references.size(),"native output expression provenance width differs");
        p::Columns output;
        for(size_t i=0;i<attributes.size();++i) {
            auto column=column_semantics.describe_column(attributes[i]);
            const p::PhysicalColumn *inherited=references[i]?&*references[i]:nullptr;
            if(!column_semantics.inherit(column,inherited,preserve_group_keys))column.value=p::ValueId(next_value++);
            // Computed values and Union positions remain fresh per ordinal,
            // even if an output declaration happens to repeat an ExprId.
            output.push_back(std::move(column));
        }
        return output;
    };
    // Storage slots belong to the actual RDD layout. A row-domain carrier has
    // no Catalyst attribute/ExprId: its ValueId exists only in this compilation.
    const auto layout_columns = [&](const NativeRDDOutputLayout &layout,const InputReferences &references, bool preserve_group_keys = false) {
        const auto business = columns(layout.business_attributes(),references,preserve_group_keys);
        const auto &mapping = layout.business_to_storage();
        const auto &schema = layout.storage_schema();
        require(mapping.size() == business.size(), "native output layout business mapping width differs");
        p::Columns output(schema.size());
        std::vector<bool> assigned(schema.size(), false);
        for (size_t i = 0; i < business.size(); ++i) {
            const auto slot = mapping[i];
            require(slot < output.size() && !assigned[slot], "native output layout business mapping is not injective");
            output[slot] = business[i]; assigned[slot] = true;
        }
        if (const auto carrier = layout.row_carrier_ordinal()) {
            require(business.empty() && *carrier < output.size() && !assigned[*carrier] && schema.size() == 1 &&
                schema[*carrier].type == encode_duckdb_storage_type(duckdb::LogicalType::BIGINT) && !schema[*carrier].nullable,
                "native row-domain layout is not the qualified zero-business BIGINT carrier");
            output[*carrier] = {p::ValueId(next_value++), schema[*carrier].name, duckdb::LogicalType::BIGINT,
                false, p::ValueRole::RowWitness, {}};
            assigned[*carrier] = true;
        }
        require(std::all_of(assigned.begin(), assigned.end(), [](bool value) { return value; }),
            "native output layout has an undeclared storage slot");
        return output;
    };
    uint64_t task_count=0;
    ReadDomainBinder read_domains(descriptions, inputs, next_exchange);
    const auto shuffle_read=[&](size_t region,uint32_t computation,pc::ComputationPartition &task,uint32_t port,
            const ShuffleReadBinding &binding,uint32_t bucket) {
        read_domains.shuffle_read(region,computation,task,port,binding,bucket);
    };
    for(size_t ordinal=0;ordinal<lineage.size();++ordinal) {
        timing.enter(DescriptionTiming::Boundary);
        const auto &region=lineage[ordinal];
        const auto source=e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(region.boundary);
        const auto &coalesced=region.coalesced;
        const auto grouped=e::CurrentAccess::get().cast<const NativeCoalescedPlanningRDD>(region.boundary);
        const bool grouped_body=grouped && region.root==grouped;
        const auto united=e::CurrentAccess::get().cast<const NativeUnionPlanningRDD>(region.boundary);
        const bool united_body=united && region.root==united;
        const bool union_after_cutoff=united && !united_body;
        const auto one_row=e::CurrentAccess::get().cast<const NativeOneRowPlanningRDD>(region.boundary);
        const auto empty_branch=e::CurrentAccess::get().cast<const NativeEmptyPlanningRDD>(region.boundary);
        const auto source_topk=e::CurrentAccess::get().cast<const NativeTakeOrderedPlanningRDD>(region.root);
        const auto topk_input=source_topk?find_native_partition_input(*source_topk->parent()):NativeBatchPlanningRDD::Ptr{};
        const auto local_table=e::CurrentAccess::get().cast<const NativeLocalTablePlanningRDD>(topk_input?topk_input:region.boundary);
        const auto range_value = native_range_value_input(*region.root);
        const bool range_value_body = range_value && range_value == region.boundary;
        const auto range = range_value_body ? e::PlanningBorrow<const NativeRangePlanningRDD>{} :
            e::CurrentAccess::get().cast<const NativeRangePlanningRDD>(topk_input ? topk_input : region.boundary);
        const auto shuffle=e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(region.boundary);
        const auto cartesian=e::CurrentAccess::get().cast<const NativeCartesianPlanningRDD>(region.boundary);
        const bool cartesian_body=cartesian && region.root==cartesian;
        const auto join=e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(region.boundary);
        const bool join_body=join && region.root==join;
        const auto broadcast=e::CurrentAccess::get().cast<const NativeBroadcastJoinPlanningRDD>(region.boundary);
        const bool broadcast_body=broadcast && region.root==broadcast;
        const auto broadcast_join = broadcast_body ?
            e::CurrentAccess::get().cast<const e::joins::BaseJoinExec>(broadcast->region()) :
            e::PlanningBorrow<const e::joins::BaseJoinExec>{};
        const auto nullable_mark = broadcast_join ?
            e::CurrentAccess::get().cast<const c::NullableMarkJoin>(broadcast_join->join_type()) :
            e::PlanningBorrow<const c::NullableMarkJoin>{};
        const auto broadcast_exists = broadcast_join ?
            e::CurrentAccess::get().cast<const c::ExistenceJoin>(broadcast_join->join_type()) :
            e::PlanningBorrow<const c::ExistenceJoin>{};
        const bool left_single = broadcast_join &&
            bool(e::CurrentAccess::get().cast<const c::LeftSingle>(broadcast_join->join_type()));
        const auto broadcast_hash = e::CurrentAccess::get().cast<const e::joins::BroadcastHashJoinExec>(broadcast_join);
        const bool null_aware_anti = broadcast_hash && broadcast_hash->is_null_aware_anti_join();
        const auto sort=e::CurrentAccess::get().cast<const e::SortExec>(region.boundary->region());
        const bool sort_body=sort && region.root==region.boundary;
        const auto topk=e::CurrentAccess::get().cast<const NativeTakeOrderedPlanningRDD>(region.boundary);
        const bool topk_body=topk && region.root==topk;
        const bool topk_final=topk_body && topk->phase_binding()->scope()==NativeTakeOrderedScope::Final;
        const auto topk_parent_shuffle=topk_final?e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(topk->parent()):e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
        const auto topk_shuffle=topk_parent_shuffle && topk_parent_shuffle->take_ordered_origin() &&
            topk_parent_shuffle->take_ordered_origin()->fast_equals(*topk->region())?
            topk_parent_shuffle:e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
        const auto tail=e::CurrentAccess::get().cast<const NativeCollectTailPlanningRDD>(region.boundary);
        const bool tail_body=tail && region.root==tail;
        const bool tail_final=tail_body && tail->phase_binding()->scope()==NativeCollectTailScope::Final;
        const auto collect=e::CurrentAccess::get().cast<const NativeCollectLimitPlanningRDD>(region.boundary);
        const bool collect_body=collect && region.root==collect;
        const bool collect_final=collect_body && collect->phase_binding()->scope()==NativeCollectLimitScope::Final;
        const auto limit=e::CurrentAccess::get().cast<const e::BaseLimitExec>(region.boundary->region());
        const bool limit_body=limit && region.root==region.boundary;
        const auto candidate=e::CurrentAccess::get().cast<const NativeWindowGroupLimitPlanningRDD>(region.boundary);
        const bool candidate_body=candidate && region.root==candidate;
        NativeRDDTaskInput candidate_input;
        if (candidate_body) {
            // task_inputs validates both the candidate and its actual Partial/Final lineage.
            const auto inputs = candidate->task_inputs();
            require(inputs.size() == 1, "WindowGroupLimit lost its exact Task cutoff");
            candidate_input = inputs.front();
        }
        const auto candidate_reader=candidate_body?candidate->hash_reader():e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
        const auto window=e::CurrentAccess::get().cast<const NativeWindowPlanningRDD>(region.boundary);
        const bool window_body=window && region.root==window;
        const auto window_input = window_body ? resolve_window_input(*window) : WindowInput{};
        const auto &ntile_reader = window_input.range_reader;
        const auto &window_reader = window_input.hash_reader;
        const bool window_after_cutoff=window && !window_body;
        const auto full_boundary = native_full_outer_input(*region.root);
        const auto expand_boundary = full_boundary ? full_boundary : native_expand_input(*region.root);
        const bool expand_after_cutoff = expand_boundary && expand_boundary != region.root;
        const auto local_owner=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root);
        const auto local_mapping=local_owner && !find_native_partition_input(*region.root) && !window_after_cutoff?native_ordered_local_input_mapping(*local_owner):
            std::optional<std::vector<std::optional<uint32_t>>>{};
        const bool local_body=region.root==region.boundary && bool(local_mapping);
        const auto expand=e::CurrentAccess::get().cast<const e::ExpandExec>(region.root->region());
        const auto replicate=e::CurrentAccess::get().cast<const e::ReplicateRowsExec>(region.root->region());
        const auto generate=e::CurrentAccess::get().cast<const e::GenerateExec>(region.root->region());
        const auto merge_rows=e::CurrentAccess::get().cast<const e::datasources::v2::MergeRowsExec>(region.root->region());
        const bool merge_id=is_merge_target_id_project(region.root->region());
        const bool generated_body=bool(expand) || bool(replicate) || bool(generate) || bool(merge_rows) || merge_id;
        const auto sample = e::CurrentAccess::get().cast<const e::SampleExec>(region.root->region());
        const auto sample_boundary = e::CurrentAccess::get().cast<const e::SampleExec>(region.boundary->region());
        const bool sample_body = bool(sample);
        const bool sample_after_cutoff = sample_boundary && !sample_body;
        const auto full_stage=e::CurrentAccess::get().cast<const e::joins::FullOuterStageExec>(region.root->region());
        const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(region.boundary);
        const bool aggregate_body=aggregate && region.root==aggregate;
        const bool expanded_partial = aggregate_body && aggregate->phase_binding()->phase() == c::AggregateMode::Partial &&
            native_expand_in_local_lineage(*aggregate->parent());
        const bool final_aggregate=aggregate_body && aggregate->phase_binding()->phase()==c::AggregateMode::Final;
        const auto aggregate_shuffle=final_aggregate?aggregate_shuffle_reader(aggregate):e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
        const bool direct_final_aggregate=final_aggregate && aggregate_shuffle && aggregate->parent()==aggregate_shuffle;
        const bool local_final_aggregate=final_aggregate && bool(aggregate->phase_binding()->local_partial_producer());
        const bool single_shuffle_final=final_aggregate && aggregate_shuffle && !aggregate_shuffle->hash_binding();
        if(single_shuffle_final)require(
            e::CurrentAccess::get().cast<const c::SinglePartition>(aggregate_shuffle->region()->output_partitioning()) &&
            e::CurrentAccess::get().cast<const c::SinglePartition>(aggregate->parent()->region()->output_partitioning()) &&
            aggregate_shuffle->get_num_partitions()==1 && aggregate->get_num_partitions()==1,
            "native Single Final lost its actual Gather domain");
        require(!final_aggregate || aggregate_shuffle || local_final_aggregate,
            "native Final lost its actual Shuffle or certified Single Partial domain");
        const bool complete_aggregate=aggregate_body && aggregate->phase_binding()->phase()==c::AggregateMode::Complete;
        const bool local_after_cutoff=range_value_body || (collect && !collect_body) || (tail && !tail_body) || (candidate && !candidate_body) || (grouped && !grouped_body) || (cartesian && !cartesian_body) || expand_after_cutoff || sample_after_cutoff || (broadcast && !broadcast_body) || union_after_cutoff || window_after_cutoff || (join && !join_body) || (sort && !sort_body) || (aggregate && !aggregate_body) || (limit && !limit_body) || (topk && !topk_body);
        const bool final=ordinal+1==lineage.size();
        timing.enter(DescriptionTiming::Layout);
        const auto layout=(
            prepare_native_rdd_output_layout(region.root,final?storage_output_schema:std::optional<StorageSchema>{}));
        layout->validate(*region.root,layout->storage_schema());
        const bool actual_phase_layout=topk_body || (shuffle && shuffle->take_ordered_origin());
        require((layout->owner() ? &*layout->owner() : nullptr)==(region.root ? &*region.root : nullptr) &&
            (actual_phase_layout || same_attributes(layout->business_attributes(),region.root->region()->output())),
            "native output layout belongs to another RDD or physical output");
        const auto output_schema=layout->storage_schema();
        timing.enter(DescriptionTiming::InputColumns);
        ColumnScope input_columns;
        const auto inherit=[&](const c::ExprId &id,const p::PhysicalColumn &column) {
            const auto inserted=input_columns.emplace(id,column);
            require(inserted.second || same_column(inserted.first->second,column),
                "native input ExprId is ambiguous across actual producer outputs");
        };
        if(!grouped && !united_body && !union_after_cutoff && !expand_after_cutoff && !generated_body && !full_stage)for(size_t input=0;input<region.parents.size();++input) {
            const auto &parent=outputs.at(region.parents[input]);
            const auto actual=parent.layout->business_attributes();
            // Reused Broadcasts retain the writer's slots. Their Join input
            // names those slots with occurrence-local ExprIds, verified by
            // NativeBroadcastJoinPlanningRDD::validate during region discovery.
            const auto attributes=broadcast_body?broadcast_join->children()[input]->output():actual;
            require(attributes.size()==actual.size(),"native input occurrence changed its producer width");
            for(size_t i=0;i<attributes.size();++i) {
                // AttributeSeq binds the first occurrence. The complete input
                // port still retains every generated ordinal and fresh ValueId.
                if (expanded_partial && input_columns.count(attributes[i]->expr_id())) continue;
                inherit(attributes[i]->expr_id(),parent.output.columns.at(parent.layout->business_to_storage().at(i)));
            }
        }
        p::Columns source_output_columns;
        if(source) {
            const auto attributes = source->source_attributes();
            source_output_columns=columns(attributes,InputReferences(attributes.size()));
            for(size_t i=0;i<attributes.size();++i)
                inherit(attributes[i]->expr_id(),source_output_columns[i]);
        }
        const auto pass_through = [&](const e::SparkPlan::Attributes &attributes, const ColumnScope &scope) {
            return diagnose_compilation("ep.provenance",__FILE__,__LINE__,[&] {
                std::string text="region="+std::to_string(ordinal)+" root="+region.root->region()->node_name()+
                    " boundary="+region.boundary->region()->node_name()+" steps="+std::to_string(region.steps.size())+" missing=";
                size_t count=0;
                for (const auto &attribute:attributes) if (!scope.count(attribute->expr_id()) && count++<8)
                    text+=std::to_string(attribute->expr_id().id)+",";
                text+=" parents=";
                for (const auto index:region.parents) {
                    text+=std::to_string(index)+":"+outputs.at(index).layout->owner()->region()->node_name()+"[";
                    size_t slots=0;
                    for(const auto &attribute:outputs.at(index).layout->business_attributes())
                        if(slots++<16)text+=std::to_string(attribute->expr_id().id)+",";
                    text+="]";
                }
                return text;
            },[&] { return passthrough_references(attributes,scope); });
        };
        timing.enter(DescriptionTiming::Provenance);
        InputReferences value_references;
        if(united_body || local_table || range || empty_branch || one_row) {
            value_references.resize(layout->business_attributes().size());
        } else if(grouped_body) {
            const auto &parent=outputs.at(region.parents.at(0));
            for(size_t i=0;i<layout->business_attributes().size();++i)
                value_references.emplace_back(parent.output.columns.at(parent.layout->business_to_storage().at(i)));
        } else if(candidate_body) {
            value_references=pass_through(candidate->region()->output(),input_columns);
        } else if(window_body) {
            const auto &binding=*window->window_binding();
            const auto &input=binding.input_layout()->business_attributes();
            require(same_attributes(input,window->parent()->region()->output()) &&
                layout->business_attributes().size()==input.size()+binding.actual()->window_expressions().size(),
                "native Window output does not append its actual bound functions to the complete child");
            // Child positions retain their authenticated values. Window results
            // are newly evaluated values, never aliases selected by ExprId.
            value_references=pass_through(input,input_columns);
            value_references.resize(layout->business_attributes().size());
        } else if(aggregate_body) {
            const auto &phase=*aggregate->phase_binding();const auto &actual=phase.request();
            const auto &input=phase.input_layout()->business_attributes();
            if(phase.phase()==c::AggregateMode::Partial || phase.phase()==c::AggregateMode::PartialMerge) {
                value_references.resize(layout->business_attributes().size());
                for(size_t i=0;i<phase.group_input_ordinals().size();++i)
                    value_references[i]=input_columns.at(input.at(phase.group_input_ordinals()[i])->expr_id());
            } else {
                e::SparkPlan::Attributes evaluated;InputReferences evaluated_references;
                for(size_t i=0;i<actual.grouping_expressions.size();++i) {
                    evaluated.push_back(actual.grouping_expressions[i]->to_attribute());
                    evaluated_references.emplace_back(input_columns.at(input.at(phase.group_input_ordinals().at(i))->expr_id()));
                }
                const auto &results=actual.aggregate_attributes;evaluated.insert(evaluated.end(),results.begin(),results.end());
                evaluated_references.resize(evaluated.size());
                value_references=projected_references(actual.result_expressions,evaluated,evaluated_references);
            }
        } else if(topk_body && topk_final) {
            const auto &phase=*topk->phase_binding();const auto &input=phase.input_layout()->business_attributes();
            value_references=projected_references(phase.actual()->project_list(),input,pass_through(input,input_columns));
        } else if (join_body && region.parents.at(0) == region.parents.at(1)) {
            const auto &parent = outputs.at(region.parents[0]);
            for (auto input : {join->left_input(), join->right_input()}) {
                if(join->computed_input(input==join->right_input())) {
                    require(parent.layout->owner()==input && same_attributes(parent.layout->business_attributes(),input->region()->output()),
                        "shared computed Join input lost its actual producer layout");
                    continue;
                }
                std::vector<e::SparkPlan::Ptr> steps;
                for (auto leaf = input; auto narrow = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(leaf);
                        leaf = narrow->parent()) steps.push_back(narrow->region());
                auto current = parent.layout->business_attributes();
                auto references = pass_through(current, input_columns);
                for (auto step = steps.rbegin(); step != steps.rend(); ++step) {
                    require((*step)->children().size() == 1 && same_attributes((*step)->children()[0]->output(), current),
                        "native shared Join input lost its actual child attributes");
                    if (auto project = ::lemo::native_project_view(*step))
                        references = projected_references(project->project_list(), current, references);
                    current = (*step)->output();
                }
                require(same_attributes(current, input->region()->output()) &&
                    std::all_of(references.begin(), references.end(), [](const auto &value) { return bool(value); }),
                    "native shared Join input requires direct producer columns");
            }
            // Two reads of the same dataset can contribute different rows to
            // one joined tuple. Do not inherit a single ValueId for both sides.
            value_references.resize(layout->business_attributes().size());
        } else if (join_body) {
            // A reused reader keeps its writer's slots but presents fresh
            // ExprIds. Follow each actual input chain even when the two map
            // producers differ; raw writer ExprIds are not the Join's scope.
            ColumnScope visible;
            for(size_t side=0;side<2;++side) {
                const auto input=side?join->right_input():join->left_input();
                const auto &parent=outputs.at(region.parents.at(side));
                auto current=parent.layout->business_attributes();
                InputReferences references;
                for(auto slot:parent.layout->business_to_storage())references.emplace_back(parent.output.columns.at(slot));
                if(join->computed_input(side!=0)) {
                    require(parent.layout->owner()==input && same_attributes(current,input->region()->output()),
                        "native Join computed provenance lost its actual producer");
                } else {
                    const auto reader=side?join->right():join->left();
                    require(parent.layout->owner()==reader->parent() && same_attributes(current,reader->region()->output()),
                        "native Join reader provenance lost its original writer output");
                    std::vector<e::SparkPlan::Ptr> steps;
                    auto leaf=input;
                    while(const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(leaf)) {
                        steps.push_back(narrow->region());leaf=narrow->parent();
                    }
                    require(leaf==reader,"native Join provenance crossed a foreign reader");
                    for(auto step=steps.rbegin();step!=steps.rend();++step) {
                        require((*step)->children().size()==1 && same_attributes((*step)->children()[0]->output(),current),
                            "native Join provenance lost its actual child attributes");
                        if(const auto project=::lemo::native_project_view(*step))
                            references=projected_references(project->project_list(),current,references);
                        current=(*step)->output();
                    }
                    require(same_attributes(current,input->region()->output()) &&
                        std::all_of(references.begin(),references.end(),[](const auto &value){return bool(value);}),
                        "native Join input requires direct producer columns");
                }
                require(current.size()==references.size(),"native Join input provenance width differs");
                for(size_t i=0;i<current.size();++i) {
                    require(bool(references[i]),"native Join input has no actual producer value");
                    const auto inserted=visible.emplace(current[i]->expr_id(),*references[i]);
                    require(inserted.second || same_column(inserted.first->second,*references[i]),
                        "native Join visible ExprId has ambiguous actual producers");
                }
            }
            const auto physical = e::CurrentAccess::get().cast<const e::joins::ShuffledJoin>(join->region());
            if (const auto exists = e::CurrentAccess::get().cast<const c::ExistenceJoin>(physical->join_type())) {
                const auto left = join->left_input()->region()->output();
                const auto marker = exists->exists();
                auto expected = left;
                expected.push_back(marker);
                require(marker->data_type() == duckdb::LogicalType::BOOLEAN && !marker->nullable() &&
                    !visible.count(marker->expr_id()) && same_attributes(expected, layout->business_attributes()),
                    "native ExistenceJoin must append its own non-null Boolean marker");
                value_references = pass_through(left, visible);
                value_references.emplace_back();
            } else value_references=pass_through(layout->business_attributes(),visible);
        } else if (nullable_mark || broadcast_exists) {
            const auto left = broadcast->logical_input(false)->region()->output();
            const auto marker = nullable_mark ? nullable_mark->exists() : broadcast_exists->exists();
            auto expected = left;
            expected.push_back(marker);
            require(broadcast->is_nested_loop() && broadcast->sides().stream_index == 0 &&
                marker->data_type() == duckdb::LogicalType::BOOLEAN && marker->nullable() == bool(nullable_mark) &&
                !input_columns.count(marker->expr_id()) && same_attributes(expected, layout->business_attributes()),
                "native broadcast MARK/ExistenceJoin must append its own Boolean to the streamed left input");
            value_references = pass_through(left, input_columns);
            value_references.emplace_back();
        } else if (full_stage) {
            if(full_stage->phase()==e::joins::FullOuterStage::NumberBuild) {
                const auto &parent=outputs.at(region.parents.at(0));
                require(parent.layout->owner()==e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root)->parent(),"Full BNLJ numbering lost its actual parent layout");
                for(auto slot:parent.layout->business_to_storage())value_references.emplace_back(parent.output.columns.at(slot));
                value_references.emplace_back();
            } else value_references.resize(layout->business_attributes().size());
        } else if (generated_body) {
            // Every generated ordinal is a new value, including equal ExprIds.
            value_references.resize(layout->business_attributes().size());
        } else if(!region.steps.empty()) {
            auto current=local_body?local_owner->parent()->region()->output():
                source?source->region()->output():region.boundary->region()->output();
            if (grouped && !grouped_body) {
                const auto &parent=outputs.at(region.parents.at(0));
                require(parent.layout->owner()==grouped && same_attributes(current,parent.layout->business_attributes()),
                    "native Coalesce consumer changed its actual common ordinal layout");
                for(size_t i=0;i<current.size();++i)
                    value_references.emplace_back(parent.output.columns.at(parent.layout->business_to_storage().at(i)));
            } else if (expand_after_cutoff) {
                require(region.parents.size() == 1 && region.boundary == expand_boundary,
                    "Expand consumer lost its actual computation cutoff");
                const auto &parent = outputs.at(region.parents[0]);
                require(matches_default_output(parent, expand_boundary) &&
                    same_attributes(current, parent.layout->business_attributes()),
                    "Expand consumer changed its complete generated ordinal layout");
                // Expanded ordinals can share an ExprId without sharing a
                // value. Bind through AttributeSeq's first-ordinal rule.
                for (size_t i = 0; i < current.size(); ++i)
                    value_references.emplace_back(parent.output.columns.at(parent.layout->business_to_storage().at(i)));
            } else if(window_after_cutoff) {
                require(region.parents.size()==1 && native_window_input(*region.root)==window,
                    "native Window consumer lost its qualified actual cutoff");
                const auto &parent=outputs.at(region.parents.front());
                require(matches_default_output(parent, window) &&
                    same_attributes(current,parent.layout->business_attributes()),
                    "native Window consumer changed its complete common output layout");
                value_references=pass_through(current,input_columns);
            } else if(union_after_cutoff) {
                require(region.parents.size()==1 && native_union_input(*region.root)==united,
                    "native Union consumer lost its qualified actual cutoff");
                const auto &parent=outputs.at(region.parents.front());
                require(matches_default_output(parent, united) &&
                    same_attributes(current,parent.layout->business_attributes()),
                    "native Union consumer changed its complete common ordinal layout");
                // Union's common output keeps distinct ValueIds for every slot,
                // including repeated ExprIds. Project binds an AttributeReference
                // through AttributeSeq below (the same first-ordinal rule as the
                // native compiler), without globally weakening ColumnScope.
                for(size_t i=0;i<current.size();++i)
                    value_references.emplace_back(parent.output.columns.at(parent.layout->business_to_storage().at(i)));
            } else value_references=pass_through(current,input_columns);
            for(const auto &step:region.steps) {
                require(step->children().size()==1 && same_attributes(step->children()[0]->output(),current),
                    "native local expression provenance differs from its actual child output");
                if(const auto project=::lemo::native_project_view(step))
                    value_references=projected_references(project->project_list(),current,value_references);
                else if (e::CurrentAccess::get().cast<const e::ExpandExec>(step) || e::CurrentAccess::get().cast<const e::ReplicateRowsExec>(step))
                    value_references.assign(step->output().size(), {}); // Every expanded value is a fresh occurrence.
                else require(bool(e::CurrentAccess::get().cast<const e::CollectMetricsExec>(step)) || bool(e::CurrentAccess::get().cast<const e::FilterExec>(step)) ||
                    bool(e::CurrentAccess::get().cast<const e::BaseLimitExec>(step)) || bool(e::CurrentAccess::get().cast<const e::SortExec>(step)) ||
                    bool(e::CurrentAccess::get().cast<const e::CollectLimitExec>(step)),
                    "native local provenance contains another operator family");
                current=step->output();
            }
            require(same_attributes(current,layout->business_attributes()),"native local expression provenance differs from actual output");
        } else {
            // Source slots and the sealed Shuffle/Sort/Limit/Collect/Candidate/
            // Join structures retain actual input provenance; columns() assigns a
            // fresh ValueId when outer null extension changes a field contract.
            value_references=pass_through(layout->business_attributes(),input_columns);
        }
        timing.enter(DescriptionTiming::OutputColumns);
        const p::NodeId node_id(next_node++);
        auto output_columns = layout_columns(*layout,value_references, aggregate_body && !complete_aggregate && !final_aggregate &&
            aggregate->phase_binding()->request().aggregate_expressions.empty());
        if (sample_body && layout->business_attributes().empty()) {
            require(region.parents.size() == 1 && layout->row_carrier_ordinal() == std::optional<uint32_t>(0),
                "zero-column Sample lost its private row-domain layout");
            const auto &parent = outputs.at(region.parents[0]);
            require(parent.layout->business_attributes().empty() && parent.layout->row_carrier_ordinal() == std::optional<uint32_t>(0) &&
                parent.schema == output_schema && parent.output.columns.size() == 1 &&
                parent.output.columns[0].role == p::ValueRole::RowWitness,
                "zero-column Sample requires its complete actual parent row witness");
            // Sampling selects row occurrences; the retained private payload
            // keeps the same value identity just like a business column.
            output_columns = parent.output.columns;
        }
        timing.enter(DescriptionTiming::Node);
        p::NodeDescription description{node_id,{},{{0,p::DatasetId(next_dataset++),std::move(output_columns)}},{},{}};
        p::FragmentRequest request;request.identity=identity;request.session=session;request.output_schema=output_schema;
        request.hash_lineage=keyed_sort_inputs.count((region.root ? &*region.root : nullptr)) ||
            keyed_readers.count((region.root ? &*region.root : nullptr)) || keyed_finals.count((region.root ? &*region.root : nullptr)) || keyed_outputs.count((region.root ? &*region.root : nullptr));
        std::map<p::OutputRef,p::PhysicalOutput> external_outputs;
        const auto add_input=[&](uint32_t port,p::OutputRef producer,const p::PhysicalOutput &external,
                const StorageSchema &schema,p::ConsumptionDomain domain) {
            p::InputPort input;input.port=port;input.producer=producer;input.columns=external.columns;input.domain=domain;
            for(size_t i=0;i<input.columns.size();++i) input.bindings.push_back({uint32_t(i),uint32_t(i),input.columns[i].value});
            description.inputs.push_back(input);
            p::FragmentInput fragment;fragment.port=port;fragment.producer=producer;fragment.columns=external.columns;
            fragment.schema=schema;fragment.source_columns=external.columns;fragment.bindings=input.bindings;
            request.inputs.push_back(std::move(fragment));external_outputs.emplace(producer,external);
        };
        if (ntile_reader) {
            timing.enter(DescriptionTiming::Special);
            require(region.parents.size()==1 && region.steps.empty(),"Global NTILE lost its Range producer cutoff");
            const auto maps=outputs.at(region.parents[0]);
            const auto apply=window->global_ntile_apply();
            const auto prefix=std::dynamic_pointer_cast<NativeWindowRDD>(apply->build().parent());
            const auto gather=std::dynamic_pointer_cast<NativeShuffledRDD>(prefix->parent());
            const auto actual=window->window_binding()->actual();
            const auto tiles=NativeWindowBinding::global_ntile_counts(*actual);
            const auto keys=ntile_reader->range_binding()->keys();
            const auto width=uint32_t(maps.schema.size());
            auto result_columns=description.outputs.front().columns;
            require(maps.layout->owner()==ntile_reader->parent() && maps.schema==ntile_reader->input_schema() &&
                width==actual->child()->output().size() && result_columns.size()==width+tiles.size(),
                "Global NTILE changed the actual Range or result layout");
            const auto metadata_columns=[&](const StorageSchema &schema) {
                p::Columns result;
                for (const auto &field:schema)
                    result.push_back({p::ValueId(next_value++),field.name,duckdb::LogicalType::BIGINT,
                        false,p::ValueRole::BoundsMetadata,native_physical::comparison(duckdb::LogicalType::BIGINT)});
                return result;
            };
            const auto phase=[&](p::GlobalRankPhase role,const std::vector<ComputationOutput> &parents,
                    p::Columns columns,std::vector<pc::ComputationPartition> partitions,
                    const std::vector<PlanExchange> &phase_exchanges={}) {
                const p::NodeId id(next_node++);
                p::NodeDescription node{id,{},{{0,p::DatasetId(next_dataset++),std::move(columns)}},{},{}};
                p::GlobalRankSpec spec;
                spec.role=role;spec.data_columns=width;spec.computation={session,p::RegionId(next_region++)};
                node.regions.push_back(spec.computation);
                p::FragmentRequest selected;
                selected.identity=identity;selected.session=session;selected.kind=p::PhysicalNodeKind::GlobalRank;
                if (role==p::GlobalRankPhase::Count) selected.output_schema=gather->input_schema();
                else if (role==p::GlobalRankPhase::Prefix) selected.output_schema=apply->build().schema();
                else if (role==p::GlobalRankPhase::Apply) selected.output_schema=output_schema;
                else {
                    selected.output_schema=maps.schema;
                    for (size_t i=width;i<node.outputs.front().columns.size();++i)
                        selected.output_schema.push_back({uint32_t(i+1),node.outputs.front().columns[i].name,
                            {StorageTypeId::BigInt},false});
                    validate_storage_schema(selected.output_schema);
                }
                for (size_t i=0;i<parents.size();++i) {
                    const auto &parent=parents[i];
                    p::InputPort port;
                    port.port=uint32_t(i);port.producer=parent.ref;port.columns=parent.output.columns;
                    port.kind=i?p::InputKind::Metadata:p::InputKind::Data;
                    port.domain=i?p::ConsumptionDomain::ReplicatedBuild:
                        (role==p::GlobalRankPhase::Prefix?p::ConsumptionDomain::Complete:p::ConsumptionDomain::PerPartition);
                    for (uint32_t j=0;j<port.columns.size();++j) port.bindings.push_back({j,j,port.columns[j].value});
                    selected.inputs.push_back({port.port,port.producer,port.columns,parent.schema,{},port.columns,port.bindings});
                    node.inputs.push_back(std::move(port));
                }
                NativeRankContract contract;
                contract.role=static_cast<NativeRankRole>(role);contract.data_columns=width;
                if (role==p::GlobalRankPhase::Apply) contract.metadata_port=1;
                if (role!=p::GlobalRankPhase::Prefix) for (const auto &key:keys) {
                    const auto &column=node.inputs[0].columns.at(key.column_index);
                    spec.order.push_back({{parents[0].ref,key.column_index,column.value},key.descending,key.nulls_first,column.comparison});
                    contract.keys.push_back(key);contract.key_types.push_back(column.comparison.domain);
                }
                for (auto tile:tiles) {
                    spec.functions.push_back({unsigned(NativeRankKind::Ntile),tile});
                    contract.functions.push_back({NativeRankKind::Ntile,tile});
                }
                selected.node=node;selected.rank=std::move(contract);
                selected.selected_node=std::make_shared<p::GlobalRankNode>(node,std::move(spec));
                pc::PhysicalComputation computation;
                computation.id=next_computation++;computation.request=selected;
                computation.partitions=std::move(partitions);computation.exchanges=phase_exchanges;
                task_count+=computation.partitions.size();
                require(task_count<=max_rdd_partition_entries,"Global NTILE task-domain capacity");
                const auto result=ComputationOutput{{id,0},node.outputs.front(),selected.output_schema,graph.computations.size(),layout};
                encodings.emplace(id,Encoding{region.root,selected.kind,selected.output_schema,selected.selected_node,{},layout});
                graph.computations.push_back(std::move(computation));
                return result;
            };
            const auto bucket_count=uint32_t(apply->get_num_partitions());
            const auto partition=[](uint32_t id) {
                pc::ComputationPartition part;part.id=id;part.partition_id=id;
                part.output_ports={{0,OutputLayout::Single,1,0,0}};
                return part;
            };
            auto local_columns=maps.output.columns;
            const StorageType bigint{StorageTypeId::BigInt};
            const auto hidden=metadata_columns({{1,"__rank_row",bigint,false},{2,"__rank_value",bigint,false},
                {3,"__rank_dense",bigint,false},{4,"__rank_peer_end",bigint,false}});
            local_columns.insert(local_columns.end(),hidden.begin(),hidden.end());
            std::vector<pc::ComputationPartition> locals,counts,applies;
            std::optional<ShuffleReadBinding> local_read;
            if (bucket_count) local_read = read_domains.bind_shuffle_read(ntile_reader,region.parents[0]);
            for (uint32_t bucket=0;bucket<bucket_count;++bucket) {
                auto part=partition(bucket);
                shuffle_read(ordinal,next_computation,part,0,*local_read,bucket);
                locals.push_back(std::move(part));
            }
            const auto local=phase(p::GlobalRankPhase::Local,{maps},std::move(local_columns),std::move(locals));
            const auto local_id=graph.computations.at(local.computation).id;
            for (uint32_t bucket=0;bucket<bucket_count;++bucket) {
                auto part=partition(bucket);
                part.inputs={{{},ProducerPartition{local_id,bucket,0,0}}};
                part.input_ports={{0,{0},PartitionReadKind::Narrow,0}};
                counts.push_back(part);applies.push_back(std::move(part));
            }
            const auto count_exchange=next_exchange++;
            const auto count=phase(p::GlobalRankPhase::Count,{local},metadata_columns(gather->input_schema()),
                std::move(counts),{{count_exchange,0,ExchangeKind::Gather,1,0}});
            job_shuffles.push_back({gather,count_exchange,false,false,{}});
            auto prefix_task=partition(0);
            prefix_task.inputs={{{},ProducerPartition{graph.computations.at(count.computation).id,0,0,0}}};
            prefix_task.inputs.front().shuffle=SharedShuffleRead{0,bucket_count,1};
            prefix_task.input_ports={{0,{0},PartitionReadKind::Gather,count_exchange}};
            const auto prefix_exchange=next_exchange++;
            const auto metadata=phase(p::GlobalRankPhase::Prefix,{count},metadata_columns(apply->build().schema()),
                {std::move(prefix_task)},{{prefix_exchange,0,ExchangeKind::Broadcast,1,0}});
            job_broadcasts.push_back({prefix,prefix_exchange});
            for (auto &part:applies) {
                part.inputs.push_back({{},ProducerPartition{graph.computations.at(metadata.computation).id,0,0,0}});
                part.input_ports.push_back({1,{1},PartitionReadKind::Broadcast,prefix_exchange});
            }
            const auto result=phase(p::GlobalRankPhase::Apply,{local,metadata},std::move(result_columns),std::move(applies));
            require(result.schema==output_schema,"Global NTILE result changed its public Window layout");
            outputs.push_back(result);
            graph.execution.result_stage=graph.computations.at(result.computation).id;
            graph.execution.result_port=0;
            continue;
        }
        if(grouped_body) {
            timing.enter(DescriptionTiming::Special);
            grouped->validate();
            require(region.parents.size()==1 && region.steps.empty(),"native Coalesce lost actual parent computation");
            const auto &parent=outputs.at(region.parents[0]);
            const bool inputless=grouped->parent()->get_num_partitions()==0;
            if(inputless) {
                const p::RegionRef expressions{session,p::RegionId(next_region++)};description.regions.push_back(expressions);
                request.kind=p::PhysicalNodeKind::Values;
                request.selected_node=std::make_shared<p::ValuesNode>(description,p::ValuesSpec{expressions,p::SeedMode::Independent,0});
            } else {
                // Every original parent pipeline must execute inside its group
                // Task. A failed fusion is an error, never permission to spill
                // the narrow dependency into an intermediate materialization.
                request.require_inline_inputs=true;
                add_input(0,parent.ref,parent.output,parent.schema,p::ConsumptionDomain::PerPartition);
                const p::RegionRef expressions{session,p::RegionId(next_region++)};description.regions.push_back(expressions);
                p::LocalRegionSpec spec;spec.steps.push_back({p::LocalStepKind::Project,expressions});
                request.kind=p::PhysicalNodeKind::PartitionLocal;
                request.selected_node=std::make_shared<p::PartitionLocalNode>(description,std::move(spec));
            }
            request.node=description;
            p::NodeValidationContext validation;validation.session=session;
            validation.resolve_output=[&](p::OutputRef ref)->const p::PhysicalOutput & {
                const auto found=external_outputs.find(ref);require(found!=external_outputs.end(),"native Coalesce has undeclared producer");
                return found->second;
            };
            request.selected_node->validate(validation);
            pc::PhysicalComputation computation;computation.id=next_computation++;computation.request=request;
            const auto &producer=graph.computations.at(parent.computation);
            require(producer.partitions.size()==size_t(grouped->parent()->get_num_partitions()),"native Coalesce parent computation domain changed");
            for(const auto &partition:*grouped->partitions()) {
                const auto group=std::dynamic_pointer_cast<const NativeCoalescedRDDPartition>(partition);
                require(bool(group),"native Coalesce lost its group partition");
                pc::ComputationPartition part;part.id=uint32_t(group->index());part.partition_id=part.id;
                std::vector<uint32_t> slots;
                for(auto index:group->parent_indices()) {
                    require(index>=0 && size_t(index)<producer.partitions.size(),"native Coalesce parent index outside actual domain");
                    PlanInput input;input.producer=ProducerPartition{producer.id,producer.partitions[size_t(index)].id,0,0};
                    slots.push_back(uint32_t(part.inputs.size()));part.inputs.push_back(std::move(input));
                }
                if(!inputless) part.input_ports={{0,std::move(slots),PartitionReadKind::Narrow,0}};
                part.output_ports={{0,OutputLayout::Single,1,0,0}};computation.partitions.push_back(std::move(part));
            }
            task_count+=computation.partitions.size();require(task_count<=max_rdd_partition_entries,"native Coalesce task domain capacity");
            encodings.emplace(node_id,Encoding{region.root,request.kind,output_schema,request.selected_node,{},layout});
            outputs.push_back({{node_id,0},description.outputs.front(),output_schema,graph.computations.size(),layout});
            graph.execution.result_stage=computation.id;graph.execution.result_port=0;
            graph.computations.push_back(std::move(computation));continue;
        }
        if(united_body && united->parents().empty()) {
            timing.enter(DescriptionTiming::Special);
            const p::RegionRef expressions{session,p::RegionId(next_region++)};description.regions.push_back(expressions);
            request.kind=p::PhysicalNodeKind::Values;
            request.selected_node=std::make_shared<p::ValuesNode>(description,p::ValuesSpec{expressions,p::SeedMode::Independent,0});
            request.node=description;
            p::NodeValidationContext validation;validation.session=session;request.selected_node->validate(validation);
            pc::PhysicalComputation computation;computation.id=next_computation++;computation.request=request;
            encodings.emplace(node_id,Encoding{region.root,request.kind,output_schema,request.selected_node,{},layout});
            outputs.push_back({{node_id,0},description.outputs.front(),output_schema,graph.computations.size(),layout});
            graph.execution.result_stage=computation.id;graph.execution.result_port=0;
            graph.computations.push_back(std::move(computation));continue;
        }
        if(united_body) {
            timing.enter(DescriptionTiming::Special);
            united->validate();
            require(region.root==united && region.parents.size()==united->parents().size() && region.steps.empty(),
                "native Union lost its actual root/branch occurrences");
            // Branches produce the default layout, even when the final output overrides storage.
            auto common_layout = layout;
            if (!layout->is_default_storage()) {
                common_layout = prepare_native_rdd_output_layout(united);
                common_layout->validate_owner(*united);
                require(common_layout->business_to_storage() == layout->business_to_storage(),
                    "native Union common output differs from its actual business layout");
            }
            for(size_t side=0;side<region.parents.size();++side) {
                const auto &parent=outputs.at(region.parents[side]);
                require(matches_default_output(parent, united->parents()[side]),
                    "native Union branch input belongs to another actual producer");
                require(parent.output.columns.size()==description.outputs[0].columns.size(),
                    "native Union branch has an unqualified storage layout");
                add_input(uint32_t(side),parent.ref,parent.output,parent.schema,p::ConsumptionDomain::PerPartition);
            }
            request.kind=p::PhysicalNodeKind::UnionAll;
            request.selected_node=std::make_shared<p::UnionAllNode>(description,p::UnionAllSpec{});
            request.node=description;
            p::NodeValidationContext validation;validation.session=session;
            validation.resolve_output=[&](p::OutputRef ref)->const p::PhysicalOutput & {
                const auto found=external_outputs.find(ref);require(found!=external_outputs.end(),"native Union has an undeclared producer");
                return found->second;
            };
            request.selected_node->validate(validation);
            const auto union_inputs=request.inputs;
            // Same selected UnionAll expansion as the established stage builder:
            // normalize each occurrence, then concatenate exact parent partitions.
            std::vector<uint32_t> branch_computations;
            for(size_t side=0;side<region.parents.size();++side) {
                const auto &parent=graph.computations.at(outputs.at(region.parents[side]).computation);
                pc::PhysicalComputation branch;branch.id=next_computation++;branch.request=request;
                branch.request.inputs={request.inputs[side]};branch.request.output_schema=common_layout->storage_schema();
                branch.request.union_phase=p::UnionFragmentPhase::BranchProjection;
                require(parent.partitions.size()==size_t(united->parents()[side]->get_num_partitions()),
                    "native Union branch computation changed its actual parent domain");
                for(const auto &parent_part:parent.partitions) {
                    pc::ComputationPartition part;part.id=parent_part.id;part.partition_id=parent_part.partition_id;
                    PlanInput input;input.producer=ProducerPartition{parent.id,parent_part.id,0,0};part.inputs.push_back(std::move(input));
                    part.input_ports={{uint32_t(side),{0},PartitionReadKind::Narrow,0}};
                    part.output_ports={{0,OutputLayout::Single,1,0,0}};branch.partitions.push_back(std::move(part));
                }
                task_count+=branch.partitions.size();require(task_count<=max_rdd_partition_entries,"native Union branch task-domain capacity");
                branch_computations.push_back(branch.id);graph.computations.push_back(std::move(branch));
            }
            pc::PhysicalComputation computation;computation.id=next_computation++;computation.request=request;
            computation.request.inputs.resize(1);computation.request.union_phase=p::UnionFragmentPhase::Concatenate;
            auto &common=computation.request.inputs.front();common.columns=description.outputs[0].columns;
            common.source_columns=common.columns;common.schema=common_layout->storage_schema();common.bindings.clear();common.ordering.clear();
            for(size_t i=0;i<common.columns.size();++i)common.bindings.push_back({uint32_t(i),uint32_t(i),common.columns[i].value});
            const auto parts=united->partitions();
            for(size_t i=0;i<parts->size();++i) {
                const auto selected=std::dynamic_pointer_cast<const NativeUnionRDDPartition>(parts->at(i));
                require(selected && selected->index()==int32_t(i) && selected->parent_index()<united->parents().size(),
                    "native Union EP partition lost its actual branch occurrence");
                const auto side=selected->parent_index();const auto parent_parts=united->parents()[side]->partitions();
                const auto parent_index=selected->parent_partition()->index();
                require(parent_index>=0 && size_t(parent_index)<parent_parts->size() &&
                    parent_parts->at(size_t(parent_index))==selected->parent_partition(),
                    "native Union EP partition lost its actual parent partition");
                pc::ComputationPartition part;part.id=uint32_t(i);part.partition_id=uint32_t(i);
                PlanInput input;input.producer=ProducerPartition{branch_computations[side],uint32_t(parent_index),0,0};
                part.inputs.push_back(std::move(input));part.input_ports={{0,{0},PartitionReadKind::Narrow,0}};
                part.input_ports.back().read_group=uint32_t(side); // occurrence, even for repeated actual parent
                part.output_ports={{0,OutputLayout::Single,1,0,0}};computation.partitions.push_back(std::move(part));
            }
            task_count+=computation.partitions.size();require(task_count<=max_rdd_partition_entries,"native Union task-domain capacity");
            encodings.emplace(node_id,Encoding{region.root,request.kind,output_schema,request.selected_node,{},layout,common_layout,union_inputs});
            outputs.push_back({{node_id,0},description.outputs.front(),output_schema,graph.computations.size(),layout});
            graph.execution.result_stage=computation.id;graph.execution.result_port=0;
            graph.computations.push_back(std::move(computation));continue;
        }
        const bool zero_column_collection=local_table && local_table->region()->output().empty();
        if(topk_input || range || (local_table && (!region.steps.empty() || zero_column_collection))) {
            const p::RegionRef computation{session,p::RegionId(next_region++)};description.regions.push_back(computation);
            p::SingleRegionSpec spec;spec.reason=p::SingleRegionReason::SourceFree;spec.computation=computation;
            spec.closure_reason="self-contained native ordered root";spec.semantic_families={"source_free_ordered"};
            spec.source_partitions=uint32_t(region.root->get_num_partitions());
            if(!region.steps.empty() || zero_column_collection)spec.semantic_families={"source_free_input_pipeline"};
            request.kind=p::PhysicalNodeKind::SingleRegion;
            request.selected_node=std::make_shared<p::SingleRegionNode>(description,std::move(spec));
        } else if(local_table || empty_branch || one_row) {
            const p::RegionRef expression{session,p::RegionId(next_region++)};description.regions.push_back(expression);
            request.kind=p::PhysicalNodeKind::Values;
            request.selected_node=std::make_shared<p::ValuesNode>(description,
                p::ValuesSpec{expression,p::SeedMode::Independent,local_table?local_table->slice_count():one_row?1:0});
        } else if(source && region.steps.empty()) {
            request.kind=p::PhysicalNodeKind::Source;request.source=p::SourceId(next_source++);
            request.selected_node=std::make_shared<p::SourceNode>(description,p::SourceSpec{*request.source});
        } else {
            if(source) {
                const p::OutputRef ref{p::NodeId(next_node++),0};
                const p::PhysicalOutput external{0,p::DatasetId(next_dataset++),source_output_columns};
                add_input(0,ref,external,source->source_schema(),p::ConsumptionDomain::PerPartition);
            } else if(cartesian_body) {
                for(size_t side=0;side<2;++side) {
                    const auto &parent=outputs.at(region.parents.at(side));
                    const auto maps=cartesian->input(side);
                    require(parent.layout->owner()==maps->parent() && parent.schema==maps->typed_core()->input_schema(),
                        "Cartesian input changed its actual complete map output layout");
                    add_input(uint32_t(side),parent.ref,parent.output,parent.schema,p::ConsumptionDomain::PerPartition);
                }
            } else if(broadcast_body) {
                broadcast->validate();
                for(size_t side=0;side<2;++side) {
                    const auto &parent=outputs.at(region.parents.at(side));
                    const auto input=broadcast->logical_input(side!=0);
                    require(matches_default_output(parent, input),
                        "native broadcast input lost its complete actual producer layout");
                    add_input(uint32_t(side),parent.ref,parent.output,parent.schema,
                        (side==size_t(broadcast->sides().build_index))?p::ConsumptionDomain::ReplicatedBuild:p::ConsumptionDomain::PerPartition);
                }
            } else if(join_body) {
                for(size_t side=0;side<2;++side) {
                    const auto &parent=outputs.at(region.parents.at(side));
                    if(join->computed_input(side!=0)) {
                        const auto input=side?join->right_input():join->left_input();
                        require(matches_default_output(parent, input),
                            "native Join computed input lost its actual producer layout");
                    } else require(parent.schema==(side?join->right():join->left())->input_schema(),
                        "native Join reader schema differs from actual map output");
                    add_input(uint32_t(side),parent.ref,parent.output,parent.schema,
                        join->single_input_domain()?p::ConsumptionDomain::Complete:p::ConsumptionDomain::CoPartitioned);
                }
            } else {
                const auto &parent=outputs.at(region.parents.at(0));
                if(shuffle) require(parent.schema==shuffle->input_schema(),"native Shuffle input schema drifted");
                const auto domain=(window_reader || (window_body && window->window_binding()->hash_binding()))?p::ConsumptionDomain::CoPartitioned:(full_stage || window_body || collect_final || tail_final || topk_final || (local_final_aggregate && aggregate->get_num_partitions()==1) || single_shuffle_final || (complete_aggregate && region.root->get_num_partitions()==1)) ? p::ConsumptionDomain::Complete : (final_aggregate || complete_aggregate) ? (aggregate->phase_binding()->group_input_ordinals().empty() ?
                    p::ConsumptionDomain::Complete:p::ConsumptionDomain::CoPartitioned):p::ConsumptionDomain::PerPartition;
                add_input(0,parent.ref,parent.output,parent.schema,domain);
            }
            if(full_stage) {
                const auto body=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root);
                require(body && region.root==region.boundary && region.steps.empty() && region.parents.size()==1 &&
                    body->parent()==lineage.at(region.parents[0]).root && description.inputs.size()==1 &&
                    body->get_num_partitions()==1,"Full BNLJ phase lost its complete actual parent");
                const p::RegionRef expressions{session,p::RegionId(next_region++)};description.regions.push_back(expressions);
                if(full_stage->phase()==e::joins::FullOuterStage::NumberBuild) {
                    p::WindowSpec spec;spec.full_outer_numbering=true;spec.functions=expressions;spec.mode=p::WindowFrameMode::Rows;
                    spec.start.kind=p::FrameBoundary::UnboundedPreceding;spec.end.kind=p::FrameBoundary::CurrentRow;
                    request.kind=p::PhysicalNodeKind::Window;request.selected_node=std::make_shared<p::WindowNode>(description,std::move(spec));
                } else {
                    p::DistinctSpec spec;spec.full_outer_match_set=true;spec.comparison=expressions;spec.keys.push_back({description.inputs[0].producer,0,description.inputs[0].columns[0].value});
                    request.kind=p::PhysicalNodeKind::Distinct;request.selected_node=std::make_shared<p::DistinctNode>(description,std::move(spec));
                }
                request.require_inline_inputs=true;
            } else if (sample_body) {
                const auto body = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root);
                require(body && region.root == region.boundary && region.steps.empty() && region.parents.size() == 1 &&
                    body->parent() == lineage.at(region.parents[0]).root && description.inputs.size() == 1,
                    "Sample lost its complete immediate-parent computation");
                one_to_one(body, body->parent()); sample->validate_native_parameters(uint32_t(body->get_num_partitions()));
                p::LocalRegionSpec spec;
                spec.sample = p::LocalSampleSpec{sample->upper_bound(), sample->seed(), uint32_t(body->get_num_partitions())};
                request.require_inline_inputs = true; request.kind = p::PhysicalNodeKind::PartitionLocal;
                request.selected_node = std::make_shared<p::PartitionLocalNode>(description, std::move(spec));
            } else if (generated_body) {
                const auto body = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root);
                require(body && region.root == region.boundary && region.steps.empty() && region.parents.size() == 1 &&
                    body->parent() == lineage.at(region.parents[0]).root && description.inputs.size() == 1 &&
                    matches_default_output(outputs.at(region.parents[0]), body->parent()),
                    "Expand requires its actual complete immediate-parent partition domain");
                one_to_one(body, body->parent());
                if (merge_rows && merge_rows->check_cardinality()) {
                    const auto &parent_layout = *outputs.at(region.parents[0]).layout;
                    const auto key = c::AttributeSeq(parent_layout.business_attributes()).index_of(
                        merge_rows->row_id_attribute()->expr_id());
                    require(key >= 0, "MERGE row ID was lost at the generated input boundary");
                    request.partition_keys.push_back({0, parent_layout.business_to_storage().at(size_t(key))});
                }
                const p::RegionRef expressions{session, p::RegionId(next_region++)};
                description.regions.push_back(expressions);
                duckdb::child_list_t<duckdb::LogicalType> fields;
                for (const auto &column : description.outputs[0].columns) fields.emplace_back(column.name, column.type);
                p::GeneratorSpec spec;
                spec.function = generate ? "generate_series" : replicate ? "spark_replicate_rows" : merge_rows ? "spark_merge_rows" :
                    merge_id ? "spark_merge_target_id" : "spark_expand";
                spec.parameters = expressions;
                spec.seed = p::SeedMode::PerSeedRow;
                spec.result_type = duckdb::LogicalType::STRUCT(std::move(fields));
                spec.partitioned_seed = true;
                request.require_inline_inputs = true;
                request.kind = p::PhysicalNodeKind::Generator;
                request.selected_node = std::make_shared<p::GeneratorNode>(description, std::move(spec));
            } else if(candidate_body) {
                const auto &actual=*candidate->actual();
                const auto &input=description.inputs.front();
                const auto &parent=outputs.at(region.parents.at(0));
                require(parent.schema==prepare_native_rdd_output_schema(*candidate->parent()),
                    "WindowGroupLimit changed its complete actual parent storage schema");
                p::WindowGroupLimitSpec spec;
                spec.computation={session,p::RegionId(next_region++)};description.regions.push_back(spec.computation);
                spec.limit=uint64_t(actual.limit());spec.function_ordinal=0;
                const auto ranking=e::CurrentAccess::get().cast<const c::RankingWindowFunction>(actual.rank_like_function());
                require(bool(ranking),"WindowGroupLimit lost its bound ranking function");
                spec.function=ranking->kind()==c::RankingWindowKind::RowNumber ? "row_number" :
                    ranking->kind()==c::RankingWindowKind::Rank ? "rank" : "dense_rank";
                const auto attrs=candidate->parent()->region()->output();const c::AttributeSeq scope(attrs);
                const auto ref=[&](const c::Expression::Ptr &expression) {
                    const auto attribute=e::CurrentAccess::get().cast<const c::AttributeReference>(expression);
                    const auto ordinal=attribute?scope.index_of(attribute->expr_id()):-1;
                    require(attribute && ordinal>=0 && same_key_reference(*attribute,*attrs[size_t(ordinal)]),
                        "WindowGroupLimit key escaped its actual direct input occurrence");
                    const auto slot=parent.layout->business_to_storage().at(size_t(ordinal));
                    return p::PhysicalValueRef{input.producer,slot,input.columns.at(slot).value};
                };
                for(const auto &key:actual.partition_spec())spec.partition_keys.push_back(ref(key));
                for(const auto &order:actual.order_spec()) {
                    const auto value=ref(order->child());const auto &column=input.columns.at(value.ordinal);
                    spec.order.push_back({value,!order->direction().is_ascending(),order->null_ordering().is_nulls_first(),column.comparison});
                }
                request.kind=p::PhysicalNodeKind::WindowGroupLimit;
                request.selected_node=std::make_shared<p::WindowGroupLimitNode>(description,std::move(spec));
            } else if(window_body) {
                const auto &binding=*window->window_binding();
                const auto &actual=*binding.actual();
                const auto &parent=outputs.at(region.parents.at(0));
                const auto &input=description.inputs.front();
                const auto &input_layout=*binding.input_layout();
                require(region.parents.size()==1 &&
                    (parent.layout->owner() ? &*parent.layout->owner() : nullptr)==(window_reader?(window_reader->parent() ? &*window_reader->parent() : nullptr):(window->parent() ? &*window->parent() : nullptr)) &&
                    parent.schema==input_layout.storage_schema() &&
                    same_attributes(parent.layout->business_attributes(),input_layout.business_attributes()) &&
                    (binding.hash_binding() ? input.domain==p::ConsumptionDomain::CoPartitioned :
                        (input.domain==p::ConsumptionDomain::Complete && window->get_num_partitions()==1)),
                    "native Window lost its actual complete prepared input layout");
                p::WindowSpec spec;
                spec.functions={session,p::RegionId(next_region++)};description.regions.push_back(spec.functions);
                const auto alias=e::CurrentAccess::get().cast<const c::Alias>(actual.window_expressions().at(0));
                const auto expression=alias?e::CurrentAccess::get().cast<const c::WindowExpression>(alias->child()):e::PlanningBorrow<const c::WindowExpression>{};
                const auto frame=expression?e::CurrentAccess::get().cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification()):e::PlanningBorrow<const c::SpecifiedWindowFrame>{};
                require(bool(frame),"native Window EP lost its actual common frame");
                spec.mode=frame->frame_type()==c::RangeFrame?p::WindowFrameMode::Range:
                    frame->frame_type()==c::GroupsFrame?p::WindowFrameMode::Groups:p::WindowFrameMode::Rows;
                const auto frame_bound=[&](const c::Expression::Ptr &value,bool start,p::FrameBound &bound) {
                    auto access=e::CurrentAccess::get();
                    if(access.cast<const c::UnboundedPreceding>(value))bound.kind=p::FrameBoundary::UnboundedPreceding;
                    else if(access.cast<const c::UnboundedFollowing>(value))bound.kind=p::FrameBoundary::UnboundedFollowing;
                    else if(access.cast<const c::CurrentRow>(value))bound.kind=p::FrameBoundary::CurrentRow;
                    else {
                        const auto preceding=frame->frame_type()==c::RangeFrame?
                            native_range_window_preceding(*frame,start):native_frame_count_preceding(*frame,start);
                        require(bool(preceding),"native Window EP lost its frozen frame offset");
                        bound.kind=*preceding?p::FrameBoundary::Preceding:p::FrameBoundary::Following;
                        // The Window region's
                        // frozen native body owns both functions and controls.
                        bound.offset=spec.functions;
                    }
                };
                frame_bound(frame->lower(),true,spec.start);frame_bound(frame->upper(),false,spec.end);
                const auto &attributes=input_layout.business_attributes();const c::AttributeSeq scope(attributes);
                const auto group_ref=[&](const c::Expression::Ptr &value) {
                    const auto key=e::CurrentAccess::get().cast<const c::AttributeReference>(value);
                    const auto ordinal=key?scope.index_of(key->expr_id()):-1;
                    require(key && ordinal>=0 && same_key_reference(*key,*attributes.at(size_t(ordinal))),
                        "native Window logical key differs from its actual input occurrence");
                    const auto slot=input_layout.business_to_storage().at(size_t(ordinal));
                    return p::PhysicalValueRef{input.producer,slot,input.columns.at(slot).value};
                };
                for(const auto &key:actual.partition_spec()) {
                    const auto ref=group_ref(key);spec.partition_keys.push_back(ref);
                    request.partition_keys.push_back({0,ref.ordinal});
                }
                if(binding.hash_binding()) {
                    const auto &hash=*binding.hash_binding();
                    spec.hash=hash.hash().physical_contract();spec.buckets=uint32_t(window->get_num_partitions());
                    require(!window_reader || spec.buckets==uint32_t(window_reader->get_num_partitions()),
                        "native Hash Window changed its complete bucket domain");
                    spec.routing_keys=p::PhysicalKey{};
                    for(size_t i=0;i<hash.input_ordinals().size();++i) {
                        const auto ordinal=hash.input_ordinals()[i];
                        require(ordinal < attributes.size(), "native Hash Window route is outside its input");
                        const auto key = e::CurrentAccess::get().cast<const c::AttributeReference>(attributes[ordinal]);
                        require(key && hash.matches_key(i, *key),
                            "native Hash Window route differs from its original input occurrence");
                        spec.routing_keys->push_back(group_ref(attributes[ordinal]));
                    }
                }
                for(const auto &order:actual.order_spec()) {
                    const auto key=e::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
                    require(bool(key),"native Window ordering requires its actual bound AttributeReference");
                    const auto found=scope.index_of(key->expr_id());
                    require(found>=0 && size_t(found)<attributes.size() && same_key_reference(*key,*attributes[size_t(found)]),
                        "native Window ordering lost its actual child occurrence");
                    const auto ordinal=input_layout.business_to_storage().at(size_t(found));
                    const auto &column=input.columns.at(ordinal);
                    const auto fact=order_columns.find(key->expr_id());
                    require(fact!=order_columns.end() && fact->second.type.EqualsIncludingCollation(key->data_type()),
                        "native Window ordering lacks its sealed native binding facts");
                    spec.order.push_back({{input.producer,ordinal,column.value},!order->direction().is_ascending(),
                        order->null_ordering().is_nulls_first(),fact->second.comparison});
                }
                // DuckDB Window owns the local partition/order sort. The EP
                // input proves complete groups, not a second materialized order.
                // SparkPlan's required ordering is still prepared/validated.

                // WindowNode publishes conservative distribution-only
                // output properties. The actual native body restores the PP's
                // complete child ordering. Row-local consumers do not demand
                // an unproved EP ordering fact or weaken the actual PP.
                request.kind=p::PhysicalNodeKind::Window;
                request.selected_node=std::make_shared<p::WindowNode>(description,std::move(spec));
            } else if(aggregate_body) {
                const auto &phase=*aggregate->phase_binding();p::AggregateSpec spec;
                spec.computation={session,p::RegionId(next_region++)};description.regions.push_back(spec.computation);
                spec.buckets=final_aggregate && aggregate_shuffle?uint32_t(aggregate_shuffle->get_num_partitions()):
                    (complete_aggregate || local_final_aggregate)?uint32_t(aggregate->parent()->get_num_partitions()):1;
                const auto &input=description.inputs[0];
                const auto &input_layout=*outputs.at(region.parents[0]).layout;
                const auto input_slot=[&](uint32_t ordinal) { return input_layout.business_to_storage().at(ordinal); };
                for(auto ordinal:phase.group_input_ordinals()) {
                    const auto slot=input_slot(ordinal);
                    spec.groups.push_back({input.producer,slot,input.columns.at(slot).value});
                }
                if(final_aggregate && aggregate_shuffle && aggregate_shuffle->hash_binding() && !spec.groups.empty())
                    spec.hash=aggregate_shuffle->hash_binding()->hash().physical_contract();
                // Preserve the real input route. A complete Single input
                // carries no invented Hash(G), even with nonempty groups.
                if(!spec.groups.empty() && aggregate->parent()->get_num_partitions()==1)spec.hash.reset();
                const auto actual_hash=phase.group_hash_partitioning();
                if(actual_hash && (complete_aggregate || final_aggregate || phase.inherits_group_hash())) {
                    const auto attrs=input_layout.business_attributes();const c::AttributeSeq scope(attrs);
                    spec.routing_keys=p::PhysicalKey{};std::vector<duckdb::LogicalType> types;
                    for(const auto &route:actual_hash->expressions()) {
                        const auto key=e::CurrentAccess::get().cast<const c::AttributeReference>(route);
                        const auto ordinal=key?scope.index_of(key->expr_id()):-1;
                        require(key && ordinal>=0 && same_key_reference(*key,*attrs.at(size_t(ordinal))),
                            "aggregate actual route differs from its frozen input occurrence");
                        const auto slot=input_slot(uint32_t(ordinal));
                        spec.routing_keys->push_back({input.producer,slot,input.columns.at(slot).value});
                        types.push_back(key->data_type());
                    }
                    spec.hash=native_physical::NativeHashContract(std::move(types)).physical_contract();
                    spec.buckets=uint32_t(aggregate->parent()->get_num_partitions());
                }
                if(local_final_aggregate && aggregate->get_num_partitions()>1)
                    require(spec.routing_keys.has_value(),"local state Final lost its authenticated inherited Hash route");
                const auto &slots=final_aggregate?phase.buffer_input_ordinals():phase.buffer_output_ordinals();
                for(size_t i=0;!complete_aggregate && i<phase.states().size();++i) {
                    const auto &state=*phase.states()[i];
                    const auto slot=final_aggregate?input_slot(slots[i]):layout->business_to_storage().at(slots[i]);
                    const auto &column=final_aggregate?input.columns.at(slot):description.outputs[0].columns.at(slot);
                    require(column.role==p::ValueRole::AggregateState && column.type.EqualsIncludingCollation(state.carrier_type()),
                        "native state signature does not match actual phase carrier slot");
                    spec.states.push_back({state.engine_version(),state.function_identity(),state.codec_identity(),state.arguments(),{column}});
                }
                request.aggregate_states=spec.states;
                if(complete_aggregate) {
                    request.kind=p::PhysicalNodeKind::CompleteAggregate;request.selected_node=std::make_shared<p::CompleteAggregateNode>(description,spec);
                } else if(final_aggregate) {
                    request.kind=p::PhysicalNodeKind::FinalAggregate;request.selected_node=std::make_shared<p::FinalAggregateNode>(description,spec);
                } else {
                    request.kind=p::PhysicalNodeKind::PartialAggregate;request.selected_node=std::make_shared<p::PartialAggregateNode>(description,spec);
                }
            } else if(topk_body) {
                const auto &certificate=*topk->phase_binding();
                certificate.validate(*certificate.actual(),*topk->parent());
                const auto &input=description.inputs[0];
                const auto &input_layout=*outputs.at(region.parents[0]).layout;
                const auto attributes = input_layout.business_attributes();
                require(same_attributes(attributes,certificate.input_layout()->business_attributes()),
                    "native TopK input differs from its actual phase layout");
                p::TopNSpec spec;
                spec.order.scope=topk_final?p::OrderScope::Global:p::OrderScope::PartitionLocal;
                spec.slice.limit=certificate.count();spec.slice.offset=certificate.skip();
                spec.slice.role=topk_final?p::SliceRole::GlobalFinal:p::SliceRole::LocalCandidate;
                const auto orders = certificate.orders();
                for(size_t i=0;i<orders.size();++i) {
                    const auto order=orders[i];
                    const auto ordinal=input_layout.business_to_storage().at(certificate.input_ordinals()[i]);
                    const auto &column=input.columns.at(ordinal);
                    const auto attribute=attributes.at(certificate.input_ordinals()[i]);
                    const auto fact=order_columns.find(attribute->expr_id());
                    require(fact!=order_columns.end() && fact->second.type.EqualsIncludingCollation(attribute->data_type()),
                        "native TopK lost its authenticated actual key facts");
                    spec.order.keys.push_back({{input.producer,ordinal,column.value},!order->direction().is_ascending(),
                        order->null_ordering().is_nulls_first(),fact->second.comparison});
                }
                if (orders.empty()) {
                    // Empty Ordering has no key contract. Preserve the actual
                    // Candidate/Final slice; the native Final also evaluates
                    // the original projection once after selecting its rows.
                    request.kind=p::PhysicalNodeKind::Limit;
                    request.selected_node=std::make_shared<p::LimitNode>(description,spec.slice);
                } else {
                    NativeTopNContract native_topn{topk_final?NativeTopNRole::Global:NativeTopNRole::Local,
                        *spec.slice.limit,spec.slice.offset,{}};
                    for(const auto &key:spec.order.keys)native_topn.keys.push_back({key.value.ordinal,key.descending,key.nulls_first});
                    request.topn=std::move(native_topn);
                    request.kind=p::PhysicalNodeKind::TopN;request.selected_node=std::make_shared<p::TopNNode>(description,spec);
                }
            } else if(tail_body) {
                const auto actual=e::CurrentAccess::get().cast<const e::CollectTailExec>(tail->region());
                require(bool(actual), "Tail phase lost its physical owner");
                tail->phase_binding()->validate(*actual, *tail->parent());
                p::SliceSpec spec; spec.limit=uint64_t(actual->limit()); spec.from_end=true;
                spec.role=tail_final?p::SliceRole::GlobalFinal:p::SliceRole::LocalCandidate;
                request.kind=p::PhysicalNodeKind::Limit;
                request.selected_node=std::make_shared<p::LimitNode>(description, spec);
            } else if(collect_body) {
                const auto &certificate=*collect->phase_binding();
                const auto actual=e::CurrentAccess::get().cast<const e::CollectLimitExec>(collect->region());
                require(bool(actual),"native Collect phase lost its selected physical owner");
                certificate.validate(*actual,*collect->parent());
                p::SliceSpec spec;spec.limit=certificate.count();spec.offset=certificate.skip();
                spec.role=collect_final?p::SliceRole::GlobalFinal:p::SliceRole::LocalCandidate;
                // CollectLimit's public ordering is empty. Its native slice still
                // consumes the actual computed parent, never a recompiled PP child.
                request.kind=p::PhysicalNodeKind::Limit;request.selected_node=std::make_shared<p::LimitNode>(description,spec);
            } else if(limit_body) {
                const auto owner=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root);
                const auto certificate=owner->limit_binding();
                require(bool(certificate),"native Limit requires its actual bounds/input certificate");
                certificate->validate(*limit,*owner->parent());
                p::SliceSpec spec;spec.limit=certificate->count();spec.offset=certificate->skip();
                spec.role=certificate->scope()==NativeLimitScope::Local?p::SliceRole::LocalCandidate:p::SliceRole::GlobalFinal;
                const auto &input=description.inputs[0];
                const auto &input_layout=*outputs.at(region.parents[0]).layout;
                const auto &attributes=input_layout.business_attributes();
                for(const auto &order:certificate->required_input_ordering()) {
                    const auto key=e::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
                    require(bool(key),"native Limit required ordering is outside the actual attribute domain");
                    const auto found=std::find_if(attributes.begin(),attributes.end(),[&](const auto &attribute) {
                        return attribute->expr_id()==key->expr_id();
                    });
                    require(found!=attributes.end(),"native Limit ordering has no actual input occurrence");
                    const auto fact=order_columns.find(key->expr_id());
                    require(fact!=order_columns.end() && fact->second.type.EqualsIncludingCollation((*found)->data_type()),
                        "native Limit ordering has no authenticated actual Sort fact");
                    const auto ordinal=input_layout.business_to_storage().at(size_t(found-attributes.begin()));
                    const auto &column=input.columns.at(ordinal);
                    spec.required_order.push_back({{input.producer,ordinal,column.value},
                        !order->direction().is_ascending(),order->null_ordering().is_nulls_first(),fact->second.comparison});
                }
                request.inputs[0].ordering=spec.required_order;
                request.kind=p::PhysicalNodeKind::Limit;request.selected_node=std::make_shared<p::LimitNode>(description,spec);
            } else if(sort_body) {
                // Spark SortExec.global selects OrderedDistribution; the
                // computation is always mapPartitions-local after preparation.
                p::OrderSpec spec;spec.scope=p::OrderScope::PartitionLocal;
                const auto owner=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root);
                const auto &certificate=*owner->sort_binding();
                certificate.validate(*sort,owner->parent()->region()->output(),outputs.at(region.parents[0]).schema);
                const auto orders = certificate.orders();
                const auto attributes = sort->child()->output();
                for(size_t i=0;i<orders.size();++i) {
                    const auto key=orders[i];
                    const auto ordinal=sort_key_ordinal(certificate,orders,i,attributes);
                    const auto &input=description.inputs[0];
                    spec.keys.push_back({{input.producer,ordinal,input.columns.at(ordinal).value},
                        !key->direction().is_ascending(),key->null_ordering().is_nulls_first(),input.columns.at(ordinal).comparison});
                }
                request.kind=p::PhysicalNodeKind::Sort;request.selected_node=std::make_shared<p::SortNode>(description,spec);
            } else if(cartesian_body) {
                const p::RegionRef predicate{session,p::RegionId(next_region++)};description.regions.push_back(predicate);
                request.kind=p::PhysicalNodeKind::PartitionedNestedLoopJoin;request.partition_pairs=true;
                request.broadcast=p::PhysicalBroadcastPorts{1,0};
                request.selected_node=std::make_shared<p::PartitionedNestedLoopJoinNode>(description,
                    p::PartitionedNestedLoopJoinSpec{p::JoinType::Inner,predicate,0,1,true});
            } else if(broadcast_body) {
                if (nullable_mark || broadcast_exists || left_single || null_aware_anti) {
                    const p::RegionRef computation{session, p::RegionId(next_region++)};
                    description.regions.push_back(computation);
                    p::ClosedSubquerySpec spec;
                    spec.mode = left_single ? p::SubqueryMode::Single : p::SubqueryMode::Mark;
                    spec.computation = computation;
                    spec.null_aware = bool(nullable_mark) || null_aware_anti;
                    spec.reject_multiple_rows = left_single;
                    spec.stream_port = broadcast->sides().stream_index;
                    request.kind = p::PhysicalNodeKind::ClosedSubquery;
                    request.selected_node = std::make_shared<p::ClosedSubqueryNode>(description, spec);
                } else if(broadcast->is_nested_loop() || broadcast->has_computed_keys()) {
                    const p::RegionRef predicate{session,p::RegionId(next_region++)};description.regions.push_back(predicate);
                    request.kind=p::PhysicalNodeKind::PartitionedNestedLoopJoin;
                    const auto roles=broadcast->sides();
                    const uint32_t build_port=roles.build_index,probe_port=roles.stream_index;
                    request.broadcast=p::PhysicalBroadcastPorts{build_port,probe_port};
                    const auto physical=e::CurrentAccess::get().cast<const e::joins::BaseJoinExec>(broadcast->region());
                    const auto type=e::CurrentAccess::get().cast<const c::LeftSemi>(physical->join_type())?p::JoinType::LeftSemi:
                        e::CurrentAccess::get().cast<const c::LeftAnti>(physical->join_type())?p::JoinType::LeftAnti:
                        e::CurrentAccess::get().cast<const c::RightOuter>(physical->join_type())?p::JoinType::Right:
                        e::CurrentAccess::get().cast<const c::LeftOuter>(physical->join_type())?p::JoinType::Left:p::JoinType::Inner;
                    request.selected_node=std::make_shared<p::PartitionedNestedLoopJoinNode>(description,
                        p::PartitionedNestedLoopJoinSpec{type,predicate,probe_port,build_port,false});
                } else {
                    const auto physical=e::CurrentAccess::get().cast<const e::joins::BroadcastHashJoinExec>(broadcast->region());
                    p::JoinSpec spec;
                    if(e::CurrentAccess::get().cast<const c::LeftSemi>(physical->join_type()))spec.type=p::JoinType::LeftSemi;
                    else if(e::CurrentAccess::get().cast<const c::LeftAnti>(physical->join_type()))spec.type=p::JoinType::LeftAnti;
                    else if(e::CurrentAccess::get().cast<const c::RightOuter>(physical->join_type()))spec.type=p::JoinType::Right;
                    else spec.type=e::CurrentAccess::get().cast<const c::LeftOuter>(physical->join_type())?p::JoinType::Left:p::JoinType::Inner;
                    spec.buckets=uint32_t(broadcast->get_num_partitions());
                    const auto left=broadcast->key_ordinals(broadcast->build_left()),right=broadcast->key_ordinals(!broadcast->build_left());
                    std::vector<duckdb::LogicalType> types;
                    const auto left_layout=outputs.at(region.parents[0]).layout,right_layout=outputs.at(region.parents[1]).layout;
                    for(size_t i=0;i<left.size();++i) {
                        const auto l=left_layout->business_to_storage().at(left[i]),r=right_layout->business_to_storage().at(right[i]);
                        types.push_back(description.inputs[0].columns.at(l).type);
                        spec.keys.push_back({{description.inputs[0].producer,l,description.inputs[0].columns.at(l).value},
                            {description.inputs[1].producer,r,description.inputs[1].columns.at(r).value},p::EqualityMode::Ordinary});
                    }
                    spec.hash=native_physical::NativeHashContract(std::move(types)).physical_contract();
                    for(uint32_t side=0;side<2;++side)for(const auto &key:spec.keys)
                        request.partition_keys.push_back({side,side?key.right.ordinal:key.left.ordinal});
                    spec.predicate={session,p::RegionId(next_region++)};description.regions.push_back(spec.predicate);
                    const auto roles=broadcast->sides();
                    const uint32_t build_port=roles.build_index,probe_port=roles.stream_index;
                    request.kind=p::PhysicalNodeKind::BroadcastJoin;request.broadcast=p::PhysicalBroadcastPorts{build_port,probe_port};
                    request.selected_node=std::make_shared<p::BroadcastJoinNode>(description,p::BroadcastJoinSpec{std::move(spec),build_port,probe_port});
                }
            } else if(join_body) {
                const auto physical=e::CurrentAccess::get().cast<const e::joins::ShuffledJoin>(join->region());
                p::JoinSpec spec;
                if(e::CurrentAccess::get().cast<const c::LeftSemi>(physical->join_type()))spec.type=p::JoinType::LeftSemi;
                else if(e::CurrentAccess::get().cast<const c::LeftAnti>(physical->join_type()))spec.type=p::JoinType::LeftAnti;
                else if(e::CurrentAccess::get().cast<const c::RightOuter>(physical->join_type()))spec.type=p::JoinType::Right;
                else if(e::CurrentAccess::get().cast<const c::FullOuter>(physical->join_type()))spec.type=p::JoinType::Full;
                else if(e::CurrentAccess::get().cast<const c::ExistenceJoin>(physical->join_type()))spec.type=p::JoinType::Existence;
                else spec.type=e::CurrentAccess::get().cast<const c::LeftOuter>(physical->join_type())?p::JoinType::Left:p::JoinType::Inner;
                spec.buckets=uint32_t(join->get_num_partitions());
                if(!join->single_input_domain())spec.hash=join->input_hash_binding(false)->hash().physical_contract();
                spec.predicate={session,p::RegionId(next_region++)};description.regions.push_back(spec.predicate);
                if(join->single_input_domain()) {
                    request.kind=p::PhysicalNodeKind::SingleJoin;
                    request.selected_node=std::make_shared<p::SingleJoinNode>(description,p::SingleJoinSpec{spec.type,spec.predicate});
                } else {
                    std::vector<uint32_t> keys[2];
                    for(size_t side=0;side<2;++side) {
                        if(join->computed_input(side!=0)) {
                            const auto &parent=outputs.at(region.parents[side]);
                            for(auto ordinal:join->input_key_ordinals(side!=0))keys[side].push_back(parent.layout->business_to_storage().at(ordinal));
                        } else keys[side]=(side?join->right():join->left())->hash_binding()->input_ordinals();
                    }
                    require(keys[0].size()==keys[1].size(),"native Join key arity differs");
                    for(size_t i=0;i<keys[0].size();++i) {
                        const auto l=keys[0][i],r=keys[1][i];
                        spec.keys.push_back({{description.inputs[0].producer,l,description.inputs[0].columns.at(l).value},
                            {description.inputs[1].producer,r,description.inputs[1].columns.at(r).value},p::EqualityMode::Ordinary});
                    }
                    for(uint32_t side=0;side<2;++side)for(const auto &key:spec.keys)
                        request.partition_keys.push_back({side,side?key.right.ordinal:key.left.ordinal});
                    request.kind=p::PhysicalNodeKind::HashPartitionedJoin;
                    request.selected_node=std::make_shared<p::HashPartitionedJoinNode>(description,spec);
                }
            } else if(region.steps.empty()) {
                require(bool(shuffle),"empty native local computation is not a real Shuffle reader");
                p::ExchangeSpec spec;spec.buckets=uint32_t(shuffle->handle()->num_partitions());
                if(const auto &hash=shuffle->hash_binding()) {
                    spec.mode=p::ExchangeMode::Hash;spec.hash=hash->hash().physical_contract();
                    for(auto index:hash->input_ordinals()) spec.keys.push_back({description.inputs[0].producer,index,description.inputs[0].columns.at(index).value});
                } else if(const auto binding=shuffle->range_binding()) {
                    spec.mode=p::ExchangeMode::Range;
                    spec.fixed_range_bounds=binding->partitioner().range_bounds();
                    for(const auto &key:binding->keys()) {
                        const auto &column=description.inputs[0].columns.at(key.column_index);
                        p::PhysicalValueRef ref{description.inputs[0].producer,key.column_index,column.value};
                        spec.keys.push_back(ref);
                        spec.range_order.push_back({ref,key.descending,key.nulls_first,column.comparison});
                    }
                } else if (e::CurrentAccess::get().cast<const c::RoundRobinPartitioning>(shuffle->routing_partitioning())) {
                    spec.mode = p::ExchangeMode::RoundRobin;
                } else spec.mode=p::ExchangeMode::Gather;
                request.kind=p::PhysicalNodeKind::Exchange;request.selected_node=std::make_shared<p::ExchangeNode>(description,spec);
            } else {
                p::LocalRegionSpec spec;
                if(local_body && !region.root->region()->output_ordering().empty()) {
                    const auto parent=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root)->parent();
                    const auto &input=description.inputs[0];
                    const auto &parent_layout=*outputs.at(region.parents[0]).layout;
                    const auto &attributes=parent_layout.business_attributes();
                    const auto ordered_filter=e::CurrentAccess::get().cast<const e::FilterExec>(region.root->region());
                    const bool refined_filter=ordered_filter && !same_attributes(attributes,layout->business_attributes());
                    for(const auto &order:parent->region()->output_ordering()) {
                        const auto reference=e::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
                        require(bool(reference),"ordered native local input requires actual attribute keys");
                        const auto found=std::find_if(attributes.begin(),attributes.end(),[&](const auto &attribute){return attribute->expr_id()==reference->expr_id();});
                        require(found!=attributes.end() && same_key_reference(*reference,**found),"ordered native local key differs from its actual parent");
                        const auto ordinal=parent_layout.business_to_storage().at(size_t(found-attributes.begin()));
                        const auto &column=input.columns.at(ordinal);
                        if (refined_filter) {
                            const auto target=std::find(local_mapping->begin(),local_mapping->end(),uint32_t(found-attributes.begin()));
                            require(target!=local_mapping->end(),"ordered Filter lost its actual ordering slot");
                            spec.ordered_filter_outputs.push_back(layout->business_to_storage().at(size_t(target-local_mapping->begin())));
                        } else if(std::none_of(description.outputs[0].columns.begin(),description.outputs[0].columns.end(),[&](const auto &out){return out.value==column.value;}))break;
                        const auto fact=order_columns.find(reference->expr_id());
                        if (fact == order_columns.end())
                            throw std::invalid_argument("ordered native local input has no actual Sort comparison fact for " +
                                reference->name() + " at " + region.root->region()->node_name() +
                                " over " + parent->region()->node_name());
                        spec.input_order.push_back({{input.producer,ordinal,column.value},!order->direction().is_ascending(),
                            order->null_ordering().is_nulls_first(),fact->second.comparison});
                    }
                    require(!spec.input_order.empty(),"ordered native local output lost its complete visible key prefix");
                    spec.partitioned_order=true;
                    request.inputs[0].ordering=spec.input_order;
                }
                for(const auto &step:region.steps) {
                    const p::RegionRef ref{session,p::RegionId(next_region++)};description.regions.push_back(ref);
                    spec.steps.push_back({::lemo::is_native_projection(step)?p::LocalStepKind::Project:p::LocalStepKind::Filter,ref});
                }
                request.kind=p::PhysicalNodeKind::PartitionLocal;request.selected_node=std::make_shared<p::PartitionLocalNode>(description,spec);
            }
        }
        timing.enter(DescriptionTiming::Validation);
        request.node=description;
        p::NodeValidationContext validation;validation.session=session;
        validation.resolve_output=[&](p::OutputRef ref)->const p::PhysicalOutput & {
            const auto found=external_outputs.find(ref);require(found!=external_outputs.end(),"native computation references undeclared input");return found->second;
        };
        request.selected_node->validate(validation);
        timing.enter(DescriptionTiming::Partitions);
        pc::PhysicalComputation computation;computation.id=next_computation++;computation.request=request;
        if((local_table || range || empty_branch || one_row) && region.root->get_num_partitions()) {
            for(int32_t i=0;i<region.root->get_num_partitions();++i) {
                pc::ComputationPartition part;part.id=uint32_t(i);part.partition_id=uint32_t(i);
                part.output_ports={{0,OutputLayout::Single,1,0,0}};
                computation.partitions.push_back(std::move(part));
            }
        } else if(source && source->cache_generation()) {
            require(!coalesced, "native Cache Source requires its ungrouped partition domain");
            const auto parts = source->partitions();
            for (size_t i = 0; i < parts->size(); ++i) {
                const auto partition = std::dynamic_pointer_cast<const NativeCachedRDDPartition>(parts->at(i));
                require(partition && partition->index() == int32_t(i) &&
                    partition->generation() == source->cache_generation(), "cache read changed its exact partition domain");
                pc::ComputationPartition part;
                part.id = uint32_t(i);
                part.partition_id = uint32_t(i);
                PlanInput input;
                input.cache = CachedPartitionRef{partition->generation(), uint32_t(i)};
                part.inputs.push_back(std::move(input));
                part.input_ports = {{0,{0},PartitionReadKind::Source,0}};
                part.output_ports = {{0,OutputLayout::Single,1,0,0}};
                computation.partitions.push_back(std::move(part));
            }
        } else if(source) {
            const auto splits=coalesced?coalesced_source_splits(*coalesced,*source):source_splits(*source);
            const auto domain = source->input()->read_domain();
            if(source->input()->definition().snapshot) graph.execution.snapshots.push_back(*source->input()->definition().snapshot);
            for(size_t i=0;i<splits.size();++i) {
                pc::ComputationPartition part;part.id=uint32_t(i);part.partition_id=uint32_t(i);
                p::append_fixed_source_inputs(part.inputs,part.input_ports,domain,splits[i],source->input()->definition().parquet_read_schema,0);
                part.output_ports={{0,OutputLayout::Single,1,0,0}};computation.partitions.push_back(std::move(part));
            }
        } else {
            // Bind each consumer port once; keep only indices across phase growth.
            // Empty consumers retain the original no-binding behavior.
            std::optional<ShuffleReadBinding> reads[2];
            if (region.root->get_num_partitions() && !cartesian_body && !broadcast_body) {
                if (join_body) {
                    for (uint32_t side=0;side<2;++side) if (!join->computed_input(side!=0))
                        reads[side]=read_domains.bind_shuffle_read(side?join->right():join->left(),region.parents[side]);
                } else {
                    const auto reader=candidate_reader?candidate_reader:window_reader?window_reader:
                        direct_final_aggregate?aggregate_shuffle:topk_shuffle?topk_shuffle:shuffle;
                    if (reader) reads[0]=read_domains.bind_shuffle_read(reader,region.parents[0]);
                }
            }
            for(uint32_t bucket=0;bucket<uint32_t(region.root->get_num_partitions());++bucket) {
                pc::ComputationPartition part;part.id=bucket;part.partition_id=bucket;
                if(cartesian_body) {
                    const uint32_t right_width=uint32_t(cartesian->input(1)->get_num_partitions());
                    for(uint32_t side=0;side<2;++side) {
                        const auto maps=cartesian->input(side);
                        auto &producer=graph.computations.at(outputs.at(region.parents.at(side)).computation);
                        require(producer.partitions.size()==size_t(maps->get_num_partitions()) &&
                            producer.request.output_schema==maps->typed_core()->input_schema(),
                            "Cartesian map preparation changed its original partition domain/schema");
                        uint32_t exchange;
                        if(bucket==0) {
                            require(producer.exchanges.empty(),"Cartesian map has conflicting output ownership");
                            exchange=next_exchange++;
                            producer.exchanges.emplace_back(exchange,0,ExchangeKind::Gather,1,0);
                            for(auto &map:producer.partitions)map.output_ports={{0,OutputLayout::Single,1,0,0}};
                            job_shuffles.push_back({{},exchange,false,false,maps->typed_core()});
                        } else {
                            require(producer.exchanges.size()==1 && producer.exchanges[0].kind==ExchangeKind::Gather,
                                "Cartesian map lost its bucket-zero Shuffle declaration");
                            exchange=producer.exchanges[0].id;
                        }
                        const uint32_t map=side?bucket%right_width:bucket/right_width;
                        PlanInput input;input.producer=ProducerPartition{producer.id,producer.partitions.at(map).id,0,0};
                        input.shuffle=SharedShuffleRead{map,map+1,1};part.inputs.push_back(std::move(input));
                        part.input_ports.push_back({side,{side},PartitionReadKind::PartitionPairs,exchange});
                    }
                } else if(broadcast_body) {
                    const auto roles=broadcast->sides();
                    const uint32_t build_port=roles.build_index,probe_port=roles.stream_index;
                    const auto &probe=graph.computations.at(outputs.at(region.parents[probe_port]).computation);
                    auto &build=graph.computations.at(outputs.at(region.parents[build_port]).computation);
                    require(probe.partitions.size()==size_t(broadcast->get_num_partitions()) && !build.partitions.empty(),
                        "native broadcast changed its actual stream/build domain");
                    uint32_t exchange;
                    if(bucket==0 && build.exchanges.empty()) {
                        exchange=next_exchange++;
                        build.exchanges.emplace_back(exchange,0,ExchangeKind::Broadcast,1,0);
                        for(auto &map:build.partitions)map.output_ports={{0,OutputLayout::Single,1,0,0}};
                        job_broadcasts.push_back({broadcast->declaration().parent(),exchange});
                    } else {
                        if(bucket==0) {
                            const auto numbered=e::CurrentAccess::get().cast<const e::joins::FullOuterStageExec>(
                                lineage.at(region.parents[build_port]).root->region());
                            const auto view=broadcast->region()->children()[build_port];
                            const auto stage=e::CurrentAccess::get().cast<const e::adaptive::BroadcastQueryStageExec>(view);
                            const auto reused=e::CurrentAccess::get().cast<const e::exchange::ReusedExchangeExec>(view);
                            const bool shared_hash = broadcast_hash && reused &&
                                lineage.at(region.parents[build_port]).root == broadcast->build();
                            require(shared_hash || (numbered && numbered->phase()==e::joins::FullOuterStage::NumberBuild) ||
                                (stage && stage->is_materialized()),
                                "shared broadcast requires a matching reused build, materialized Stage or Full BNLJ producer");
                        }
                        require(build.exchanges.size()==1 && build.exchanges[0].kind==ExchangeKind::Broadcast,
                            "native broadcast build lost its declared Exchange");
                        exchange=build.exchanges[0].id;
                    }
                    PlanInput stream;stream.producer=ProducerPartition{probe.id,probe.partitions.at(bucket).id,0,0};
                    part.inputs.push_back(std::move(stream));
                    PlanInput complete;complete.producer=ProducerPartition{build.id,build.partitions.front().id,0,0};
                    complete.shuffle=SharedShuffleRead{0,uint32_t(build.partitions.size()),1};part.inputs.push_back(std::move(complete));
                    part.input_ports={{probe_port,{0},PartitionReadKind::Narrow,0},{build_port,{1},PartitionReadKind::Broadcast,exchange}};
                } else if(join_body) {
                    for(uint32_t side=0;side<2;++side) {
                        if(join->computed_input(side!=0)) {
                            const auto &parent=graph.computations.at(outputs.at(region.parents[side]).computation);
                            require(parent.partitions.size()==size_t(join->get_num_partitions()),
                                "native Join computed parent changed its actual partition domain");
                            PlanInput input;input.producer=ProducerPartition{parent.id,parent.partitions.at(bucket).id,0,0};
                            const auto index=uint32_t(part.inputs.size());part.inputs.push_back(std::move(input));
                            part.input_ports.push_back({side,{index},PartitionReadKind::Narrow,0});
                        } else shuffle_read(ordinal,computation.id,part,side,*reads[side],bucket);
                    }
                } else if(candidate_reader) shuffle_read(ordinal,computation.id,part,0,*reads[0],bucket);
                else if(window_reader) shuffle_read(ordinal,computation.id,part,0,*reads[0],bucket);
                else if(direct_final_aggregate) shuffle_read(ordinal,computation.id,part,0,*reads[0],bucket);
                else if(topk_shuffle) shuffle_read(ordinal,computation.id,part,0,*reads[0],bucket);
                else if(shuffle) shuffle_read(ordinal,computation.id,part,0,*reads[0],bucket);
                else {
                    const auto &parent=graph.computations.at(outputs.at(region.parents[0]).computation);
                    require(parent.partitions.size()==size_t(region.root->get_num_partitions()),"native local consumer changed partition domain");
                    PlanInput input;input.producer=ProducerPartition{parent.id,bucket,0,0};part.inputs.push_back(std::move(input));
                    part.input_ports={{0,{0},PartitionReadKind::Narrow,0}};
                }
                part.output_ports={{0,OutputLayout::Single,1,0,0}};computation.partitions.push_back(std::move(part));
            }
        }
        require(computation.partitions.size()==size_t(region.root->get_num_partitions()),"native computation changed its real RDD partition domain");
        task_count+=computation.partitions.size();require(task_count<=max_rdd_partition_entries,"native RDD task-domain capacity");
        timing.enter(DescriptionTiming::Selection);
        std::optional<NativeRDDRegionSelection> selection;
        if(cartesian_body) {
            selection=NativeRDDRegionSelection{region.root,{}};
            for(size_t side=0;side<2;++side)
                selection->inputs.push_back({cartesian->region()->children()[side],cartesian->input(side),
                    outputs.at(region.parents.at(side)).schema});
        } else if(broadcast_body) {
            const auto physical=broadcast->region();
            selection=NativeRDDRegionSelection{region.root,{}};
            for(size_t side=0;side<2;++side) {
                const auto input=broadcast->logical_input(side!=0);
                selection->inputs.push_back({physical->children()[side],input,outputs.at(region.parents[side]).schema,
                    e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(input)?NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary});
            }
        } else if(join_body) {
            selection=NativeRDDRegionSelection{region.root,{}};
            const auto inputs=join->task_inputs();
            require(inputs.size()==2,"native Join requires two actual Task input cutoffs");
            for(size_t side=0;side<2;++side) {
                const auto &input=inputs[side];
                selection->inputs.push_back({input.boundary,input.owner,outputs.at(region.parents[side]).schema,
                    join->computed_input(side!=0) && e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(input.owner)?
                        NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary});
            }
        } else if (generated_body || full_stage || sample_body) {
            const auto body = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root);
            selection = NativeRDDRegionSelection{region.root, {{region.root->region()->children()[0], body->parent(),
                outputs.at(region.parents[0]).schema,
                e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(body->parent()) ?
                    NativeRDDRegionInputRole::SourceComputationOutput : NativeRDDRegionInputRole::Boundary}}};
        } else if(local_after_cutoff)
            selection=NativeRDDRegionSelection{region.root,{{region.boundary_node,region.boundary,outputs.at(region.parents[0]).schema}}};
        else if(candidate_body) {
            selection=NativeRDDRegionSelection{region.root,{{candidate_input.boundary,candidate_input.owner,
                outputs.at(region.parents[0]).schema}}};
        } else if(window_body) {
            require(window->window_binding()->input_layout()->storage_schema()==outputs.at(region.parents[0]).schema,
                "native Window computed cutoff schema drifted from its original child");
            selection=NativeRDDRegionSelection{region.root,{{window_input.task.boundary,window_input.task.owner,
                outputs.at(region.parents[0]).schema}}};
        } else if(aggregate_body && !aggregate->phase_binding()->is_sort_aggregate()) {
            selection=NativeRDDRegionSelection{region.root,{{region.root->region()->children()[0],aggregate->parent(),outputs.at(region.parents[0]).schema,
                e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(aggregate->parent())?NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary}}};
        } else if(local_body) {
            selection=NativeRDDRegionSelection{region.root,{{region.root->region()->children()[0],local_owner->parent(),
                outputs.at(region.parents[0]).schema,NativeRDDRegionInputRole::OrderedLocalInput}}};
        } else if(topk_body && !topk_input) {
            const auto parent=topk->parent();
            selection=NativeRDDRegionSelection{region.root,{{region.root->region()->children()[0],parent,
                outputs.at(region.parents[0]).schema,e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(parent)?
                    NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary}}};
        } else if(tail_body) {
            const auto parent=tail->parent();
            selection=NativeRDDRegionSelection{region.root,{{region.root->region()->children()[0],parent,
                outputs.at(region.parents[0]).schema,e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(parent)?
                    NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary}}};
        } else if(collect_body) {
            const auto parent=collect->parent();
            selection=NativeRDDRegionSelection{region.root,{{region.root->region()->children()[0],parent,outputs.at(region.parents[0]).schema,
                e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(parent)?NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary}}};
        } else if(sort_body || limit_body) {
            const auto parent=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root)->parent();
            selection=NativeRDDRegionSelection{region.root,{{region.root->region()->children()[0],parent,outputs.at(region.parents[0]).schema,
                e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(parent)?NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary}}};
        }
        if(keyed_readers.count((region.root ? &*region.root : nullptr))) {
            require(shuffle && region.root==shuffle,"keyed reader lineage lost its actual Hash Shuffle root");
            selection=NativeRDDRegionSelection{region.root,{{region.root->region(),region.root,shuffle->input_schema()}}};
        }
        if (!selection && (keyed_sort_inputs.count(&*region.root) || keyed_finals.count(&*region.root) ||
                keyed_outputs.count(&*region.root))) {
            const auto actual = region.root->task_inputs();
            require(actual.size() == region.parents.size(), "keyed region changed its actual parent cutoffs");
            selection = NativeRDDRegionSelection{region.root, {}};
            for (size_t i = 0; i < actual.size(); ++i) {
                const auto &producer = outputs.at(region.parents[i]);
                // The Task cutoff can be a read facade over the graph's writer.
                // Its layout must belong to that actual RDD, never the writer.
                const auto input_layout=prepare_native_rdd_output_layout(actual[i].owner,producer.schema);
                selection->inputs.push_back({actual[i].boundary, actual[i].owner, producer.schema,
                    NativeRDDRegionInputRole::Boundary, input_layout});
            }
        }
        if (selection) {
            for (auto &input : selection->inputs) {
                for (const auto parent_id : region.parents) {
                    const auto &producer = outputs.at(parent_id);
                    if (!producer.layout || producer.layout->owner() != input.owner) continue;
                    // Internal marker/core outputs have their own storage declaration;
                    // attach a business layout only when it describes this exact edge.
                    if (input.storage_schema ? *input.storage_schema != producer.layout->storage_schema() :
                            !producer.layout->is_default_storage()) continue;
                    input.prepared_layout = producer.layout;
                    break;
                }
            }
        }
        timing.enter(DescriptionTiming::Encoding);
        encodings.emplace(node_id,Encoding{region.root,request.kind,output_schema,request.selected_node,std::move(selection),layout,{},{}});
        encodings.at(node_id).full_outer_stage=bool(full_stage);
        if (generated_body) encodings.at(node_id).expand = expand && expand->output().empty() ? ExpandEncoding::MarkerBody : ExpandEncoding::Body;
        if(keyed_sort_inputs.count((region.root ? &*region.root : nullptr)))encodings.at(node_id).keyed=KeyedEncoding::LocalSort;
        else if(keyed_readers.count((region.root ? &*region.root : nullptr)) || keyed_finals.count((region.root ? &*region.root : nullptr)) || keyed_outputs.count((region.root ? &*region.root : nullptr)))
            encodings.at(node_id).keyed=KeyedEncoding::Chain;
        outputs.push_back({{node_id,0},description.outputs.front(),output_schema,graph.computations.size(),layout});
        graph.execution.result_stage=computation.id;graph.execution.result_port=0;
        graph.computations.push_back(std::move(computation));
        if (expand && expand->output().empty()) {
            // The strict format82 marker body is an internal computation,
            // never a business-column layout proof. A separate real zero-field
            // projection owns the final row-domain lift for this same RDD.
            const auto core = outputs.back();
            require(core.output.columns.size() == 1 && core.output.columns[0].role == p::ValueRole::RowWitness &&
                layout->business_attributes().empty() && layout->row_carrier_ordinal() == std::optional<uint32_t>(0),
                "zero-column Expand marker lost its canonical private row witness");
            const p::NodeId output_id(next_node++);
            p::NodeDescription projected{output_id, {}, {{0, p::DatasetId(next_dataset++), layout_columns(*layout, {})}}, {}, {}};
            p::InputPort input; input.port = 0; input.producer = core.ref; input.columns = core.output.columns;
            input.domain = p::ConsumptionDomain::PerPartition;
            input.bindings = {{0, 0, input.columns[0].value}};
            projected.inputs.push_back(input);
            const p::RegionRef expressions{session, p::RegionId(next_region++)};
            projected.regions.push_back(expressions);
            p::LocalRegionSpec spec; spec.steps.push_back({p::LocalStepKind::Project, expressions});
            p::FragmentRequest output_request; output_request.identity = identity; output_request.session = session;
            output_request.kind = p::PhysicalNodeKind::PartitionLocal; output_request.node = projected;
            output_request.output_schema = output_schema; output_request.require_inline_inputs = true;
            output_request.selected_node = std::make_shared<p::PartitionLocalNode>(projected, std::move(spec));
            p::FragmentInput source; source.port = 0; source.producer = core.ref; source.columns = input.columns;
            source.source_columns = input.columns; source.schema = output_schema; source.bindings = input.bindings;
            output_request.inputs.push_back(std::move(source));
            p::NodeValidationContext validation; validation.session = session;
            validation.resolve_output = [&](p::OutputRef ref) -> const p::PhysicalOutput & {
                require(ref == core.ref, "zero-column Expand output names another marker producer"); return core.output;
            };
            output_request.selected_node->validate(validation);
            pc::PhysicalComputation output; output.id = next_computation++; output.request = output_request;
            for (const auto &part : graph.computations.at(core.computation).partitions) {
                pc::ComputationPartition target; target.id = part.id; target.partition_id = part.partition_id;
                PlanInput marker; marker.producer = ProducerPartition{graph.computations.at(core.computation).id, part.id, 0, 0};
                target.inputs.push_back(std::move(marker)); target.input_ports = {{0, {0}, PartitionReadKind::Narrow, 0}};
                target.output_ports = {{0, OutputLayout::Single, 1, 0, 0}}; output.partitions.push_back(std::move(target));
            }
            task_count += output.partitions.size();
            require(task_count <= max_rdd_partition_entries, "native RDD task-domain capacity");
            encodings.emplace(output_id, Encoding{region.root, output_request.kind, output_schema,
                output_request.selected_node, {}, layout, {}, {}});
            encodings.at(output_id).expand = ExpandEncoding::ZeroOutput;
            outputs.back() = {{output_id, 0}, projected.outputs.front(), output_schema, graph.computations.size(), layout};
            graph.execution.result_stage = output.id;
            graph.computations.push_back(std::move(output));
        }
        const bool sort_aggregate = aggregate_body && aggregate->phase_binding()->is_sort_aggregate();
        const bool ordered_broadcast = broadcast_body &&
            (request.kind == p::PhysicalNodeKind::BroadcastJoin ||
                request.kind == p::PhysicalNodeKind::PartitionedNestedLoopJoin ||
                (left_single && (broadcast->is_nested_loop() || broadcast->has_computed_keys()))) &&
            !broadcast->region()->output_ordering().empty();
        const bool ordered_shj = join_body &&
            e::CurrentAccess::get().cast<const e::joins::ShuffledHashJoinExec>(join->region()) &&
            (join->computed_input(false) || join->computed_input(true)) && !join->region()->output_ordering().empty();
        if (sort_aggregate || ordered_broadcast || ordered_shj) {
            encodings.at(node_id).ordered_body = sort_aggregate ? OrderedBodyEncoding::AggregateCore :
                OrderedBodyEncoding::JoinCore;
            const auto ordering = sort_aggregate ? aggregate->phase_binding()->output_ordering() :
                region.root->region()->output_ordering();
            if(!ordering.empty()) {
                // One real RDD owns both computations. The core's
                // immutable layout and values cross an internal narrow edge;
                // the output Sort, not a fabricated RDD, is the public endpoint.
                const auto core=outputs.back();
                const p::NodeId sort_id(next_node++);
                p::NodeDescription sorted{sort_id,{},{{0,p::DatasetId(next_dataset++),core.output.columns}},{},{}};
                p::InputPort input;input.port=0;input.producer=core.ref;input.columns=core.output.columns;
                input.domain=p::ConsumptionDomain::PerPartition;
                for(size_t i=0;i<input.columns.size();++i)
                    input.bindings.push_back({uint32_t(i),uint32_t(i),input.columns[i].value});
                sorted.inputs.push_back(input);
                p::OrderSpec order;order.scope=p::OrderScope::PartitionLocal;
                const auto &attributes=layout->business_attributes();
                for(const auto &key:ordering) {
                    const auto attribute=e::CurrentAccess::get().cast<const c::AttributeReference>(key->child());
                    require(bool(attribute),"native output Sort requires an actual output occurrence");
                    const auto found=std::find_if(attributes.begin(),attributes.end(),[&](const auto &candidate) {
                        return candidate->expr_id()==attribute->expr_id() && same_key_reference(*attribute,*candidate);
                    });
                    require(found!=attributes.end(),"native output Sort lost its actual output occurrence");
                    const auto slot=layout->business_to_storage().at(size_t(found-attributes.begin()));
                    const auto &column=input.columns.at(slot);
                    require(column.role!=p::ValueRole::AggregateState,"native aggregate state cannot be an ordering key");
                    order.keys.push_back({{core.ref,slot,column.value},!key->direction().is_ascending(),
                        key->null_ordering().is_nulls_first(),column.comparison});
                }
                p::FragmentRequest sort_request;sort_request.identity=identity;sort_request.session=session;
                sort_request.kind=p::PhysicalNodeKind::Sort;sort_request.node=sorted;
                // The per-partition Sort must carry the same requested Hash
                // proof as its core, including a broadcast Join's streamed side.
                sort_request.hash_lineage = request.hash_lineage ||
                    (sort_aggregate && (aggregate->phase_binding()->inherits_group_hash() ||
                        (final_aggregate && aggregate_shuffle && aggregate_shuffle->hash_binding())));
                sort_request.synthetic_order=order;sort_request.output_schema=output_schema;
                sort_request.require_inline_inputs = ordered_shj;
                sort_request.selected_node=std::make_shared<p::SortNode>(sorted,order);
                p::FragmentInput source;source.port=0;source.producer=core.ref;source.columns=input.columns;
                source.source_columns=input.columns;source.schema=output_schema;source.bindings=input.bindings;
                sort_request.inputs.push_back(std::move(source));
                p::NodeValidationContext sort_validation;sort_validation.session=session;
                sort_validation.resolve_output=[&](p::OutputRef ref)->const p::PhysicalOutput & {
                    require(ref==core.ref,"native output Sort names another producer");return core.output;
                };
                sort_request.selected_node->validate(sort_validation);
                pc::PhysicalComputation sorted_computation;sorted_computation.id=next_computation++;
                sorted_computation.request=sort_request;
                for(const auto &part:graph.computations.at(core.computation).partitions) {
                    pc::ComputationPartition target;target.id=part.id;target.partition_id=part.partition_id;
                    PlanInput source;source.producer=ProducerPartition{graph.computations.at(core.computation).id,part.id,0,0};
                    target.inputs.push_back(std::move(source));target.input_ports={{0,{0},PartitionReadKind::Narrow,0}};
                    target.output_ports={{0,OutputLayout::Single,1,0,0}};sorted_computation.partitions.push_back(std::move(target));
                }
                task_count+=sorted_computation.partitions.size();require(task_count<=max_rdd_partition_entries,"native RDD task-domain capacity");
                const auto encoding = sort_aggregate ? OrderedBodyEncoding::AggregateOutputSort :
                    OrderedBodyEncoding::JoinOutputSort;
                encodings.emplace(sort_id,Encoding{region.root,sort_request.kind,output_schema,sort_request.selected_node,{},layout,{},{},encoding});
                outputs.back()={{sort_id,0},sorted.outputs.front(),output_schema,graph.computations.size(),layout};
                graph.execution.result_stage=sorted_computation.id;
                graph.computations.push_back(std::move(sorted_computation));
            }
        }
    }
    require(!outputs.empty(),"native RDD has no selected computation");
    return descriptions;
}
} // namespace lemo::native_rdd_execution_detail
