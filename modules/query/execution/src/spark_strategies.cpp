#include "lemo/execution/sample_exec.hpp"
#include "lemo/execution/replicate_rows_exec.hpp"
#include "lemo/catalyst/expressions/replicate_rows.hpp"
#include "lemo/execution/rdd_scan_exec.hpp"
#include "lemo/execution/external_rdd_scan_exec.hpp"
#include "lemo/execution/generate_exec.hpp"
#include "lemo/execution/r_object_execs.hpp"
#include "lemo/execution/python/batch_python_execs.hpp"
#include "lemo/execution/python/attach_distributed_sequence_exec.hpp"
#include "lemo/catalyst/plans/logical/attach_distributed_sequence.hpp"
#include "lemo/execution/python/aggregate_in_pandas_exec.hpp"
#include "lemo/catalyst/expressions/python_udaf.hpp"
#include "lemo/catalyst/plans/logical/python_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/python_group_descriptions.hpp"
#include "lemo/catalyst/plans/logical/python_batch_map_descriptions.hpp"

/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/spark_strategies.hpp"
#include <algorithm>
#include "lemo/execution/collect_metrics_exec.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/local_table_scan_exec.hpp"
#include "lemo/execution/hive/hive_table_scan_exec.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/catalyst/plans/logical/empty_relation.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/objects.hpp"
#include "lemo/execution/serialize_from_object_exec.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/window/window_exec.hpp"
#include "lemo/execution/python/window_in_pandas_exec.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include "lemo/catalyst/plans/logical/hint_nodes.hpp"
#include "lemo/catalyst/plans/logical/return_answer.hpp"
#include "lemo/catalyst/plans/logical/row_level_predicate_commands.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include "lemo/catalyst/expressions/sort_order.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/execution/command/executed_command_exec.hpp"
#include "lemo/execution/command/data_writing_command_exec.hpp"
#include "lemo/execution/command_result.hpp"
#include "lemo/execution/command_result_exec.hpp"
#include "lemo/catalyst/plans/logical/multi_result.hpp"
#include "lemo/execution/multi_result_exec.hpp"
#include "lemo/catalyst/plans/logical/script_transformation.hpp"
#include "lemo/execution/spark_script_transformation_exec.hpp"
#include "lemo/execution/datasources/write_files.hpp"
#include <limits>
namespace lemo::execution {
namespace {
SparkPlan::Ptr plan_hive_scan(PlanningOwnerAccess &access,
        PlanningBorrow<const catalyst::HiveTableRelation> relation, SparkPlan::Attributes output,
        catalyst::Expression::Ptr condition = {}) {
    namespace c = catalyst;
    const auto session = QueryExecutionSession::active_session();
    if (!session) throw UnsupportedQueryExecutionPath("Hive table planning requires its active query Session");
    SparkPlan::Expressions pruning;
    if (condition && condition->resolved() && condition->deterministic() && !condition->throwable() &&
            !c::SubqueryExpression<c::LogicalPlan>::has_subquery(*condition)) {
        const auto partitions = relation->partition_cols();
        const auto keys = c::AttributeSet::from_expressions(c::Expression::Children(partitions.begin(), partitions.end()));
        for (const auto &predicate : c::PredicateHelper::split_conjunctive_predicates(condition)) {
            const auto refs = predicate->references();
            if (!refs.empty() && refs.subset_of(keys)) pruning.push_back(predicate);
        }
    }
    const auto scan = c::NodeFactory<hive::HiveTableScanExec>::make(access, std::move(output),
        relation, std::move(pruning), session);
    if (condition) return c::NodeFactory<FilterExec>::make(access, condition, scan);
    return scan;
}
int32_t limit_offset_sum(int32_t offset, int32_t limit) {
    const auto bits = static_cast<uint32_t>(offset) + static_cast<uint32_t>(limit);
    return bits <= static_cast<uint32_t>(std::numeric_limits<int32_t>::max())
        ? static_cast<int32_t>(bits)
        : -static_cast<int32_t>(std::numeric_limits<uint32_t>::max() - bits) - 1;
}
std::optional<int32_t> physical_slice_count(const catalyst::Expression &expression) {
    namespace c = catalyst;
    if (auto count=c::IntegerLiteral::unapply(expression)) return count;
    const auto *literal=dynamic_cast<const c::Literal *>(&expression);
    if (!literal || literal->value().IsNull() || literal->data_type()!=duckdb::LogicalType::BIGINT ||
            literal->type_annotations()) return {};
    // PG expression counts stay BIGINT through folding. Only adapt a value
    // that fits the existing nonnegative physical count contract.
    const auto count=literal->value().GetValue<int64_t>();
    if (count<0 || count>std::numeric_limits<int32_t>::max()) return {};
    return static_cast<int32_t>(count);
}
}
PlanLater::Prepared PlanLater::prepare(PlanningOwnerAccess &access, catalyst::LogicalPlan::Ptr plan) {
    if (!plan) throw std::invalid_argument("PlanLater requires a LogicalPlan");
    auto stored = access.member(plan);
    return {{LeafExecNode::prepare_base(access), {stored}}};
}
PlanLater::PlanLater(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
SparkPlan::Ptr PlanLater::copy_with_children(Children children) const {
    auto access = catalyst::CurrentAccess::get();
    if (!children.empty()) throw std::invalid_argument("PlanLater is a physical leaf");
    return catalyst::NodeFactory<PlanLater>::make(access, plan());
}
SparkPlan::Ptr PlanLater::copy_with_expressions(Expressions expressions) const {
    auto access = catalyst::CurrentAccess::get();
    if (!expressions.empty()) throw std::invalid_argument("PlanLater has no ordinary expression fields");
    return catalyst::NodeFactory<PlanLater>::make(access, plan());
}
bool PlanLater::same_parameters(const SparkPlan &other) const { return plan()->fast_equals(*static_cast<const PlanLater &>(other).plan()); }
PlanningRDD::Ptr PlanLater::do_execute() const { throw std::logic_error("PlanLater is not executable"); }
SparkStrategy::PhysicalPtr SparkStrategy::plan_later(const catalyst::LogicalPlan::Ptr &plan) const {
    auto access = catalyst::CurrentAccess::get(); return catalyst::NodeFactory<PlanLater>::make(access, plan); }
Aggregation::Candidates Aggregation::apply(const catalyst::LogicalPlan::Ptr &plan) const {
    auto access = catalyst::CurrentAccess::get();
    namespace c = catalyst;
    auto extracted = c::PhysicalAggregation::unapply(plan);
    if (!extracted) return {};
    const auto &expressions = extracted->aggregate_expressions;
    const auto python_count = std::count_if(expressions.begin(), expressions.end(),
        [&](const auto &expression) {
            return bool(access.cast<const c::PythonUDAF>(expression->aggregate_function()));
        });
    if (python_count != 0) {
        if (static_cast<size_t>(python_count) != expressions.size())
            throw std::invalid_argument("Grouped Pandas UDAFs cannot be mixed with SQL aggregates");
        return {c::NodeFactory<python::AggregateInPandasExec>::make(access,
            extracted->grouping_expressions, extracted->aggregate_expressions,
            extracted->result_expressions, plan_later(extracted->child))};
    }
    // Match the source PhysicalAggregation branch before demanding its native
    // collaborators. An unrelated read strategy must not need aggregate code.
    auto provider = backend();
    if (!provider) throw std::invalid_argument("AggUtils requires an explicit native aggregate node factory");
    const auto prepared = provider->prepare_aggregate(plan);
    extracted = c::PhysicalAggregation::unapply(prepared);
    if (!extracted) throw std::invalid_argument("Aggregate semantic preparation lost PhysicalAggregation");
    const auto public_output = plan->output();
    const auto restore_output = [&](Candidates candidates) {
        for (auto &candidate : candidates) {
            const auto output = candidate->output();
            bool identical = output.size() == public_output.size();
            for (size_t i = 0; identical && i < output.size(); ++i)
                identical = output[i]->fast_equals(*public_output[i]);
            if (identical) continue;
            // Semantic preparation may retain private aggregate results to
            // preserve a native row domain. It must preserve every public
            // field's identity, type, annotations, NULLability and metadata.
            for (const auto &field : public_output)
                if (std::none_of(output.begin(), output.end(), [&](const auto &value) { return value->fast_equals(*field); }))
                    throw std::invalid_argument("Aggregate semantic preparation changed its public output contract");
            candidate = c::NodeFactory<ProjectExec>::make(access,
                ProjectExec::NamedList(public_output.begin(), public_output.end()), candidate);
        }
        return candidates;
    };
    // Expand/explicit DISTINCT retain their existing required preparation chain.
    // The optional state switch selects Complete only for ordinary aggregates.
    const bool expanded = extracted->child->exists([&](const auto &node) { return bool(access.cast<const c::Expand>(node)); });
    aggregate::AggUtils aggregates(provider, fields_.get<1>() || expanded);
    aggregate::AggUtils::AggregateList distinct, ordinary;
    std::vector<c::ExpressionSet> distinct_sets;
    for (const auto &expression : extracted->aggregate_expressions) {
        if (!expression->is_distinct()) { ordinary.push_back(expression); continue; }
        distinct.push_back(expression);
        c::Expression::Children keys;
        for (const auto &key : expression->aggregate_function()->children())
            if (!key->foldable()) keys.push_back(key);
        c::ExpressionSet set(std::move(keys));
        if (std::find(distinct_sets.begin(), distinct_sets.end(), set) == distinct_sets.end())
            distinct_sets.push_back(std::move(set));
    }
    if (distinct_sets.size() > 1)
        throw std::logic_error("Aggregation found multiple DISTINCT argument sets; RewriteDistinctAggregates must run first");
    const auto normalize = [&](const c::Expression::Ptr &key, bool ordinary_grouping = false) {
        auto normalized = ordinary_grouping ? provider->normalize_grouping_key(key) : provider->normalize_key(key);
        if (!normalized || !normalized->resolved() ||
            !normalized->data_type().EqualsIncludingCollation(key->data_type()) ||
            !c::same_type_annotations(normalized->type_annotations(), key->type_annotations()))
            throw std::invalid_argument("Aggregation key normalization changed its resolved type contract");
        return normalized;
    };
    aggregate::AggUtils::NamedList grouping;
    for (const auto &key : extracted->grouping_expressions) {
        const auto normalized = normalize(key, distinct.empty() && !expanded && !ordinary.empty());
        auto named = catalyst::CurrentAccess::get().cast<const c::NamedExpression>(normalized);
        if (!named) named = catalyst::NodeFactory<c::Alias>::make(access, normalized, key->name(), key->expr_id());
        grouping.push_back(std::move(named));
    }
    if (distinct.empty())
        return restore_output(aggregates.plan_aggregate_without_distinct(grouping, extracted->aggregate_expressions,
            extracted->result_expressions, plan_later(extracted->child)));
    c::Expression::Children distinct_keys;
    aggregate::AggUtils::NamedList named_distinct;
    for (const auto &key : distinct.front()->aggregate_function()->children()) {
        if (key->foldable()) continue;
        const auto sort = catalyst::CurrentAccess::get().cast<const c::SortOrder>(key);
        const auto input = sort ? sort->child() : key;
        distinct_keys.push_back(input);
        const auto normalized = normalize(input);
        auto named = catalyst::CurrentAccess::get().cast<const c::NamedExpression>(normalized);
        if (!named) {
            const auto original_named = catalyst::CurrentAccess::get().cast<const c::NamedExpression>(input);
            named = catalyst::NodeFactory<c::Alias>::make(access, normalized, original_named ? original_named->name() : input->simple_string());
        }
        named_distinct.push_back(std::move(named));
    }
    return restore_output(aggregates.plan_aggregate_with_one_distinct(grouping, distinct, ordinary, distinct_keys,
        named_distinct, extracted->result_expressions, plan_later(extracted->child)));
}
std::optional<SpecialLimits::PhysicalPtr> SpecialLimits::plan_take_ordered(const catalyst::LogicalPlan::Ptr &plan) const {
    auto access = catalyst::CurrentAccess::get();
    namespace c = catalyst;
    const auto top_k = [&](int32_t limit, int32_t offset, const c::LogicalPlan::Ptr &child) -> std::optional<PhysicalPtr> {
        if (limit >= top_k_sort_fallback_threshold_value()) return {};
        if (auto sort = catalyst::CurrentAccess::get().cast<const c::Sort>(child); sort && sort->global()) {
            const auto attributes = sort->child()->output();
            TakeOrderedAndProjectExec::NamedList projects(attributes.begin(), attributes.end());
            return catalyst::NodeFactory<TakeOrderedAndProjectExec>::make(access, limit, sort->order(), std::move(projects), plan_later(sort->child()), offset);
        }
        if (auto project = catalyst::CurrentAccess::get().cast<const c::Project>(child)) {
            auto sort = catalyst::CurrentAccess::get().cast<const c::Sort>(project->child());
            if (sort && sort->global()) return catalyst::NodeFactory<TakeOrderedAndProjectExec>::make(access, limit, sort->order(),
                project->project_list().to_vector(), plan_later(sort->child()), offset, project->projection_options());
        }
        return {};
    };
    if (auto offset = catalyst::CurrentAccess::get().cast<const c::Offset>(plan)) {
        if (auto combined = c::LimitAndOffset::unapply(*offset)) {
            const auto &[limit, skip, child] = *combined; return top_k(limit, skip, child);
        }
    }
    if (auto global = catalyst::CurrentAccess::get().cast<const c::GlobalLimit>(plan)) {
        if (auto combined = c::OffsetAndLimit::unapply(*global)) {
            const auto &[skip, limit, child] = *combined; return top_k(limit_offset_sum(skip, limit), skip, child);
        }
        if (auto combined = c::Limit::unapply(*global)) {
            if (auto limit = physical_slice_count(*combined->first)) return top_k(*limit, 0, combined->second);
        }
    }
    return {};
}
SpecialLimits::Candidates SpecialLimits::apply(const catalyst::LogicalPlan::Ptr &plan) const {
    auto access = catalyst::CurrentAccess::get();
    namespace c = catalyst;
    auto answer = catalyst::CurrentAccess::get().cast<const c::ReturnAnswer>(plan);
    const auto &root = answer ? answer->child() : plan;
    if (auto top_k = plan_take_ordered(root)) return {*top_k};
    if (!answer) return {};
    if (auto offset = catalyst::CurrentAccess::get().cast<const c::Offset>(root)) {
        if (auto combined = c::LimitAndOffset::unapply(*offset)) {
            const auto &[limit, skip, child] = *combined;
            return {catalyst::NodeFactory<CollectLimitExec>::make(access, limit, plan_later(child), skip)};
        }
    }
    if (auto global = catalyst::CurrentAccess::get().cast<const c::GlobalLimit>(root)) {
        if (auto combined = c::OffsetAndLimit::unapply(*global)) {
            const auto &[skip, limit, child] = *combined;
            return {catalyst::NodeFactory<CollectLimitExec>::make(access, limit_offset_sum(skip, limit), plan_later(child), skip)};
        }
        if (auto combined = c::Limit::unapply(*global)) {
            if (auto limit = physical_slice_count(*combined->first))
                return {catalyst::NodeFactory<CollectLimitExec>::make(access, *limit, plan_later(combined->second))};
        }
    }
    if (auto offset = catalyst::CurrentAccess::get().cast<const c::Offset>(root)) {
        if (auto skip = physical_slice_count(*offset->offset_expr())) {
            if (*skip==0 && offset->offset_expr()->data_type()==duckdb::LogicalType::BIGINT)
                return {plan_later(offset->child())};
            return {catalyst::NodeFactory<CollectLimitExec>::make(access, -1, plan_later(offset->child()), *skip)};
        }
    }
    if (auto tail = catalyst::CurrentAccess::get().cast<const c::Tail>(root)) {
        if (auto limit = c::IntegerLiteral::unapply(*tail->limit_expr()))
            return {catalyst::NodeFactory<CollectTailExec>::make(access, *limit, plan_later(tail->child()))};
    }
    return {plan_later(root)};
}
BasicOperators::Candidates BasicOperators::apply(const catalyst::LogicalPlan::Ptr &plan) const {
    auto access = catalyst::CurrentAccess::get();
    namespace c=catalyst;
    if (const auto hive_table = access.cast<const c::HiveTableRelation>(plan))
        return {plan_hive_scan(access, hive_table, hive_table->output())};
    if (auto metrics = access.cast<const c::CollectMetrics>(plan))
        return {c::NodeFactory<CollectMetricsExec>::make(access, metrics->name(), metrics->metrics(), plan_later(metrics->child()))};
    if (const auto writing = access.cast<const command::DataWritingCommand>(plan)) {
        const auto session = QueryExecutionSession::active_session();
        if (!session) throw UnsupportedQueryExecutionPath("command planning requires its active query Session");
        return {c::NodeFactory<command::DataWritingCommandExec>::make(access, writing, plan_later(writing->query()), session)};
    }
    if (const auto runnable = access.cast<const c::Command>(plan);
            runnable && dynamic_cast<const command::RunnableCommandRole *>(&*runnable)) {
        const auto session = QueryExecutionSession::active_session();
        if (!session) throw UnsupportedQueryExecutionPath("command planning requires its active query Session");
        return {c::NodeFactory<command::ExecutedCommandExec>::make(access, runnable, session)};
    }
    if (const auto files = access.cast<const datasources::WriteFiles>(plan)) {
        return {c::NodeFactory<datasources::WriteFilesExec>::make(access, plan_later(files->child()),
            files->file_format(), files->partition_columns(), files->bucket_spec(), files->options(), files->static_partitions())};
    }
    if (const auto result = access.cast<const c::MultiResult>(plan)) {
        const auto logical_children = result->children();
        SparkPlan::Children children;
        children.reserve(logical_children.size());
        for (const auto &child : logical_children) children.push_back(plan_later(child));
        return {c::NodeFactory<MultiResultExec>::make(access, std::move(children))};
    }
    if (const auto script = access.cast<const c::ScriptTransformation>(plan)) {
        return {c::NodeFactory<SparkScriptTransformationExec>::make(access, script->script(), script->output(),
            plan_later(script->child()), ScriptTransformationIOSchema::apply(script->ioschema()))};
    }
    if (const auto result = access.cast<const c::CommandResult>(plan)) {
        const auto session = QueryExecutionSession::active_session();
        if (!session) throw UnsupportedQueryExecutionPath("command result planning requires its active query Session");
        return {c::NodeFactory<CommandResultExec>::make(access, result->output(), result->command_physical_plan(), result->rows(), session)};
    }
    // Fixed SparkStrategies.BasicOperators branches. These select source PP
    // definitions only; native-ready checks and execution providers remain
    // independent and must not admit an unsupported Task as a successful empty.
    if (auto existing = access.cast<const LogicalRDD>(plan)) {
        if (existing->is_streaming()) throw UnsupportedQueryExecutionPath("LogicalRDD streaming is outside batch planning");
        return {c::NodeFactory<RDDScanExec>::make(access, existing->output(), existing->rdd(), "ExistingRDD",
            existing->output_partitioning(), existing->output_ordering(), existing->get_stream())};
    }
    if (auto external = access.cast<const ExternalRDD>(plan))
        return {c::NodeFactory<ExternalRDDScanExec>::make(access, external->output_obj_attr(), external->rdd())};
    if (auto batch = access.cast<const c::MapInPandas>(plan))
        return {c::NodeFactory<python::MapInPandasExec>::make(access, batch->function_expr(), batch->output(),
            batch->is_barrier(), batch->profile(), plan_later(batch->child()))};
    if (auto batch = access.cast<const c::MapInArrow>(plan))
        return {c::NodeFactory<python::MapInArrowExec>::make(access, batch->function_expr(), batch->output(),
            batch->is_barrier(), batch->profile(), plan_later(batch->child()))};
    if (auto grouped = access.cast<const c::FlatMapGroupsInPandas>(plan))
        return {c::NodeFactory<python::FlatMapGroupsInPandasExec>::make(access, grouped->grouping_attributes(),
            grouped->function_expr(), grouped->output(), plan_later(grouped->child()))};
    if (auto grouped = access.cast<const c::FlatMapGroupsInArrow>(plan))
        return {c::NodeFactory<python::FlatMapGroupsInArrowExec>::make(access, grouped->grouping_attributes(),
            grouped->function_expr(), grouped->output(), plan_later(grouped->child()))};
    if (auto grouped = access.cast<const c::FlatMapCoGroupsInPandas>(plan))
        return {c::NodeFactory<python::FlatMapCoGroupsInPandasExec>::make(access, grouped->left_attributes(), grouped->right_attributes(),
            grouped->function_expr(), grouped->output(), plan_later(grouped->left()), plan_later(grouped->right()))};
    if (auto grouped = access.cast<const c::FlatMapCoGroupsInArrow>(plan))
        return {c::NodeFactory<python::FlatMapCoGroupsInArrowExec>::make(access, grouped->left_attributes(), grouped->right_attributes(),
            grouped->function_expr(), grouped->output(), plan_later(grouped->left()), plan_later(grouped->right()))};
    if (auto batch = access.cast<const c::MapPartitionsInRWithArrow>(plan))
        return {c::NodeFactory<MapPartitionsInRWithArrowExec>::make(access, batch->func(), batch->package_names(),
            batch->broadcast_vars(), batch->input_schema(), batch->output(), plan_later(batch->child()))};
    if (auto grouped = access.cast<const c::FlatMapGroupsInR>(plan))
        return {c::NodeFactory<FlatMapGroupsInRExec>::make(access, grouped->func(), grouped->package_names(),
            grouped->broadcast_vars(), grouped->input_schema(), grouped->output_schema(), grouped->key_deserializer(),
            grouped->value_deserializer(), grouped->grouping_attributes(), grouped->data_attributes(),
            grouped->output_obj_attr(), plan_later(grouped->child()))};
    if (auto grouped = access.cast<const c::FlatMapGroupsInRWithArrow>(plan))
        return {c::NodeFactory<FlatMapGroupsInRWithArrowExec>::make(access, grouped->func(), grouped->package_names(),
            grouped->broadcast_vars(), grouped->input_schema(), grouped->output(), grouped->key_deserializer(),
            grouped->grouping_attributes(), plan_later(grouped->child()))};
    if (auto sequence = access.cast<const c::AttachDistributedSequence>(plan)) {
        return {c::NodeFactory<python::AttachDistributedSequenceExec>::make(access,
            sequence->sequence_attr(), plan_later(sequence->child()))};
    }
    if (auto object = access.cast<const c::DeserializeToObject>(plan))
        return {c::NodeFactory<DeserializeToObjectExec>::make(access, object->deserializer(), object->output_obj_attr(), plan_later(object->child()))};
    if (auto object = access.cast<const c::SerializeFromObject>(plan)) {
        return {c::NodeFactory<SerializeFromObjectExec>::make(access, object->serializer(),
            plan_later(object->child()))};
    }
    if(const auto sort=catalyst::CurrentAccess::get().cast<const c::Sort>(plan))return {catalyst::NodeFactory<SortExec>::make(access, sort->order(),sort->global(),plan_later(sort->child()))};
    if (const auto project = access.cast<const c::Project>(plan)) {
        const auto filter = access.cast<const c::Filter>(project->child());
        const auto input = filter ? filter->child() : project->child();
        const auto hive_table = access.cast<const c::HiveTableRelation>(input);
        if (hive_table && project->resolved()) {
            const auto condition = filter ? filter->condition() : c::Expression::Ptr{};
            auto required = project->references();
            if (condition) required = required.united(condition->references());
            SparkPlan::Attributes requested;
            for (const auto &attribute : hive_table->output())
                if (required.contains(*attribute)) requested.push_back(attribute);
            const auto projections = project->project_list();
            // A missing reference cannot be repaired by selecting only the
            // matching columns. Keep ordinary planning for that input.
            if (required.subset_of(hive_table->output_set()) && !requested.empty() &&
                    (!condition || !c::SubqueryExpression<c::LogicalPlan>::has_subquery(*condition)) &&
                    std::none_of(projections.begin(), projections.end(), [](const auto &expression) {
                        return c::SubqueryExpression<c::LogicalPlan>::has_subquery(*expression);
                    })) {
                return {c::NodeFactory<ProjectExec>::make(access, project->project_list().to_vector(),
                    plan_hive_scan(access, hive_table, std::move(requested), condition), project->projection_options())};
            }
        }
        return {c::NodeFactory<ProjectExec>::make(access, project->project_list().to_vector(),
            plan_later(project->child()), project->projection_options())};
    }
    if (const auto typed_filter = access.cast<const c::TypedFilter>(plan)) {
        const auto condition = typed_filter->typed_condition(typed_filter->deserializer());
        return {c::NodeFactory<FilterExec>::make(access, condition, plan_later(typed_filter->child()))};
    }
    if (const auto filter = access.cast<const c::Filter>(plan)) {
        const auto condition = filter->condition();
        const auto hive_table = access.cast<const c::HiveTableRelation>(filter->child());
        if (hive_table) return {plan_hive_scan(access, hive_table, hive_table->output(), condition)};
        return {c::NodeFactory<FilterExec>::make(access, condition, plan_later(filter->child()))};
    }
    if (const auto repartition = catalyst::CurrentAccess::get().cast<const c::Repartition>(plan)) {
        if (repartition->shuffle()) return {catalyst::NodeFactory<exchange::ShuffleExchangeExec>::make(access,
            repartition->partitioning(), plan_later(repartition->child()), exchange::ShuffleOrigin::REPARTITION_BY_NUM)};
        return {catalyst::NodeFactory<CoalesceExec>::make(access, repartition->num_partitions(), plan_later(repartition->child()))};
    }
    if (const auto union_plan = catalyst::CurrentAccess::get().cast<const c::Union>(plan)) {
        SparkPlan::Children children;
        for (const auto &child : union_plan->children()) children.push_back(plan_later(child));
        return {catalyst::NodeFactory<UnionExec>::make(access, std::move(children))};
    }
    if (const auto repartition = catalyst::CurrentAccess::get().cast<const c::RepartitionByExpression>(plan)) {
        auto origin = exchange::ShuffleOrigin::REPARTITION_BY_NUM;
        if (repartition->partition_expressions().empty() && !repartition->opt_num_partitions())
            origin = exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE;
        else if (!repartition->opt_num_partitions()) origin = exchange::ShuffleOrigin::REPARTITION_BY_COL;
        return {catalyst::NodeFactory<exchange::ShuffleExchangeExec>::make(access, repartition->partitioning(),
            plan_later(repartition->child()), origin, repartition->opt_advisory_partition_size())};
    }
    if (const auto rebalance = catalyst::CurrentAccess::get().cast<const c::RebalancePartitions>(plan)) {
        const auto origin = rebalance->partition_expressions().empty()
            ? exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE : exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_COL;
        return {catalyst::NodeFactory<exchange::ShuffleExchangeExec>::make(access, rebalance->partitioning(),
            plan_later(rebalance->child()), origin, rebalance->opt_advisory_partition_size())};
    }
    if (const auto sample = access.cast<const c::Sample>(plan))
        return {c::NodeFactory<SampleExec>::make(access, sample->lower_bound(), sample->upper_bound(),
            sample->with_replacement(), sample->seed(), plan_later(sample->child()))};
    if (const auto generate = access.cast<const c::Generate>(plan)) {
        const auto replicate = access.cast<const c::ReplicateRows>(generate->generator());
        if (!replicate || generate->outer() || generate->qualifier())
            return {c::NodeFactory<GenerateExec>::make(access, generate->generator(),
                generate->required_child_output(), generate->outer(), generate->qualified_generator_output(),
                plan_later(generate->child()))};
        SparkPlan::Expressions arguments;
        for (const auto &argument : replicate->children()) arguments.push_back(argument);
        const auto required = generate->required_child_output();
        arguments.insert(arguments.begin() + 1, required.begin(), required.end());
        return {c::NodeFactory<ReplicateRowsExec>::make(access, std::move(arguments),
            generate->output(), plan_later(generate->child()))};
    }
    if(const auto expand=catalyst::CurrentAccess::get().cast<const c::Expand>(plan))return {catalyst::NodeFactory<ExpandExec>::make(access, expand->projections(),expand->output(),plan_later(expand->child()))};
    if (const auto range = catalyst::CurrentAccess::get().cast<const c::Range>(plan))
        return {catalyst::NodeFactory<RangeExec>::make(access, range, leaf_node_default_parallelism_value())};
    if (const auto empty = catalyst::CurrentAccess::get().cast<const c::EmptyRelation>(plan))
        return {catalyst::NodeFactory<EmptyRelationExec>::make(access, empty->logical())};
    if (catalyst::CurrentAccess::get().cast<const c::OneRowRelation>(plan))
        return {catalyst::NodeFactory<RDDScanExec>::make(access)};
    if (const auto local = catalyst::CurrentAccess::get().cast<const c::LocalRelation>(plan))
        return {catalyst::NodeFactory<LocalTableScanExec>::make(access, local->output(), local->data(), local->get_stream(), leaf_node_default_parallelism_value())};
    // SparkStrategies.scala:1017-1031: match composite shapes before their
    // individual nodes, retaining the local reduction before AllTuples.
    if (const auto offset = catalyst::CurrentAccess::get().cast<const c::Offset>(plan)) {
        if (const auto combined = c::LimitAndOffset::unapply(*offset)) {
            const auto &[limit, skip, child] = *combined;
            return {catalyst::NodeFactory<GlobalLimitExec>::make(access, limit,
                catalyst::NodeFactory<LocalLimitExec>::make(access, limit, plan_later(child)), skip)};
        }
    }
    if (const auto global = catalyst::CurrentAccess::get().cast<const c::GlobalLimit>(plan)) {
        if (const auto combined = c::OffsetAndLimit::unapply(*global)) {
            const auto &[skip, limit, child] = *combined;
            // Scala Int addition wraps. Do not introduce signed C++ overflow
            // or silently widen this source node's constructor contract.
            const auto count = limit_offset_sum(skip, limit);
            return {catalyst::NodeFactory<GlobalLimitExec>::make(access, count,
                catalyst::NodeFactory<LocalLimitExec>::make(access, count, plan_later(child)), skip)};
        }
    }
    if (const auto local = catalyst::CurrentAccess::get().cast<const c::LocalLimit>(plan)) {
        if (const auto count = physical_slice_count(*local->limit_expr()))
            return {catalyst::NodeFactory<LocalLimitExec>::make(access, *count, plan_later(local->child()))};
    }
    if (const auto global = catalyst::CurrentAccess::get().cast<const c::GlobalLimit>(plan)) {
        if (const auto count = physical_slice_count(*global->limit_expr()))
            return {catalyst::NodeFactory<GlobalLimitExec>::make(access, *count, plan_later(global->child()))};
    }
    if (const auto offset = catalyst::CurrentAccess::get().cast<const c::Offset>(plan)) {
        if (const auto skip = physical_slice_count(*offset->offset_expr())) {
            if (*skip==0 && offset->offset_expr()->data_type()==duckdb::LogicalType::BIGINT)
                return {plan_later(offset->child())};
            return {catalyst::NodeFactory<GlobalLimitExec>::make(access, -1, plan_later(offset->child()), *skip)};
        }
    }
    if (access.cast<const c::UpdateTable>(plan))
        throw UnsupportedQueryExecutionPath("UPDATE TABLE requires row-level rewrite before physical planning");
    if (access.cast<const c::MergeIntoTable>(plan))
        throw UnsupportedQueryExecutionPath("MERGE INTO TABLE requires row-level rewrite before physical planning");
    if(catalyst::CurrentAccess::get().cast<const c::Distinct>(plan) || catalyst::CurrentAccess::get().cast<const c::Intersect>(plan) ||
        catalyst::CurrentAccess::get().cast<const c::Except>(plan) || catalyst::CurrentAccess::get().cast<const c::ResolvedHint>(plan) ||
        (catalyst::CurrentAccess::get().cast<const c::Deduplicate>(plan) && !plan->is_streaming()))
        throw std::logic_error("BasicOperators requires DISTINCT/set/hint/deduplication optimizer lowering before physical planning");
    return {};
}
SparkStrategies::Plans SparkStrategies::plan(const catalyst::LogicalPlan::Ptr &logical) const {
    auto access = catalyst::CurrentAccess::get();
    return catalyst::QueryPlanner<SparkPlan>::plan(logical).map<PhysicalPtr>(access,
        std::tuple<catalyst::LogicalPlan::Ptr>{logical},
        +[](PlanningOwnerAccess &owner, const std::tuple<catalyst::LogicalPlan::Ptr> &captures,
                const PhysicalPtr &physical) {
            auto logical = std::get<0>(captures);
            const auto answer = owner.cast<const catalyst::ReturnAnswer>(logical);
            physical->set_logical_link(answer ? answer->child() : logical);
            return physical;
        });
}
Window::Candidates Window::apply(const catalyst::LogicalPlan::Ptr &plan) const {
    auto access = catalyst::CurrentAccess::get();
    const auto extracted = catalyst::PhysicalWindow::unapply(plan);
    if (!extracted) return {};
    if (extracted->window_function_type == catalyst::WindowFunctionType::Python) {
        return {catalyst::NodeFactory<python::WindowInPandasExec>::make(access,
            extracted->window_expressions, extracted->partition_spec, extracted->order_spec,
            plan_later(extracted->child))};
    }
    return {catalyst::NodeFactory<window::WindowExec>::make(access, extracted->window_expressions, extracted->partition_spec,
                                                extracted->order_spec, plan_later(extracted->child), require_all_)};
}
WindowGroupLimit::Candidates WindowGroupLimit::apply(const catalyst::LogicalPlan::Ptr &plan) const {
    auto access = catalyst::CurrentAccess::get();
    const auto logical = catalyst::CurrentAccess::get().cast<const catalyst::WindowGroupLimit>(plan);
    if (!logical) return {};
    auto partial = catalyst::NodeFactory<window::WindowGroupLimitExec>::make(access, logical->partition_spec(), logical->order_spec(),
        logical->rank_like_function(), logical->limit(), window::WindowGroupLimitMode::Partial, plan_later(logical->child()), require_all_);
    return {catalyst::NodeFactory<window::WindowGroupLimitExec>::make(access, logical->partition_spec(), logical->order_spec(),
        logical->rank_like_function(), logical->limit(), window::WindowGroupLimitMode::Final, std::move(partial), require_all_)};
}
} // namespace lemo::execution
