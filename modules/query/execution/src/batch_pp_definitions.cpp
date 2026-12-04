#include "lemo/execution/spark_plan_rdd_backend.hpp"
/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/external_rdd_scan_exec.hpp"
#include "lemo/execution/generate_exec.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/execution/row_data_source_scan_exec.hpp"
#include "lemo/execution/hive/hive_table_scan_exec.hpp"
#include "lemo/execution/r_object_execs.hpp"
#include "lemo/execution/python/batch_python_execs.hpp"
#include "lemo/execution/datasources/v2/partition_execs.hpp"
#include "lemo/execution/datasources/v2/existing_table_write_execs.hpp"
#include "lemo/execution/datasources/v2/write_to_data_source_v2_exec.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include <algorithm>

namespace lemo::execution {
RowDataSourceScanExec::Filters RowDataSourceScanExec::normalize_filter_set(Filters filters) {
    Filters result;
    for (auto value : filters) {
        if (!value) throw std::invalid_argument("null V1 filter");
        if (std::none_of(result.begin(), result.end(), [&](auto other) { return value->equals(*other); }))
            result.push_back(value);
    }
    return result;
}
bool RowDataSourceScanExec::same_filter_set(const Filters &a, const Filters &b) {
    if (a.size() != b.size()) return false;
    return std::all_of(a.begin(), a.end(), [&](auto value) {
        return std::any_of(b.begin(), b.end(), [&](auto other) { return value->equals(*other); });
    });
}
size_t RowDataSourceScanExec::hash_filter_set(const Filters &values) {
    size_t result = 0;
    for (auto value : values) result += value->hash_code();
    return result;
}
DataSourceScanExec::Metadata RowDataSourceScanExec::compute_metadata(const catalyst::PlanSchema &schema,
        const Filters &filters, const Filters &handled_filters, datasources::v2::PushedDownOperators::Ptr operators) {
    const auto list = [](const auto &values) {
        std::string result = "[";
        for (auto value : values) { if (result.size() > 1) result += ", "; result += value->describe(); }
        return result + ']';
    };
    std::string marked = "[";
    const auto candidates = filters.empty() ? handled_filters : filters;
    const auto handled = handled_filters;
    for (auto filter : candidates) {
        if (marked.size() > 1) marked += ", ";
        if (!filters.empty() && std::any_of(handled.begin(), handled.end(), [&](auto value) { return filter->equals(*value); }))
            marked += '*';
        marked += filter->to_string();
    }
    marked += ']';
    Metadata result{{"ReadSchema", schema.data_type().ToString()},
        {"PushedFilters", operators->pushed_predicates().empty() ? marked : list(operators->pushed_predicates())}};
    if (auto aggregate = operators->aggregation()) {
        result["PushedAggregates"] = list(aggregate->aggregate_expressions());
        result["PushedGroupByExpressions"] = list(aggregate->group_by_expressions());
    }
    if (auto limit = operators->limit()) {
        if (!operators->sort_values().empty())
            result["PushedTopN"] = "ORDER BY " + list(operators->sort_values()) + " LIMIT " + std::to_string(*limit);
        else result["PushedLimit"] = "LIMIT " + std::to_string(*limit);
    }
    if (auto offset = operators->offset()) result["PushedOffset"] = "OFFSET " + std::to_string(*offset);
    if (auto sample = operators->sample())
        result["PushedSample"] = "SAMPLE (" + std::to_string((sample->upper_bound - sample->lower_bound) * 100) + ") " +
            (sample->with_replacement ? "true" : "false") + " SEED(" + std::to_string(sample->seed) + ')';
    return result;
}
SparkPlan::Ptr RowDataSourceScanExec::do_canonicalize() const {
    auto access = catalyst::CurrentAccess::get();
    Attributes normalized;
    const auto original = output();
    for (auto attribute : original) {
        auto value = access.cast<const catalyst::Attribute>(SparkPlan::normalize_expressions(attribute, original));
        if (!value) throw std::logic_error("canonical V1 scan output lost its Attribute role");
        normalized.push_back(value);
    }
    return catalyst::NodeFactory<RowDataSourceScanExec>::make(access, normalized, required_schema(), filters(), handled_filters(),
        pushed_down_operators(), PlanningBorrow<const InternalRowRDDDescription>{}, relation(),
        PlanningBorrow<const catalyst::SparkDataStream>{}, std::optional<catalyst::TableIdentifier>{});
}
} // namespace lemo::execution

namespace lemo::execution::hive {
SparkPlan::Attributes HiveTableScanExec::output() const {
    const auto originals = relation()->output();
    Attributes result;
    for (auto requested : requested_attributes()) {
        catalyst::AttributePtr found;
        for (auto original : originals) if (requested->expr_id() == original->expr_id()) found = original;
        if (!found) throw std::invalid_argument("HiveTableScanExec requested attribute is outside its actual relation");
        result.push_back(found);
    }
    return result;
}
catalyst::AttributeSet HiveTableScanExec::produced_attributes() const {
    auto result = output_set();
    for (auto predicate : partition_pruning_pred()) result = result.united(predicate->references());
    return result;
}
SparkPlan::Ptr HiveTableScanExec::do_canonicalize() const {
    auto access = catalyst::CurrentAccess::get();
    const auto input = relation()->output();
    Attributes requested;
    for (auto attribute : requested_attributes()) {
        auto normalized = access.cast<const catalyst::Attribute>(SparkPlan::normalize_expressions(attribute, input));
        if (!normalized) throw std::logic_error("canonical Hive scan output lost its Attribute role");
        requested.push_back(normalized);
    }
    catalyst::Expression::Ptr conjunction;
    for (auto predicate : partition_pruning_pred()) {
        const auto dynamic = access.cast<const catalyst::DynamicPruningExpression>(predicate);
        if (dynamic && dynamic->child()->fast_equals(*catalyst::Literal::true_literal())) continue;
        conjunction = conjunction ? catalyst::NodeFactory<catalyst::And>::make(access, conjunction, predicate) : predicate;
    }
    Expressions predicates;
    if (conjunction) predicates = catalyst::PredicateHelper::split_conjunctive_predicates(SparkPlan::normalize_expressions(conjunction, input));
    auto source = access.cast<const catalyst::HiveTableRelation>(relation()->canonicalized());
    if (!source) throw std::logic_error("canonical Hive relation lost its node type");
    return catalyst::NodeFactory<HiveTableScanExec>::make(access, requested, source, predicates, spark_session(), cast_factory());
}
} // namespace lemo::execution::hive

namespace lemo::execution {
metric::SQLMetric::Ptr GenerateExec::native_output_rows_metric(const std::shared_ptr<SparkContext> &expected_context) const {
    auto access = catalyst::CurrentAccess::get();
    if (native_observation_) return access.local(native_observation_)->native_output_rows_metric(expected_context);
    const auto explode = access.cast<const catalyst::ExplodeBase>(generator());
    const auto inline_generator = access.cast<const catalyst::Inline>(generator());
    const auto stack = access.cast<const catalyst::Stack>(generator());
    if (!stack && !inline_generator && (!explode || (!access.cast<const catalyst::Explode>(generator()) &&
            !access.cast<const catalyst::PosExplode>(generator())))) return {};
    if (!generator()->resolved() ||
            (inline_generator && inline_generator->check_input_data_types().is_failure())) return {};
    if (stack) {
        if (!stack->binding_matches_input() || stack->num_rows() <= 0) return {};
    } else {
        const auto input = inline_generator ? inline_generator->child() : explode->child();
        const auto type = input->data_type().id();
        if (type != duckdb::LogicalTypeId::LIST && type != duckdb::LogicalTypeId::ARRAY &&
                !(explode && type == duckdb::LogicalTypeId::MAP)) return {};
    }
    // An unhosted PP fixture has no source SQLMetric to update. A captured
    // Session with a missing Context still fails through metrics(), as before.
    auto session = access.local(metrics_.get<0>());
    if (!session) return {};
    // Direct native RDD compilation can occur after the creating QueryExecution
    // scope exits. Re-enter only while establishing/checking the source binding.
    auto active = expected_context || !metrics_.get<1>() ? session->activate_query() :
        std::unique_ptr<QueryExecutionSession::ActiveScope>{};
    if (expected_context && session->spark_context() != expected_context)
        throw std::invalid_argument("Generate SQLMetric belongs to another SparkContext");
    return metrics().at("numOutputRows");
}
PlanningBorrow<const GenerateExec> GenerateExec::with_native_input(Ptr input) const {
    if (!input) throw std::invalid_argument("native Generate view requires its actual input");
    const auto before = child()->output(), after = input->output();
    if (before.size() != after.size()) throw std::invalid_argument("native Generate view changed input width");
    for (size_t i = 0; i < before.size(); ++i)
        if (!before[i]->fast_equals(*after[i]))
            throw std::invalid_argument("native Generate view changed its actual input slots");
    auto access = catalyst::CurrentAccess::get();
    if (input == child()) return access.cast<const GenerateExec>(self());
    auto view = access.cast<const GenerateExec>(make_copy({input}));
    view->native_observation_ = native_observation_ ? native_observation_ : access.member(access.cast<const GenerateExec>(self()));
    return view;
}
PlanningRDD::Ptr GenerateExec::do_execute() const {
    const auto node = catalyst::CurrentAccess::get().cast<const GenerateExec>(self());
    auto result = rdd_backend()->generate(node, child()->execute());
    if (!result) throw std::logic_error("Generate backend returned no actual RDD");
    return result;
}
}
namespace lemo::execution::datasources::v2 {
AnyWritingSparkTask::Ptr ReplaceDataExec::writing_task() const {
    const auto &projection = projections();
    if (projection.metadata_projection)
        return std::make_shared<const DataAndMetadataWritingSparkTask>(projection.row_projection, *projection.metadata_projection);
    return DataWritingSparkTask::instance();
}
AnyWritingSparkTask::Ptr WriteDeltaExec::writing_task() const {
    auto &cached = writing_task_.get<0>();
    if (!cached) cached.emplace(catalyst::qualify_native(NativeWritingTaskLease::delta(projections())));
    return cached->get().get();
}
CollectedPlanResult::Ptr WriteToDataSourceV2Exec::run() const {
    const auto rows = write_with_v2(batch_write());
    refresh_cache()->apply();
    return rows;
}
namespace {
std::string partition_table_name(PlanningBorrow<const catalyst::SupportsPartitionManagement> table) {
    auto actual = catalyst::CurrentAccess::get().cast<const catalyst::Table>(table);
    if (!actual) throw std::logic_error("partition command lost its actual Table role");
    return actual->name();
}
[[noreturn]] void partition_command_error(const std::string &condition, const std::string &state,
        PlanningBorrow<const catalyst::SupportsPartitionManagement> table, size_t count, catalyst::Origin origin) {
    const auto name = partition_table_name(table);
    // Error identity/category is retained. Native partition-value display is a
    // separate formatter boundary; never invent SQL values from a row codec.
    const auto parts = "<native partition identities; count=" + std::to_string(count) + ">";
    throw catalyst::AnalysisException(condition, state, {{"tableName", name}, {"partitionList", parts}},
        std::move(origin), condition + ": " + name + ", " + parts);
}
}
CollectedPlanResult::Ptr AddPartitionExec::run() const {
    auto result = CollectedPlanResult::empty(output());
    std::vector<PlanningBorrow<const catalyst::ResolvedPartitionSpec>> existing, absent;
    for (auto part : part_specs()) {
        if (table()->partition_exists(part->ident())) existing.push_back(part);
        else absent.push_back(part);
    }
    if (!existing.empty() && !ignore_if_exists())
        partition_command_error("PARTITIONS_ALREADY_EXIST", "428FT", table(), existing.size(), origin());
    bool altered = false;
    if (absent.size() == 1) {
        catalyst::SupportsPartitionManagement::Properties properties;
        if (auto location = absent[0]->location()) properties.emplace("location", *location);
        table()->create_partition(absent[0]->ident(), properties);
        altered = true;
    } else if (!absent.empty()) {
        auto atomic = catalyst::CurrentAccess::get().cast<const catalyst::SupportsAtomicPartitionManagement>(table());
        if (!atomic) partition_command_error("_LEGACY_ERROR_TEMP_2241", "0A000", table(), absent.size(), origin());
        catalyst::SupportsPartitionManagement::Idents ids;
        std::vector<catalyst::SupportsPartitionManagement::Properties> properties;
        for (auto part : absent) {
            ids.push_back(part->ident());
            catalyst::SupportsPartitionManagement::Properties property;
            if (auto location = part->location()) property.emplace("location", *location);
            properties.push_back(std::move(property));
        }
        atomic->create_partitions(ids, properties);
        altered = true;
    }
    if (altered) refresh_cache()->apply();
    return result;
}
CollectedPlanResult::Ptr DropPartitionExec::run() const {
    auto result = CollectedPlanResult::empty(output());
    catalyst::SupportsPartitionManagement::Idents existing, absent;
    for (auto part : part_specs()) {
        if (table()->partition_exists(part->ident())) existing.push_back(part->ident());
        else absent.push_back(part->ident());
    }
    if (!absent.empty() && !ignore_if_not_exists())
        partition_command_error("PARTITIONS_NOT_FOUND", "428FT", table(), absent.size(), origin());
    bool altered = false;
    if (existing.size() == 1) {
        altered = purge() ? table()->purge_partition(existing[0]) : table()->drop_partition(existing[0]);
    } else if (!existing.empty()) {
        auto atomic = catalyst::CurrentAccess::get().cast<const catalyst::SupportsAtomicPartitionManagement>(table());
        if (!atomic) partition_command_error("_LEGACY_ERROR_TEMP_2243", "0A000", table(), existing.size(), origin());
        altered = purge() ? atomic->purge_partitions(existing) : atomic->drop_partitions(existing);
    }
    if (altered) refresh_cache()->apply();
    return result;
}
CollectedPlanResult::Ptr RenamePartitionExec::run() const {
    auto result = CollectedPlanResult::empty(output());
    if (table()->rename_partition(from()->ident(), to()->ident())) refresh_cache()->apply();
    return result;
}
CollectedPlanResult::Ptr ShowPartitionsExec::run() const {
    throw std::logic_error("ShowPartitionsExec native result formatting provider is not installed (definition-only translation)");
}
CollectedPlanResult::Ptr ShowTablePartitionExec::run() const {
    throw std::logic_error("ShowTablePartitionExec native result formatting provider is not installed (definition-only translation)");
}
CollectedPlanResult::Ptr TruncatePartitionExec::run() const {
    auto result = CollectedPlanResult::empty(output());
    const auto spec = part_spec();
    const auto schema = table()->partition_schema();
    bool altered;
    if (schema.fields.size() != spec->names().size()) {
        auto atomic = catalyst::CurrentAccess::get().cast<const catalyst::SupportsAtomicPartitionManagement>(table());
        if (!atomic) partition_command_error("_LEGACY_ERROR_TEMP_2244", "0A000", table(), 0, origin());
        const auto ids = atomic->list_partition_identifiers(spec->names(), spec->ident());
        for (auto ident : ids) catalyst::SupportsPartitionManagement::validate_partition_ident(ident, schema);
        altered = atomic->truncate_partitions(ids);
    } else {
        catalyst::SupportsPartitionManagement::validate_partition_ident(spec->ident(), schema);
        altered = table()->truncate_partition(spec->ident());
    }
    if (altered) refresh_cache()->apply();
    return result;
}
} // namespace lemo::execution::datasources::v2
