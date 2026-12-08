#include "lemo/execution/spark_plan_rdd_backend.hpp"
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
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/catalyst/connector/read/supports_runtime_v2_filtering.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning_subquery.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/v2_expression_builder.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "lemo/execution/in_subquery_exec.hpp"
namespace lemo::execution::datasources::v2 {
namespace c = catalyst;
BatchScanExec::GCArgs BatchScanExec::prepare(PlanningOwnerAccess &access, Attributes output,
        c::Scan::Ptr scan, Expressions runtime_filters, std::optional<c::SortOrder::Ordering> ordering,
        PlanningBorrow<const c::Table> table, std::optional<Expressions> key_grouped) {
    if (!scan || !table) throw std::invalid_argument("BatchScan requires its Scan and Table");
    if (!runtime_filters.empty() && !access.cast<const c::SupportsRuntimeV2Filtering>(scan))
        throw c::UnsupportedScanPath("BatchScan runtime filtering requires SupportsRuntimeV2Filtering");
    if (key_grouped && !key_grouped->empty()) throw c::UnsupportedScanPath("BatchScan storage partition joins are not installed");
    if (ordering && !ordering->empty()) throw c::UnsupportedScanPath("BatchScan reported ordering is not installed");
    c::validate_scan_output(*scan, output);
    auto attrs = c::FieldCodec<Attributes>::store(access, output);
    auto filters = c::FieldCodec<Expressions>::store(access, runtime_filters);
    auto orders = c::FieldCodec<std::optional<c::SortOrder::Ordering>>::store(access, ordering);
    auto keys = c::FieldCodec<std::optional<Expressions>>::store(access, key_grouped);
    auto stored_scan = access.member(scan); auto stored_table = access.member(table);
    return {LeafExecNode::prepare_base(access), {std::move(attrs), stored_scan, std::move(filters),
        std::move(orders), stored_table, std::move(keys), nullptr, false, {}, false, false}};
}
BatchScanExec::BatchScanExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafExecNode(access, std::move(args.base)), fields_(std::make_tuple(std::move(args.fields))) {}
c::Batch::Ptr BatchScanExec::batch() const {
    auto access = c::CurrentAccess::get();
    if (!std::get<7>(fields_.get<0>())) {
        auto result = scan()->to_batch();
        if (!result) throw std::invalid_argument("Scan.to_batch returned null");
        auto stored = access.member(result);
        std::get<6>(fields_.get<0>()) = stored;
        std::get<7>(fields_.get<0>()) = true;
    }
    return access.local(std::get<6>(fields_.get<0>()));
}
c::Scan::Ptr BatchScanExec::selected_scan() const {
    if (!filtered_scan_) return scan();
    return c::CurrentAccess::get().local(filtered_scan_);
}
c::Batch::Partitions BatchScanExec::input_partitions() const {
    auto access = c::CurrentAccess::get();
    if (!std::get<9>(fields_.get<0>())) {
        auto planned_batch = batch();
        // A failed replan may retry without mutating the connector a second time.
        if (!std::get<10>(fields_.get<0>())) {
            c::SupportsRuntimeV2Filtering::Predicates predicates;
            for (const auto &filter : runtime_filters()) {
                if (access.cast<const c::DynamicPruningSubquery>(filter))
                    throw std::logic_error("BatchScan dynamic pruning subquery was not planned");
                const auto pruning = access.cast<const c::DynamicPruningExpression>(filter);
                if (!pruning) continue;
                const auto subquery = access.cast<const InSubqueryExec>(pruning->child());
                if (!subquery || !c::ColumnOrField::unapply(subquery->child())) continue;
                if (auto predicate = c::translate_filter_v2(subquery->prepared_in_set()))
                    predicates.push_back(std::move(predicate));
            }
            if (!predicates.empty()) {
                auto filterable = access.cast<const c::SupportsRuntimeV2Filtering>(scan());
                auto isolated = filterable->copy_for_runtime_filtering();
                if (isolated) filterable = isolated;
                filterable->filter(predicates);
                if (isolated) filtered_scan_ = access.member(isolated);
                std::get<10>(fields_.get<0>()) = true;
            }
        }
        if (std::get<10>(fields_.get<0>())) {
            planned_batch = selected_scan()->to_batch();
            if (!planned_batch) throw std::invalid_argument("Filtered Scan.to_batch returned null");
        }
        auto result = planned_batch->plan_input_partitions();
        std::vector<cppgc::Member<const c::InputPartition>> stored;
        stored.reserve(result.size());
        for (const auto &partition : result) {
            if (!partition) throw std::invalid_argument("Batch returned a null InputPartition");
            stored.push_back(access.member(partition));
        }
        std::get<8>(fields_.get<0>()).swap(stored);
        std::get<9>(fields_.get<0>()) = true;
    }
    return c::FieldRead<std::vector<cppgc::Member<const c::InputPartition>>>::read(access, std::get<8>(fields_.get<0>()));
}
std::vector<c::Batch::Partitions> BatchScanExec::partitions() const {
    std::vector<c::Batch::Partitions> result;
    for (const auto &partition : input_partitions()) result.push_back({partition});
    return result;
}
std::string BatchScanExec::arg_string(int32_t fields) const {
    std::string result = "[";
    for (size_t i = 0; i < output().size() && i < lemo::catalyst::diagnostic_field_count(fields); ++i) {
        if (i) result += ", "; result += output()[i]->simple_string(fields);
    }
    result += "] " + scan()->description() + " RuntimeFilters: [";
    const auto filters = runtime_filters();
    for (size_t i = 0; i < filters.size() && i < c::diagnostic_field_count(fields); ++i) {
        if (i) result += ", ";
        result += filters[i]->simple_string(fields);
    }
    return result + "]";
}
SparkPlan::JsonFields BatchScanExec::json_fields() const {
    std::string filters = "[";
    for (const auto &filter : runtime_filters()) {
        if (filters.size() > 1) filters += ", ";
        filters += filter->to_json();
    }
    return {{"scan", quote_json(scan()->description())}, {"table", quote_json(table()->name())},
        {"runtimeFilters", filters + "]"}};
}
SparkPlan::Expressions BatchScanExec::expression_arguments() const {
    const auto attributes = output();
    Expressions result(attributes.begin(), attributes.end());
    const auto filters = runtime_filters();
    result.insert(result.end(), filters.begin(), filters.end());
    return result;
}
SparkPlan::Ptr BatchScanExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("BatchScan has no physical children");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<BatchScanExec>::make(access, output(), scan(), runtime_filters(), ordering(), table(), key_grouped_partitioning());
}
SparkPlan::Ptr BatchScanExec::copy_with_expressions(Expressions expressions) const {
    Attributes output;
    const auto output_count = this->output().size();
    if (expressions.size() != output_count + runtime_filters().size())
        throw std::invalid_argument("BatchScan expression arity");
    auto access = c::CurrentAccess::get();
    for (size_t i = 0; i < output_count; ++i) {
        auto attribute = access.cast<const c::AttributeReference>(expressions[i]);
        if (!attribute) throw std::invalid_argument("BatchScan output requires AttributeReference");
        output.push_back(std::move(attribute));
    }
    Expressions filters(expressions.begin() + output_count, expressions.end());
    return c::NodeFactory<BatchScanExec>::make(access, std::move(output), scan(), std::move(filters),
        ordering(), table(), key_grouped_partitioning());
}
bool BatchScanExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const BatchScanExec &>(plan);
    if (batch() != other.batch()) return false;
    const auto filters = runtime_filters();
    const auto other_filters = other.runtime_filters();
    if (filters.size() != other_filters.size()) return false;
    for (size_t i = 0; i < filters.size(); ++i)
        if (!filters[i]->fast_equals(*other_filters[i])) return false;
    return true;
}
size_t BatchScanExec::parameter_hash() const {
    const auto value = batch();
    size_t result = std::hash<const c::Batch *>{}(value ? &*value : nullptr);
    for (const auto &filter : runtime_filters())
        result ^= filter->hash_code() + (result << 6) + (result >> 2);
    return result;
}
SparkPlan::Ptr BatchScanExec::do_canonicalize() const {
    Attributes output;
    const auto original = this->output();
    auto access = c::CurrentAccess::get();
    for (const auto &attribute : original) {
        auto normalized = access.cast<const c::AttributeReference>(normalize_expressions(attribute, original));
        if (!normalized) throw std::logic_error("BatchScan canonicalization lost AttributeReference");
        output.push_back(std::move(normalized));
    }
    c::Expression::Ptr conjunction;
    for (const auto &filter : runtime_filters()) {
        if (const auto pruning = access.cast<const c::DynamicPruningExpression>(filter)) {
            const auto literal = access.cast<const c::Literal>(pruning->child());
            if (literal && literal->data_type() == duckdb::LogicalType::BOOLEAN &&
                !literal->value().IsNull() && literal->value().GetValue<bool>()) continue;
        }
        if (conjunction) conjunction = c::NodeFactory<c::And>::make(access, conjunction, filter);
        else conjunction = filter;
    }
    Expressions filters;
    if (conjunction)
        filters = c::PredicateHelper::split_conjunctive_predicates(normalize_expressions(conjunction, original));
    return c::NodeFactory<BatchScanExec>::make(access, std::move(output), scan(), std::move(filters),
        ordering(), table(), key_grouped_partitioning());
}
PlanningRDD::Ptr BatchScanExec::do_execute() const {
    auto result = rdd_backend()->data_source(c::CurrentAccess::get().cast<const BatchScanExec>(self()));
    if (!result) throw std::logic_error("Scan RDD backend returned null");
    return result;
}
PlanningRDD::Ptr BatchScanExec::do_execute_columnar() const {
    throw c::UnsupportedScanPath("BatchScan requires the distributed native Task input backend");
}
} // namespace lemo::execution::datasources::v2
