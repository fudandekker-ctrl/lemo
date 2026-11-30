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
#pragma once
#include "lemo/execution/alias_aware_output_expression.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"

namespace lemo::execution::aggregate {
class SortAggregateExec;
namespace detail {
PlanningBorrow<const SortAggregateExec> make_sort_aggregate(
    std::optional<SparkPlan::Expressions>, bool, std::optional<int32_t>,
    std::vector<PlanningBorrow<const catalyst::NamedExpression>>,
    std::vector<PlanningBorrow<const catalyst::AggregateExpression>>,
    SparkPlan::Attributes, int32_t,
    std::vector<PlanningBorrow<const catalyst::NamedExpression>>, SparkPlan::Ptr,
    catalyst::AliasProjectionOptions, bool);
}
// Scala trait linearization: Sort supplies the ordering-aware unary base;
// hash variants use the default partition-only base. Both retain one tree
// and one AliasAwareOutputExpression state.
template<class PlanBase = PartitioningPreservingUnaryExecNode<>>
class BaseAggregateExec : public PlanBase {
public:
    using typename PlanBase::Ptr;
    using typename PlanBase::Attributes;
    using typename PlanBase::Expressions;
    using NamedList = std::vector<PlanningBorrow<const catalyst::NamedExpression>>;
    using AggregateList = std::vector<PlanningBorrow<const catalyst::AggregateExpression>>;
    virtual std::optional<Expressions> required_child_distribution_expressions() const = 0;
    virtual bool is_streaming() const = 0;
    virtual bool require_all_cluster_keys_for_distribution() const { return false; }
    virtual std::optional<int32_t> num_shuffle_partitions() const = 0;
    virtual NamedList grouping_expressions() const = 0;
    virtual AggregateList aggregate_expressions() const = 0;
    virtual Attributes aggregate_attributes() const = 0;
    virtual int32_t initial_input_buffer_offset() const = 0;
    virtual NamedList result_expressions() const = 0;
    Attributes output() const override {
        Attributes result;
        for (const auto &expr : result_expressions()) result.push_back(expr->to_attribute());
        return result;
    }
    catalyst::AttributeSet produced_attributes() const override {
        auto result = catalyst::AttributeSet::from_expressions(as_expressions(aggregate_attributes()));
        // Scala Seq.diff is a multiset difference under structural equality.
        auto remaining = result_expressions();
        for (const auto &group : grouping_expressions()) {
            const auto found = std::find_if(remaining.begin(), remaining.end(), [&](const auto &expr) {
                return expr->fast_equals(*group);
            });
            if (found != remaining.end()) remaining.erase(found);
        }
        for (const auto &expr : remaining) result = result.added(expr->to_attribute());
        for (const auto &attribute : aggregate_buffer_attributes()) result = result.added(attribute);
        const auto child_output = this->child()->output();
        for (const auto &attribute : input_agg_buffer_attributes()) {
            if (std::none_of(child_output.begin(), child_output.end(), [&](const auto &child_attr) {
                return child_attr->fast_equals(*attribute);
            })) result = result.added(attribute);
        }
        return result;
    }
    std::vector<PlanningBorrow<const catalyst::Distribution>> required_child_distribution() const override {
        auto access = catalyst::CurrentAccess::get();
        const auto expressions = required_child_distribution_expressions();
        if (!expressions) return {catalyst::NodeFactory<catalyst::UnspecifiedDistribution>::make(access)};
        if (expressions->empty()) return {catalyst::NodeFactory<catalyst::AllTuples>::make(access)};
        if (is_streaming()) {
            if (!num_shuffle_partitions()) throw std::logic_error(
                "Expected to set the number of partitions before constructing required child distribution!");
            throw std::logic_error("Stateful streaming aggregate distribution is outside the batch Task backend");
        }
        return {catalyst::NodeFactory<catalyst::ClusteredDistribution>::make(access, *expressions, require_all_cluster_keys_for_distribution())};
    }
    PlanningBorrow<const SortAggregateExec> to_sort_aggregate() const {
        return detail::make_sort_aggregate(required_child_distribution_expressions(), is_streaming(),
            num_shuffle_partitions(), grouping_expressions(), aggregate_expressions(), aggregate_attributes(),
            initial_input_buffer_offset(), result_expressions(), this->child(), this->alias_projection_options(), require_all_cluster_keys_for_distribution());
    }
    std::string verbose_string_with_operator_id(int32_t max_fields = 25) const override {
        return "\n" + this->formatted_node_name() + '\n' + field("Input", as_expressions(this->child()->output()), max_fields) + '\n' +
            field("Keys", as_expressions(grouping_expressions()), max_fields) + '\n' +
            field("Functions", as_expressions(aggregate_expressions()), max_fields) + '\n' +
            field("Aggregate Attributes", as_expressions(aggregate_attributes()), max_fields) + '\n' +
            field("Results", as_expressions(result_expressions()), max_fields) + '\n';
    }
protected:
    using GCBase = typename PlanBase::GCBase;
    static GCBase prepare_base(PlanningOwnerAccess &access, catalyst::AliasProjectionOptions options, Ptr child) {
        return PlanBase::prepare_base(access, options, std::move(child));
    }
    BaseAggregateExec(PlanningOwnerAccess &access, GCBase &&base) noexcept
        : PlanBase(access, std::move(base)), cache_(std::make_tuple(StoredAttributes{}, StoredAttributes{}, false, false)) {}
    template<class T> static std::vector<cppgc::Member<const T>> store_sequence(PlanningOwnerAccess &access,
            const std::vector<PlanningBorrow<const T>> &values) {
        std::vector<cppgc::Member<const T>> stored;
        stored.reserve(values.size());
        for (auto value : values) stored.push_back(access.member(value));
        return stored;
    }
public:
    void Trace(cppgc::Visitor *visitor) const override { PlanBase::Trace(visitor); cache_.Trace(visitor); }
protected:
    NamedList output_expressions() const override { return result_expressions(); }
    Attributes input_attributes() const {
        const auto aggregates = aggregate_expressions();
        const bool merge = std::any_of(aggregates.begin(), aggregates.end(), [](const auto &expr) {
            return expr->mode() == catalyst::AggregateMode::Final || expr->mode() == catalyst::AggregateMode::PartialMerge;
        });
        auto attributes = this->child()->output();
        if (merge) {
            const auto &current = input_agg_buffer_attributes();
            attributes.resize(attributes.size() - std::min(attributes.size(), current.size()));
            attributes.insert(attributes.end(), current.begin(), current.end());
        }
        return attributes;
    }
    Attributes aggregate_buffer_attributes() const {
        auto access = catalyst::CurrentAccess::get();
        if (!cache_.template get<2>()) {
            StoredAttributes stored;
            for (auto expr : aggregate_expressions()) {
                for (auto attribute : expr->aggregate_function()->agg_buffer_attributes())
                    stored.push_back(access.member(attribute));
            }
            cache_.template get<0>().swap(stored);
            cache_.template get<2>() = true;
        }
        return catalyst::FieldRead<StoredAttributes>::read(access, cache_.template get<0>());
    }
    template<class T> static Expressions as_expressions(const std::vector<T> &values) {
        return {values.begin(), values.end()};
    }
    static std::string field(const std::string &name, const Expressions &expressions, int32_t max_fields) {
        std::string result = name + (expressions.empty() ? ": [" : " [" + std::to_string(expressions.size()) + "]: [");
        const size_t limit = std::min(catalyst::diagnostic_field_count(max_fields), expressions.size());
        for (size_t index = 0; index < limit; ++index) {
            if (index) result += ", ";
            result += expressions[index]->simple_string(max_fields);
        }
        if (limit < expressions.size()) result += (limit ? ", " : "") + std::string("... ") +
            std::to_string(expressions.size() - limit) + " more fields";
        return result + ']';
    }
private:
    using StoredAttributes = std::vector<cppgc::Member<const catalyst::Attribute>>;
    Attributes input_agg_buffer_attributes() const {
        auto access = catalyst::CurrentAccess::get();
        if (!cache_.template get<3>()) {
            StoredAttributes stored;
            for (auto expr : aggregate_expressions()) {
                if (expr->mode() == catalyst::AggregateMode::Final || expr->mode() == catalyst::AggregateMode::PartialMerge) {
                    for (auto attribute : expr->aggregate_function()->input_agg_buffer_attributes())
                        stored.push_back(access.member(attribute));
                }
            }
            cache_.template get<1>().swap(stored);
            cache_.template get<3>() = true;
        }
        return catalyst::FieldRead<StoredAttributes>::read(access, cache_.template get<1>());
    }
    mutable catalyst::PlanningFields<StoredAttributes, StoredAttributes, bool, bool> cache_;
};
} // namespace lemo::execution::aggregate
