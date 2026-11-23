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
#include "cspark/execution/alias_aware_output_expression.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"

namespace cspark::execution::aggregate {
class SortAggregateExec;
namespace detail {
std::shared_ptr<const SortAggregateExec> make_sort_aggregate(
    std::optional<SparkPlan::Expressions>, bool, std::optional<int32_t>,
    std::vector<std::shared_ptr<const catalyst::NamedExpression>>,
    std::vector<std::shared_ptr<const catalyst::AggregateExpression>>,
    SparkPlan::Attributes, int32_t,
    std::vector<std::shared_ptr<const catalyst::NamedExpression>>, SparkPlan::Ptr,
    catalyst::AliasProjectionOptions);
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
    using NamedList = std::vector<std::shared_ptr<const catalyst::NamedExpression>>;
    using AggregateList = std::vector<std::shared_ptr<const catalyst::AggregateExpression>>;
    virtual const std::optional<Expressions> &required_child_distribution_expressions() const = 0;
    virtual bool is_streaming() const = 0;
    virtual std::optional<int32_t> num_shuffle_partitions() const = 0;
    virtual const NamedList &grouping_expressions() const = 0;
    virtual const AggregateList &aggregate_expressions() const = 0;
    virtual const Attributes &aggregate_attributes() const = 0;
    virtual int32_t initial_input_buffer_offset() const = 0;
    virtual const NamedList &result_expressions() const = 0;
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
    std::vector<std::shared_ptr<const catalyst::Distribution>> required_child_distribution() const override {
        const auto &expressions = required_child_distribution_expressions();
        if (!expressions) return {std::make_shared<catalyst::UnspecifiedDistribution>()};
        if (expressions->empty()) return {std::make_shared<catalyst::AllTuples>()};
        if (is_streaming()) {
            if (!num_shuffle_partitions()) throw std::logic_error(
                "Expected to set the number of partitions before constructing required child distribution!");
            throw std::logic_error("Stateful streaming aggregate distribution is outside the batch Task backend");
        }
        return {std::make_shared<catalyst::ClusteredDistribution>(*expressions)};
    }
    std::shared_ptr<const SortAggregateExec> to_sort_aggregate() const {
        return detail::make_sort_aggregate(required_child_distribution_expressions(), is_streaming(),
            num_shuffle_partitions(), grouping_expressions(), aggregate_expressions(), aggregate_attributes(),
            initial_input_buffer_offset(), result_expressions(), this->child(), this->alias_projection_options());
    }
    std::string verbose_string_with_operator_id(size_t max_fields = 25) const override {
        return "\n" + this->formatted_node_name() + '\n' + field("Input", as_expressions(this->child()->output()), max_fields) + '\n' +
            field("Keys", as_expressions(grouping_expressions()), max_fields) + '\n' +
            field("Functions", as_expressions(aggregate_expressions()), max_fields) + '\n' +
            field("Aggregate Attributes", as_expressions(aggregate_attributes()), max_fields) + '\n' +
            field("Results", as_expressions(result_expressions()), max_fields) + '\n';
    }
protected:
    BaseAggregateExec(catalyst::AliasProjectionOptions options, Ptr child) : PlanBase(options, std::move(child)) {}
    NamedList output_expressions() const override { return result_expressions(); }
    Attributes input_attributes() const {
        const bool merge = std::any_of(aggregate_expressions().begin(), aggregate_expressions().end(), [](const auto &expr) {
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
    const Attributes &aggregate_buffer_attributes() const {
        std::call_once(buffer_once_, [&] {
            for (const auto &expr : aggregate_expressions()) {
                const auto attributes = expr->aggregate_function()->agg_buffer_attributes();
                buffer_.insert(buffer_.end(), attributes.begin(), attributes.end());
            }
        });
        return buffer_;
    }
    template<class T> static Expressions as_expressions(const std::vector<T> &values) {
        return {values.begin(), values.end()};
    }
    static std::string field(const std::string &name, const Expressions &expressions, size_t max_fields) {
        std::string result = name + (expressions.empty() ? ": [" : " [" + std::to_string(expressions.size()) + "]: [");
        const size_t limit = std::min(max_fields, expressions.size());
        for (size_t index = 0; index < limit; ++index) {
            if (index) result += ", ";
            result += expressions[index]->simple_string(max_fields);
        }
        if (limit < expressions.size()) result += (limit ? ", " : "") + std::string("... ") +
            std::to_string(expressions.size() - limit) + " more fields";
        return result + ']';
    }
private:
    const Attributes &input_agg_buffer_attributes() const {
        std::call_once(input_once_, [&] {
            for (const auto &expr : aggregate_expressions()) {
                if (expr->mode() == catalyst::AggregateMode::Final || expr->mode() == catalyst::AggregateMode::PartialMerge) {
                    const auto attributes = expr->aggregate_function()->input_agg_buffer_attributes();
                    input_.insert(input_.end(), attributes.begin(), attributes.end());
                }
            }
        });
        return input_;
    }
    mutable std::once_flag buffer_once_, input_once_;
    mutable Attributes buffer_, input_;
};
} // namespace cspark::execution::aggregate
