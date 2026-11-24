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
#include "cspark/execution/exchange/exchange.hpp"
#include "cspark/catalyst/plans/expression_fields.hpp"
#include <algorithm>

namespace cspark::execution::exchange {
namespace c = catalyst;
std::string Exchange::arg_string(size_t) const { return "[plan_id=" + std::to_string(id()) + ']'; }
ReusedExchangeExec::Prepared ReusedExchangeExec::prepare(PlanningOwnerAccess &access,
        Attributes output, PlanningBorrow<const Exchange> child) {
    if (!child) throw std::invalid_argument("ReusedExchangeExec requires an Exchange");
    std::vector<cppgc::Member<const catalyst::Attribute>> stored;
    stored.reserve(output.size());
    for (const auto &attribute : output) {
        if (!attribute) throw std::invalid_argument("null ReusedExchange output attribute");
        stored.push_back(access.member(attribute));
    }
    auto stored_child = access.member(child);
    return {{LeafExecNode::prepare_base(access), {std::move(stored), stored_child, {}}}};
}
ReusedExchangeExec::ReusedExchangeExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafExecNode(access, std::move(args.base)), fields_(std::make_tuple(std::move(args.fields))) {}
c::Expression::Ptr ReusedExchangeExec::update_attr(const c::Expression::Ptr &expression) const {
    auto access = c::CurrentAccess::get();
    auto &cache = std::get<2>(fields_.get<0>());
    if (!cache) {
        c::AttributeMap<c::AttributePtr>::Entries entries;
        const auto original = child()->output();
        // Scala zip truncates to the shorter sequence; do not invent an arity
        // repair or a Gather when a caller supplied a different output shape.
        for (size_t i = 0; i < std::min(original.size(), output().size()); ++i)
            entries.emplace_back(original[i], output()[i]);
        cache = c::FieldCodec<c::AttributeMap<c::AttributePtr>>::store(access, c::AttributeMap<c::AttributePtr>(std::move(entries)));
    }
    auto original_to_new = c::FieldRead<c::AttributeMapStored<c::AttributePtr>>::read(access, *cache);
    return expression->transform_down([&](const c::Expression::Ptr &node) -> std::optional<c::Expression::Ptr> {
        if (auto attribute = c::CurrentAccess::get().cast<const c::Attribute>(node))
            return original_to_new.get_or_else(*attribute, [&] { return attribute; });
        return {};
    });
}
c::PartitioningPtr ReusedExchangeExec::output_partitioning() const {
    auto partitioning = child()->output_partitioning();
    auto expression = c::CurrentAccess::get().cast<const c::Expression>(partitioning);
    if (!expression) return partitioning;
    auto result = c::CurrentAccess::get().cast<const c::Partitioning>(update_attr(expression));
    if (!result) throw std::logic_error("Exchange partitioning rewrite lost Partitioning type");
    return result;
}
c::SortOrder::Ordering ReusedExchangeExec::output_ordering() const {
    c::SortOrder::Ordering result;
    for (const auto &order : child()->output_ordering()) {
        auto rewritten = c::CurrentAccess::get().cast<const c::SortOrder>(update_attr(order));
        if (!rewritten) throw std::logic_error("Exchange ordering rewrite lost SortOrder type");
        result.push_back(std::move(rewritten));
    }
    return result;
}
SparkPlan::Expressions ReusedExchangeExec::expression_arguments() const { auto values = output(); return {values.begin(), values.end()}; }
SparkPlan::Ptr ReusedExchangeExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("ReusedExchangeExec is a leaf");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<ReusedExchangeExec>::make(access, output(), child());
}
SparkPlan::Ptr ReusedExchangeExec::copy_with_expressions(Expressions expressions) const {
    c::ExpressionFieldRewriter rewriter(expressions);
    auto output = rewriter.rewrite(this->output()); rewriter.require_consumed();
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<ReusedExchangeExec>::make(access, std::move(output), child());
}
bool ReusedExchangeExec::same_parameters(const SparkPlan &other) const {
    const auto &that = static_cast<const ReusedExchangeExec &>(other);
    if (output().size() != that.output().size() || !child()->fast_equals(*that.child())) return false;
    for (size_t i = 0; i < output().size(); ++i) if (!output()[i]->fast_equals(*that.output()[i])) return false;
    return true;
}
size_t ReusedExchangeExec::parameter_hash() const {
    size_t result = child()->hash_code();
    for (const auto &attribute : output()) result ^= attribute->hash_code() + (result << 6) + (result >> 2);
    return result;
}
std::string ReusedExchangeExec::arg_string(size_t) const { return format_field("Output", output()) + ", " + child()->simple_string(); }
std::string ReusedExchangeExec::code_arguments() const {
    std::string result = "[";
    for (size_t i = 0; i < output().size(); ++i) { if (i) result += ','; result += output()[i]->as_code(); }
    return result + "]," + child()->as_code();
}
SparkPlan::JsonFields ReusedExchangeExec::json_fields() const {
    std::string output = "[";
    for (size_t i = 0; i < this->output().size(); ++i) { if (i) output += ','; output += this->output()[i]->to_json(); }
    return {{"output", output + ']'}, {"child", child()->to_json()}};
}
std::string ReusedExchangeExec::verbose_string_with_operator_id(size_t) const {
    const auto &ids = c::PlanOperatorIds::get();
    const auto found = ids->lookup(child());
    const auto reuse_id = !found ? "unknown" : std::to_string(*found);
    return "\n" + formatted_node_name() + " [Reuses operator id: " + reuse_id + "]\n" + format_field("Output", output()) + "\n";
}
} // namespace cspark::execution::exchange
