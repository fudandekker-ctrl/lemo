#include "lemo/execution/joins/native_broadcast_join.hpp"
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
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include <unordered_map>
#include <algorithm>
namespace lemo::execution::joins {
namespace c = catalyst;
namespace {
// The deferred rewrite owns the original hash index, with real traced keys and
// alternatives. No native callback retains a frame-local map or a plan borrow.
class PartitioningExpansionMap final : public PlanningHeapObject {
    using StoredValues = std::vector<cppgc::Member<const c::Expression>>;
    using StoredMap = std::unordered_map<cppgc::Member<const c::Expression>, StoredValues,
        c::ExpressionHash, c::StructuralExpressionEquals>;
    struct GCArgs { std::tuple<StoredMap> fields; };
    friend struct c::NodeFactory<PartitioningExpansionMap>;
    static GCArgs prepare(PlanningOwnerAccess &access, const SparkPlan::Expressions &stream,
            const SparkPlan::Expressions &build) {
        StoredMap mapping;
        for (size_t i = 0; i < std::min(stream.size(), build.size()); ++i)
            mapping[access.member(stream[i]->canonicalized())].push_back(access.member(build[i]));
        return {{std::move(mapping)}};
    }
public:
    PartitioningExpansionMap(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    std::optional<SparkPlan::Expressions> lookup(PlanningOwnerAccess &access, c::Expression::Ptr key) const {
        const auto &mapping = fields_.get<0>();
        const auto found = mapping.find(access.member(key));
        if (found == mapping.end()) return {};
        return c::FieldRead<StoredValues>::read(access, found->second);
    }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    c::PlanningFields<StoredMap> fields_;
};
}
BroadcastHashJoinExec::Prepared BroadcastHashJoinExec::prepare(PlanningOwnerAccess &access, Expressions left_keys, Expressions right_keys, c::JoinType::Ptr type, c::BuildSide build_side, std::optional<c::Expression::Ptr> condition, Ptr left, Ptr right, bool null_aware, BroadcastHashJoinOptions options) {
    if (!type || (condition && !*condition)) throw std::invalid_argument("BroadcastHashJoin requires non-null fields");
    for (auto key : left_keys) if (!key) throw std::invalid_argument("null left hash key");
    for (auto key : right_keys) if (!key) throw std::invalid_argument("null right hash key");
    if (options.output_partitioning_expand_limit < 0) throw std::invalid_argument("broadcast output partitioning expansion limit must be non-negative");
    if (null_aware && (left_keys.size() != 1 || right_keys.size() != 1 ||
            !c::CurrentAccess::get().cast<const c::LeftAnti>(type) || !(build_side == c::BuildRight) || condition))
        throw std::invalid_argument("null-aware anti join requires one key per side, LeftAnti, BuildRight and no condition");
    StoredExpressions stored_left, stored_right;
    stored_left.reserve(left_keys.size()); stored_right.reserve(right_keys.size());
    for (auto key : left_keys) stored_left.push_back(access.member(key));
    for (auto key : right_keys) stored_right.push_back(access.member(key));
    StoredCondition stored_condition;
    if (condition) stored_condition = access.member(*condition);
    return {{prepare_base(access, std::move(left), std::move(right)), {std::move(stored_left), std::move(stored_right),
        access.member(type), std::move(stored_condition), catalyst::qualify_native(build_side), null_aware, options.output_partitioning_expand_limit}}};
}
BroadcastHashJoinExec::BroadcastHashJoinExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : HashJoin<>(access, std::move(args.base)), fields_(std::make_tuple(std::move(args.fields))) {}

std::vector<PlanningBorrow<const c::Distribution>> BroadcastHashJoinExec::required_child_distribution() const {
    auto access = c::CurrentAccess::get();
    // UnsafeRow integral packing is a JVM local representation optimization.
    // Preserve native typed slots; no Spark packed hash layout is asserted.
    const auto bound = c::BindReferences::bind_references(build_keys(), c::AttributeSeq(build_output()));
    auto broadcast = c::NodeFactory<c::BroadcastDistribution>::make(access, c::NodeFactory<HashedRelationBroadcastMode>::make(access, bound, is_null_aware_anti_join()));
    auto unspecified = c::NodeFactory<c::UnspecifiedDistribution>::make(access);
    if (build_side() == c::BuildLeft) return {broadcast, unspecified};
    return {unspecified, broadcast};
}
c::PartitioningPtr BroadcastHashJoinExec::expand(const c::PartitioningPtr &partitioning) const {
    auto access = c::CurrentAccess::get();
    if (auto collection = c::CurrentAccess::get().cast<const c::PartitioningCollection>(partitioning)) {
    auto access = c::CurrentAccess::get();
        std::vector<c::PartitioningPtr> values;
        for (const auto &item : collection->partitionings()) {
            if (c::CurrentAccess::get().cast<const c::HashPartitioningLike>(item)) {
                auto expanded = c::CurrentAccess::get().cast<const c::PartitioningCollection>(expand(item));
                const auto alternatives = expanded->partitionings();
                values.insert(values.end(), alternatives.begin(), alternatives.end());
            } else if (c::CurrentAccess::get().cast<const c::PartitioningCollection>(item)) values.push_back(expand(item));
            else values.push_back(item);
        }
        return c::NodeFactory<c::PartitioningCollection>::make(access, std::move(values));
    }
    auto hash = c::CurrentAccess::get().cast<const c::HashPartitioningLike>(partitioning);
    if (!hash) return partitioning;
    const auto stream = streamed_keys();
    const auto build = build_keys();
    const auto mapping = c::NodeFactory<PartitioningExpansionMap>::make(access, stream, build);
    using Captures = std::tuple<PlanningBorrow<const PartitioningExpansionMap>>;
    auto rule = c::Expression::MultiRule::make(access, Captures{mapping},
        +[](PlanningOwnerAccess &owner, const Captures &captures, const c::Expression::Ptr &node)
                -> std::optional<c::PlanningSequence<c::Expression::Ptr>> {
            const auto found = std::get<0>(captures)->lookup(owner, node->canonicalized());
            if (!found) return {};
            Expressions values{node}; values.insert(values.end(), found->begin(), found->end());
            return c::PlanningSequence<c::Expression::Ptr>::from_values(owner, values);
        });
    auto alternatives = hash->multi_transform_down(rule).take(static_cast<size_t>(options().output_partitioning_expand_limit));
    std::vector<c::PartitioningPtr> result;
    for (const auto &expression : alternatives) {
        auto value = c::CurrentAccess::get().cast<const c::HashPartitioningLike>(expression);
        if (!value) throw std::logic_error("broadcast hash expansion lost HashPartitioningLike role");
        result.push_back(value);
    }
    return c::NodeFactory<c::PartitioningCollection>::make(access, std::move(result));
}
c::PartitioningPtr BroadcastHashJoinExec::output_partitioning() const {
    auto access = c::CurrentAccess::get();
    if (partitioning_) return access.local(partitioning_);
    auto partitioning = streamed_plan()->output_partitioning();
    if (access.cast<const c::InnerLike>(join_type()) && options().output_partitioning_expand_limit > 0) {
        partitioning = expand(partitioning);
    }
    partitioning_ = access.member(partitioning);
    return partitioning;
}
SparkPlan::Expressions BroadcastHashJoinExec::expression_arguments() const {
    return c::collect_expression_arguments(left_keys(), right_keys(), condition());
}
SparkPlan::Ptr BroadcastHashJoinExec::copy_with_children(Children children) const {
    auto access = c::CurrentAccess::get();
    if (children.size() != 2) throw std::invalid_argument("BroadcastHashJoinExec requires two children");
    return c::NodeFactory<BroadcastHashJoinExec>::make(access, left_keys(), right_keys(), join_type(), build_side(), condition(), children[0], children[1], is_null_aware_anti_join(), options());
}
SparkPlan::Ptr BroadcastHashJoinExec::copy_with_expressions(Expressions expressions) const {
    auto access = c::CurrentAccess::get();
    c::ExpressionFieldRewriter r(expressions);
    auto left_keys = r.rewrite(this->left_keys()); auto right_keys = r.rewrite(this->right_keys()); auto condition = r.rewrite(this->condition()); r.require_consumed();
    return c::NodeFactory<BroadcastHashJoinExec>::make(access, left_keys, right_keys, join_type(), build_side(), condition, left(), right(), is_null_aware_anti_join(), options());
}
bool BroadcastHashJoinExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const BroadcastHashJoinExec &>(plan);
    if (*join_type() != *other.join_type() || is_null_aware_anti_join() != other.is_null_aware_anti_join() || !(build_side() == other.build_side()) ||
        options().output_partitioning_expand_limit != other.options().output_partitioning_expand_limit ||
        left_keys().size() != other.left_keys().size() || right_keys().size() != other.right_keys().size() || bool(condition()) != bool(other.condition())) return false;
    const auto a = expression_arguments(), b = other.expression_arguments();
    for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
    return true;
}
size_t BroadcastHashJoinExec::parameter_hash() const {
    size_t hash = join_type()->hash_code();
    hash = hash * 31 + is_null_aware_anti_join(); hash = hash * 31 + options().output_partitioning_expand_limit;
    hash = hash * 31 + (build_side() == c::BuildLeft);
    hash = hash * 31 + left_keys().size(); hash = hash * 31 + right_keys().size(); hash = hash * 31 + bool(condition());
    for (const auto &expression : expression_arguments()) hash = hash * 31 + expression->hash_code();
    return hash;
}
std::string BroadcastHashJoinExec::arg_string(int32_t fields) const {
    std::string result = "[";
    for (size_t i = 0; i < std::min(lemo::catalyst::diagnostic_field_count(fields), left_keys().size()); ++i) { if (i) result += ", "; result += left_keys()[i]->simple_string(fields); }
    result += "], [";
    for (size_t i = 0; i < std::min(lemo::catalyst::diagnostic_field_count(fields), right_keys().size()); ++i) { if (i) result += ", "; result += right_keys()[i]->simple_string(fields); }
    result += "], " + join_type()->to_string();
    result += ", " + build_side().to_string();
    if (condition()) result += ", " + (*condition())->simple_string(fields);
    return result + (is_null_aware_anti_join() ? ", true" : ", false");
}
std::string BroadcastHashJoinExec::code_arguments() const {
    auto codes = [](const Expressions &keys) {
        std::string result = "[";
        for (size_t i = 0; i < keys.size(); ++i) { if (i) result += ','; result += keys[i]->as_code(); }
        return result + ']';
    };
    return codes(left_keys()) + ',' + codes(right_keys()) + ',' + quote_json(join_type()->to_string()) + ',' + build_side().to_string() + ',' +
        (condition() ? "Some(" + (*condition())->as_code() + ')' : "None") + ',' + left()->as_code() + ',' + right()->as_code() + ',' +
        (is_null_aware_anti_join() ? "true" : "false");
}
SparkPlan::JsonFields BroadcastHashJoinExec::json_fields() const {
    JsonFields fields{{"joinType", quote_json(join_type()->to_string())}, {"isNullAwareAntiJoin", is_null_aware_anti_join() ? "true" : "false"}};
    fields.emplace_back("buildSide", quote_json(build_side().to_string()));
    return fields;
}
PlanningRDD::Ptr BroadcastHashJoinExec::do_execute() const {
    const NativeBroadcastJoinSides sides(build_side());
    if (!sides.supports(join_type()))
        throw std::invalid_argument("native BroadcastHashJoin requires Inner either build side, LeftOuter/LeftSemi/LeftAnti BuildRight or RightOuter BuildLeft");
    // Source evaluates executeBroadcast before the streamed execute. The native
    // value declares a complete build job; only the DAG materializes its data.
    auto build = children()[sides.build_index]->execute_broadcast_value();
    auto stream = children()[sides.stream_index]->execute();
    return rdd_backend()->broadcast_hash_join(c::CurrentAccess::get().cast<const BroadcastHashJoinExec>(self()),
        std::move(stream), build);
}
} // namespace lemo::execution::joins
