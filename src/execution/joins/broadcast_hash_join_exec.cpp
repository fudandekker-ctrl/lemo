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
#include "cspark/execution/joins/broadcast_hash_join_exec.hpp"
#include "cspark/catalyst/expressions/bound_attribute.hpp"
#include "cspark/catalyst/plans/expression_fields.hpp"
#include <unordered_map>
#include <algorithm>
namespace cspark::execution::joins {
namespace c = catalyst;
BroadcastHashJoinExec::BroadcastHashJoinExec(Expressions left_keys, Expressions right_keys, c::JoinType::Ptr type,
        c::BuildSide side, std::optional<c::Expression::Ptr> condition, Ptr left, Ptr right, bool null_aware, BroadcastHashJoinOptions options)
    : HashJoin<>(std::move(left), std::move(right)), left_keys_(std::move(left_keys)), right_keys_(std::move(right_keys)),
      type_(std::move(type)), build_side_(side), condition_(std::move(condition)), null_aware_(null_aware), options_(options) {
    if (!type_ || (condition_ && !*condition_)) throw std::invalid_argument("BroadcastHashJoin requires non-null fields");
    for (const auto &key : left_keys_) if (!key) throw std::invalid_argument("null left hash key");
    for (const auto &key : right_keys_) if (!key) throw std::invalid_argument("null right hash key");
    if (options_.output_partitioning_expand_limit < 0) throw std::invalid_argument("broadcast output partitioning expansion limit must be non-negative");
    if (null_aware_ && (left_keys_.size() != 1 || right_keys_.size() != 1 ||
        !dynamic_cast<const c::LeftAnti *>(type_.get()) || !(side == c::BuildRight) || condition_))
        throw std::invalid_argument("null-aware anti join requires one key per side, LeftAnti, BuildRight and no condition");
}
std::vector<std::shared_ptr<const c::Distribution>> BroadcastHashJoinExec::required_child_distribution() const {
    // UnsafeRow integral packing is a JVM local representation optimization.
    // Preserve native typed slots; no Spark packed hash layout is asserted.
    const auto bound = c::BindReferences::bind_references(build_keys(), c::AttributeSeq(build_output()));
    auto broadcast = std::make_shared<c::BroadcastDistribution>(std::make_shared<HashedRelationBroadcastMode>(bound, null_aware_));
    auto unspecified = std::make_shared<c::UnspecifiedDistribution>();
    if (build_side_ == c::BuildLeft) return {broadcast, unspecified};
    return {unspecified, broadcast};
}
c::PartitioningPtr BroadcastHashJoinExec::expand(const c::PartitioningPtr &partitioning) const {
    if (auto collection = std::dynamic_pointer_cast<const c::PartitioningCollection>(partitioning)) {
        std::vector<c::PartitioningPtr> values;
        for (const auto &item : collection->partitionings()) {
            if (std::dynamic_pointer_cast<const c::HashPartitioningLike>(item)) {
                auto expanded = std::dynamic_pointer_cast<const c::PartitioningCollection>(expand(item));
                values.insert(values.end(), expanded->partitionings().begin(), expanded->partitionings().end());
            } else if (std::dynamic_pointer_cast<const c::PartitioningCollection>(item)) values.push_back(expand(item));
            else values.push_back(item);
        }
        return std::make_shared<c::PartitioningCollection>(std::move(values));
    }
    auto hash = std::dynamic_pointer_cast<const c::HashPartitioningLike>(partitioning);
    if (!hash) return partitioning;
    std::unordered_map<c::Expression::Ptr, Expressions, c::ExpressionHash, c::StructuralExpressionEquals> mapping;
    const auto &stream = streamed_keys(), &build = build_keys();
    for (size_t i = 0; i < std::min(stream.size(), build.size()); ++i) mapping[stream[i]->canonicalized()].push_back(build[i]);
    auto alternatives = hash->multi_transform_down([&](const c::Expression::Ptr &node)->std::optional<c::LazySequence<c::Expression::Ptr>> {
        auto found = mapping.find(node->canonicalized()); if (found == mapping.end()) return {};
        Expressions values{node}; values.insert(values.end(), found->second.begin(), found->second.end());
        return c::LazySequence<c::Expression::Ptr>::from_values(std::move(values));
    }).take(static_cast<size_t>(options_.output_partitioning_expand_limit));
    std::vector<c::PartitioningPtr> result;
    for (const auto &expression : alternatives) {
        auto value = std::dynamic_pointer_cast<const c::HashPartitioningLike>(expression);
        if (!value) throw std::logic_error("broadcast hash expansion lost HashPartitioningLike role");
        result.push_back(value);
    }
    return std::make_shared<c::PartitioningCollection>(std::move(result));
}
c::PartitioningPtr BroadcastHashJoinExec::output_partitioning() const {
    auto partitioning = streamed_plan()->output_partitioning();
    if (dynamic_cast<const c::InnerLike *>(type_.get()) && options_.output_partitioning_expand_limit > 0) return expand(partitioning);
    return partitioning;
}
SparkPlan::Expressions BroadcastHashJoinExec::expression_arguments() const {
    return c::collect_expression_arguments(left_keys_, right_keys_, condition_);
}
SparkPlan::Ptr BroadcastHashJoinExec::copy_with_children(Children children) const {
    if (children.size() != 2) throw std::invalid_argument("BroadcastHashJoinExec requires two children");
    return std::make_shared<BroadcastHashJoinExec>(left_keys_, right_keys_, type_, build_side_, condition_, children[0], children[1], null_aware_, options_);
}
SparkPlan::Ptr BroadcastHashJoinExec::copy_with_expressions(Expressions expressions) const {
    c::ExpressionFieldRewriter r(expressions);
    auto left_keys = r.rewrite(left_keys_); auto right_keys = r.rewrite(right_keys_); auto condition = r.rewrite(condition_); r.require_consumed();
    return std::make_shared<BroadcastHashJoinExec>(left_keys, right_keys, type_, build_side_, condition, left(), right(), null_aware_, options_);
}
bool BroadcastHashJoinExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const BroadcastHashJoinExec &>(plan);
    if (*type_ != *other.type_ || null_aware_ != other.null_aware_ || !(build_side_ == other.build_side_) ||
        options_.output_partitioning_expand_limit != other.options_.output_partitioning_expand_limit ||
        left_keys_.size() != other.left_keys_.size() || right_keys_.size() != other.right_keys_.size() || bool(condition_) != bool(other.condition_)) return false;
    const auto a = expression_arguments(), b = other.expression_arguments();
    for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
    return true;
}
size_t BroadcastHashJoinExec::parameter_hash() const {
    size_t hash = type_->hash_code();
    hash = hash * 31 + null_aware_; hash = hash * 31 + options_.output_partitioning_expand_limit;
    hash = hash * 31 + (build_side_ == c::BuildLeft);
    hash = hash * 31 + left_keys_.size(); hash = hash * 31 + right_keys_.size(); hash = hash * 31 + bool(condition_);
    for (const auto &expression : expression_arguments()) hash = hash * 31 + expression->hash_code();
    return hash;
}
std::string BroadcastHashJoinExec::arg_string(size_t fields) const {
    std::string result = "[";
    for (size_t i = 0; i < std::min(fields, left_keys_.size()); ++i) { if (i) result += ", "; result += left_keys_[i]->simple_string(fields); }
    result += "], [";
    for (size_t i = 0; i < std::min(fields, right_keys_.size()); ++i) { if (i) result += ", "; result += right_keys_[i]->simple_string(fields); }
    result += "], " + type_->to_string();
    result += ", " + build_side_.to_string();
    if (condition_) result += ", " + (*condition_)->simple_string(fields);
    return result + (null_aware_ ? ", true" : ", false");
}
std::string BroadcastHashJoinExec::code_arguments() const {
    auto codes = [](const Expressions &keys) {
        std::string result = "[";
        for (size_t i = 0; i < keys.size(); ++i) { if (i) result += ','; result += keys[i]->as_code(); }
        return result + ']';
    };
    return codes(left_keys_) + ',' + codes(right_keys_) + ',' + quote_json(type_->to_string()) + ',' + build_side_.to_string() + ',' +
        (condition_ ? "Some(" + (*condition_)->as_code() + ')' : "None") + ',' + left()->as_code() + ',' + right()->as_code() + ',' +
        (null_aware_ ? "true" : "false");
}
SparkPlan::JsonFields BroadcastHashJoinExec::json_fields() const {
    JsonFields fields{{"joinType", quote_json(type_->to_string())}, {"isNullAwareAntiJoin", null_aware_ ? "true" : "false"}};
    fields.emplace_back("buildSide", quote_json(build_side_.to_string()));
    return fields;
}
SparkPlan::BatchRDDPtr BroadcastHashJoinExec::do_execute() const {
    throw std::logic_error("BroadcastHashJoinExec requires the complete DuckDB Task join backend");
}
} // namespace cspark::execution::joins
