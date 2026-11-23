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
#include "cspark/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "cspark/catalyst/plans/expression_fields.hpp"
namespace cspark::execution::joins {
namespace c = catalyst;
BroadcastNestedLoopJoinExec::BroadcastNestedLoopJoinExec(Ptr left, Ptr right, c::BuildSide build_side,
        c::JoinType::Ptr type, std::optional<c::Expression::Ptr> condition)
    : BaseJoinExec(std::move(left), std::move(right)), build_side_(build_side), type_(std::move(type)), condition_(std::move(condition)) {
    if (!type_ || (condition_ && !*condition_)) throw std::invalid_argument("BroadcastNestedLoopJoin requires non-null fields");
}
bool BroadcastNestedLoopJoinExec::preserves_streamed_properties() const {
    return dynamic_cast<const c::InnerLike *>(type_.get()) ||
        (dynamic_cast<const c::RightOuter *>(type_.get()) && build_side_ == c::BuildLeft) ||
        (build_side_ == c::BuildRight && (dynamic_cast<const c::LeftOuter *>(type_.get()) ||
            dynamic_cast<const c::LeftSingle *>(type_.get()) || dynamic_cast<const c::LeftSemi *>(type_.get()) || dynamic_cast<const c::LeftAnti *>(type_.get())));
}
c::PartitioningPtr BroadcastNestedLoopJoinExec::output_partitioning() const {
    return preserves_streamed_properties() ? streamed()->output_partitioning() : SparkPlan::output_partitioning();
}
c::SortOrder::Ordering BroadcastNestedLoopJoinExec::output_ordering() const {
    return preserves_streamed_properties() ? streamed()->output_ordering() : c::SortOrder::Ordering{};
}
std::vector<std::shared_ptr<const c::Distribution>> BroadcastNestedLoopJoinExec::required_child_distribution() const {
    auto broadcast = std::make_shared<c::BroadcastDistribution>(c::IdentityBroadcastMode::instance());
    auto unspecified = std::make_shared<c::UnspecifiedDistribution>();
    if (build_side_ == c::BuildLeft) return {broadcast, unspecified};
    return {unspecified, broadcast};
}
SparkPlan::Attributes BroadcastNestedLoopJoinExec::output() const {
    Attributes result;
    auto append = [&](Attributes values, bool nullable = false) {
        for (const auto &attribute : values) result.push_back(nullable ? attribute->with_nullability(true) : attribute);
    };
    if (dynamic_cast<const c::InnerLike *>(type_.get())) { append(left()->output()); append(right()->output()); }
    else if (dynamic_cast<const c::LeftOuter *>(type_.get()) || dynamic_cast<const c::LeftSingle *>(type_.get())) { append(left()->output()); append(right()->output(), true); }
    else if (dynamic_cast<const c::RightOuter *>(type_.get())) { append(left()->output(), true); append(right()->output()); }
    else if (dynamic_cast<const c::FullOuter *>(type_.get())) { append(left()->output(), true); append(right()->output(), true); }
    else if (auto exists = dynamic_cast<const c::ExistenceJoin *>(type_.get())) { append(left()->output()); result.push_back(exists->exists()); }
    else if (c::LeftExistence::unapply(type_)) append(left()->output());
    else throw std::invalid_argument("BroadcastNestedLoopJoin should not take " + type_->to_string() + " as the JoinType");
    return result;
}
std::string BroadcastNestedLoopJoinExec::simple_string_with_node_id() const {
    const auto &ids = c::PlanOperatorIds::get(); const auto found = ids.find(any_self());
    return node_name() + ' ' + type_->to_string() + ' ' + build_side_.to_string() + " (" + (found == ids.end() ? "unknown" : std::to_string(found->second)) + ')';
}
SparkPlan::Expressions BroadcastNestedLoopJoinExec::expression_arguments() const { return c::collect_expression_arguments(condition_); }
SparkPlan::Ptr BroadcastNestedLoopJoinExec::copy_with_children(Children children) const {
    if (children.size() != 2) throw std::invalid_argument("BroadcastNestedLoopJoin requires two children");
    return std::make_shared<BroadcastNestedLoopJoinExec>(children[0], children[1], build_side_, type_, condition_);
}
SparkPlan::Ptr BroadcastNestedLoopJoinExec::copy_with_expressions(Expressions expressions) const {
    c::ExpressionFieldRewriter r(expressions); auto condition = r.rewrite(condition_); r.require_consumed();
    return std::make_shared<BroadcastNestedLoopJoinExec>(left(), right(), build_side_, type_, condition);
}
bool BroadcastNestedLoopJoinExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const BroadcastNestedLoopJoinExec &>(plan);
    return build_side_ == other.build_side_ && *type_ == *other.type_ && bool(condition_) == bool(other.condition_) &&
        (!condition_ || (*condition_)->fast_equals(**other.condition_));
}
size_t BroadcastNestedLoopJoinExec::parameter_hash() const {
    size_t hash = type_->hash_code(); hash = hash * 31 + (build_side_ == c::BuildLeft); hash = hash * 31 + bool(condition_);
    if (condition_) hash = hash * 31 + (*condition_)->hash_code(); return hash;
}
std::string BroadcastNestedLoopJoinExec::arg_string(size_t fields) const {
    return build_side_.to_string() + ", " + type_->to_string() + (condition_ ? ", " + (*condition_)->simple_string(fields) : "");
}
std::string BroadcastNestedLoopJoinExec::code_arguments() const {
    return left()->as_code() + ',' + right()->as_code() + ',' + build_side_.to_string() + ',' + quote_json(type_->to_string()) + ',' +
        (condition_ ? "Some(" + (*condition_)->as_code() + ')' : "None");
}
SparkPlan::JsonFields BroadcastNestedLoopJoinExec::json_fields() const { return {{"joinType", quote_json(type_->to_string())}, {"buildSide", quote_json(build_side_.to_string())}}; }
SparkPlan::BatchRDDPtr BroadcastNestedLoopJoinExec::do_execute() const {
    throw std::logic_error("BroadcastNestedLoopJoin requires the broadcast and global build-match execution backend");
}
} // namespace cspark::execution::joins
