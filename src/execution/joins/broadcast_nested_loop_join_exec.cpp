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
BroadcastNestedLoopJoinExec::Prepared BroadcastNestedLoopJoinExec::prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, c::BuildSide side, c::JoinType::Ptr type, std::optional<c::Expression::Ptr> condition) {
    if (!type || (condition && !*condition)) throw std::invalid_argument("BroadcastNestedLoopJoin requires non-null fields");
    StoredCondition stored;
    if (condition) stored = access.member(*condition);
    return {{prepare_base(access, std::move(left), std::move(right)),
        {access.member(type), std::move(stored), c::qualify_native(side)}}};
}
BroadcastNestedLoopJoinExec::BroadcastNestedLoopJoinExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : BaseJoinExec(access, std::move(args.base)), fields_(std::move(args.fields)) {}

bool BroadcastNestedLoopJoinExec::preserves_streamed_properties() const {
    return dynamic_cast<const c::InnerLike *>(join_type().get()) ||
        (dynamic_cast<const c::RightOuter *>(join_type().get()) && build_side() == c::BuildLeft) ||
        (build_side() == c::BuildRight && (dynamic_cast<const c::LeftOuter *>(join_type().get()) ||
            dynamic_cast<const c::LeftSingle *>(join_type().get()) || dynamic_cast<const c::LeftSemi *>(join_type().get()) || dynamic_cast<const c::LeftAnti *>(join_type().get())));
}
c::PartitioningPtr BroadcastNestedLoopJoinExec::output_partitioning() const {
    return preserves_streamed_properties() ? streamed()->output_partitioning() : SparkPlan::output_partitioning();
}
c::SortOrder::Ordering BroadcastNestedLoopJoinExec::output_ordering() const {
    return preserves_streamed_properties() ? streamed()->output_ordering() : c::SortOrder::Ordering{};
}
std::vector<PlanningBorrow<const c::Distribution>> BroadcastNestedLoopJoinExec::required_child_distribution() const {
    auto access = c::CurrentAccess::get();
    auto broadcast = c::NodeFactory<c::BroadcastDistribution>::make(access, c::IdentityBroadcastMode::instance());
    auto unspecified = c::NodeFactory<c::UnspecifiedDistribution>::make(access);
    if (build_side() == c::BuildLeft) return {broadcast, unspecified};
    return {unspecified, broadcast};
}
SparkPlan::Attributes BroadcastNestedLoopJoinExec::output() const {
    Attributes result;
    auto append = [&](Attributes values, bool nullable = false) {
        for (const auto &attribute : values) result.push_back(nullable ? attribute->with_nullability(true) : attribute);
    };
    if (dynamic_cast<const c::InnerLike *>(join_type().get())) { append(left()->output()); append(right()->output()); }
    else if (dynamic_cast<const c::LeftOuter *>(join_type().get()) || dynamic_cast<const c::LeftSingle *>(join_type().get())) { append(left()->output()); append(right()->output(), true); }
    else if (dynamic_cast<const c::RightOuter *>(join_type().get())) { append(left()->output(), true); append(right()->output()); }
    else if (dynamic_cast<const c::FullOuter *>(join_type().get())) { append(left()->output(), true); append(right()->output(), true); }
    else if (auto exists = dynamic_cast<const c::ExistenceJoin *>(join_type().get())) { append(left()->output()); result.push_back(exists->exists()); }
    else if (c::LeftExistence::unapply(join_type())) append(left()->output());
    else throw std::invalid_argument("BroadcastNestedLoopJoin should not take " + join_type()->to_string() + " as the JoinType");
    return result;
}
std::string BroadcastNestedLoopJoinExec::simple_string_with_node_id() const {
    const auto &ids = c::PlanOperatorIds::get(); const auto found = ids->lookup(any_self());
    return node_name() + ' ' + join_type()->to_string() + ' ' + build_side().to_string() + " (" + (!found ? "unknown" : std::to_string(*found)) + ')';
}
SparkPlan::Expressions BroadcastNestedLoopJoinExec::expression_arguments() const { return c::collect_expression_arguments(condition()); }
SparkPlan::Ptr BroadcastNestedLoopJoinExec::copy_with_children(Children children) const {
    auto access = c::CurrentAccess::get();
    if (children.size() != 2) throw std::invalid_argument("BroadcastNestedLoopJoin requires two children");
    return c::NodeFactory<BroadcastNestedLoopJoinExec>::make(access, children[0], children[1], build_side(), join_type(), condition());
}
SparkPlan::Ptr BroadcastNestedLoopJoinExec::copy_with_expressions(Expressions expressions) const {
    auto access = c::CurrentAccess::get();
    c::ExpressionFieldRewriter r(expressions); auto condition = r.rewrite(this->condition()); r.require_consumed();
    return c::NodeFactory<BroadcastNestedLoopJoinExec>::make(access, left(), right(), build_side(), join_type(), condition);
}
bool BroadcastNestedLoopJoinExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const BroadcastNestedLoopJoinExec &>(plan);
    return build_side() == other.build_side() && *join_type() == *other.join_type() && bool(condition()) == bool(other.condition()) &&
        (!condition() || (*condition())->fast_equals(**other.condition()));
}
size_t BroadcastNestedLoopJoinExec::parameter_hash() const {
    size_t hash = join_type()->hash_code(); hash = hash * 31 + (build_side() == c::BuildLeft); hash = hash * 31 + bool(condition());
    if (condition()) hash = hash * 31 + (*condition())->hash_code(); return hash;
}
std::string BroadcastNestedLoopJoinExec::arg_string(size_t fields) const {
    return build_side().to_string() + ", " + join_type()->to_string() + (condition() ? ", " + (*condition())->simple_string(fields) : "");
}
std::string BroadcastNestedLoopJoinExec::code_arguments() const {
    return left()->as_code() + ',' + right()->as_code() + ',' + build_side().to_string() + ',' + quote_json(join_type()->to_string()) + ',' +
        (condition() ? "Some(" + (*condition())->as_code() + ')' : "None");
}
SparkPlan::JsonFields BroadcastNestedLoopJoinExec::json_fields() const { return {{"joinType", quote_json(join_type()->to_string())}, {"buildSide", quote_json(build_side().to_string())}}; }
PlanningRDD::Ptr BroadcastNestedLoopJoinExec::do_execute() const {
    throw std::logic_error("BroadcastNestedLoopJoin requires the broadcast and global build-match execution backend");
}
} // namespace cspark::execution::joins
