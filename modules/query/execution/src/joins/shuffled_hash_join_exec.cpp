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
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include <algorithm>
namespace lemo::execution::joins {
namespace c = catalyst;
ShuffledHashJoinExec::Prepared ShuffledHashJoinExec::prepare(PlanningOwnerAccess &access, Expressions left_keys, Expressions right_keys, c::JoinType::Ptr type, c::BuildSide build_side, std::optional<c::Expression::Ptr> condition, Ptr left, Ptr right, bool skew, bool all) {
    if (!type || (condition && !*condition)) throw std::invalid_argument("ShuffledHashJoinExec requires non-null fields");
    for (auto key : left_keys) if (!key) throw std::invalid_argument("null left join key");
    for (auto key : right_keys) if (!key) throw std::invalid_argument("null right join key");
    StoredExpressions stored_left, stored_right;
    stored_left.reserve(left_keys.size()); stored_right.reserve(right_keys.size());
    for (auto key : left_keys) stored_left.push_back(access.member(key));
    for (auto key : right_keys) stored_right.push_back(access.member(key));
    StoredCondition stored_condition;
    if (condition) stored_condition = access.member(*condition);
    return {{prepare_base(access, std::move(left), std::move(right), all), {std::move(stored_left), std::move(stored_right),
        access.member(type), std::move(stored_condition), skew, catalyst::qualify_native(build_side)}}};
}
ShuffledHashJoinExec::ShuffledHashJoinExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : HashJoin<ShuffledJoin>(access, std::move(args.base)), fields_(std::make_tuple(std::move(args.fields))) {}

SparkPlan::Expressions ShuffledHashJoinExec::expression_arguments() const {
    return c::collect_expression_arguments(left_keys(), right_keys(), condition());
}
SparkPlan::Ptr ShuffledHashJoinExec::copy_with_children(Children children) const {
    auto access = c::CurrentAccess::get();
    if (children.size() != 2) throw std::invalid_argument("ShuffledHashJoinExec requires two children");
    return c::NodeFactory<ShuffledHashJoinExec>::make(access, left_keys(), right_keys(), join_type(), build_side(), condition(), children[0], children[1], is_skew_join(), require_all_cluster_keys_for_distribution());
}
PlanningBorrow<const ShuffledHashJoinExec> ShuffledHashJoinExec::with_skew_join_children(Ptr left, Ptr right, bool skew) const {
    auto access = c::CurrentAccess::get();
    auto result = c::NodeFactory<ShuffledHashJoinExec>::make(access, left_keys(), right_keys(), join_type(),
        build_side(), condition(), left, right, skew, require_all_cluster_keys_for_distribution());
    result->copy_tags_from(*this);
    return result;
}
SparkPlan::Ptr ShuffledHashJoinExec::copy_with_expressions(Expressions expressions) const {
    auto access = c::CurrentAccess::get();
    c::ExpressionFieldRewriter r(expressions);
    auto left_keys = r.rewrite(this->left_keys()); auto right_keys = r.rewrite(this->right_keys()); auto condition = r.rewrite(this->condition()); r.require_consumed();
    return c::NodeFactory<ShuffledHashJoinExec>::make(access, left_keys, right_keys, join_type(), build_side(), condition, left(), right(), is_skew_join(), require_all_cluster_keys_for_distribution());
}
bool ShuffledHashJoinExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const ShuffledHashJoinExec &>(plan);
    if (*join_type() != *other.join_type() || is_skew_join() != other.is_skew_join() || !(build_side() == other.build_side()) ||
        require_all_cluster_keys_for_distribution() != other.require_all_cluster_keys_for_distribution() ||
        left_keys().size() != other.left_keys().size() || right_keys().size() != other.right_keys().size() || bool(condition()) != bool(other.condition())) return false;
    const auto a = expression_arguments(), b = other.expression_arguments();
    for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
    return true;
}
size_t ShuffledHashJoinExec::parameter_hash() const {
    size_t hash = join_type()->hash_code();
    hash = hash * 31 + is_skew_join(); hash = hash * 31 + require_all_cluster_keys_for_distribution();
    hash = hash * 31 + (build_side() == c::BuildLeft);
    hash = hash * 31 + left_keys().size(); hash = hash * 31 + right_keys().size(); hash = hash * 31 + bool(condition());
    for (const auto &expression : expression_arguments()) hash = hash * 31 + expression->hash_code();
    return hash;
}
std::string ShuffledHashJoinExec::arg_string(int32_t fields) const {
    std::string result = "[";
    for (size_t i = 0; i < std::min(lemo::catalyst::diagnostic_field_count(fields), left_keys().size()); ++i) { if (i) result += ", "; result += left_keys()[i]->simple_string(fields); }
    result += "], [";
    for (size_t i = 0; i < std::min(lemo::catalyst::diagnostic_field_count(fields), right_keys().size()); ++i) { if (i) result += ", "; result += right_keys()[i]->simple_string(fields); }
    result += "], " + join_type()->to_string();
    result += ", " + build_side().to_string();
    if (condition()) result += ", " + (*condition())->simple_string(fields);
    return result;
}
std::string ShuffledHashJoinExec::code_arguments() const {
    auto codes = [](const Expressions &keys) {
        std::string result = "[";
        for (size_t i = 0; i < keys.size(); ++i) { if (i) result += ','; result += keys[i]->as_code(); }
        return result + ']';
    };
    return codes(left_keys()) + ',' + codes(right_keys()) + ',' + quote_json(join_type()->to_string()) + ',' + build_side().to_string() + ',' +
        (condition() ? "Some(" + (*condition())->as_code() + ')' : "None") + ',' + left()->as_code() + ',' + right()->as_code() + ',' +
        (is_skew_join() ? "true" : "false");
}
SparkPlan::JsonFields ShuffledHashJoinExec::json_fields() const {
    JsonFields fields{{"joinType", quote_json(join_type()->to_string())}, {"isSkewJoin", is_skew_join() ? "true" : "false"}};
    fields.emplace_back("buildSide", quote_json(build_side().to_string()));
    return fields;
}
PlanningRDD::Ptr ShuffledHashJoinExec::do_execute() const {
    auto backend = rdd_backend();
    // Source evaluates streamedPlan.execute before buildPlan.execute, including
    // failure order. Logical left/right ports remain fixed in the native Task.
    PlanningRDD::Ptr left_rdd, right_rdd;
    if (build_side() == c::BuildLeft) { right_rdd = right()->execute(); left_rdd = left()->execute(); }
    else { left_rdd = left()->execute(); right_rdd = right()->execute(); }
    auto result = backend->shuffled_hash_join(c::CurrentAccess::get().cast<const ShuffledHashJoinExec>(self()),
        std::move(left_rdd), std::move(right_rdd));
    if (!result) throw std::logic_error("ShuffledHashJoin RDD backend returned null");
    return result;
}
c::SortOrder::Ordering ShuffledHashJoinExec::output_ordering() const {
    if (c::CurrentAccess::get().cast<const c::FullOuter>(join_type()) ||
        (c::CurrentAccess::get().cast<const c::LeftOuter>(join_type()) && build_side() == c::BuildLeft) ||
        (c::CurrentAccess::get().cast<const c::RightOuter>(join_type()) && build_side() == c::BuildRight)) return {};
    return HashJoin<ShuffledJoin>::output_ordering();
}
} // namespace lemo::execution::joins
