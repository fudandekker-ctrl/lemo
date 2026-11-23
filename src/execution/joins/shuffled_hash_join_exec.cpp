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
#include "cspark/execution/joins/shuffled_hash_join_exec.hpp"
#include "cspark/execution/spark_plan_rdd_backend.hpp"
#include "cspark/catalyst/plans/expression_fields.hpp"
#include "cspark/catalyst/expressions/expression_set.hpp"
#include <algorithm>
namespace cspark::execution::joins {
namespace c = catalyst;
ShuffledHashJoinExec::ShuffledHashJoinExec(Expressions left_keys, Expressions right_keys, c::JoinType::Ptr type,
    c::BuildSide build_side, std::optional<c::Expression::Ptr> condition, Ptr left, Ptr right, bool skew, bool all)
    : HashJoin<ShuffledJoin>(std::move(left), std::move(right), all), left_keys_(std::move(left_keys)),
      right_keys_(std::move(right_keys)), type_(std::move(type)), condition_(std::move(condition)),
      skew_(skew) , build_side_(build_side) {
    if (!type_ || (condition_ && !*condition_)) throw std::invalid_argument("ShuffledHashJoinExec requires non-null fields");
    for (const auto &key : left_keys_) if (!key) throw std::invalid_argument("null left join key");
    for (const auto &key : right_keys_) if (!key) throw std::invalid_argument("null right join key");
}
SparkPlan::Expressions ShuffledHashJoinExec::expression_arguments() const {
    return c::collect_expression_arguments(left_keys_, right_keys_, condition_);
}
SparkPlan::Ptr ShuffledHashJoinExec::copy_with_children(Children children) const {
    if (children.size() != 2) throw std::invalid_argument("ShuffledHashJoinExec requires two children");
    return std::make_shared<ShuffledHashJoinExec>(left_keys_, right_keys_, type_, build_side_, condition_, children[0], children[1], skew_, require_all_cluster_keys_for_distribution());
}
SparkPlan::Ptr ShuffledHashJoinExec::copy_with_expressions(Expressions expressions) const {
    c::ExpressionFieldRewriter r(expressions);
    auto left_keys = r.rewrite(left_keys_); auto right_keys = r.rewrite(right_keys_); auto condition = r.rewrite(condition_); r.require_consumed();
    return std::make_shared<ShuffledHashJoinExec>(left_keys, right_keys, type_, build_side_, condition, left(), right(), skew_, require_all_cluster_keys_for_distribution());
}
bool ShuffledHashJoinExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const ShuffledHashJoinExec &>(plan);
    if (*type_ != *other.type_ || skew_ != other.skew_ || !(build_side_ == other.build_side_) ||
        require_all_cluster_keys_for_distribution() != other.require_all_cluster_keys_for_distribution() ||
        left_keys_.size() != other.left_keys_.size() || right_keys_.size() != other.right_keys_.size() || bool(condition_) != bool(other.condition_)) return false;
    const auto a = expression_arguments(), b = other.expression_arguments();
    for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
    return true;
}
size_t ShuffledHashJoinExec::parameter_hash() const {
    size_t hash = type_->hash_code();
    hash = hash * 31 + skew_; hash = hash * 31 + require_all_cluster_keys_for_distribution();
    hash = hash * 31 + (build_side_ == c::BuildLeft);
    hash = hash * 31 + left_keys_.size(); hash = hash * 31 + right_keys_.size(); hash = hash * 31 + bool(condition_);
    for (const auto &expression : expression_arguments()) hash = hash * 31 + expression->hash_code();
    return hash;
}
std::string ShuffledHashJoinExec::arg_string(size_t fields) const {
    std::string result = "[";
    for (size_t i = 0; i < std::min(fields, left_keys_.size()); ++i) { if (i) result += ", "; result += left_keys_[i]->simple_string(fields); }
    result += "], [";
    for (size_t i = 0; i < std::min(fields, right_keys_.size()); ++i) { if (i) result += ", "; result += right_keys_[i]->simple_string(fields); }
    result += "], " + type_->to_string();
    result += ", " + build_side_.to_string();
    if (condition_) result += ", " + (*condition_)->simple_string(fields);
    return result;
}
std::string ShuffledHashJoinExec::code_arguments() const {
    auto codes = [](const Expressions &keys) {
        std::string result = "[";
        for (size_t i = 0; i < keys.size(); ++i) { if (i) result += ','; result += keys[i]->as_code(); }
        return result + ']';
    };
    return codes(left_keys_) + ',' + codes(right_keys_) + ',' + quote_json(type_->to_string()) + ',' + build_side_.to_string() + ',' +
        (condition_ ? "Some(" + (*condition_)->as_code() + ')' : "None") + ',' + left()->as_code() + ',' + right()->as_code() + ',' +
        (skew_ ? "true" : "false");
}
SparkPlan::JsonFields ShuffledHashJoinExec::json_fields() const {
    JsonFields fields{{"joinType", quote_json(type_->to_string())}, {"isSkewJoin", skew_ ? "true" : "false"}};
    fields.emplace_back("buildSide", quote_json(build_side_.to_string()));
    return fields;
}
SparkPlan::BatchRDDPtr ShuffledHashJoinExec::do_execute() const {
    auto backend = rdd_backend();
    // Source evaluates streamedPlan.execute before buildPlan.execute, including
    // failure order. Logical left/right ports remain fixed in the native Task.
    BatchRDDPtr left_rdd, right_rdd;
    if (build_side() == c::BuildLeft) { right_rdd = right()->execute(); left_rdd = left()->execute(); }
    else { left_rdd = left()->execute(); right_rdd = right()->execute(); }
    auto result = backend->shuffled_hash_join(std::dynamic_pointer_cast<const ShuffledHashJoinExec>(self()),
        std::move(left_rdd), std::move(right_rdd));
    if (!result) throw std::logic_error("ShuffledHashJoin RDD backend returned null");
    return result;
}
c::SortOrder::Ordering ShuffledHashJoinExec::output_ordering() const {
    if (dynamic_cast<const c::FullOuter *>(type_.get()) ||
        (dynamic_cast<const c::LeftOuter *>(type_.get()) && build_side_ == c::BuildLeft) ||
        (dynamic_cast<const c::RightOuter *>(type_.get()) && build_side_ == c::BuildRight)) return {};
    return HashJoin<ShuffledJoin>::output_ordering();
}
} // namespace cspark::execution::joins
