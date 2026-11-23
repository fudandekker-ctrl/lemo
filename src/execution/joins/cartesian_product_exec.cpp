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
#include "cspark/execution/joins/cartesian_product_exec.hpp"
#include "cspark/catalyst/plans/expression_fields.hpp"
namespace cspark::execution::joins {
CartesianProductExec::CartesianProductExec(Ptr left, Ptr right, std::optional<catalyst::Expression::Ptr> condition)
    : BaseJoinExec(std::move(left), std::move(right)), condition_(std::move(condition)) {
    if (condition_ && !*condition_) throw std::invalid_argument("CartesianProduct requires a non-null condition");
}
SparkPlan::Attributes CartesianProductExec::output() const {
    auto result = left()->output(); const auto right_output = right()->output();
    result.insert(result.end(), right_output.begin(), right_output.end()); return result;
}
SparkPlan::Expressions CartesianProductExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(condition_);
}
SparkPlan::Ptr CartesianProductExec::copy_with_children(Children children) const {
    if (children.size() != 2) throw std::invalid_argument("CartesianProduct requires two children");
    return std::make_shared<CartesianProductExec>(children[0], children[1], condition_);
}
SparkPlan::Ptr CartesianProductExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter r(expressions); auto condition = r.rewrite(condition_); r.require_consumed();
    return std::make_shared<CartesianProductExec>(left(), right(), condition);
}
bool CartesianProductExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const CartesianProductExec &>(plan);
    return bool(condition_) == bool(other.condition_) && (!condition_ || (*condition_)->fast_equals(**other.condition_));
}
size_t CartesianProductExec::parameter_hash() const { return condition_ ? (*condition_)->hash_code() : 0; }
std::string CartesianProductExec::arg_string(size_t fields) const { return condition_ ? (*condition_)->simple_string(fields) : ""; }
std::string CartesianProductExec::code_arguments() const {
    return left()->as_code() + ',' + right()->as_code() + ',' + (condition_ ? "Some(" + (*condition_)->as_code() + ')' : "None");
}
SparkPlan::BatchRDDPtr CartesianProductExec::do_execute() const {
    throw std::logic_error("CartesianProduct requires the Stage/Task Cartesian input-domain backend");
}
} // namespace cspark::execution::joins
