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
#include "lemo/execution/joins/cartesian_product_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
namespace lemo::execution::joins {
namespace c = catalyst;
CartesianProductExec::Prepared CartesianProductExec::prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, std::optional<c::Expression::Ptr> condition) {
    if (condition && !*condition) throw std::invalid_argument("CartesianProduct requires a non-null condition");
    auto type = c::NodeFactory<c::Inner>::make(access);
    StoredCondition stored;
    if (condition) stored = access.member(*condition);
    return {{prepare_base(access, std::move(left), std::move(right)),
        {access.member(type), std::move(stored)}}};
}
CartesianProductExec::CartesianProductExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : BaseJoinExec(access, std::move(args.base)), fields_(std::move(args.fields)) {}

SparkPlan::Attributes CartesianProductExec::output() const {
    auto result = left()->output(); const auto right_output = right()->output();
    result.insert(result.end(), right_output.begin(), right_output.end()); return result;
}
SparkPlan::Expressions CartesianProductExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(condition());
}
SparkPlan::Ptr CartesianProductExec::copy_with_children(Children children) const {
    auto access = c::CurrentAccess::get();
    if (children.size() != 2) throw std::invalid_argument("CartesianProduct requires two children");
    return c::NodeFactory<CartesianProductExec>::make(access, children[0], children[1], condition());
}
SparkPlan::Ptr CartesianProductExec::copy_with_expressions(Expressions expressions) const {
    auto access = c::CurrentAccess::get();
    catalyst::ExpressionFieldRewriter r(expressions); auto condition = r.rewrite(this->condition()); r.require_consumed();
    return c::NodeFactory<CartesianProductExec>::make(access, left(), right(), condition);
}
bool CartesianProductExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const CartesianProductExec &>(plan);
    return bool(condition()) == bool(other.condition()) && (!condition() || (*condition())->fast_equals(**other.condition()));
}
size_t CartesianProductExec::parameter_hash() const { return condition() ? (*condition())->hash_code() : 0; }
std::string CartesianProductExec::arg_string(int32_t fields) const { return condition() ? (*condition())->simple_string(fields) : ""; }
std::string CartesianProductExec::code_arguments() const {
    return left()->as_code() + ',' + right()->as_code() + ',' + (condition() ? "Some(" + (*condition())->as_code() + ')' : "None");
}
PlanningRDD::Ptr CartesianProductExec::do_execute() const {
    auto left_input = left()->execute();
    auto right_input = right()->execute();
    auto result = rdd_backend()->cartesian_product(c::CurrentAccess::get().cast<const CartesianProductExec>(self()),
        std::move(left_input), std::move(right_input));
    if (!result) throw std::logic_error("CartesianProduct backend returned null");
    return result;
}
} // namespace lemo::execution::joins
