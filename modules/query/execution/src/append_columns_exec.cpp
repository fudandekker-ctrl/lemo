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
// Spark 4.0.1 objects.scala AppendColumnsExec, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/append_columns_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
namespace lemo::execution {
AppendColumnsExec::GCArgs AppendColumnsExec::prepare(PlanningOwnerAccess &access, AnyFunction1::Ptr func,
        catalyst::Expression::Ptr deserializer, Serializer serializer, Ptr child) {
    auto base = prepare_base(access, child);
    if (!func || !deserializer) throw std::invalid_argument("AppendColumnsExec requires its function and deserializer");
    StoredSerializer stored;
    for (auto expression : serializer) {
        if (!expression) throw std::invalid_argument("null AppendColumnsExec serializer");
        stored.push_back(access.member(expression));
    }
    return {std::move(base), Fields(std::make_tuple(access.member(func), access.member(deserializer), std::move(stored)))};
}
SparkPlan::Attributes AppendColumnsExec::output() const {
    auto result = child()->output();
    for (auto expression : serializer()) result.push_back(expression->to_attribute());
    return result;
}
SparkPlan::Expressions AppendColumnsExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(deserializer(), serializer());
}
SparkPlan::Ptr AppendColumnsExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("AppendColumnsExec requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<AppendColumnsExec>::make(access, func(), deserializer(), serializer(), children[0]);
}
SparkPlan::Ptr AppendColumnsExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto input = rewrite.rewrite(deserializer());
    auto output = rewrite.rewrite(serializer());
    rewrite.require_consumed();
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<AppendColumnsExec>::make(access, func(), input, output, child());
}
bool AppendColumnsExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const AppendColumnsExec &>(other);
    auto access = catalyst::CurrentAccess::get();
    if (!access.same_identity(func(), plan.func()) || !deserializer()->fast_equals(*plan.deserializer())) return false;
    const auto ours = serializer(), theirs = plan.serializer();
    if (ours.size() != theirs.size()) return false;
    for (size_t index = 0; index < ours.size(); ++index) if (!ours[index]->fast_equals(*theirs[index])) return false;
    return true;
}
size_t AppendColumnsExec::parameter_hash() const {
    size_t hash = catalyst::CurrentAccess::get().identity_hash(func());
    hash = hash * 31U + deserializer()->hash_code();
    const auto values = serializer(); hash = hash * 31U + values.size();
    for (auto expression : values) hash = hash * 31U + expression->hash_code();
    return hash;
}
PlanningRDD::Ptr AppendColumnsExec::do_execute() const {
    throw std::logic_error("AppendColumnsExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution
