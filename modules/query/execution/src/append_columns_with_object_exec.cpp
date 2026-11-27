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
// Spark 4.0.1 objects.scala AppendColumnsWithObjectExec, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/append_columns_with_object_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
namespace lemo::execution {
AppendColumnsWithObjectExec::GCArgs AppendColumnsWithObjectExec::prepare(PlanningOwnerAccess &access, AnyFunction1::Ptr func,
        Serializer input_serializer, Serializer new_columns_serializer, Ptr child) {
    auto base = ObjectConsumerExec::prepare_base(access, child);
    if (!func) throw std::invalid_argument("AppendColumnsWithObjectExec requires its function");
    const auto store = [&](const Serializer &values) {
        StoredSerializer stored;
        for (auto expression : values) {
            if (!expression) throw std::invalid_argument("null AppendColumnsWithObjectExec serializer");
            stored.push_back(access.member(expression));
        }
        return stored;
    };
    auto input = store(input_serializer);
    auto added = store(new_columns_serializer);
    return {std::move(base), Fields(std::make_tuple(access.member(func), std::move(input), std::move(added)))};
}
SparkPlan::Attributes AppendColumnsWithObjectExec::output() const {
    Attributes result;
    for (auto expression : input_serializer()) result.push_back(expression->to_attribute());
    for (auto expression : new_columns_serializer()) result.push_back(expression->to_attribute());
    return result;
}
SparkPlan::Expressions AppendColumnsWithObjectExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(input_serializer(), new_columns_serializer());
}
SparkPlan::Ptr AppendColumnsWithObjectExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("AppendColumnsWithObjectExec requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<AppendColumnsWithObjectExec>::make(access, func(), input_serializer(), new_columns_serializer(), children[0]);
}
SparkPlan::Ptr AppendColumnsWithObjectExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto input = rewrite.rewrite(input_serializer());
    auto added = rewrite.rewrite(new_columns_serializer());
    rewrite.require_consumed();
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<AppendColumnsWithObjectExec>::make(access, func(), input, added, child());
}
bool AppendColumnsWithObjectExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const AppendColumnsWithObjectExec &>(other);
    if (!catalyst::CurrentAccess::get().same_identity(func(), plan.func())) return false;
    const auto equal = [](const Serializer &ours, const Serializer &theirs) {
        if (ours.size() != theirs.size()) return false;
        for (size_t index = 0; index < ours.size(); ++index) if (!ours[index]->fast_equals(*theirs[index])) return false;
        return true;
    };
    return equal(input_serializer(), plan.input_serializer()) && equal(new_columns_serializer(), plan.new_columns_serializer());
}
size_t AppendColumnsWithObjectExec::parameter_hash() const {
    size_t hash = catalyst::CurrentAccess::get().identity_hash(func());
    const auto append = [&](const Serializer &values) {
        hash = hash * 31U + values.size();
        for (auto expression : values) hash = hash * 31U + expression->hash_code();
    };
    append(input_serializer()); append(new_columns_serializer());
    return hash;
}
PlanningRDD::Ptr AppendColumnsWithObjectExec::do_execute() const {
    throw std::logic_error("AppendColumnsWithObjectExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution
