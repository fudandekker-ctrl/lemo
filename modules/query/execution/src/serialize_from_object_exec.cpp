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

// Spark 4.0.1 SerializeFromObjectExec, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/serialize_from_object_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include <typeinfo>
namespace lemo::execution {
SerializeFromObjectExec::GCArgs SerializeFromObjectExec::prepare(PlanningOwnerAccess &access, Serializer serializer, Ptr child) {
    auto base = ObjectConsumerExec::prepare_base(access, child);
    StoredSerializer stored;
    for (auto expression : serializer) {
        if (!expression) throw std::invalid_argument("null SerializeFromObjectExec serializer");
        stored.push_back(access.member(expression));
    }
    return {std::move(base), Fields(std::make_tuple(std::move(stored)))};
}
SparkPlan::Attributes SerializeFromObjectExec::output() const {
    Attributes result;
    for (auto expression : serializer()) result.push_back(expression->to_attribute());
    return result;
}
CodegenSupport::Ptr SerializeFromObjectExec::child_codegen() const {
    auto access = catalyst::CurrentAccess::get();
    auto role = access.cast<const CodegenSupport>(child());
    if (!role) throw std::bad_cast();
    return role;
}
CodegenSupport::InputRDDs SerializeFromObjectExec::input_rdds() const { return child_codegen()->input_rdds(); }
std::string SerializeFromObjectExec::do_produce(Context &context) const {
    auto access = catalyst::CurrentAccess::get();
    return child_codegen()->produce(context, access.cast<const CodegenSupport>(self()));
}
SparkPlan::Expressions SerializeFromObjectExec::expression_arguments() const { return catalyst::collect_expression_arguments(serializer()); }
SparkPlan::Ptr SerializeFromObjectExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("SerializeFromObjectExec requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<SerializeFromObjectExec>::make(access, serializer(), children[0]);
}
SparkPlan::Ptr SerializeFromObjectExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto replaced = rewrite.rewrite(serializer()); rewrite.require_consumed();
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<SerializeFromObjectExec>::make(access, std::move(replaced), child());
}
bool SerializeFromObjectExec::same_parameters(const SparkPlan &other) const {
    const auto ours = serializer(), theirs = static_cast<const SerializeFromObjectExec &>(other).serializer();
    if (ours.size() != theirs.size()) return false;
    for (size_t i = 0; i < ours.size(); ++i) if (!ours[i]->fast_equals(*theirs[i])) return false;
    return true;
}
size_t SerializeFromObjectExec::parameter_hash() const {
    const auto values = serializer(); size_t hash = values.size();
    for (auto value : values) hash = hash * 31U + value->hash_code();
    return hash;
}
PlanningRDD::Ptr SerializeFromObjectExec::do_execute() const {
    throw std::logic_error("SerializeFromObjectExec execution is not implemented (definition-only translation)");
}
std::string SerializeFromObjectExec::do_consume(Context &, const ExprCodes &, ExprCode) const {
    throw std::logic_error("SerializeFromObjectExec doConsume is not implemented (definition-only translation)");
}
} // namespace lemo::execution
