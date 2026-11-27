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
// C++ adaptation of Spark 4.0.1 objects.scala:49-101,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/objects.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include <typeinfo>
namespace lemo::execution {
namespace c = catalyst;
DeserializeToObjectExec::GCArgs DeserializeToObjectExec::prepare(PlanningOwnerAccess &access,
        c::Expression::Ptr expression, c::AttributePtr output, Ptr child) {
    if (!expression || !output) throw std::invalid_argument("DeserializeToObject requires expression and output attribute");
    return {UnaryExecNode::prepare_base(access, child), {access.member(expression), access.member(output)}};
}
SparkPlan::Ptr DeserializeToObjectExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("DeserializeToObject requires one child");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<DeserializeToObjectExec>::make(access, deserializer(), output_obj_attr(), children[0]);
}
SparkPlan::Ptr DeserializeToObjectExec::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != 2) throw std::invalid_argument("DeserializeToObject expression arity");
    auto access = c::CurrentAccess::get(); auto output = access.cast<const c::Attribute>(expressions[1]);
    if (!output) throw std::invalid_argument("DeserializeToObject requires output Attribute");
    return c::NodeFactory<DeserializeToObjectExec>::make(access, expressions[0], output, child());
}
bool DeserializeToObjectExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const DeserializeToObjectExec &>(plan);
    return deserializer()->fast_equals(*other.deserializer()) && output_obj_attr()->fast_equals(*other.output_obj_attr());
}
CodegenSupport::Ptr DeserializeToObjectExec::child_codegen() const {
    auto access = c::CurrentAccess::get();
    auto role = access.cast<const CodegenSupport>(child());
    if (!role) throw std::bad_cast();
    return role;
}
CodegenSupport::InputRDDs DeserializeToObjectExec::input_rdds() const { return child_codegen()->input_rdds(); }
std::string DeserializeToObjectExec::do_produce(Context &context) const {
    auto access = c::CurrentAccess::get();
    return child_codegen()->produce(context, access.cast<const CodegenSupport>(self()));
}
std::string DeserializeToObjectExec::do_consume(Context &, const ExprCodes &, ExprCode) const {
    throw std::logic_error("DeserializeToObjectExec doConsume is not implemented (definition-only translation)");
}
PlanningRDD::Ptr DeserializeToObjectExec::do_execute() const {
    auto backend = rdd_backend();
    auto result = backend->deserialize_to_object(local_self<DeserializeToObjectExec>(), child()->execute());
    if (!result) throw std::logic_error("DeserializeToObject native backend returned no RDD");
    return result;
}
} // namespace lemo::execution
