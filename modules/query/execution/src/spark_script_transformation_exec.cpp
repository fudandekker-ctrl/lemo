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

// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/spark_script_transformation_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
namespace lemo::execution {
SparkScriptTransformationExec::GCArgs SparkScriptTransformationExec::prepare(PlanningOwnerAccess &access,
        std::string script, Attributes output, Ptr child, ScriptTransformationIOSchema ioschema) {
    auto base = prepare_base(access, child);
    for (auto attribute : output) if (!attribute) throw std::invalid_argument("null script output attribute");
    return {std::move(base), Fields(std::make_tuple(std::move(script), catalyst::FieldCodec<Attributes>::store(access, output), catalyst::qualify_native(std::move(ioschema))))};
}
SparkPlan::Expressions SparkScriptTransformationExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(output());
}
SparkPlan::Ptr SparkScriptTransformationExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("SparkScriptTransformationExec requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<SparkScriptTransformationExec>::make(access, script(), output(), children[0], ioschema());
}
SparkPlan::Ptr SparkScriptTransformationExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto replaced = rewrite.rewrite(output());
    rewrite.require_consumed();
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<SparkScriptTransformationExec>::make(access, script(), std::move(replaced), child(), ioschema());
}
bool SparkScriptTransformationExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const SparkScriptTransformationExec &>(other);
    if (script() != plan.script() || ioschema() != plan.ioschema()) return false;
    const auto ours = output(), theirs = plan.output();
    if (ours.size() != theirs.size()) return false;
    for (size_t i = 0; i < ours.size(); ++i) if (!ours[i]->fast_equals(*theirs[i])) return false;
    return true;
}
size_t SparkScriptTransformationExec::parameter_hash() const {
    size_t hash = std::hash<std::string>{}(script());
    hash = hash * 31U + ioschema().hash_code();
    const auto attributes = output(); hash = hash * 31U + attributes.size();
    for (auto attribute : attributes) hash = hash * 31U + attribute->hash_code();
    return hash;
}
BaseScriptTransformationExec::Expressions BaseScriptTransformationExec::input_expressions_without_serde() const {
    throw std::logic_error("BaseScriptTransformationExec inputExpressionsWithoutSerde is not implemented (definition-only translation)");
}
BaseScriptTransformationExec::ProcessStreams BaseScriptTransformationExec::init_proc() const {
    throw std::logic_error("BaseScriptTransformationExec initProc is not implemented (definition-only translation)");
}
BaseScriptTransformationExec::RowIterator BaseScriptTransformationExec::create_output_iterator_without_serde(WriterThread, InputStream, Process, StderrBuffer) const {
    throw std::logic_error("BaseScriptTransformationExec createOutputIteratorWithoutSerde is not implemented (definition-only translation)");
}
void BaseScriptTransformationExec::check_failure_and_propagate(WriterThread, std::exception_ptr, Process, StderrBuffer) const {
    throw std::logic_error("BaseScriptTransformationExec checkFailureAndPropagate is not implemented (definition-only translation)");
}
PlanningRDD::Ptr BaseScriptTransformationExec::do_execute() const {
    throw std::logic_error("SparkScriptTransformationExec execution is not implemented (definition-only translation)");
}
BaseScriptTransformationExec::RowIterator SparkScriptTransformationExec::process_iterator(RowIterator, Configuration) const {
    throw std::logic_error("SparkScriptTransformationExec processIterator is not implemented (definition-only translation)");
}
} // namespace lemo::execution
