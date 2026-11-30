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
#include "lemo/catalyst/expressions/python_udaf.hpp"
namespace lemo::catalyst {
namespace {
std::vector<cppgc::Member<const Expression>> store_children(PlanningOwnerAccess &access, const Expression::Children &children) {
    std::vector<cppgc::Member<const Expression>> stored;
    for (auto child : children) {
        if (!child) throw std::invalid_argument("null Python aggregate argument");
        stored.push_back(access.member(child));
    }
    return stored;
}
std::string render(const std::string &name, PlanningChildrenView<const Expression> children, const char *start) {
    std::string result = name + start;
    for (size_t i = 0; i < children.size(); ++i) { if (i) result += ", "; result += children[i]->simple_string(); }
    return result + ')';
}
}
duckdb::LogicalType UnevaluableAggregateFunc::agg_buffer_schema() const { throw std::logic_error("UnevaluableAggregateFunc.aggBufferSchema should not be called."); }
AggregateFunction::BufferAttributes UnevaluableAggregateFunc::agg_buffer_attributes() const { throw std::logic_error("UnevaluableAggregateFunc.aggBufferAttributes should not be called."); }
AggregateFunction::BufferAttributes UnevaluableAggregateFunc::input_agg_buffer_attributes() const { throw std::logic_error("UnevaluableAggregateFunc.inputAggBufferAttributes should not be called."); }
PythonUDAF::GCArgs PythonUDAF::prepare(PlanningOwnerAccess &access, std::string name, PlanningBorrow<const NativeFunctionDefinition> function,
        AnnotatedType type, Children children, bool deterministic, ExprId id) {
    return {capture_origin(), Fields(std::make_tuple(std::move(name), access.member(function), qualify_native(std::move(type)),
        store_children(access, children), deterministic, id))};
}
bool PythonUDAF::deterministic() const {
    if (!udf_deterministic()) return false;
    for (auto child : children()) if (!child->deterministic()) return false;
    return true;
}
std::string PythonUDAF::sql(bool distinct) const { return render(name(), children(), distinct ? "(DISTINCT " : "("); }
std::string PythonUDAF::to_agg_string(bool distinct) const {
    return render(name(), children(), distinct ? "(distinct " : "(") + '#' + std::to_string(result_id().id) +
        (resolved() && data_type().id() == duckdb::LogicalTypeId::BIGINT ? "L" : "");
}
std::string PythonUDAF::simple_string(int32_t) const { return to_agg_string(false); }
Expression::JsonFields PythonUDAF::json_fields() const {
    return {{"name", quote_json(name())}, {"dataType", quote_json(data_type().ToString())},
        {"udfDeterministic", udf_deterministic() ? "true" : "false"}, {"resultId", std::to_string(result_id().id)}};
}
Expression::Ptr PythonUDAF::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    return NodeFactory<PythonUDAF>::make(access, name(), function(), result_type(), std::move(children), udf_deterministic(), result_id());
}
Expression::Ptr PythonUDAF::compute_canonicalized() const {
    Children canonical;
    for (auto child : children()) canonical.push_back(child->canonicalized());
    auto access = CurrentAccess::get();
    return NodeFactory<PythonUDAF>::make(access, name(), function(), result_type(), std::move(canonical), udf_deterministic(), ExprId(-1));
}
bool PythonUDAF::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const PythonUDAF &>(expression);
    auto left = function(), right = other.function();
    return name() == other.name() && result_type() == other.result_type() && udf_deterministic() == other.udf_deterministic() &&
        result_id() == other.result_id() && ((!left && !right) || (left && right && left->equals(*right)));
}
size_t PythonUDAF::parameter_hash() const {
    auto fn = function();
    return std::hash<std::string>{}(name()) ^ data_type().Hash() ^ type_annotations_hash(type_annotations()) ^
        size_t(udf_deterministic()) ^ result_id().hash_code() ^ (fn ? fn->hash_code() : 0);
}
PrettyPythonUDF::GCArgs PrettyPythonUDF::prepare(PlanningOwnerAccess &access, std::string name, AnnotatedType type, Children children) {
    return {capture_origin(), Fields(std::make_tuple(std::move(name), qualify_native(std::move(type)), store_children(access, children)))};
}
std::string PrettyPythonUDF::sql(bool distinct) const { return render(name(), children(), distinct ? "(DISTINCT " : "("); }
std::string PrettyPythonUDF::to_agg_string(bool distinct) const { return render(name(), children(), distinct ? "(distinct " : "("); }
std::string PrettyPythonUDF::simple_string(int32_t) const { return to_agg_string(false); }
Expression::Ptr PrettyPythonUDF::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    return NodeFactory<PrettyPythonUDF>::make(access, name(), result_type(), std::move(children));
}
bool PrettyPythonUDF::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const PrettyPythonUDF &>(expression);
    return name() == other.name() && result_type() == other.result_type();
}
size_t PrettyPythonUDF::parameter_hash() const { return std::hash<std::string>{}(name()) ^ data_type().Hash() ^ type_annotations_hash(type_annotations()); }
} // namespace lemo::catalyst
