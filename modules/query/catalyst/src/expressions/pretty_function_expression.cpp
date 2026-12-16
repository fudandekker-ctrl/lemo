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
// Display adaptation of Spark 4.0.1 PrettyPythonUDF, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/catalyst/expressions/pretty_function_expression.hpp"
namespace lemo::catalyst {
namespace {
std::vector<cppgc::Member<const Expression>> store_display_children(
        PlanningOwnerAccess &access, const Expression::Children &children) {
    std::vector<cppgc::Member<const Expression>> stored;
    for (auto child : children) {
        if (!child) throw std::invalid_argument("null function display argument");
        stored.push_back(access.member(child));
    }
    return stored;
}
}
PrettyFunctionExpression::GCArgs PrettyFunctionExpression::prepare(PlanningOwnerAccess &access, std::string name, AnnotatedType type, Children children) {
    return {capture_origin(), Fields(std::make_tuple(std::move(name), qualify_native(std::move(type)), store_display_children(access, children)))};
}
std::string PrettyFunctionExpression::simple_string(int32_t) const {
    std::string result = name() + '(';
    const auto arguments = children();
    for (size_t i = 0; i < arguments.size(); ++i) {
        if (i) result += ", ";
        result += arguments[i]->simple_string();
    }
    return result + ')';
}
Expression::Ptr PrettyFunctionExpression::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    return NodeFactory<PrettyFunctionExpression>::make(access, name(), result_type(), std::move(children));
}
bool PrettyFunctionExpression::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const PrettyFunctionExpression &>(expression);
    return name() == other.name() && result_type() == other.result_type();
}
size_t PrettyFunctionExpression::parameter_hash() const { return std::hash<std::string>{}(name()) ^ data_type().Hash() ^ type_annotations_hash(type_annotations()); }
} // namespace lemo::catalyst
