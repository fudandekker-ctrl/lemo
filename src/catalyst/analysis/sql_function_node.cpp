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
#include "cspark/catalyst/analysis/sql_function_node.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
namespace cspark::catalyst {
SQLFunctionNode::GCArgs SQLFunctionNode::prepare(PlanningOwnerAccess &access,
        std::shared_ptr<const SQLFunction> function, Ptr child) {
    Children raw_children{child};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (!function) throw std::invalid_argument("SQL function descriptor is missing");
    if (child->tree_pattern_bits().contains_pattern(TreePattern::FUNCTION_TABLE_RELATION_ARGUMENT_EXPRESSION))
        throw QueryCompilationErrors::table_valued_arguments_not_yet_implemented_for_sql_functions(
            "call", FunctionIdentifier(function->name().func_name).quoted_string());
    auto stored_function = qualify_native(PlanningSQLFunctionValue(*function));
    return {std::move(origin), std::move(children), {std::move(stored_function)}};
}
SQLFunctionNode::GCArgs SQLFunctionNode::prepare(PlanningOwnerAccess &access,
        PlanningSQLFunctionValue function, Ptr child) {
    Children raw_children{child};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (!function.function()) throw std::invalid_argument("SQL function descriptor is missing");
    if (child->tree_pattern_bits().contains_pattern(TreePattern::FUNCTION_TABLE_RELATION_ARGUMENT_EXPRESSION))
        throw QueryCompilationErrors::table_valued_arguments_not_yet_implemented_for_sql_functions(
            "call", FunctionIdentifier(function.function()->name().func_name).quoted_string());
    auto stored_function = qualify_native(std::move(function));
    return {std::move(origin), std::move(children), {std::move(stored_function)}};
}
SQLFunctionNode::SQLFunctionNode(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Ptr SQLFunctionNode::copy_with_expressions(Expressions e) const {
    if (!e.empty()) throw std::invalid_argument("SQLFunctionNode has no expressions");
    auto access = CurrentAccess::get();
    return NodeFactory<SQLFunctionNode>::make(access, fields_.get<0>().get(), child());
}
LogicalPlan::Ptr SQLFunctionNode::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    return NodeFactory<SQLFunctionNode>::make(access, fields_.get<0>().get(), children.at(0));
}
SQLTableFunction::GCArgs SQLTableFunction::prepare(PlanningOwnerAccess &access, std::string name,
        std::shared_ptr<const SQLFunction> function, Expressions inputs, Attributes output) {
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
    if (!function) throw std::invalid_argument("SQL table function descriptor is missing");
    for (const auto &e : inputs) {
        if (!e) throw std::invalid_argument("null SQL table function input");
        if (e->tree_pattern_bits().contains_pattern(TreePattern::FUNCTION_TABLE_RELATION_ARGUMENT_EXPRESSION))
            throw QueryCompilationErrors::table_valued_arguments_not_yet_implemented_for_sql_functions(
                "call", FunctionIdentifier(name).quoted_string());
    }
    for (const auto &a : output) if (!a) throw std::invalid_argument("null SQL table function output");
    auto stored_function = qualify_native(PlanningSQLFunctionValue(*function));
    StoredInputs stored_inputs;
    stored_inputs.reserve(inputs.size());
    for (const auto &e : inputs) stored_inputs.push_back(access.member(e));
    StoredOutput stored_output;
    stored_output.reserve(output.size());
    for (const auto &a : output) stored_output.push_back(access.member(a));
    return {std::move(origin), std::move(children),
        {std::move(name), std::move(stored_function), std::move(stored_inputs), std::move(stored_output)}};
}
SQLTableFunction::GCArgs SQLTableFunction::prepare(PlanningOwnerAccess &access, std::string name,
        PlanningSQLFunctionValue function, Expressions inputs, Attributes output) {
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
    if (!function.function()) throw std::invalid_argument("SQL table function descriptor is missing");
    for (const auto &e : inputs) {
        if (!e) throw std::invalid_argument("null SQL table function input");
        if (e->tree_pattern_bits().contains_pattern(TreePattern::FUNCTION_TABLE_RELATION_ARGUMENT_EXPRESSION))
            throw QueryCompilationErrors::table_valued_arguments_not_yet_implemented_for_sql_functions(
                "call", FunctionIdentifier(name).quoted_string());
    }
    for (const auto &a : output) if (!a) throw std::invalid_argument("null SQL table function output");
    auto stored_function = qualify_native(std::move(function));
    StoredInputs stored_inputs;
    stored_inputs.reserve(inputs.size());
    for (const auto &e : inputs) stored_inputs.push_back(access.member(e));
    StoredOutput stored_output;
    stored_output.reserve(output.size());
    for (const auto &a : output) stored_output.push_back(access.member(a));
    return {std::move(origin), std::move(children),
        {std::move(name), std::move(stored_function), std::move(stored_inputs), std::move(stored_output)}};
}
SQLTableFunction::SQLTableFunction(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Expressions SQLTableFunction::inputs() const {
    auto access = CurrentAccess::get();
    Expressions result;
    result.reserve(fields_.get<2>().size());
    for (const auto &e : fields_.get<2>()) result.push_back(access.local(e));
    return result;
}
LogicalPlan::Attributes SQLTableFunction::output() const {
    auto access = CurrentAccess::get();
    Attributes result;
    result.reserve(fields_.get<3>().size());
    for (const auto &a : fields_.get<3>()) result.push_back(access.local(a));
    return result;
}
LogicalPlan::Expressions SQLTableFunction::expression_arguments() const {
    auto result = inputs();
    const auto attributes = output();
    result.insert(result.end(), attributes.begin(), attributes.end());
    return result;
}
LogicalPlan::Ptr SQLTableFunction::copy_with_expressions(Expressions expressions) const {
    const auto input_count = fields_.get<2>().size();
    if (expressions.size()!=input_count+fields_.get<3>().size())
        throw std::invalid_argument("SQL table function expression arity");
    Expressions inputs(expressions.begin(), expressions.begin()+input_count);
    Attributes output;
    auto access = CurrentAccess::get();
    for (size_t i=input_count; i<expressions.size(); ++i) {
        auto attribute = access.cast<const Attribute>(expressions[i]);
        if (!attribute) throw std::invalid_argument("SQL table function output requires Attribute");
        output.push_back(std::move(attribute));
    }
    return NodeFactory<SQLTableFunction>::make(access, name(), fields_.get<1>().get(), std::move(inputs), std::move(output));
}
LogicalPlan::Ptr SQLTableFunction::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("SQLTableFunction is a leaf");
    auto access = CurrentAccess::get();
    return NodeFactory<SQLTableFunction>::make(access, name(), fields_.get<1>().get(), inputs(), output());
}
bool SQLTableFunction::same_parameters(const LogicalPlan &p) const {
    const auto &other = static_cast<const SQLTableFunction &>(p);
    const auto own_inputs = inputs(), other_inputs = other.inputs();
    const auto own_output = output(), other_output = other.output();
    if (name()!=other.name() || !(*function()==*other.function()) ||
            own_inputs.size()!=other_inputs.size() || own_output.size()!=other_output.size()) return false;
    for (size_t i=0; i<own_inputs.size(); ++i)
        if (!own_inputs[i]->fast_equals(*other_inputs[i])) return false;
    for (size_t i=0; i<own_output.size(); ++i)
        if (!own_output[i]->fast_equals(*other_output[i])) return false;
    return true;
}
size_t SQLTableFunction::parameter_hash() const {
    size_t hash = function()->hash_code() ^ std::hash<std::string>{}(name());
    for (const auto &e : expression_arguments()) hash ^= e->hash_code() + (hash<<6) + (hash>>2);
    return hash;
}
} // namespace cspark::catalyst
