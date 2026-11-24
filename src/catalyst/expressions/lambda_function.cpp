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
#include "cspark/catalyst/expressions/lambda_function.hpp"
#include "cspark/catalyst/expressions/attribute_set.hpp"
#include <atomic>

namespace cspark::catalyst {
namespace {
std::string lambda_name(const std::vector<std::string> &parts) {
    std::string result;
    for (size_t i = 0; i < parts.size(); ++i) {
        if (i) result += '.';
        result += parts[i].find('.') == std::string::npos ? parts[i] : "`" + parts[i] + "`";
    }
    return result;
}
[[noreturn]] void unresolved_lambda(const char *field) { throw std::logic_error(std::string("unresolved lambda variable: ") + field); }
}
UnresolvedNamedLambdaVariable::Prepared UnresolvedNamedLambdaVariable::prepare(PlanningOwnerAccess &access, std::vector<std::string> parts) {
    auto origin = capture_origin();
    auto children = LeafLike<NamedExpression>::prepare_children(access, Children{});
    auto name = lambda_name(parts);
    return {{std::move(origin), std::move(children), Fields(std::make_tuple(std::move(parts), std::move(name)))}};
}
UnresolvedNamedLambdaVariable::UnresolvedNamedLambdaVariable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafLike(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
ExprId UnresolvedNamedLambdaVariable::expr_id() const { unresolved_lambda("exprId"); }
duckdb::LogicalType UnresolvedNamedLambdaVariable::data_type() const { unresolved_lambda("dataType"); }
bool UnresolvedNamedLambdaVariable::nullable() const { unresolved_lambda("nullable"); }
const std::vector<std::string> &UnresolvedNamedLambdaVariable::qualifier() const { unresolved_lambda("qualifier"); }
AttributePtr UnresolvedNamedLambdaVariable::to_attribute() const { unresolved_lambda("toAttribute"); }
NamedExpressionPtr UnresolvedNamedLambdaVariable::new_instance() const { unresolved_lambda("newInstance"); }
bool UnresolvedNamedLambdaVariable::same_parameters(const Expression &other) const { return name_parts() == static_cast<const UnresolvedNamedLambdaVariable &>(other).name_parts(); }
size_t UnresolvedNamedLambdaVariable::parameter_hash() const {
    size_t hash = 0;
    for (const auto &part : name_parts()) hash ^= std::hash<std::string>{}(part) + (hash << 6) + (hash >> 2);
    return hash;
}
Expression::Ptr UnresolvedNamedLambdaVariable::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (!children.empty()) throw std::invalid_argument("unresolved lambda variable child arity");
    return NodeFactory<UnresolvedNamedLambdaVariable>::make(access, name_parts());
}
std::string UnresolvedNamedLambdaVariable::fresh_var_name(const std::string &name) {
    static std::atomic<uint32_t> next{0};
    const uint32_t value = next.fetch_add(1);
    const int64_t signed_value = value <= 0x7fffffffU ? int64_t(value) : int64_t(value) - 0x100000000LL;
    return name + "_" + std::to_string(signed_value);
}
std::string UnresolvedNamedLambdaVariable::code_arguments() const {
    std::string result = "[";
    for (size_t i = 0; i < name_parts().size(); ++i) { if (i) result += ','; result += quote_json(name_parts()[i]); }
    return result + ']';
}
UnresolvedNamedLambdaVariable::JsonFields UnresolvedNamedLambdaVariable::json_fields() const { return {{"nameParts", code_arguments()}}; }
NamedLambdaVariable::Prepared NamedLambdaVariable::prepare(PlanningOwnerAccess &access, std::string name,
    duckdb::LogicalType type, bool nullable, ExprId id, std::optional<Identity> identity, TypeAnnotationsPtr annotations) {
    auto origin = capture_origin();
    auto children = LeafLike<NamedExpression>::prepare_children(access, Children{});
    Identity value = identity ? *identity : NodeFactory<LambdaVariableIdentity>::make(access);
    validate_type_annotations(type, annotations);
    auto stored_identity = value ? access.member(value) : cppgc::Member<const LambdaVariableIdentity>();
    return {{std::move(origin), std::move(children), Fields(std::make_tuple(std::move(name), qualify_native(std::move(type)),
        nullable, id, stored_identity, qualify_native(std::move(annotations)), std::vector<std::string>{}))}};
}
NamedLambdaVariable::NamedLambdaVariable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafLike(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
AttributePtr NamedLambdaVariable::to_attribute() const {
    auto access = execution::CurrentAccess::get();
    return NodeFactory<AttributeReference>::make(access, name(), data_type(), nullable(), Metadata{}, expr_id(), std::vector<std::string>{}, type_annotations());
}
AttributeSet NamedLambdaVariable::references() const { return AttributeSet(to_attribute()); }
NamedExpressionPtr NamedLambdaVariable::new_instance() const {
    auto access = execution::CurrentAccess::get();
    return NodeFactory<NamedLambdaVariable>::make(access, name(), data_type(), nullable(), ExprId::new_expr_id(), NodeFactory<LambdaVariableIdentity>::make(access), type_annotations());
}
bool NamedLambdaVariable::same_parameters(const Expression &e) const {
    const auto &other = static_cast<const NamedLambdaVariable &>(e);
    return name() == other.name() && data_type().EqualsIncludingCollation(other.data_type()) && nullable() == other.nullable() &&
        expr_id() == other.expr_id() && value_identity() == other.value_identity() && same_type_annotations(type_annotations(), other.type_annotations());
}
size_t NamedLambdaVariable::parameter_hash() const {
    return std::hash<std::string>{}(name()) ^ data_type().Hash() ^ size_t(nullable()) ^ expr_id().hash_code() ^
        std::hash<const void *>{}((value_identity() ? value_identity().operator->() : nullptr)) ^ type_annotations_hash(type_annotations());
}
Expression::Ptr NamedLambdaVariable::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (!children.empty()) throw std::invalid_argument("named lambda variable child arity");
    return NodeFactory<NamedLambdaVariable>::make(access, name(), data_type(), nullable(), expr_id(), value_identity(), type_annotations());
}
std::string NamedLambdaVariable::simple_string(size_t) const { return "lambda " + name() + "#" + std::to_string(expr_id().id) + ": " + data_type().ToString(); }
std::string NamedLambdaVariable::code_arguments() const { return quote_json(name()) + ", " + data_type().ToString() + ", " + std::to_string(expr_id().id); }
NamedLambdaVariable::JsonFields NamedLambdaVariable::json_fields() const {
    return {{"name", quote_json(name())}, {"dataType", quote_json(data_type().ToString())}, {"nullable", nullable() ? "true" : "false"},
        {"exprId", std::to_string(expr_id().id)}, {"valueIdentityDefined", value_identity() ? "true" : "false"}};
}
LambdaFunction::Prepared LambdaFunction::prepare(PlanningOwnerAccess &access, Ptr function, Arguments arguments, bool hidden) {
    auto origin = capture_origin();
    Children all{std::move(function)};
    all.insert(all.end(), arguments.begin(), arguments.end());
    for (const auto &child : all) if (!child) throw std::invalid_argument("null lambda expression");
    std::vector<cppgc::Member<const NamedExpression>> stored_arguments;
    std::vector<cppgc::Member<const Expression>> stored_children;
    stored_arguments.reserve(arguments.size()); stored_children.reserve(all.size());
    for (const auto &argument : arguments) stored_arguments.push_back(access.member(argument));
    for (const auto &child : all) stored_children.push_back(access.member(child));
    return {{std::move(origin), Fields(std::make_tuple(std::move(stored_arguments), hidden, std::move(stored_children)))}};
}
LambdaFunction::LambdaFunction(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Expression(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
bool LambdaFunction::bound() const {
    return std::all_of(arguments().begin(), arguments().end(), [](const auto &argument) { return argument->resolved(); });
}
AttributeSet LambdaFunction::references() const {
    if (!resolved()) return Expression::references();
    std::vector<AttributeSet> arguments;
    for (const auto &argument : this->arguments()) arguments.push_back(argument->references());
    return function()->references().difference(AttributeSet::from_attribute_sets(arguments));
}
bool LambdaFunction::same_parameters(const Expression &e) const { return hidden() == static_cast<const LambdaFunction &>(e).hidden(); }
Expression::Ptr LambdaFunction::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size() != this->children().size()) throw std::invalid_argument("lambda expression arity");
    Arguments arguments;
    for (size_t i = 1; i < children.size(); ++i) {
        auto named = access.cast<const NamedExpression>(children[i]);
        if (!named) throw std::invalid_argument("lambda argument requires NamedExpression");
        arguments.push_back(std::move(named));
    }
    return NodeFactory<LambdaFunction>::make(access, children[0], std::move(arguments), hidden());
}
PlanningBorrow<const LambdaFunction> LambdaFunction::identity() {
    auto access = execution::CurrentAccess::get();
    return access.host_service<LambdaFunction>("cspark.catalyst.LambdaFunction.identity", [](PlanningOwnerAccess &owner) {
        auto variable = NodeFactory<UnresolvedNamedLambdaVariable>::make(owner, std::vector<std::string>{"id"});
        return NodeFactory<LambdaFunction>::make(owner, variable, Arguments{variable});
    });
}
std::string LambdaFunction::arg_string(size_t fields) const { return function()->simple_string(fields) + ", arguments=" + std::to_string(arguments().size()) + (hidden() ? ", hidden" : ""); }
LambdaFunction::JsonFields LambdaFunction::json_fields() const { return {{"function", function()->to_json()}, {"hidden", hidden() ? "true" : "false"}, {"argumentsCount", std::to_string(arguments().size())}}; }
} // namespace cspark::catalyst
