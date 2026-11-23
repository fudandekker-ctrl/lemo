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
UnresolvedNamedLambdaVariable::UnresolvedNamedLambdaVariable(std::vector<std::string> parts)
    : LeafLike(Children{}), parts_(std::move(parts)), name_(lambda_name(parts_)) {}
ExprId UnresolvedNamedLambdaVariable::expr_id() const { unresolved_lambda("exprId"); }
duckdb::LogicalType UnresolvedNamedLambdaVariable::data_type() const { unresolved_lambda("dataType"); }
bool UnresolvedNamedLambdaVariable::nullable() const { unresolved_lambda("nullable"); }
const std::vector<std::string> &UnresolvedNamedLambdaVariable::qualifier() const { unresolved_lambda("qualifier"); }
AttributePtr UnresolvedNamedLambdaVariable::to_attribute() const { unresolved_lambda("toAttribute"); }
std::shared_ptr<const NamedExpression> UnresolvedNamedLambdaVariable::new_instance() const { unresolved_lambda("newInstance"); }
bool UnresolvedNamedLambdaVariable::same_parameters(const Expression &other) const { return parts_ == static_cast<const UnresolvedNamedLambdaVariable &>(other).parts_; }
size_t UnresolvedNamedLambdaVariable::parameter_hash() const {
    size_t hash = 0;
    for (const auto &part : parts_) hash ^= std::hash<std::string>{}(part) + (hash << 6) + (hash >> 2);
    return hash;
}
Expression::Ptr UnresolvedNamedLambdaVariable::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("unresolved lambda variable child arity");
    return std::make_shared<UnresolvedNamedLambdaVariable>(parts_);
}
std::string UnresolvedNamedLambdaVariable::fresh_var_name(const std::string &name) {
    static std::atomic<uint32_t> next{0};
    const uint32_t value = next.fetch_add(1);
    const int64_t signed_value = value <= 0x7fffffffU ? int64_t(value) : int64_t(value) - 0x100000000LL;
    return name + "_" + std::to_string(signed_value);
}
std::string UnresolvedNamedLambdaVariable::code_arguments() const {
    std::string result = "[";
    for (size_t i = 0; i < parts_.size(); ++i) { if (i) result += ','; result += quote_json(parts_[i]); }
    return result + ']';
}
UnresolvedNamedLambdaVariable::JsonFields UnresolvedNamedLambdaVariable::json_fields() const { return {{"nameParts", code_arguments()}}; }
NamedLambdaVariable::NamedLambdaVariable(std::string name, duckdb::LogicalType type, bool nullable, ExprId id,
    Identity identity, TypeAnnotationsPtr annotations)
    : LeafLike(Children{}), name_(std::move(name)), type_(std::move(type)), nullable_(nullable), id_(id),
      identity_(std::move(identity)), annotations_(std::move(annotations)) { validate_type_annotations(type_, annotations_); }
AttributePtr NamedLambdaVariable::to_attribute() const {
    return std::make_shared<AttributeReference>(name_, type_, nullable_, Metadata{}, id_, std::vector<std::string>{}, annotations_);
}
AttributeSet NamedLambdaVariable::references() const { return AttributeSet(to_attribute()); }
std::shared_ptr<const NamedExpression> NamedLambdaVariable::new_instance() const {
    return std::make_shared<NamedLambdaVariable>(name_, type_, nullable_, ExprId::new_expr_id(), std::make_shared<LambdaVariableIdentity>(), annotations_);
}
bool NamedLambdaVariable::same_parameters(const Expression &e) const {
    const auto &other = static_cast<const NamedLambdaVariable &>(e);
    return name_ == other.name_ && type_.EqualsIncludingCollation(other.type_) && nullable_ == other.nullable_ &&
        id_ == other.id_ && identity_ == other.identity_ && same_type_annotations(annotations_, other.annotations_);
}
size_t NamedLambdaVariable::parameter_hash() const {
    return std::hash<std::string>{}(name_) ^ type_.Hash() ^ size_t(nullable_) ^ id_.hash_code() ^
        std::hash<const void *>{}(identity_.get()) ^ type_annotations_hash(annotations_);
}
Expression::Ptr NamedLambdaVariable::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("named lambda variable child arity");
    return std::make_shared<NamedLambdaVariable>(name_, type_, nullable_, id_, identity_, annotations_);
}
std::string NamedLambdaVariable::simple_string(size_t) const { return "lambda " + name_ + "#" + std::to_string(id_.id) + ": " + type_.ToString(); }
std::string NamedLambdaVariable::code_arguments() const { return quote_json(name_) + ", " + type_.ToString() + ", " + std::to_string(id_.id); }
NamedLambdaVariable::JsonFields NamedLambdaVariable::json_fields() const {
    return {{"name", quote_json(name_)}, {"dataType", quote_json(type_.ToString())}, {"nullable", nullable_ ? "true" : "false"},
        {"exprId", std::to_string(id_.id)}, {"valueIdentityDefined", identity_ ? "true" : "false"}};
}
LambdaFunction::LambdaFunction(Ptr function, Arguments arguments, bool hidden)
    : arguments_(std::move(arguments)), hidden_(hidden), children_([&] {
        Children result{std::move(function)}; result.insert(result.end(), arguments_.begin(), arguments_.end()); return result;
    }()) { for (const auto &child : children_) if (!child) throw std::invalid_argument("null lambda expression"); }
bool LambdaFunction::bound() const {
    return std::all_of(arguments_.begin(), arguments_.end(), [](const auto &argument) { return argument->resolved(); });
}
AttributeSet LambdaFunction::references() const {
    if (!resolved()) return Expression::references();
    std::vector<AttributeSet> arguments;
    for (const auto &argument : arguments_) arguments.push_back(argument->references());
    return function()->references().difference(AttributeSet::from_attribute_sets(arguments));
}
bool LambdaFunction::same_parameters(const Expression &e) const { return hidden_ == static_cast<const LambdaFunction &>(e).hidden_; }
Expression::Ptr LambdaFunction::copy_with_children(Children children) const {
    if (children.size() != children_.size()) throw std::invalid_argument("lambda expression arity");
    Arguments arguments;
    for (size_t i = 1; i < children.size(); ++i) {
        auto named = std::dynamic_pointer_cast<const NamedExpression>(children[i]);
        if (!named) throw std::invalid_argument("lambda argument requires NamedExpression");
        arguments.push_back(std::move(named));
    }
    return std::make_shared<LambdaFunction>(children[0], std::move(arguments), hidden_);
}
const std::shared_ptr<const LambdaFunction> &LambdaFunction::identity() {
    static const auto result = [] {
        auto variable = std::make_shared<UnresolvedNamedLambdaVariable>(std::vector<std::string>{"id"});
        return std::make_shared<const LambdaFunction>(variable, Arguments{variable});
    }();
    return result;
}
std::string LambdaFunction::arg_string(size_t fields) const { return function()->simple_string(fields) + ", arguments=" + std::to_string(arguments_.size()) + (hidden_ ? ", hidden" : ""); }
LambdaFunction::JsonFields LambdaFunction::json_fields() const { return {{"function", function()->to_json()}, {"hidden", hidden_ ? "true" : "false"}, {"argumentsCount", std::to_string(arguments_.size())}}; }
} // namespace cspark::catalyst
