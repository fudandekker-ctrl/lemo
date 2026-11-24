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
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"

namespace cspark::catalyst {
namespace {
bool same_types(const std::vector<duckdb::LogicalType> &types) {
    return types.empty() || std::all_of(types.begin(), types.end(), [&](const auto &type) { return type.EqualsIncludingCollation(types[0]); });
}
TypeCheckResult different_types(const std::string &name, const std::vector<duckdb::LogicalType> &types) {
    std::string names = "[";
    for (size_t i = 0; i < types.size(); ++i) { if (i) names += ", "; names += types[i].ToString(); }
    return {TypeCheckResult::Kind::DataTypeMismatch, "DATA_DIFF_TYPES", {{"functionName", name}, {"dataType", names + ']'}}};
}
TypeCheckResult non_boolean(size_t index, const Expression::Ptr &condition) {
    // Type/SQL strings are diagnostics. No SQL is reparsed by the backend.
    const auto ordinal = index == 0 ? "first" : index == 1 ? "second" : index == 2 ? "third" : std::to_string(index + 1) + "th";
    return {TypeCheckResult::Kind::DataTypeMismatch, "UNEXPECTED_INPUT_TYPE",
        {{"paramIndex", ordinal}, {"requiredType", duckdb::LogicalType(duckdb::LogicalType::BOOLEAN).ToString()},
         {"inputSql", condition->sql()}, {"inputType", condition->data_type().ToString()}}};
}
Expression::Children flatten(const CaseWhen::Branches &branches, const Expression::Ptr &else_value) {
    Expression::Children children;
    for (const auto &branch : branches) {
        if (!branch.first || !branch.second) throw std::invalid_argument("null CaseWhen branch child");
        children.push_back(branch.first);
        children.push_back(branch.second);
    }
    if (else_value) children.push_back(else_value);
    return children;
}
template<class Children> std::string code_children(const Children &children) {
    std::string result = "[";
    for (size_t i = 0; i < children.size(); ++i) { if (i) result += ", "; result += children[i]->as_code(); }
    return result + ']';
}
}
TypeCheckResult If::check_input_data_types() const {
    if (predicate()->data_type() != duckdb::LogicalType::BOOLEAN) return non_boolean(0, predicate());
    const auto types = input_types_for_merging();
    return same_types(types) ? TypeCheckResult{} : different_types(pretty_name(), types);
}
std::string If::arg_string(size_t fields) const {
    return predicate()->simple_string(fields) + ", " + true_value()->simple_string(fields) + ", " + false_value()->simple_string(fields);
}
std::string If::code_arguments() const { return code_children(this->children()); }
AnyTreeNode::JsonFields If::json_fields() const {
    return {{"predicate", predicate()->to_json()}, {"trueValue", true_value()->to_json()}, {"falseValue", false_value()->to_json()}};
}
std::string If::sql() const { return "(IF(" + predicate()->sql() + ", " + true_value()->sql() + ", " + false_value()->sql() + "))"; }
CaseWhen::Prepared CaseWhen::prepare(execution::PlanningOwnerAccess &access, Branches branches, Ptr fallback) {
    auto origin = capture_origin();
    Children pins = flatten(branches, fallback);
    std::vector<StoredBranch> stored_branches;
    stored_branches.reserve(branches.size());
    for (const auto &branch : branches)
        stored_branches.emplace_back(access.member(branch.first), access.member(branch.second));
    std::vector<cppgc::Member<const Expression>> children;
    children.reserve(pins.size());
    for (const auto &child : pins) children.push_back(access.member(child));
    auto otherwise = fallback ? access.member(fallback) : cppgc::Member<const Expression>();
    Fields fields(std::make_tuple(std::move(stored_branches), otherwise, std::move(children)));
    return {{std::move(origin), std::move(fields)}, std::move(pins)};
}
CaseWhen::CaseWhen(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : ComplexTypeMergingExpression(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
CaseWhen::Branches CaseWhen::branches() const {
    auto access = execution::CurrentAccess::get();
    Branches result;
    result.reserve(fields_.get<0>().size());
    for (const auto &branch : fields_.get<0>()) result.emplace_back(access.local(branch.first), access.local(branch.second));
    return result;
}
std::vector<duckdb::LogicalType> CaseWhen::compute_input_types_for_merging() const {
    std::vector<duckdb::LogicalType> types;
    for (const auto &branch : this->branches()) types.push_back(branch.second->data_type());
    if (this->else_value()) types.push_back(this->else_value()->data_type());
    return types;
}
bool CaseWhen::nullable() const {
    bool nullable = false;
    for (const auto &branch : this->branches()) {
        nullable |= branch.second->nullable();
        if (branch.first->fast_equals(*Literal::true_literal())) return nullable;
    }
    return nullable || !this->else_value() || this->else_value()->nullable();
}
TypeCheckResult CaseWhen::check_input_data_types() const {
    const auto types = input_types_for_merging();
    if (!same_types(types)) return different_types(pretty_name(), types);
    for (size_t i = 0; i < this->branches().size(); ++i) {
        if (this->branches()[i].first->data_type() != duckdb::LogicalType::BOOLEAN) return non_boolean(i, this->branches()[i].first);
    }
    return {};
}
Expression::Ptr CaseWhen::copy_with_children(Children children) const {
        auto access = execution::CurrentAccess::get();
    Branches branches;
    for (size_t i = 0; i + 1 < children.size(); i += 2) branches.emplace_back(children[i], children[i + 1]);
    // The upstream even-arity copy retains the existing elseValue. Normal tree
    // replacement preserves arity; the always-evaluated-input method also uses
    // this internal copy and may change the prefix length.
    return NodeFactory<CaseWhen>::make(access, std::move(branches), children.size() % 2 ? children.back() : this->else_value());
}
Expression::Ptr CaseWhen::with_new_always_evaluated_inputs(Children inputs) const {
    if (!this->children().empty()) inputs.insert(inputs.end(), std::next(this->children().begin()), this->children().end());
    return copy_with_children(std::move(inputs));
}
std::vector<Expression::Children> CaseWhen::branch_groups() const {
    Children conditions, values;
    if (this->branches().size() > 1) for (const auto &branch : this->branches()) conditions.push_back(branch.first);
    if (this->else_value()) {
        for (const auto &branch : this->branches()) values.push_back(branch.second);
        values.push_back(this->else_value());
    }
    return {conditions, values};
}
execution::PlanningBorrow<const CaseWhen> CaseWhen::create_from_parser(Children inputs) {
        auto access = execution::CurrentAccess::get();
    Branches branches;
    for (size_t i = 0; i + 1 < inputs.size(); i += 2) branches.emplace_back(inputs[i], inputs[i + 1]);
    return NodeFactory<CaseWhen>::make(access, std::move(branches), inputs.size() % 2 ? inputs.back() : Expression::Ptr{});
}
std::string CaseWhen::arg_string(size_t fields) const {
    std::string result;
    for (const auto &branch : this->branches()) result += " WHEN " + branch.first->simple_string(fields) + " THEN " + branch.second->simple_string(fields);
    if (this->else_value()) result += " ELSE " + this->else_value()->simple_string(fields);
    return result + " END";
}
std::string CaseWhen::code_arguments() const { return code_children(this->children()); }
AnyTreeNode::JsonFields CaseWhen::json_fields() const {
    std::string branches = "[";
    for (size_t i = 0; i < this->branches().size(); ++i) {
        if (i) branches += ',';
        branches += '[' + this->branches()[i].first->to_json() + ',' + this->branches()[i].second->to_json() + ']';
    }
    return {{"branches", branches + ']'}, {"elseValue", this->else_value() ? this->else_value()->to_json() : "null"}};
}
std::string CaseWhen::sql() const {
    std::string result = "CASE";
    for (const auto &branch : this->branches()) result += " WHEN " + branch.first->sql() + " THEN " + branch.second->sql();
    if (this->else_value()) result += " ELSE " + this->else_value()->sql();
    return result + " END";
}
execution::PlanningBorrow<const CaseWhen> CaseKeyWhen::apply(const Expression::Ptr &key, const Expression::Children &branches,
    const EqualityFactory &equality) {
    auto access = execution::CurrentAccess::get();
    if (!key) throw std::invalid_argument("null CaseKeyWhen key");
    for (const auto &branch : branches) if (!branch) throw std::invalid_argument("null CaseKeyWhen branch");
    CaseWhen::Branches cases;
    for (size_t i = 0; i + 1 < branches.size(); i += 2) {
        if (!branches[i] || !branches[i + 1]) throw std::invalid_argument("null CaseKeyWhen branch");
        if (!equality) throw std::logic_error("CaseKeyWhen requires native equality binding");
        auto condition = equality(key, branches[i]);
        if (!condition || condition->left() != key || condition->right() != branches[i] || !condition->binding_matches_input())
            throw std::logic_error("CaseKeyWhen received invalid native equality binding");
        cases.emplace_back(std::move(condition), branches[i + 1]);
    }
    return NodeFactory<CaseWhen>::make(access, std::move(cases), branches.size() % 2 ? branches.back() : Expression::Ptr{});
}
} // namespace cspark::catalyst
