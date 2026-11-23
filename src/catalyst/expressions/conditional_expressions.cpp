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
std::string code_children(const Expression::Children &children) {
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
std::string If::code_arguments() const { return code_children(children()); }
AnyTreeNode::JsonFields If::json_fields() const {
    return {{"predicate", predicate()->to_json()}, {"trueValue", true_value()->to_json()}, {"falseValue", false_value()->to_json()}};
}
std::string If::sql() const { return "(IF(" + predicate()->sql() + ", " + true_value()->sql() + ", " + false_value()->sql() + "))"; }
CaseWhen::CaseWhen(Branches branches, Ptr else_value)
    : branches_(std::move(branches)), else_value_(std::move(else_value)), children_(flatten(branches_, else_value_)) {}
std::vector<duckdb::LogicalType> CaseWhen::compute_input_types_for_merging() const {
    std::vector<duckdb::LogicalType> types;
    for (const auto &branch : branches_) types.push_back(branch.second->data_type());
    if (else_value_) types.push_back(else_value_->data_type());
    return types;
}
bool CaseWhen::nullable() const {
    bool nullable = false;
    for (const auto &branch : branches_) {
        nullable |= branch.second->nullable();
        if (branch.first->fast_equals(*Literal::true_literal())) return nullable;
    }
    return nullable || !else_value_ || else_value_->nullable();
}
TypeCheckResult CaseWhen::check_input_data_types() const {
    const auto types = input_types_for_merging();
    if (!same_types(types)) return different_types(pretty_name(), types);
    for (size_t i = 0; i < branches_.size(); ++i) {
        if (branches_[i].first->data_type() != duckdb::LogicalType::BOOLEAN) return non_boolean(i, branches_[i].first);
    }
    return {};
}
Expression::Ptr CaseWhen::copy_with_children(Children children) const {
    Branches branches;
    for (size_t i = 0; i + 1 < children.size(); i += 2) branches.emplace_back(children[i], children[i + 1]);
    // The upstream even-arity copy retains the existing elseValue. Normal tree
    // replacement preserves arity; the always-evaluated-input method also uses
    // this internal copy and may change the prefix length.
    return std::make_shared<CaseWhen>(std::move(branches), children.size() % 2 ? children.back() : else_value_);
}
Expression::Ptr CaseWhen::with_new_always_evaluated_inputs(Children inputs) const {
    if (!children_.empty()) inputs.insert(inputs.end(), children_.begin() + 1, children_.end());
    return copy_with_children(std::move(inputs));
}
std::vector<Expression::Children> CaseWhen::branch_groups() const {
    Children conditions, values;
    if (branches_.size() > 1) for (const auto &branch : branches_) conditions.push_back(branch.first);
    if (else_value_) {
        for (const auto &branch : branches_) values.push_back(branch.second);
        values.push_back(else_value_);
    }
    return {conditions, values};
}
std::shared_ptr<const CaseWhen> CaseWhen::create_from_parser(Children inputs) {
    Branches branches;
    for (size_t i = 0; i + 1 < inputs.size(); i += 2) branches.emplace_back(inputs[i], inputs[i + 1]);
    return std::make_shared<CaseWhen>(std::move(branches), inputs.size() % 2 ? inputs.back() : nullptr);
}
std::string CaseWhen::arg_string(size_t fields) const {
    std::string result;
    for (const auto &branch : branches_) result += " WHEN " + branch.first->simple_string(fields) + " THEN " + branch.second->simple_string(fields);
    if (else_value_) result += " ELSE " + else_value_->simple_string(fields);
    return result + " END";
}
std::string CaseWhen::code_arguments() const { return code_children(children_); }
AnyTreeNode::JsonFields CaseWhen::json_fields() const {
    std::string branches = "[";
    for (size_t i = 0; i < branches_.size(); ++i) {
        if (i) branches += ',';
        branches += '[' + branches_[i].first->to_json() + ',' + branches_[i].second->to_json() + ']';
    }
    return {{"branches", branches + ']'}, {"elseValue", else_value_ ? else_value_->to_json() : "null"}};
}
std::string CaseWhen::sql() const {
    std::string result = "CASE";
    for (const auto &branch : branches_) result += " WHEN " + branch.first->sql() + " THEN " + branch.second->sql();
    if (else_value_) result += " ELSE " + else_value_->sql();
    return result + " END";
}
std::shared_ptr<const CaseWhen> CaseKeyWhen::apply(const Expression::Ptr &key, const Expression::Children &branches,
    const EqualityFactory &equality) {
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
    return std::make_shared<CaseWhen>(std::move(cases), branches.size() % 2 ? branches.back() : nullptr);
}
} // namespace cspark::catalyst
