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
#include "cspark/catalyst/plans/logical/unpivot.hpp"
#include <duckdb/common/identifier.hpp>
namespace cspark::catalyst {
namespace {
void combine(size_t &hash, size_t value) { hash ^= value + 0x9e3779b9 + (hash << 6) + (hash >> 2); }
}
Unpivot::Unpivot(std::optional<NamedList> ids, std::optional<Values> values, std::optional<Aliases> aliases,
    std::string variable_column_name, std::vector<std::string> value_column_names, Ptr child)
    : UnresolvedUnaryNode(std::move(child)), ids_(std::move(ids)), values_(std::move(values)), aliases_(std::move(aliases)),
      variable_column_name_(std::move(variable_column_name)), value_column_names_(std::move(value_column_names)) {
    if (!ids_ && !values_) throw std::invalid_argument("at least one of ids and values must be defined");
    for (const auto &e : expression_arguments()) if (!e) throw std::invalid_argument("null Unpivot named expression");
}
bool Unpivot::can_be_coercioned() const {
    if (!values_ || values_->empty()) return false;
    for (const auto &row : *values_) for (const auto &value : row) if (!value->resolved()) return false;
    if (!ids_) return false;
    for (const auto &id : *ids_) if (!id->resolved()) return false;
    return true;
}
bool Unpivot::values_type_coercioned() const {
    if (!can_be_coercioned()) return false;
    const auto &first = values_->front();
    for (size_t i = 0; i < first.size(); ++i) for (size_t row = 1; row < values_->size(); ++row) {
        const auto &a = first[i]; const auto &b = values_->at(row).at(i);
        if (!same_type_ignoring_nullability_and_metadata(a->data_type(), a->type_annotations(), b->data_type(), b->type_annotations(),
            [](const std::string &left, const std::string &right) { return duckdb::Identifier(left) == duckdb::Identifier(right); })) return false;
    }
    return true;
}
LogicalPlan::Expressions Unpivot::expression_arguments() const {
    Expressions result;
    if (ids_) result.insert(result.end(), ids_->begin(), ids_->end());
    if (values_) for (const auto &row : *values_) result.insert(result.end(), row.begin(), row.end());
    return result;
}
LogicalPlan::Ptr Unpivot::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("Unpivot expression arity");
    auto ids = ids_; auto values = values_; size_t index = 0;
    const auto next = [&]() {
        auto named = std::dynamic_pointer_cast<const NamedExpression>(expressions.at(index++));
        if (!named) throw std::invalid_argument("Unpivot requires NamedExpression");
        return named;
    };
    if (ids) for (auto &id : *ids) id = next();
    if (values) for (auto &row : *values) for (auto &value : row) value = next();
    return std::make_shared<Unpivot>(std::move(ids), std::move(values), aliases_, variable_column_name_, value_column_names_, child());
}
LogicalPlan::Ptr Unpivot::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("Unpivot child arity");
    return std::make_shared<Unpivot>(ids_, values_, aliases_, variable_column_name_, value_column_names_, children[0]);
}
bool Unpivot::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const Unpivot &>(plan);
    if (ids_.has_value() != other.ids_.has_value() || values_.has_value() != other.values_.has_value() ||
        aliases_ != other.aliases_ || variable_column_name_ != other.variable_column_name_ || value_column_names_ != other.value_column_names_) return false;
    if (ids_ && ids_->size() != other.ids_->size()) return false;
    if (values_) {
        if (values_->size() != other.values_->size()) return false;
        for (size_t i = 0; i < values_->size(); ++i) if (values_->at(i).size() != other.values_->at(i).size()) return false;
    }
    const auto a = expression_arguments(), b = other.expression_arguments();
    for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
    return true;
}
size_t Unpivot::parameter_hash() const {
    size_t hash = ids_.has_value(); combine(hash, values_.has_value()); combine(hash, aliases_.has_value());
    if (ids_) combine(hash, ids_->size());
    if (values_) { combine(hash, values_->size()); for (const auto &row : *values_) combine(hash, row.size()); }
    if (aliases_) for (const auto &alias : *aliases_) { combine(hash, alias.has_value()); if (alias) combine(hash, std::hash<std::string>{}(*alias)); }
    combine(hash, std::hash<std::string>{}(variable_column_name_));
    for (const auto &name : value_column_names_) combine(hash, std::hash<std::string>{}(name));
    for (const auto &e : expression_arguments()) combine(hash, e->hash_code()); return hash;
}
std::string Unpivot::arg_string(size_t max_fields) const {
    std::string text = "ids=" + (ids_ ? std::to_string(ids_->size()) : "None") + ", values=" + (values_ ? std::to_string(values_->size()) : "None");
    size_t seen = 0;
    for (const auto &expression : expression_arguments()) { if (seen++ >= max_fields) { text += ", ..."; break; } text += ", " + expression->simple_string(max_fields); }
    return text + ", variable=" + variable_column_name_;
}
Unpivot::JsonFields Unpivot::json_fields() const {
    return {{"variableColumnName", quote_json(variable_column_name_)}, {"idsDefined", ids_ ? "true" : "false"}, {"valuesDefined", values_ ? "true" : "false"}};
}
} // namespace cspark::catalyst
