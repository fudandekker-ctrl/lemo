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
#include "cspark/catalyst/expressions/in_subquery.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
namespace cspark::catalyst {
namespace {
Expression::Children children_of(Expression::Children values, const std::shared_ptr<const ListQuery> &query) {
    if (!query) throw std::invalid_argument("InSubquery requires ListQuery");
    for (const auto &value : values) if (!value) throw std::invalid_argument("InSubquery null value expression");
    values.push_back(query); return values;
}
bool same_types(const std::vector<duckdb::LogicalType> &left, const std::vector<duckdb::LogicalType> &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i].EqualsIncludingCollation(right[i])) return false;
    return true;
}
std::string columns(const Expression::Children &values, bool types) {
    std::string result;
    for (const auto &value : values) { if (!result.empty()) result += ", "; result += types ? value->data_type().ToString() : value->sql(); }
    return result;
}
}
InSubquery::InSubquery(Children values, std::shared_ptr<const ListQuery> query, bool legacy, std::optional<NativeInSubqueryBinding> binding)
    : values_(std::move(values)), query_(std::move(query)), legacy_(legacy), binding_(std::move(binding)), children_(children_of(values_, query_)) {}
const Expression::Ptr &InSubquery::value() const {
    std::call_once(value_once_, [&] {
        if (values_.size() <= 1) { value_ = values_.at(0); return; }
        Children fields;
        for (size_t i = 0; i < values_.size(); ++i) {
            const auto *named = dynamic_cast<const NamedExpression *>(values_[i].get());
            fields.push_back(std::make_shared<Literal>(duckdb::Value(named ? named->name() : "_" + std::to_string(i))));
            fields.push_back(values_[i]);
        }
        value_ = std::make_shared<CreateNamedStruct>(std::move(fields), binding_ ? binding_->row : std::optional<NativeNamedStructBinding>{});
    });
    return value_;
}
bool InSubquery::nullable() const {
    if (std::any_of(values_.begin(), values_.end(), [](const Ptr &e) { return e->nullable(); })) return true;
    if (legacy_) return false;
    const auto output = query_->child_outputs();
    return std::any_of(output.begin(), output.end(), [](const auto &e) { return e->nullable(); });
}
bool InSubquery::binding_matches_input() const {
    if (!binding_ || values_.size() != binding_->value_types.size()) return false;
    const auto output = query_->child_outputs();
    if (output.size() != binding_->query_types.size()) return false;
    for (size_t i = 0; i < values_.size(); ++i)
        if (!values_[i]->resolved() || !values_[i]->data_type().EqualsIncludingCollation(binding_->value_types[i])) return false;
    for (size_t i = 0; i < output.size(); ++i)
        if (!output[i]->data_type().EqualsIncludingCollation(binding_->query_types[i])) return false;
    return value()->resolved() && value()->data_type().EqualsIncludingCollation(binding_->ordering.input_type);
}
TypeCheckResult InSubquery::check_input_data_types() const {
    const auto output = query_->child_outputs();
    const Children right(output.begin(), output.end());
    if (static_cast<int64_t>(values_.size()) != query_->num_cols())
        return {TypeCheckResult::Kind::DataTypeMismatch, "IN_SUBQUERY_LENGTH_MISMATCH", {{"leftLength", std::to_string(values_.size())}, {"rightLength", std::to_string(query_->num_cols())}, {"leftColumns", columns(values_, false)}, {"rightColumns", columns(right, false)}}};
    // The native adapter fixes computational types before publishing the node.
    // Compare the column positions, not the names of the synthetic outer row.
    bool same = output.size() == values_.size(); std::string mismatched;
    for (size_t i = 0; i < std::min(values_.size(), output.size()); ++i) {
        if (!values_[i]->data_type().EqualsIncludingCollation(output[i]->data_type())) {
            same = false; if (!mismatched.empty()) mismatched += ", ";
            mismatched += "(" + values_[i]->sql() + ":" + values_[i]->data_type().ToString() + ", " + output[i]->sql() + ":" + output[i]->data_type().ToString() + ")";
        }
    }
    if (!same) return {TypeCheckResult::Kind::DataTypeMismatch, "IN_SUBQUERY_DATA_TYPE_MISMATCH", {{"mismatchedColumns", mismatched}, {"leftType", columns(values_, true)}, {"rightType", columns(right, true)}}};
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "NATIVE_IN_SUBQUERY_NOT_BOUND", {}};
    return {};
}
std::shared_ptr<const InSubquery> InSubquery::with_native_binding(NativeInSubqueryBinding binding) const {
    auto result = std::make_shared<InSubquery>(values_, query_, legacy_, std::move(binding)); result->copy_tags_from(*this); return result;
}
Expression::Ptr InSubquery::copy_with_children(Children children) const {
    if (children.empty()) throw std::invalid_argument("InSubquery requires query child");
    const auto query = std::dynamic_pointer_cast<const ListQuery>(children.back());
    if (!query) throw std::invalid_argument("InSubquery final child must be ListQuery");
    children.pop_back(); return std::make_shared<InSubquery>(std::move(children), query, legacy_, binding_);
}
bool InSubquery::same_parameters(const Expression &other) const {
    const auto &rhs = static_cast<const InSubquery &>(other);
    if (legacy_ != rhs.legacy_ || bool(binding_) != bool(rhs.binding_)) return false;
    if (!binding_) return true;
    return same_types(binding_->value_types, rhs.binding_->value_types) && same_types(binding_->query_types, rhs.binding_->query_types) &&
        binding_->ordering == rhs.binding_->ordering && value()->fast_equals(*rhs.value());
}
size_t InSubquery::parameter_hash() const {
    if (!binding_) return std::hash<bool>{}(legacy_);
    size_t hash = std::hash<bool>{}(legacy_) ^ value()->hash_code() ^ binding_->ordering.input_type.Hash() ^ binding_->ordering.prepared_type.Hash();
    for (const auto &type : binding_->value_types) hash ^= type.Hash() + (hash << 6) + (hash >> 2);
    for (const auto &type : binding_->query_types) hash ^= type.Hash() + (hash << 6) + (hash >> 2);
    return hash;
}
std::string InSubquery::sql() const { return "(" + value()->sql() + " IN (" + query_->sql() + "))"; }
std::string InSubquery::arg_string(size_t fields) const { return value()->simple_string(fields) + " IN (" + query_->simple_string(fields) + ")"; }
std::string InSubquery::code_arguments() const { return columns(values_, false) + ", " + query_->as_code(); }
AnyTreeNode::JsonFields InSubquery::json_fields() const { return {{"valueCount", std::to_string(values_.size())}, {"nativeBound", binding_matches_input() ? "true" : "false"}}; }
} // namespace cspark::catalyst
