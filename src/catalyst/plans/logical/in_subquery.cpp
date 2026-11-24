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
Expression::Children children_of(Expression::Children values, const execution::PlanningBorrow<const ListQuery> &query) {
    if (!query) throw std::invalid_argument("InSubquery requires ListQuery");
    for (const auto &value : values) if (!value) throw std::invalid_argument("InSubquery null value expression");
    values.push_back(query); return values;
}
bool same_types(const std::vector<duckdb::LogicalType> &left, const std::vector<duckdb::LogicalType> &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i].EqualsIncludingCollation(right[i])) return false;
    return true;
}
template<class Values> std::string columns(const Values &values, bool types) {
    std::string result;
    for (const auto &value : values) { if (!result.empty()) result += ", "; result += types ? value->data_type().ToString() : value->sql(); }
    return result;
}
}
InSubquery::GCArgs InSubquery::prepare(PlanningOwnerAccess &access, Children values,
        execution::PlanningBorrow<const ListQuery> query, bool legacy, std::optional<NativeInSubqueryBinding> binding) {
    auto origin = capture_origin();
    const auto children = children_of(values, query);
    std::vector<cppgc::Member<const Expression>> stored_values, stored_children;
    stored_values.reserve(values.size()); stored_children.reserve(children.size());
    for (const auto &value : values) stored_values.push_back(access.member(value));
    for (const auto &child : children) stored_children.push_back(access.member(child));
    auto stored_query = access.member(query);
    std::optional<StoredBinding> stored_binding;
    if (binding) {
        std::optional<StoredRow> row;
        if (binding->row) {
            std::vector<cppgc::Member<const Expression>> names;
            names.reserve(binding->row->name_expressions.size());
            for (const auto &name : binding->row->name_expressions) names.push_back(access.member(name));
            std::vector<QualifiedNative<duckdb::LogicalType>> types;
            types.reserve(binding->row->value_types.size());
            for (auto &type : binding->row->value_types) types.push_back(qualify_native(std::move(type)));
            std::optional<QualifiedNative<duckdb::LogicalType>> result;
            if (binding->row->result_type) result.emplace(qualify_native(std::move(*binding->row->result_type)));
            row.emplace(std::move(names), std::move(binding->row->names), std::move(types), std::move(result));
        }
        auto value_types = qualify_native(std::move(binding->value_types));
        auto query_types = qualify_native(std::move(binding->query_types));
        auto ordering = qualify_native(std::move(binding->ordering));
        stored_binding.emplace(std::move(value_types), std::move(query_types), std::move(row), std::move(ordering));
    }
    return {std::move(origin), Fields(std::make_tuple(std::move(stored_values), stored_query, legacy,
        std::move(stored_binding), std::move(stored_children), cppgc::Member<const Expression>{}))};
}
std::optional<NativeInSubqueryBinding> InSubquery::native_binding() const {
    auto access = execution::CurrentAccess::get();
    const auto &binding = fields_.get<3>();
    if (!binding) return {};
    NativeInSubqueryBinding result;
    result.value_types = std::get<0>(*binding).get();
    result.query_types = std::get<1>(*binding).get();
    result.ordering = std::get<3>(*binding).get();
    if (const auto &row = std::get<2>(*binding)) {
        NativeNamedStructBinding local;
        local.name_expressions = FieldRead<std::vector<cppgc::Member<const Expression>>>::read(access, std::get<0>(*row));
        local.names = std::get<1>(*row);
        for (const auto &type : std::get<2>(*row)) local.value_types.push_back(type.get());
        if (std::get<3>(*row)) local.result_type = std::get<3>(*row)->get();
        result.row.emplace(std::move(local));
    }
    return result;
}
Expression::Ptr InSubquery::value() const {
    auto access = execution::CurrentAccess::get();
    std::call_once(value_once_, [&] {
        if (this->values().size() <= 1) { fields_.get<5>() = access.member(this->values()[0]); return; }
        const auto binding_ = native_binding();
        Children fields;
        for (size_t i = 0; i < this->values().size(); ++i) {
            const auto *named = dynamic_cast<const NamedExpression *>(this->values()[i].operator->());
            fields.push_back(NodeFactory<Literal>::make(access, duckdb::Value(named ? named->name() : "_" + std::to_string(i))));
            fields.push_back(this->values()[i]);
        }
        fields_.get<5>() = access.member(NodeFactory<CreateNamedStruct>::make(access, std::move(fields), binding_ ? binding_->row : std::optional<NativeNamedStructBinding>{}));
    });
    return access.local(fields_.get<5>());
}
bool InSubquery::nullable() const {
    if (std::any_of(this->values().begin(), this->values().end(), [](const Ptr &e) { return e->nullable(); })) return true;
    if (legacy_in_subquery_nullability()) return false;
    const auto output = query()->child_outputs();
    return std::any_of(output.begin(), output.end(), [](const auto &e) { return e->nullable(); });
}
bool InSubquery::binding_matches_input() const {
    const auto binding_ = native_binding();
    if (!binding_ || this->values().size() != binding_->value_types.size()) return false;
    const auto output = query()->child_outputs();
    if (output.size() != binding_->query_types.size()) return false;
    for (size_t i = 0; i < this->values().size(); ++i)
        if (!this->values()[i]->resolved() || !this->values()[i]->data_type().EqualsIncludingCollation(binding_->value_types[i])) return false;
    for (size_t i = 0; i < output.size(); ++i)
        if (!output[i]->data_type().EqualsIncludingCollation(binding_->query_types[i])) return false;
    return value()->resolved() && value()->data_type().EqualsIncludingCollation(binding_->ordering.input_type);
}
TypeCheckResult InSubquery::check_input_data_types() const {
    const auto output = query()->child_outputs();
    const Children right(output.begin(), output.end());
    if (static_cast<int64_t>(this->values().size()) != query()->num_cols())
        return {TypeCheckResult::Kind::DataTypeMismatch, "IN_SUBQUERY_LENGTH_MISMATCH", {{"leftLength", std::to_string(this->values().size())}, {"rightLength", std::to_string(query()->num_cols())}, {"leftColumns", columns(this->values(), false)}, {"rightColumns", columns(right, false)}}};
    // The native adapter fixes computational types before publishing the node.
    // Compare the column positions, not the names of the synthetic outer row.
    bool same = output.size() == this->values().size(); std::string mismatched;
    for (size_t i = 0; i < std::min(this->values().size(), output.size()); ++i) {
        if (!this->values()[i]->data_type().EqualsIncludingCollation(output[i]->data_type())) {
            same = false; if (!mismatched.empty()) mismatched += ", ";
            mismatched += "(" + this->values()[i]->sql() + ":" + this->values()[i]->data_type().ToString() + ", " + output[i]->sql() + ":" + output[i]->data_type().ToString() + ")";
        }
    }
    if (!same) return {TypeCheckResult::Kind::DataTypeMismatch, "IN_SUBQUERY_DATA_TYPE_MISMATCH", {{"mismatchedColumns", mismatched}, {"leftType", columns(this->values(), true)}, {"rightType", columns(right, true)}}};
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "NATIVE_IN_SUBQUERY_NOT_BOUND", {}};
    return {};
}
execution::PlanningBorrow<const InSubquery> InSubquery::with_native_binding(NativeInSubqueryBinding binding) const {
    auto access = execution::CurrentAccess::get();
    auto result = NodeFactory<InSubquery>::make(access, Children(this->values().begin(), this->values().end()), query(), legacy_in_subquery_nullability(), std::move(binding)); result->copy_tags_from(*this); return result;
}
Expression::Ptr InSubquery::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.empty()) throw std::invalid_argument("InSubquery requires query child");
    const auto query = access.cast<const ListQuery>(children.back());
    if (!query) throw std::invalid_argument("InSubquery final child must be ListQuery");
    children.pop_back();
    const auto binding_ = native_binding();
    return NodeFactory<InSubquery>::make(access, std::move(children), query, legacy_in_subquery_nullability(), binding_);
}
bool InSubquery::same_parameters(const Expression &other) const {
    const auto binding_ = native_binding();
    const auto &rhs = static_cast<const InSubquery &>(other);
    const auto rhs_binding = rhs.native_binding();
    if (legacy_in_subquery_nullability() != rhs.legacy_in_subquery_nullability() || bool(binding_) != bool(rhs_binding)) return false;
    if (!binding_) return true;
    return same_types(binding_->value_types, rhs_binding->value_types) && same_types(binding_->query_types, rhs_binding->query_types) &&
        binding_->ordering == rhs_binding->ordering && value()->fast_equals(*rhs.value());
}
size_t InSubquery::parameter_hash() const {
    const auto binding_ = native_binding();
    if (!binding_) return std::hash<bool>{}(legacy_in_subquery_nullability());
    size_t hash = std::hash<bool>{}(legacy_in_subquery_nullability()) ^ value()->hash_code() ^ binding_->ordering.input_type.Hash() ^ binding_->ordering.prepared_type.Hash();
    for (const auto &type : binding_->value_types) hash ^= type.Hash() + (hash << 6) + (hash >> 2);
    for (const auto &type : binding_->query_types) hash ^= type.Hash() + (hash << 6) + (hash >> 2);
    return hash;
}
std::string InSubquery::sql() const { return "(" + value()->sql() + " IN (" + query()->sql() + "))"; }
std::string InSubquery::arg_string(size_t fields) const { return value()->simple_string(fields) + " IN (" + query()->simple_string(fields) + ")"; }
std::string InSubquery::code_arguments() const { return columns(this->values(), false) + ", " + query()->as_code(); }
AnyTreeNode::JsonFields InSubquery::json_fields() const { return {{"valueCount", std::to_string(this->values().size())}, {"nativeBound", binding_matches_input() ? "true" : "false"}}; }
} // namespace cspark::catalyst
