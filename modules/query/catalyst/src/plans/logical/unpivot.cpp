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
#include "lemo/catalyst/plans/logical/unpivot.hpp"
#include <duckdb/common/identifier.hpp>
#include "lemo/sql/internal/sql_api_conf.hpp"
namespace lemo::catalyst {
namespace {
void combine(size_t &hash, size_t value) { hash ^= value + 0x9e3779b9 + (hash << 6) + (hash >> 2); }
}
Unpivot::GCArgs Unpivot::prepare(PlanningOwnerAccess &access, std::optional<NamedList> ids,
        std::optional<Values> values, std::optional<Aliases> aliases, std::string variable_column_name,
        std::vector<std::string> value_column_names, Ptr child) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (!ids && !values) throw std::invalid_argument("at least one of ids and values must be defined");
    if (ids) for (const auto &id : *ids) if (!id) throw std::invalid_argument("null Unpivot named expression");
    if (values) for (const auto &row : *values) for (const auto &value : row)
        if (!value) throw std::invalid_argument("null Unpivot named expression");
    const auto store_list = [&](const NamedList &list) {
        StoredNamedList stored;
        stored.reserve(list.size());
        for (const auto &named : list) stored.push_back(access.member(named));
        return stored;
    };
    std::optional<StoredNamedList> stored_ids;
    if (ids) stored_ids.emplace(store_list(*ids));
    std::optional<StoredValues> stored_values;
    if (values) {
        stored_values.emplace();
        stored_values->reserve(values->size());
        for (const auto &row : *values) stored_values->push_back(store_list(row));
    }
    return {std::move(origin), std::move(children), {std::move(stored_ids), std::move(stored_values),
        std::move(aliases), std::move(variable_column_name), std::move(value_column_names)}};
}
Unpivot::Unpivot(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnresolvedUnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
std::optional<Unpivot::NamedList> Unpivot::ids() const {
    auto access = CurrentAccess::get();
    return FieldRead<std::optional<StoredNamedList>>::read(access, fields_.get<0>());
}
std::optional<Unpivot::Values> Unpivot::values() const {
    auto access = CurrentAccess::get();
    return FieldRead<std::optional<StoredValues>>::read(access, fields_.get<1>());
}
bool Unpivot::can_be_coercioned() const {
    const auto values = this->values();
    if (!values || values->empty()) return false;
    for (const auto &row : *values) for (const auto &value : row) if (!value->resolved()) return false;
    const auto ids = this->ids();
    if (!ids) return false;
    for (const auto &id : *ids) if (!id->resolved()) return false;
    return true;
}
bool Unpivot::values_type_coercioned() const {
    if (!can_be_coercioned()) return false;
    const auto values = this->values();
    const auto &first = values->front();
    for (size_t i = 0; i < first.size(); ++i) for (size_t row = 1; row < values->size(); ++row) {
        const auto &a = first[i]; const auto &b = values->at(row).at(i);
        if (!same_type_ignoring_nullability_and_metadata(a->data_type(), a->type_annotations(), b->data_type(), b->type_annotations(),
            [sensitive = sql::internal::SqlApiConf::get()->case_sensitive_analysis()](const std::string &left, const std::string &right) { return sensitive ? left == right : duckdb::Identifier(left) == duckdb::Identifier(right); })) return false;
    }
    return true;
}
LogicalPlan::Expressions Unpivot::expression_arguments() const {
    const auto ids = this->ids();
    const auto values = this->values();
    Expressions result;
    if (ids) result.insert(result.end(), ids->begin(), ids->end());
    if (values) for (const auto &row : *values) result.insert(result.end(), row.begin(), row.end());
    return result;
}
LogicalPlan::Ptr Unpivot::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("Unpivot expression arity");
    auto ids = this->ids(); auto values = this->values(); size_t index = 0;
    auto access = CurrentAccess::get();
    const auto next = [&]() {
        auto named = access.cast<const NamedExpression>(expressions.at(index++));
        if (!named) throw std::invalid_argument("Unpivot requires NamedExpression");
        return named;
    };
    if (ids) for (auto &id : *ids) id = next();
    if (values) for (auto &row : *values) for (auto &value : row) value = next();
    return NodeFactory<Unpivot>::make(access, std::move(ids), std::move(values), aliases(), variable_column_name(), value_column_names(), child());
}
LogicalPlan::Ptr Unpivot::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("Unpivot child arity");
    auto access = CurrentAccess::get();
    return NodeFactory<Unpivot>::make(access, ids(), values(), aliases(), variable_column_name(), value_column_names(), children[0]);
}
bool Unpivot::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const Unpivot &>(plan);
    const auto &stored_ids = fields_.get<0>(), &other_ids = other.fields_.get<0>();
    const auto &stored_values = fields_.get<1>(), &other_values = other.fields_.get<1>();
    if (stored_ids.has_value()!=other_ids.has_value() || stored_values.has_value()!=other_values.has_value() ||
            aliases()!=other.aliases() || variable_column_name()!=other.variable_column_name() || value_column_names()!=other.value_column_names()) return false;
    if (stored_ids && stored_ids->size()!=other_ids->size()) return false;
    if (stored_values) {
        if (stored_values->size()!=other_values->size()) return false;
        for (size_t i=0; i<stored_values->size(); ++i) if (stored_values->at(i).size()!=other_values->at(i).size()) return false;
    }
    const auto a = expression_arguments(), b = other.expression_arguments();
    for (size_t i=0; i<a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
    return true;
}
size_t Unpivot::parameter_hash() const {
    const auto ids = this->ids();
    const auto values = this->values();
    size_t hash = ids.has_value(); combine(hash, values.has_value()); combine(hash, aliases().has_value());
    if (ids) combine(hash, ids->size());
    if (values) { combine(hash, values->size()); for (const auto &row : *values) combine(hash, row.size()); }
    if (aliases()) for (const auto &alias : *aliases()) { combine(hash, alias.has_value()); if (alias) combine(hash, std::hash<std::string>{}(*alias)); }
    combine(hash, std::hash<std::string>{}(variable_column_name()));
    for (const auto &name : value_column_names()) combine(hash, std::hash<std::string>{}(name));
    for (const auto &e : expression_arguments()) combine(hash, e->hash_code()); return hash;
}
std::string Unpivot::arg_string(int32_t max_fields) const {
    const auto ids = this->ids();
    const auto values = this->values();
    std::string text = "ids=" + (ids ? std::to_string(ids->size()) : "None") + ", values=" + (values ? std::to_string(values->size()) : "None");
    size_t seen = 0;
    for (const auto &expression : expression_arguments()) { if (seen++ >= lemo::catalyst::diagnostic_field_count(max_fields)) { text += ", ..."; break; } text += ", " + expression->simple_string(max_fields); }
    return text + ", variable=" + variable_column_name();
}
namespace {
std::string unpivot_names(const std::vector<std::string> &names) {
    std::string text = "[";
    for (const auto &name : names) { if (text.size() > 1) text += ','; text += AnyTreeNode::quote_json(name); }
    return text + ']';
}
std::string unpivot_named(const Unpivot::NamedList &values, bool json) {
    std::string text = "[";
    for (auto value : values) { if (text.size() > 1) text += ','; text += json ? value->to_json() : value->as_code(); }
    return text + ']';
}
std::string unpivot_values(const std::optional<Unpivot::Values> &values, bool json) {
    if (!values) return "null";
    std::string text = "[";
    for (const auto &row : *values) { if (text.size() > 1) text += ','; text += unpivot_named(row, json); }
    return text + ']';
}
std::string unpivot_aliases(const std::optional<Unpivot::Aliases> &aliases) {
    if (!aliases) return "null";
    std::string text = "[";
    for (const auto &alias : *aliases) { if (text.size() > 1) text += ','; text += alias ? AnyTreeNode::quote_json(*alias) : "null"; }
    return text + ']';
}
}
std::string Unpivot::code_arguments() const {
    const auto id = ids();
    return (id ? unpivot_named(*id, false) : "None") + ',' + unpivot_values(values(), false) + ',' + unpivot_aliases(aliases()) + ',' +
        quote_json(variable_column_name()) + ',' + unpivot_names(value_column_names()) + ',' + child()->as_code();
}
Unpivot::JsonFields Unpivot::json_fields() const {
    const auto id = ids();
    return {{"ids", id ? unpivot_named(*id, true) : "null"}, {"values", unpivot_values(values(), true)}, {"aliases", unpivot_aliases(aliases())},
        {"variableColumnName", quote_json(variable_column_name())}, {"valueColumnNames", unpivot_names(value_column_names())}, {"child", child()->to_json()}};
}
} // namespace lemo::catalyst
