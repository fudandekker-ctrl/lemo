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
#include "cspark/catalyst/analysis/resolve_unpivot.hpp"
#include "cspark/catalyst/expressions/attribute_set.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
namespace {
bool resolved(const Unpivot::NamedList &list) {
    return std::all_of(list.begin(), list.end(), [](const auto &e) { return e->resolved(); });
}
bool references_only(const Unpivot::NamedList &list) {
    return std::all_of(list.begin(), list.end(), [](const auto &e) { return CurrentAccess::get().cast<const AttributeReference>(e) != nullptr; });
}
}
LogicalPlan::Ptr ResolveUnpivot::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null Unpivot resolution plan");
    return plan->resolve_operators_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::UNPIVOT);
    }, rule_id(), [&](const Ptr &p) { return apply_locally(p); });
}
std::optional<LogicalPlan::Ptr> ResolveUnpivot::apply_locally(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null local Unpivot resolution plan");
    const auto up = CurrentAccess::get().cast<const Unpivot>(plan); if (!up) return {};
    const auto ids_snapshot = up->ids();
    const auto values_snapshot = up->values();
    if (ids_snapshot && !values_snapshot && up->children_resolved() && resolved(*ids_snapshot) && references_only(*ids_snapshot)) {
        const auto id_attrs = AttributeSet::from_expressions(LogicalPlan::Expressions(ids_snapshot->begin(), ids_snapshot->end()));
        Unpivot::Values values;
        for (const auto &attribute : up->child()->output()) if (!id_attrs.contains(*attribute)) values.push_back({attribute});
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Unpivot>::make(access, ids_snapshot, std::move(values), up->aliases(), up->variable_column_name(), up->value_column_names(), up->child()); }();
    }
    const auto values_resolved = [&] { return values_snapshot && std::all_of(values_snapshot->begin(), values_snapshot->end(), [](const auto &row) { return resolved(row); }); };
    if (!ids_snapshot && values_snapshot && up->children_resolved() && values_resolved() &&
        std::all_of(values_snapshot->begin(), values_snapshot->end(), [](const auto &row) { return references_only(row); })) {
        LogicalPlan::Expressions flat;
        for (const auto &row : *values_snapshot) flat.insert(flat.end(), row.begin(), row.end());
        const auto value_attrs = AttributeSet::from_expressions(flat);
        Unpivot::NamedList ids;
        for (const auto &attribute : up->child()->output()) if (!value_attrs.contains(*attribute)) ids.push_back(attribute);
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Unpivot>::make(access, std::move(ids), values_snapshot, up->aliases(), up->variable_column_name(), up->value_column_names(), up->child()); }();
    }
    if (!up->children_resolved() || !ids_snapshot || !resolved(*ids_snapshot) || !values_snapshot || values_snapshot->empty() || !values_resolved() ||
        !std::all_of(values_snapshot->begin(), values_snapshot->end(), [&](const auto &row) { return row.size() == up->value_column_names().size(); }) ||
        !up->values_type_coercioned()) return plan;

    const auto &ids = *ids_snapshot; const auto &values = *values_snapshot;
    const auto rows = up->aliases() ? std::min(values.size(), up->aliases()->size()) : values.size();
    Expand::Projections projections;
    for (size_t row = 0; row < rows; ++row) {
        std::string label;
        if (up->aliases() && up->aliases()->at(row)) label = *up->aliases()->at(row);
        else for (size_t i = 0; i < values[row].size(); ++i) { if (i) label += '_'; label += values[row][i]->name(); }
        LogicalPlan::Expressions projection(ids.begin(), ids.end());
        projection.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(label)); }());
        projection.insert(projection.end(), values[row].begin(), values[row].end());
        projections.push_back(std::move(projection));
    }
    LogicalPlan::Attributes output;
    for (const auto &id : ids) output.push_back(id->to_attribute());
    output.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<AttributeReference>::make(access, up->variable_column_name(), duckdb::LogicalType::VARCHAR, false); }());
    for (size_t i = 0; i < up->value_column_names().size(); ++i) {
        const bool nullable = std::any_of(values.begin(), values.end(), [&](const auto &row) { return row[i]->nullable(); });
        // Spark's dataType includes the first value's recursive field facts;
        // root metadata is new/empty, outer nullability is OR across groups.
        output.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<AttributeReference>::make(access, up->value_column_names()[i], values[0][i]->data_type(), nullable,
            Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, values[0][i]->type_annotations()); }());
    }
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Expand>::make(access, std::move(projections), std::move(output), up->child()); }();
}
} // namespace cspark::catalyst
