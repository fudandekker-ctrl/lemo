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
#include "lemo/catalyst/plans/logical/logical_plan_integrity.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/command.hpp"
#include "lemo/catalyst/analysis/multi_instance_relation.hpp"
#include "lemo/catalyst/plans/logical/plan_helper.hpp"
#include <unordered_map>
#include <unordered_set>
namespace lemo::catalyst {
bool LogicalPlanIntegrity::can_get_output_attrs(const LogicalPlan &plan) {
    if (!plan.resolved()) return false;
    for (const auto &expression : plan.expressions()) {
        if (!expression->tree_pattern_bits().contains_pattern(TreePattern::SCALAR_SUBQUERY)) continue;
        if (expression->exists([](const Expression::Ptr &e) {
            const auto scalar = CurrentAccess::get().cast<const ScalarSubquery>(e);
            return scalar && scalar->plan()->schema().fields.empty();
        })) return false;
    }
    return true;
}
std::optional<std::string> LogicalPlanIntegrity::has_unique_expr_ids_for_output(const LogicalPlan::Ptr &plan) {
    if (!plan) throw std::invalid_argument("null ExprId integrity plan");
    struct OutputType { duckdb::LogicalType native; TypeAnnotationsPtr annotations; };
    std::unordered_map<ExprId, std::vector<OutputType>, ExprIdHash> types;
    std::unordered_set<ExprId, ExprIdHash> ignored;
    plan->foreach([&](const LogicalPlan::Ptr &p) {
        if (const auto u = CurrentAccess::get().cast<const Union>(p); u && u->resolved()) {
            for (const auto &a : u->output()) ignored.insert(a->expr_id());
        } else if (can_get_output_attrs(*p)) {
            for (const auto &a : p->output()) if (a->resolved()) {
                auto &seen = types[a->expr_id()]; const auto type = a->data_type();
                const auto annotations = a->type_annotations();
                const auto normalized = annotations ? annotations->as_nullable() : TypeAnnotationsPtr{};
                if (std::none_of(seen.begin(), seen.end(), [&](const auto &t) {
                    return t.native.EqualsIncludingCollation(type) && same_type_annotations(t.annotations, normalized);
                })) seen.push_back({type, normalized});
            }
        }
    });
    for (const auto &entry : types) if (entry.second.size() > 1 && !ignored.count(entry.first)) {
        std::string message = "Multiple attributes have the same expression ID " + std::to_string(entry.first.id) +
            " but different data types: ";
        for (size_t i = 0; i < entry.second.size(); ++i) { if (i) message += ", "; message += entry.second[i].native.ToString(); }
        return message + ". The plan tree:\n" + plan->tree_string();
    }
    return {};
}
std::optional<std::string> LogicalPlanIntegrity::check_if_same_expr_id_not_reused(const LogicalPlan::Ptr &plan) {
    if (!plan) throw std::invalid_argument("null alias ExprId integrity plan");
    // Preserve collectFirst[Option[String]]. A resolved root with no bad
    // top-level Alias is a match returning None; it does not search children.
    const auto result = plan->collect_first<std::optional<std::string>>([&](const LogicalPlan::Ptr &p)
        -> std::optional<std::optional<std::string>> {
        if (!p->resolved()) return {};
        std::optional<std::string> error;
        for (const auto &e : p->expressions()) if (const auto alias = CurrentAccess::get().cast<const Alias>(e)) {
            const auto references = alias->references();
            for (const auto &ref : references.iterator()) if (ref->resolved() && ref->expr_id() == alias->expr_id()) {
                error = "An alias reuses the same expression ID as previously present in an attribute, which is invalid: " +
                    alias->sql() + ". The plan tree:\n" + plan->tree_string(); break;
            }
            if (error) break;
        }
        return std::optional<std::optional<std::string>>{std::in_place, std::move(error)};
    });
    return result ? *result : std::nullopt;
}
std::optional<std::string> LogicalPlanIntegrity::validate_expr_id_uniqueness(const LogicalPlan::Ptr &plan) {
    auto alias = check_if_same_expr_id_not_reused(plan);
    return alias ? alias : has_unique_expr_ids_for_output(plan);
}
std::optional<std::string> LogicalPlanIntegrity::validate_no_dangling_references(const LogicalPlan::Ptr &plan) {
    if (!plan) throw std::invalid_argument("null dangling-reference integrity plan");
    const auto result = plan->collect_first<std::optional<std::string>>([](const LogicalPlan::Ptr &p)
        -> std::optional<std::optional<std::string>> {
        // A matching None stops collectFirst; it does not prune this node and
        // continue into children. Preserve the source's Command/MultiInstance
        // exceptions and canGetOutputAttrs guard before reading missingInput.
        if (CurrentAccess::get().cast<const Command>(p) || CurrentAccess::get().cast<const MultiInstanceRelation>(p))
            return std::optional<std::optional<std::string>>{std::in_place, std::nullopt};
        if (!can_get_output_attrs(*p)) return {};
        const auto missing = p->missing_input();
        std::optional<std::string> error;
        if (!missing.empty()) {
            std::string attrs;
            for (const auto &a : missing.iterator()) {
                if (!attrs.empty()) attrs += ", ";
                attrs += a->simple_string();
            }
            error = "Aliases " + attrs + " are dangling in the references for plan:\n " + p->tree_string();
        }
        return std::optional<std::optional<std::string>>{std::in_place, std::move(error)};
    });
    return result ? *result : std::nullopt;
}
std::optional<std::string> LogicalPlanIntegrity::validate_schema_output(
    const LogicalPlan &previous, const LogicalPlan &current) {
    const auto &before = previous.schema().fields;
    const auto &after = current.schema().fields;
    // DataTypeUtils.equalsIgnoreNullability over StructType: ordered names and
    // types matter; field nullability and metadata do not. Nested native types
    // carry DuckDB's own identity/collation, not a second Spark type system.
    const bool same = before.size() == after.size() &&
        std::equal(before.begin(), before.end(), after.begin(), [](const auto &left, const auto &right) {
            return left.name == right.name && same_type_ignoring_nullability_and_metadata(
                left.data_type, left.type_annotations, right.data_type, right.type_annotations);
        });
    if (same) return {};
    return "The plan output schema has changed from " + previous.schema().data_type().ToString() + " to " +
        current.schema().data_type().ToString() + ". The previous plan: " + previous.tree_string() +
        "\nThe new plan:\n" + current.tree_string();
}
std::optional<std::string> LogicalPlanIntegrity::validate_aggregate_expressions(
    const LogicalPlan::Ptr &plan, const ExprUtils::GroupingTypeCheck &check_type) {
    if (!plan) throw std::invalid_argument("null aggregate integrity plan");
    const auto result = plan->collect_first<std::optional<std::string>>([&](const LogicalPlan::Ptr &p)
        -> std::optional<std::optional<std::string>> {
        const auto aggregate = CurrentAccess::get().cast<const Aggregate>(p);
        if (!aggregate) return {};
        std::optional<std::string> error;
        try { ExprUtils::assert_valid_aggregation(*aggregate, check_type); }
        catch (const AnalysisException &e) {
            error = "Aggregate: " + aggregate->tree_string() + " is not a valid aggregate expression: " + e.get_simple_message();
        }
        return std::optional<std::optional<std::string>>{std::in_place, std::move(error)};
    });
    return result ? *result : std::nullopt;
}
std::optional<std::string> LogicalPlanIntegrity::validate_optimized_plan(
    const LogicalPlan::Ptr &previous, const LogicalPlan::Ptr &current, bool lightweight,
    const ExprUtils::GroupingTypeCheck &check_type) {
    if (!previous || !current) throw std::invalid_argument("null optimized integrity plan");
    if (lightweight) {
        if (previous->resolved() && !current->resolved()) return "The plan was previously resolved and now became unresolved.";
        return {};
    }
    std::optional<std::string> error;
    if (!current->resolved()) error = "The plan becomes unresolved: " + current->tree_string() + "\nThe previous plan: " + previous->tree_string();
    else if (current->exists([](const LogicalPlan::Ptr &p) {
        return !PlanHelper::special_expressions_in_unsupported_operator(*p).empty();
    })) error = "Special expressions are placed in the wrong plan: " + current->tree_string();
    if (!error) error = validate_expr_id_uniqueness(current);
    if (!error) error = validate_schema_output(*previous, *current);
    if (!error) error = validate_no_dangling_references(current);
    if (!error) error = validate_aggregate_expressions(current, check_type);
    if (error) {
        *error += "\nPrevious schema:";
        const auto attrs = previous->output();
        for (size_t i = 0; i < attrs.size(); ++i) { if (i) *error += ", "; *error += attrs[i]->simple_string(); }
        *error += "\nPrevious plan: " + previous->tree_string();
    }
    return error;
}
} // namespace lemo::catalyst
