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
#include "lemo/catalyst/analysis/rewrite_update_table.hpp"
#include "lemo/catalyst/analysis/deduplicate_relations.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/connector/write/row_level_operation_table.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/metadata_attribute.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "lemo/catalyst/plans/logical/resolve_connector_references.hpp"
#include "lemo/catalyst/plans/logical/row_level_predicate_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_write_commands.hpp"
#include <limits>
#include <unordered_map>

namespace lemo::catalyst {
namespace {
using Ordinals = std::unordered_map<ExprId, int32_t, ExprIdHash>;

template<class Output> ProjectingInternalRow build_projection(const LogicalPlan::Attributes &attributes,
        const Output &query_output, const Ordinals &ordinals) {
    PlanSchema schema;
    std::vector<int32_t> indices;
    for (const auto &attribute : attributes) {
        const auto index = ordinals.at(attribute->expr_id());
        indices.push_back(index);
        schema.fields.push_back({attribute->name(), attribute->data_type(), query_output.at(index)->nullable(),
            attribute->metadata(), attribute->type_annotations()});
    }
    return {std::move(schema), std::move(indices)};
}
LogicalPlan::Attributes operation_attributes(const connector::RowLevelOperation::References &references,
        const LogicalPlan::Ptr &relation) {
    LogicalPlan::Attributes attributes;
    auto access = CurrentAccess::get();
    for (const auto &reference : resolve_connector_references(references, relation)) {
        const auto attribute = access.cast<const AttributeReference>(reference);
        if (!attribute) throw std::logic_error("UPDATE row-level fields must resolve to direct attributes");
        attributes.push_back(attribute);
    }
    return attributes;
}

PlanningBorrow<const Literal> null_value(PlanningOwnerAccess &access, const AttributePtr &attribute) {
    return NodeFactory<Literal>::make(access, duckdb::Value(attribute->data_type()), attribute->type_annotations());
}

LogicalPlan::Ptr build_delta(PlanningOwnerAccess &access, const connector::SupportsDelta &operation,
        const UpdateTable &update, const LogicalPlan::Ptr &read, const LogicalPlan::Ptr &write,
        const LogicalPlan::Ptr &original, const Expression::Ptr &condition, const Ordinals &ordinals,
        const LogicalPlan::Attributes &row_ids, const LogicalPlan::Attributes &metadata) {
    const auto row = original->output();
    const auto read_output = read->output();
    const auto assignments = update.assignments();
    const auto matched = NodeFactory<Filter>::make(access, condition, read);
    LogicalPlan::Ptr query;
    WriteDeltaProjections projections{{}, ProjectingInternalRow({}, {}), {}};
    const auto row_id_keys = AttributeSet::from_expressions(Expression::Children(row_ids.begin(), row_ids.end()));

    if (operation.represent_update_as_delete_and_insert()) {
        Expression::Children deleted{NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(RowDeltaUtils::DELETE_OPERATION))};
        Expression::Children reinserted{NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(RowDeltaUtils::REINSERT_OPERATION))};
        for (size_t index = 0; index < read_output.size(); ++index) {
            const auto &attribute = read_output[index];
            const bool is_row = index < row.size();
            const bool preserve_on_delete = is_row ? row_id_keys.contains(*attribute)
                : MetadataAttribute::is_preserved_on_delete(*attribute);
            deleted.push_back(preserve_on_delete ? Expression::Ptr(attribute) : Expression::Ptr(null_value(access, attribute)));
            if (is_row) reinserted.push_back(assignments[index]->value());
            else reinserted.push_back(MetadataAttribute::is_preserved_on_reinsert(*attribute)
                ? Expression::Ptr(attribute) : Expression::Ptr(null_value(access, attribute)));
        }

        LogicalPlan::Attributes output{NodeFactory<AttributeReference>::make(access,
            RowDeltaUtils::OPERATION_COLUMN, duckdb::LogicalType::INTEGER, false)};
        for (size_t index = 0; index < read_output.size(); ++index) {
            const auto &attribute = read_output[index];
            const bool nullable = deleted[index + 1]->nullable() || reinserted[index + 1]->nullable();
            output.push_back(NodeFactory<AttributeReference>::make(access, attribute->name(),
                attribute->data_type(), nullable, attribute->metadata(), ExprId::new_expr_id(),
                std::vector<std::string>{}, attribute->type_annotations()));
        }
        projections.row_projection = build_projection(row, reinserted, ordinals);
        projections.row_id_projection = build_projection(row_ids, deleted, ordinals);
        if (!metadata.empty()) projections.metadata_projection = build_projection(metadata, output, ordinals);
        query = NodeFactory<Expand>::make(access, Expand::Projections{std::move(deleted), std::move(reinserted)}, output, matched);
    } else {
        Project::ProjectList projected{NodeFactory<Alias>::make(access,
            NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(RowDeltaUtils::UPDATE_OPERATION)),
            RowDeltaUtils::OPERATION_COLUMN)};
        for (size_t index = 0; index < read_output.size(); ++index) {
            const auto &attribute = read_output[index];
            if (index < row.size()) {
                projected.push_back(NodeFactory<Alias>::make(access, assignments[index]->value(), attribute->name()));
            } else if (MetadataAttribute::is_preserved_on_update(*attribute)) {
                projected.push_back(attribute);
            } else {
                projected.push_back(NodeFactory<Alias>::make(access, null_value(access, attribute),
                    attribute->name(), ExprId::new_expr_id(), std::vector<std::string>{}, attribute->metadata()));
            }
        }
        auto row_id_ordinals = ordinals;
        for (size_t index = 0; index < row.size(); ++index) {
            const auto &attribute = row[index];
            if (!row_id_keys.contains(*attribute) || attribute->semantic_equals(*assignments[index]->value())) continue;
            if (projected.size() > static_cast<size_t>(std::numeric_limits<int32_t>::max()))
                throw std::overflow_error("UPDATE row ID projection ordinal exceeds Int32");
            row_id_ordinals.at(attribute->expr_id()) = static_cast<int32_t>(projected.size());
            projected.push_back(NodeFactory<Alias>::make(access, attribute,
                std::string(RowDeltaUtils::ORIGINAL_ROW_ID_VALUE_PREFIX) + attribute->name()));
        }
        query = NodeFactory<Project>::make(access, std::move(projected), matched);
        const auto output = query->output();
        projections.row_projection = build_projection(row, output, ordinals);
        projections.row_id_projection = build_projection(row_ids, output, row_id_ordinals);
        if (!metadata.empty()) projections.metadata_projection = build_projection(metadata, output, ordinals);
    }
    const auto replacement = NodeFactory<WriteDelta>::make(access, write, condition, query, original, std::move(projections));
    replacement->copy_tags_from(update);
    return replacement;
}
} // namespace

LogicalPlan::Ptr RewriteUpdateTable::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null UPDATE rewrite plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::COMMAND);
    }, unknown_rule_id, [](const Ptr &node) -> std::optional<Ptr> {
        auto access = CurrentAccess::get();
        const auto update = access.cast<const UpdateTable>(node);
        if (!update || !update->resolved() || !update->rewritable() || update->skip_schema_resolution()) return {};

        auto target = update->table();
        while (const auto alias = access.cast<const SubqueryAlias>(target)) target = alias->child();
        const auto relation = access.cast<const DataSourceV2Relation>(target);
        if (!relation) return {};

        const auto condition = update->condition().value_or(Literal::true_literal());
        if (condition->data_type() != duckdb::LogicalType::BOOLEAN) return {};
        const bool has_subquery = SubqueryExpression<LogicalPlan>::has_subquery(*condition);
        const auto row = relation->output();
        for (const auto &attribute : row)
            if (attribute->metadata().contains("__CHAR_VARCHAR_TYPE_STRING")) return {};
        if (!update->aligned()) return {};
        const auto assignments = update->assignments();
        for (size_t index = 0; index < row.size(); ++index) {
            const auto key = access.cast<const AttributeReference>(assignments[index]->key());
            if (!key || key->expr_id() != row[index]->expr_id()) return {};
        }

        const auto capability = access.cast<const SupportsRowLevelOperations>(relation->table());
        const auto info = NodeFactory<connector::RowLevelOperationInfoImpl>::make(access,
            connector::RowLevelOperation::Command::UPDATE, CaseInsensitiveStringMap{});
        const auto builder = capability->new_row_level_operation_builder(info);
        if (!builder) throw std::logic_error("UPDATE row-level operation builder is missing");
        const auto operation = builder->build();
        if (!operation || operation->command() != connector::RowLevelOperation::Command::UPDATE)
            throw std::logic_error("UPDATE row-level operation is missing or has the wrong command");
        const auto delta = access.cast<const connector::SupportsDelta>(operation);
        const auto operation_table = NodeFactory<connector::RowLevelOperationTable>::make(access, relation->table(), operation);
        const auto metadata = operation_attributes(operation->required_metadata_attributes(), relation);
        const auto row_ids = delta ? operation_attributes(delta->row_id(), relation) : LogicalPlan::Attributes{};
        std::string nullable_ids;
        for (const auto &attribute : row_ids) {
            if (!attribute->nullable()) continue;
            if (!nullable_ids.empty()) nullable_ids += ", ";
            nullable_ids += attribute->simple_string(25);
        }
        if (!nullable_ids.empty())
            throw AnalysisException("NULLABLE_ROW_ID_ATTRIBUTES", "42000", {{"nullableRowIdAttrs", nullable_ids}},
                update->origin(), "UPDATE row ID attributes must be non-nullable");

        LogicalPlan::Attributes read_output;
        Ordinals ordinals;
        const auto append = [&](const LogicalPlan::Attributes &attributes) {
            for (const auto &attribute : attributes) {
                if (read_output.size() >= static_cast<size_t>(std::numeric_limits<int32_t>::max()))
                    throw std::overflow_error("UPDATE projection ordinal exceeds Int32");
                if (ordinals.emplace(attribute->expr_id(), static_cast<int32_t>(read_output.size() + 1)).second)
                    read_output.push_back(attribute);
            }
        };
        append(row);
        if (read_output.size() != row.size()) throw std::logic_error("UPDATE target has duplicate output identities");
        append(row_ids);
        append(metadata);

        const auto read = NodeFactory<DataSourceV2Relation>::make(access, operation_table, read_output,
            relation->catalog(), relation->identifier(), relation->options());
        const auto write = NodeFactory<DataSourceV2Relation>::make(access, operation_table, row,
            relation->catalog(), relation->identifier(), relation->options());
        if (delta)
            return build_delta(access, *delta, *update, read, write, relation, condition, ordinals, row_ids, metadata);
        const auto operation_column = NodeFactory<Alias>::make(access,
            NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(RowDeltaUtils::WRITE_WITH_METADATA_OPERATION)),
            RowDeltaUtils::OPERATION_COLUMN);
        const auto update_condition = has_subquery ? Expression::Ptr(Literal::true_literal()) : condition;
        Project::ProjectList projected;
        if (!has_subquery) projected.push_back(operation_column);
        for (size_t index = 0; index < read_output.size(); ++index) {
            const auto &attribute = read_output[index];
            if (index < row.size()) {
                const auto value = NodeFactory<If>::make(access, update_condition, assignments[index]->value(), attribute);
                projected.push_back(NodeFactory<Alias>::make(access, value, attribute->name()));
            } else if (MetadataAttribute::is_preserved_on_update(*attribute)) {
                projected.push_back(attribute);
            } else {
                const auto null = null_value(access, attribute);
                const auto value = NodeFactory<If>::make(access, update_condition, null, attribute);
                projected.push_back(NodeFactory<Alias>::make(access, value, attribute->name(), ExprId::new_expr_id(),
                    std::vector<std::string>{}, attribute->metadata()));
            }
        }
        LogicalPlan::Ptr matched_input = read;
        if (has_subquery) matched_input = NodeFactory<Filter>::make(access, condition, read);
        LogicalPlan::Ptr query = NodeFactory<Project>::make(access, std::move(projected), matched_input);
        if (has_subquery) {
            // The complement includes NULL, matching Spark's NOT (condition <=> true).
            const auto non_null = NodeFactory<Coalesce>::make(access,
                Expression::Children{condition, Literal::false_literal()});
            const auto remaining = NodeFactory<Filter>::make(access, NodeFactory<Not>::make(access, non_null), read);
            const auto branches = NodeFactory<Union>::make(access, query, remaining);
            const auto deduplicated = NodeFactory<DeduplicateRelations>::make(access)->apply(branches);
            const auto output = deduplicated->output();
            Project::ProjectList with_operation{operation_column};
            with_operation.insert(with_operation.end(), output.begin(), output.end());
            query = NodeFactory<Project>::make(access, std::move(with_operation), deduplicated);
        }
        const auto query_output = query->output();
        ReplaceDataProjections projections{build_projection(row, query_output, ordinals), {}};
        if (!metadata.empty()) projections.metadata_projection = build_projection(metadata, query_output, ordinals);
        const auto replacement = NodeFactory<ReplaceData>::make(access, write, condition, query, relation,
            std::move(projections), std::optional<Expression::Ptr>{condition});
        replacement->copy_tags_from(*update);
        return replacement;
    });
}
} // namespace lemo::catalyst
