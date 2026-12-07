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
#include "lemo/catalyst/analysis/rewrite_merge_into_table.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "lemo/catalyst/plans/logical/row_level_predicate_commands.hpp"
#include "lemo/catalyst/plans/logical/merge_rows.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/v2_write_commands.hpp"
#include "lemo/catalyst/connector/write/row_level_operation_table.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/metadata_attribute.hpp"
#include "lemo/catalyst/expressions/monotonically_increasing_id.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/catalyst/plans/logical/resolve_connector_references.hpp"
#include <limits>
#include <unordered_map>
#include "lemo/catalyst/expressions/boolean_expressions.hpp"

namespace lemo::catalyst {
namespace {
void validate_condition(const char *name, const Expression::Ptr &condition) {
    const char *error = nullptr;
    if (!condition->deterministic()) error = "UNSUPPORTED_MERGE_CONDITION.NON_DETERMINISTIC";
    else if (SubqueryExpression<LogicalPlan>::has_subquery(*condition))
        error = "UNSUPPORTED_MERGE_CONDITION.SUBQUERY";
    else if (AggregateExpression::contains_aggregate(*condition))
        error = "UNSUPPORTED_MERGE_CONDITION.AGGREGATE";
    if (error)
        throw AnalysisException(error, "42K0E", {{"condName", name}, {"cond", condition->sql()}},
            condition->origin(), std::string("Unsupported MERGE ") + name + " condition");
}

ProjectingInternalRow merge_projection(const LogicalPlan::Attributes &output, size_t start, size_t count,
        const std::vector<bool> &nullable, size_t nullable_start) {
    PlanSchema schema;
    std::vector<int32_t> ordinals;
    for (size_t index = start; index < start + count; ++index) {
        const auto &field = output[index];
        schema.fields.push_back({field->name(), field->data_type(), nullable[nullable_start + index - start],
            field->metadata(), field->type_annotations()});
        ordinals.push_back(static_cast<int32_t>(index));
    }
    return {std::move(schema), std::move(ordinals)};
}

std::optional<MergeRows::Instructions> group_instructions(PlanningOwnerAccess &access,
        const MergeIntoTable::Actions &actions, bool insert_group, const AttributeSet &inputs,
        const LogicalPlan::Attributes &row, const LogicalPlan::Attributes &metadata) {
    MergeRows::Instructions instructions;
    for (const auto &action : actions) {
        const bool insert = bool(access.cast<const InsertAction>(action));
        const bool update = bool(access.cast<const UpdateAction>(action));
        const bool remove = bool(access.cast<const DeleteAction>(action));
        if (insert_group ? !insert : !update && !remove) return {};
        auto predicate = action->condition().value_or(Literal::true_literal());
        validate_condition(insert ? "INSERT" : update ? "UPDATE" : "DELETE", predicate);
        if (predicate->data_type() != duckdb::LogicalType::BOOLEAN ||
            !predicate->references().subset_of(inputs)) return {};
        if (remove) {
            instructions.push_back(NodeFactory<MergeRows::Discard>::make(access, predicate));
            continue;
        }
        const auto assignments = action->assignments();
        Expression::Children values{NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(
            insert ? RowDeltaUtils::WRITE_OPERATION : RowDeltaUtils::WRITE_WITH_METADATA_OPERATION))};
        for (size_t index = 0; index < row.size(); ++index) {
            const auto key = access.cast<const AttributeReference>(assignments[index]->key());
            const auto value = assignments[index]->value();
            if (!key || key->expr_id() != row[index]->expr_id() || !value->references().subset_of(inputs)) return {};
            values.push_back(value);
        }
        for (const auto &attribute : metadata) {
            if (update && MetadataAttribute::is_preserved_on_update(*attribute)) values.push_back(attribute);
            else values.push_back(NodeFactory<Literal>::make(access, duckdb::Value(attribute->data_type()),
                attribute->type_annotations()));
        }
        instructions.push_back(NodeFactory<MergeRows::Keep>::make(access, predicate, std::move(values)));
    }
    return instructions;
}

using Ordinals = std::unordered_map<ExprId, size_t, ExprIdHash>;

PlanningBorrow<const Join> merge_join(PlanningOwnerAccess &access, const LogicalPlan::Ptr &target,
        const LogicalPlan::Ptr &source, const JoinType::Ptr &type, const Expression::Ptr &condition, bool checked) {
    const auto target_fields = target->output();
    const auto source_fields = source->output();
    Project::ProjectList target_project;
    if (checked) target_project.push_back(NodeFactory<Alias>::make(access,
        NodeFactory<MonotonicallyIncreasingID>::make(access), MergeRows::row_id));
    target_project.insert(target_project.end(), target_fields.begin(), target_fields.end());
    target_project.push_back(NodeFactory<Alias>::make(access, Literal::true_literal(), "__row_from_target"));
    Project::ProjectList source_project(source_fields.begin(), source_fields.end());
    source_project.push_back(NodeFactory<Alias>::make(access, Literal::true_literal(), "__row_from_source"));
    const auto hint = checked ? JoinHint{HintInfo{NO_BROADCAST_AND_REPLICATION}, {}} : JoinHint::NONE;
    return NodeFactory<Join>::make(access, NodeFactory<Project>::make(access, std::move(target_project), target),
        NodeFactory<Project>::make(access, std::move(source_project), source), type, condition, hint);
}

struct DeltaMergeLayout {
    LogicalPlan::Attributes read;
    LogicalPlan::Attributes ids;
    LogicalPlan::Attributes metadata;
    std::vector<size_t> original_ids;
    size_t data_width;
    bool split;
};

std::optional<MergeRows::Instructions> delta_instructions(PlanningOwnerAccess &access,
        const MergeIntoTable::Actions &actions, bool insert_group, const AttributeSet &inputs,
        const DeltaMergeLayout &layout) {
    const auto ids = AttributeSet::from_expressions(Expression::Children(layout.ids.begin(), layout.ids.end()));
    MergeRows::Instructions result;
    for (const auto &action : actions) {
        const bool insert = bool(access.cast<const InsertAction>(action));
        const bool update = bool(access.cast<const UpdateAction>(action));
        const bool remove = bool(access.cast<const DeleteAction>(action));
        if (insert_group ? !insert : !update && !remove) return {};
        const auto predicate = action->condition().value_or(Literal::true_literal());
        validate_condition(insert ? "INSERT" : update ? "UPDATE" : "DELETE", predicate);
        if (predicate->data_type() != duckdb::LogicalType::BOOLEAN ||
            !predicate->references().subset_of(inputs)) return {};
        const auto assignments = action->assignments();
        for (size_t index = 0; index < assignments.size(); ++index) {
            const auto key = access.cast<const AttributeReference>(assignments[index]->key());
            if (!key || key->expr_id() != layout.read[index]->expr_id() ||
                !assignments[index]->value()->references().subset_of(inputs)) return {};
        }
        const auto values = [&](int32_t operation) {
            Expression::Children output{NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(operation))};
            const auto null = [&](const AttributePtr &attribute) {
                return NodeFactory<Literal>::make(access, duckdb::Value(attribute->data_type()),
                    attribute->type_annotations());
            };
            for (size_t index = 0; index < layout.read.size(); ++index) {
                const auto &attribute = layout.read[index];
                if (index < layout.data_width) {
                    if (operation != RowDeltaUtils::DELETE_OPERATION) output.push_back(assignments[index]->value());
                    else if (ids.contains(*attribute)) output.push_back(attribute);
                    else output.push_back(null(attribute));
                } else {
                    const bool preserve = operation == RowDeltaUtils::DELETE_OPERATION
                        ? MetadataAttribute::is_preserved_on_delete(*attribute)
                        : operation == RowDeltaUtils::UPDATE_OPERATION
                        ? MetadataAttribute::is_preserved_on_update(*attribute)
                        : operation == RowDeltaUtils::REINSERT_OPERATION
                        && MetadataAttribute::is_preserved_on_reinsert(*attribute);
                    if (preserve) output.push_back(attribute);
                    else output.push_back(null(attribute));
                }
            }
            for (const auto index : layout.original_ids) {
                if (operation == RowDeltaUtils::INSERT_OPERATION) output.push_back(null(layout.read[index]));
                else output.push_back(layout.read[index]);
            }
            return output;
        };
        if (update && layout.split) {
            result.push_back(NodeFactory<MergeRows::Split>::make(access, predicate,
                values(RowDeltaUtils::DELETE_OPERATION), values(RowDeltaUtils::REINSERT_OPERATION)));
        } else {
            result.push_back(NodeFactory<MergeRows::Keep>::make(access, predicate, values(
                insert ? RowDeltaUtils::INSERT_OPERATION : remove ? RowDeltaUtils::DELETE_OPERATION : RowDeltaUtils::UPDATE_OPERATION)));
        }
    }
    return result;
}

std::optional<LogicalPlan::Ptr> rewrite_delta_merge(PlanningOwnerAccess &access, const MergeIntoTable &merge,
        const PlanningBorrow<const DataSourceV2Relation> &relation,
        const PlanningBorrow<const connector::SupportsDelta> &operation, bool checked) {
    const auto row = relation->output();
    DeltaMergeLayout layout{row, {}, {}, {}, row.size(), operation->represent_update_as_delete_and_insert()};
    Ordinals ordinals;
    for (size_t index = 0; index < row.size(); ++index) ordinals.emplace(row[index]->expr_id(), index + 1);
    const auto add_fields = [&](const connector::RowLevelOperation::References &references, LogicalPlan::Attributes &fields) {
        for (const auto &named : resolve_connector_references(references, relation)) {
            const auto attribute = access.cast<const AttributeReference>(named);
            if (!attribute) return false;
            fields.push_back(attribute);
            if (ordinals.emplace(attribute->expr_id(), layout.read.size() + 1).second) layout.read.push_back(attribute);
        }
        return true;
    };
    if (!add_fields(operation->row_id(), layout.ids) ||
        !add_fields(operation->required_metadata_attributes(), layout.metadata)) return {};
    for (const auto &id : layout.ids)
        if (id->nullable())
            throw AnalysisException("NULLABLE_ROW_ID_ATTRIBUTES", "42000",
                {{"nullableRowIdAttrs", id->simple_string(25)}}, merge.origin(), "MERGE row ID attributes must be non-nullable");

    auto id_ordinals = ordinals;
    if (!layout.split) {
        for (const auto &id : layout.ids) {
            const size_t slot = ordinals.at(id->expr_id()) - 1;
            if (slot >= row.size()) continue;
            bool changes = false;
            for (const auto &actions : {merge.matched_actions(), merge.not_matched_by_source_actions()})
                for (const auto &action : actions)
                    if (const auto update = access.cast<const UpdateAction>(action))
                        changes = changes || !id->semantic_equals(*update->assignments()[slot]->value());
            if (!changes) continue;
            id_ordinals.at(id->expr_id()) = layout.read.size() + layout.original_ids.size() + 1;
            layout.original_ids.push_back(slot);
        }
    }
    const auto source = merge.source_table();
    auto matched = delta_instructions(access, merge.matched_actions(), false,
        relation->output_set().united(source->output_set()), layout);
    auto inserts = delta_instructions(access, merge.not_matched_actions(), true, source->output_set(), layout);
    auto target_only = delta_instructions(access, merge.not_matched_by_source_actions(), false, relation->output_set(), layout);
    if (!matched || !inserts || !target_only) return {};

    const auto operation_table = NodeFactory<connector::RowLevelOperationTable>::make(access, relation->table(), operation);
    const auto read = NodeFactory<DataSourceV2Relation>::make(access, operation_table, layout.read,
        relation->catalog(), relation->identifier(), relation->options());
    const auto write = NodeFactory<DataSourceV2Relation>::make(access, operation_table, row,
        relation->catalog(), relation->identifier(), relation->options());
    JoinType::Ptr type;
    if (target_only->empty() && inserts->empty()) type = NodeFactory<Inner>::make(access);
    else if (target_only->empty()) type = NodeFactory<RightOuter>::make(access);
    else if (inserts->empty()) type = NodeFactory<LeftOuter>::make(access);
    else type = NodeFactory<FullOuter>::make(access);
    Expression::Ptr join_condition = merge.merge_condition();
    LogicalPlan::Ptr target_input = read;
    if (target_only->empty()) {
        Expression::Children target_terms, join_terms;
        for (const auto &term : PredicateHelper::split_conjunctive_predicates(join_condition)) {
            auto &terms = term->references().subset_of(relation->output_set()) ? target_terms : join_terms;
            terms.push_back(term);
        }
        const auto conjunction = [&](const Expression::Children &terms) -> Expression::Ptr {
            if (terms.empty()) return Literal::true_literal();
            auto result = terms.front();
            for (size_t index = 1; index < terms.size(); ++index) result = NodeFactory<And>::make(access, result, terms[index]);
            return result;
        };
        if (!target_terms.empty()) target_input = NodeFactory<Filter>::make(access, conjunction(target_terms), read);
        join_condition = conjunction(join_terms);
    }
    const auto join = merge_join(access, target_input, source, type, join_condition, checked);
    const auto joined = join->output();
    const auto has_target = NodeFactory<IsNotNull>::make(access, joined[layout.read.size() + size_t(checked)]);
    const auto has_source = NodeFactory<IsNotNull>::make(access, joined.back());

    auto physical_fields = layout.read;
    for (const size_t slot : layout.original_ids) physical_fields.push_back(layout.read[slot]);
    if (physical_fields.size() >= static_cast<size_t>(std::numeric_limits<int32_t>::max()))
        throw std::overflow_error("MERGE projection ordinal exceeds Int32");
    std::vector<bool> nullable(physical_fields.size() + 1), row_nullable(nullable), id_nullable(nullable), metadata_nullable(nullable);
    for (const auto *group : {&*matched, &*inserts, &*target_only}) {
        for (const auto &instruction : *group) {
            for (const auto &values : instruction->outputs()) {
                const auto op = access.cast<const Literal>(values.front())->value().GetValue<int32_t>();
                for (size_t index = 1; index < values.size(); ++index) {
                    const bool is_null = values[index]->nullable();
                    nullable[index] = nullable[index] || is_null;
                    if (op != RowDeltaUtils::DELETE_OPERATION) row_nullable[index] = row_nullable[index] || is_null;
                    if (op == RowDeltaUtils::DELETE_OPERATION || op == RowDeltaUtils::UPDATE_OPERATION)
                        id_nullable[index] = id_nullable[index] || is_null;
                    if (op != RowDeltaUtils::INSERT_OPERATION) metadata_nullable[index] = metadata_nullable[index] || is_null;
                }
            }
        }
    }
    LogicalPlan::Attributes output{NodeFactory<AttributeReference>::make(access,
        RowDeltaUtils::OPERATION_COLUMN, duckdb::LogicalType::INTEGER, false)};
    for (size_t index = 0; index < physical_fields.size(); ++index) {
        const auto &attribute = physical_fields[index];
        const auto name = index < layout.read.size() ? attribute->name()
            : std::string(RowDeltaUtils::ORIGINAL_ROW_ID_VALUE_PREFIX) + attribute->name();
        output.push_back(NodeFactory<AttributeReference>::make(access, name, attribute->data_type(),
            static_cast<bool>(nullable[index + 1]), attribute->metadata(), ExprId::new_expr_id(),
            std::vector<std::string>{}, attribute->type_annotations()));
    }
    const auto project = [](const LogicalPlan::Attributes &fields, const Ordinals &indices,
            const std::vector<bool> &nullability) {
        PlanSchema schema;
        std::vector<int32_t> slots;
        for (const auto &field : fields) {
            const auto slot = indices.at(field->expr_id());
            schema.fields.push_back({field->name(), field->data_type(), nullability[slot], field->metadata(), field->type_annotations()});
            slots.push_back(static_cast<int32_t>(slot));
        }
        return ProjectingInternalRow(std::move(schema), std::move(slots));
    };
    WriteDeltaProjections projections{row.empty() ? std::optional<ProjectingInternalRow>{}
        : std::optional<ProjectingInternalRow>{project(row, ordinals, row_nullable)},
        project(layout.ids, id_ordinals, id_nullable), {}};
    if (!layout.metadata.empty()) projections.metadata_projection = project(layout.metadata, ordinals, metadata_nullable);
    const auto query = NodeFactory<MergeRows>::make(access, has_source, has_target, std::move(*matched),
        std::move(*inserts), std::move(*target_only), checked, output, join);
    const auto result = NodeFactory<WriteDelta>::make(access, write, merge.merge_condition(), query, relation,
        std::move(projections));
    result->copy_tags_from(merge);
    return result;
}

std::optional<LogicalPlan::Ptr> rewrite_group_merge(PlanningOwnerAccess &access, const MergeIntoTable &merge,
        const PlanningBorrow<const DataSourceV2Relation> &relation) {
    const auto matched = merge.matched_actions();
    const bool checked = !matched.empty() && (matched.size() != 1 ||
        !access.cast<const DeleteAction>(matched.front()) || matched.front()->condition());
    const auto source = merge.source_table();
    const auto condition = merge.merge_condition();
    const auto all_inputs = relation->output_set().united(source->output_set());
    validate_condition("SEARCH", condition);
    if (condition->data_type() != duckdb::LogicalType::BOOLEAN || !condition->references().subset_of(all_inputs)) return {};

    const auto capability = access.cast<const SupportsRowLevelOperations>(relation->table());
    using Op = connector::RowLevelOperation;
    const auto info = NodeFactory<connector::RowLevelOperationInfoImpl>::make(access, Op::Command::MERGE,
        CaseInsensitiveStringMap{});
    const auto builder = capability->new_row_level_operation_builder(info);
    if (!builder) throw std::logic_error("MERGE row-level operation builder is missing");
    const auto operation = builder->build();
    if (!operation || operation->command() != Op::Command::MERGE)
        throw std::logic_error("MERGE row-level operation is missing or has the wrong command");
    if (const auto delta = access.cast<const connector::SupportsDelta>(operation))
        return rewrite_delta_merge(access, merge, relation, delta, checked);
    const auto operation_table = NodeFactory<connector::RowLevelOperationTable>::make(access, relation->table(), operation);
    const auto row = relation->output();
    auto read_fields = row;
    LogicalPlan::Attributes metadata;
    auto read_keys = relation->output_set();
    for (const auto &named : resolve_connector_references(operation->required_metadata_attributes(), relation)) {
        const auto attribute = access.cast<const AttributeReference>(named);
        if (!attribute || read_keys.contains(*attribute)) return {};
        metadata.push_back(attribute);
        read_fields.push_back(attribute);
        read_keys = read_keys.added(attribute);
    }
    if (read_fields.size() >= static_cast<size_t>(std::numeric_limits<int32_t>::max()))
        throw std::overflow_error("MERGE projection ordinal exceeds Int32");

    auto matched_steps = group_instructions(access, matched, false, all_inputs, row, metadata);
    auto insert_steps = group_instructions(access, merge.not_matched_actions(), true, source->output_set(), row, metadata);
    auto target_steps = group_instructions(access, merge.not_matched_by_source_actions(), false, relation->output_set(), row, metadata);
    if (!matched_steps || !insert_steps || !target_steps) return {};

    const auto write_marker = NodeFactory<Literal>::make(access,
        duckdb::Value::INTEGER(RowDeltaUtils::WRITE_WITH_METADATA_OPERATION));
    Expression::Children original{write_marker};
    original.insert(original.end(), read_fields.begin(), read_fields.end());
    const auto keep_original = NodeFactory<MergeRows::Keep>::make(access, Literal::true_literal(), std::move(original));
    matched_steps->push_back(keep_original);
    target_steps->push_back(keep_original);

    const auto read = NodeFactory<DataSourceV2Relation>::make(access, operation_table, read_fields,
        relation->catalog(), relation->identifier(), relation->options());
    const auto write = NodeFactory<DataSourceV2Relation>::make(access, operation_table, row,
        relation->catalog(), relation->identifier(), relation->options());
    JoinType::Ptr join_type = insert_steps->empty() ? JoinType::Ptr(NodeFactory<LeftOuter>::make(access))
        : JoinType::Ptr(NodeFactory<FullOuter>::make(access));
    const auto join = merge_join(access, read, source, join_type, condition, checked);
    const auto joined = join->output();
    const auto has_target = NodeFactory<IsNotNull>::make(access, joined[read_fields.size() + size_t(checked)]);
    const auto has_source = NodeFactory<IsNotNull>::make(access, joined.back());

    const auto merge_nullability = [](std::vector<bool> &nullable, const MergeRows::Instructions &instructions) {
        for (const auto &instruction : instructions)
            for (const auto &values : instruction->outputs())
                for (size_t index = 0; index < nullable.size(); ++index)
                    nullable[index] = nullable[index] || values[index + 1]->nullable();
    };
    std::vector<bool> with_metadata_nullable(read_fields.size(), false);
    merge_nullability(with_metadata_nullable, *matched_steps);
    merge_nullability(with_metadata_nullable, *target_steps);
    auto nullable = with_metadata_nullable;
    merge_nullability(nullable, *insert_steps);
    LogicalPlan::Attributes output{NodeFactory<AttributeReference>::make(access,
        RowDeltaUtils::OPERATION_COLUMN, duckdb::LogicalType::INTEGER, false)};
    for (size_t index = 0; index < read_fields.size(); ++index) {
        const auto &attribute = read_fields[index];
        output.push_back(NodeFactory<AttributeReference>::make(access, attribute->name(), attribute->data_type(),
            static_cast<bool>(nullable[index]), attribute->metadata(), ExprId::new_expr_id(),
            std::vector<std::string>{}, attribute->type_annotations()));
    }
    const auto query = NodeFactory<MergeRows>::make(access, has_source, has_target, std::move(*matched_steps),
        std::move(*insert_steps), std::move(*target_steps), checked, output, join);
    ReplaceDataProjections projections{merge_projection(output, 1, row.size(), nullable, 0), {}};
    if (!metadata.empty()) projections.metadata_projection = merge_projection(output, row.size() + 1, metadata.size(),
        with_metadata_nullable, row.size());

    Expression::Ptr pushable = Literal::true_literal();
    std::optional<Expression::Ptr> group_filter;
    if (merge.not_matched_by_source_actions().empty()) {
        pushable = condition;
        const auto outer = condition->transform_up([&](const Expression::Ptr &value) -> std::optional<Expression::Ptr> {
            const auto attribute = access.cast<const Attribute>(value);
            if (attribute && relation->output_set().contains(*attribute))
                return NodeFactory<OuterReference>::make(access, attribute);
            return {};
        });
        group_filter = NodeFactory<Exists>::make(access, NodeFactory<Filter>::make(access, outer, source),
            SubExprUtils::get_outer_references(*outer));
    }
    const auto result = NodeFactory<ReplaceData>::make(access, write, pushable, query, relation,
        std::move(projections), group_filter);
    result->copy_tags_from(merge);
    return result;
}

}

LogicalPlan::Ptr RewriteMergeIntoTable::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null MERGE rewrite plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::COMMAND);
    }, unknown_rule_id, [](const Ptr &node) -> std::optional<Ptr> {
        auto access = CurrentAccess::get();
        const auto merge = access.cast<const MergeIntoTable>(node);
        if (!merge || !merge->resolved() || !merge->duplicate_resolved() || !merge->rewritable() ||
            merge->skip_schema_resolution() || merge->with_schema_evolution()) return {};

        const auto actions = merge->not_matched_actions();

        auto target = merge->target_table();
        while (const auto alias = access.cast<const SubqueryAlias>(target)) target = alias->child();
        const auto relation = access.cast<const DataSourceV2Relation>(target);
        if (!relation) return {};
        const auto output = relation->output();
        for (const auto &column : output)
            if (column->metadata().contains("__CHAR_VARCHAR_TYPE_STRING")) return {};
        if (!merge->aligned()) return {};
        if (!merge->matched_actions().empty() || !merge->not_matched_by_source_actions().empty())
            return rewrite_group_merge(access, *merge, relation);
        if (actions.empty()) return {};

        const auto condition = merge->merge_condition();
        validate_condition("SEARCH", condition);
        auto source = merge->source_table();
        const auto source_attributes = source->output_set();
        if (condition->data_type() != duckdb::LogicalType::BOOLEAN ||
            !condition->references().subset_of(source_attributes.united(relation->output_set()))) return {};

        MergeRows::Instructions instructions;
        Expression::Ptr single_filter;
        Expression::Children single_values;
        std::vector<bool> nullable(output.size(), false);
        for (const auto &action : actions) {
            const auto insert = access.cast<const InsertAction>(action);
            if (!insert) return {};
            const auto filter = insert->condition();
            if (filter) {
                validate_condition("INSERT", *filter);
                if ((*filter)->data_type() != duckdb::LogicalType::BOOLEAN ||
                    !(*filter)->references().subset_of(source_attributes)) return {};
            }
            const auto assignments = insert->assignments();
            Expression::Children values;
            for (size_t index = 0; index < output.size(); ++index) {
                const auto key = access.cast<const AttributeReference>(assignments[index]->key());
                const auto value = assignments[index]->value();
                if (!key || key->expr_id() != output[index]->expr_id() ||
                    !value->references().subset_of(source_attributes)) return {};
                values.push_back(value);
                nullable[index] = nullable[index] || value->nullable();
            }
            if (actions.size() == 1) {
                if (filter) single_filter = *filter;
                single_values = std::move(values);
            } else {
                instructions.push_back(NodeFactory<MergeRows::Keep>::make(access,
                    filter.value_or(Literal::true_literal()), std::move(values)));
            }
        }

        if (single_filter) source = NodeFactory<Filter>::make(access, single_filter, source);
        const auto join = NodeFactory<Join>::make(access, source, relation,
            NodeFactory<LeftAnti>::make(access), condition);
        Ptr query;
        if (actions.size() == 1) {
            Project::ProjectList projected;
            for (size_t index = 0; index < output.size(); ++index)
                projected.push_back(NodeFactory<Alias>::make(access, single_values[index], output[index]->name()));
            query = NodeFactory<Project>::make(access, std::move(projected), join);
        } else {
            LogicalPlan::Attributes merged_output;
            for (size_t index = 0; index < output.size(); ++index) {
                const auto &column = output[index];
                merged_output.push_back(NodeFactory<AttributeReference>::make(access,
                    column->name(), column->data_type(), static_cast<bool>(nullable[index]), column->metadata(),
                    ExprId::new_expr_id(), std::vector<std::string>{}, column->type_annotations()));
            }
            query = NodeFactory<MergeRows>::make(access, Literal::true_literal(), Literal::false_literal(),
                MergeRows::Instructions{}, instructions, MergeRows::Instructions{}, false, merged_output, join);
        }
        const auto append = AppendData::by_position(relation, query);
        append->copy_tags_from(*merge);
        return append;
    });
}
} // namespace lemo::catalyst
