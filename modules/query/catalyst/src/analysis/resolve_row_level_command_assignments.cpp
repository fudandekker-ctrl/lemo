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
#include "lemo/catalyst/analysis/resolve_row_level_command_assignments.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/plans/logical/row_level_predicate_commands.hpp"
#include "lemo/catalyst/plans/logical/write_schema_compatibility.hpp"
#include <unordered_map>

namespace lemo::catalyst {
namespace {
using Assignments = MergeAction::Assignments;
using Actions = MergeIntoTable::Actions;
enum class AssignmentKind { Update, Insert };

std::optional<Assignments> align_assignments(PlanningOwnerAccess &access, const LogicalPlan::Ptr &table,
        const Assignments &assignments, AssignmentKind kind) {
    const auto output = table->output();
    for (const auto &column : output)
        if (column->metadata().contains("__CHAR_VARCHAR_TYPE_STRING")) return {};

    const auto target_attributes = table->output_set();
    std::unordered_map<ExprId, PlanningBorrow<const Assignment>, ExprIdHash> by_column;
    for (const auto &assignment : assignments) {
        const auto key = access.cast<const AttributeReference>(assignment->key());
        if (!key || !target_attributes.contains(*key)) return {};
        if (!by_column.emplace(key->expr_id(), assignment).second)
            throw AnalysisException("DATATYPE_MISMATCH.INVALID_ROW_LEVEL_OPERATION_ASSIGNMENTS", "42K09",
                {{"errors", "Multiple assignments for '" + key->name() + "'"}},
                assignment->origin(), "Row-level command assigns the same target column more than once");
    }

    Assignments aligned;
    aligned.reserve(output.size());
    for (const auto &column : output) {
        const auto found = by_column.find(column->expr_id());
        if (found == by_column.end() && kind == AssignmentKind::Insert) return {};
        const auto assignment = found == by_column.end() ? PlanningBorrow<const Assignment>{} : found->second;
        const Expression::Ptr value = assignment ? assignment->value() : Expression::Ptr(column);
        if (!write_schema_description::compatible_type(value->data_type(), column->data_type(),
                value->type_annotations(), column->type_annotations()) ||
                (!column->nullable() && value->nullable())) return {};
        if (assignment && assignment->key()->fast_equals(*column)) {
            aligned.push_back(assignment);
        } else {
            aligned.push_back(NodeFactory<Assignment>::make(access, column, value));
        }
    }
    return aligned;
}

std::optional<Actions> align_actions(PlanningOwnerAccess &access, const LogicalPlan::Ptr &target,
        const Actions &actions) {
    Actions aligned;
    aligned.reserve(actions.size());
    for (const auto &action : actions) {
        if (access.cast<const DeleteAction>(action)) {
            aligned.push_back(action);
            continue;
        }
        const bool insert = bool(access.cast<const InsertAction>(action));
        if (!insert && !access.cast<const UpdateAction>(action)) return {};
        const auto assignments = action->assignments();
        auto replacement = align_assignments(access, target, assignments,
            insert ? AssignmentKind::Insert : AssignmentKind::Update);
        if (!replacement) return {};
        if (*replacement == assignments) {
            aligned.push_back(action);
            continue;
        }
        auto rewritten = CurrentOrigin::with_origin(action->origin(), [&]() -> PlanningBorrow<const MergeAction> {
            if (insert) return NodeFactory<InsertAction>::make(access, action->condition(), std::move(*replacement));
            return NodeFactory<UpdateAction>::make(access, action->condition(), std::move(*replacement));
        });
        rewritten->copy_tags_from(*action);
        aligned.push_back(rewritten);
    }
    return aligned;
}
} // namespace

LogicalPlan::Ptr ResolveRowLevelCommandAssignments::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null row-level assignment plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::COMMAND);
    }, rule_id(), [](const Ptr &node) -> std::optional<Ptr> {
        auto access = CurrentAccess::get();
        if (const auto update = access.cast<const UpdateTable>(node)) {
            if (!update->resolved() || update->skip_schema_resolution() || !update->rewritable()) return {};
            const auto assignments = update->assignments();
            auto aligned = align_assignments(access, update->table(), assignments, AssignmentKind::Update);
            if (!aligned || *aligned == assignments) return {};
            const auto replacement = NodeFactory<UpdateTable>::make(access, update->table(),
                std::move(*aligned), update->condition());
            replacement->copy_tags_from(*update);
            return replacement;
        }
        if (const auto merge = access.cast<const MergeIntoTable>(node)) {
            if (!merge->resolved() || merge->skip_schema_resolution() ||
                    !merge->rewritable() || !merge->duplicate_resolved()) return {};
            const auto target = merge->target_table();
            const auto matched = merge->matched_actions();
            const auto unmatched = merge->not_matched_actions();
            const auto by_source = merge->not_matched_by_source_actions();
            auto aligned_matched = align_actions(access, target, matched);
            if (!aligned_matched) return {};
            auto aligned_unmatched = align_actions(access, target, unmatched);
            if (!aligned_unmatched) return {};
            auto aligned_by_source = align_actions(access, target, by_source);
            if (!aligned_by_source) return {};
            if (*aligned_matched == matched && *aligned_unmatched == unmatched && *aligned_by_source == by_source) return {};
            const auto replacement = NodeFactory<MergeIntoTable>::make(access, target, merge->source_table(),
                merge->merge_condition(), std::move(*aligned_matched), std::move(*aligned_unmatched),
                std::move(*aligned_by_source), merge->with_schema_evolution());
            replacement->copy_tags_from(*merge);
            return replacement;
        }
        return {};
    });
}
} // namespace lemo::catalyst
