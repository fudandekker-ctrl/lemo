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
LogicalPlan::Ptr ResolveRowLevelCommandAssignments::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null row-level assignment plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::COMMAND);
    }, rule_id(), [](const Ptr &node) -> std::optional<Ptr> {
        auto access = CurrentAccess::get();
        const auto update = access.cast<const UpdateTable>(node);
        if (!update || !update->resolved() || update->skip_schema_resolution() ||
                !update->rewritable()) return {};

        const auto table = update->table();
        const auto output = table->output();
        for (const auto &column : output)
            if (column->metadata().contains("__CHAR_VARCHAR_TYPE_STRING")) return {};
        const auto target_attributes = table->output_set();
        std::unordered_map<ExprId, Expression::Ptr, ExprIdHash> values;
        const auto assignments = update->assignments();
        for (const auto &assignment : assignments) {
            const auto key = access.cast<const AttributeReference>(assignment->key());
            if (!key || !target_attributes.contains(*key)) return {};
            if (!values.emplace(key->expr_id(), assignment->value()).second)
                throw AnalysisException("DATATYPE_MISMATCH.INVALID_ROW_LEVEL_OPERATION_ASSIGNMENTS", "42K09",
                    {{"errors", "Multiple assignments for '" + key->name() + "'"}},
                    assignment->origin(), "UPDATE assigns the same target column more than once");
        }

        if (update->aligned()) return {};

        MergeAction::Assignments aligned;
        aligned.reserve(output.size());
        for (const auto &column : output) {
            const auto value = values.find(column->expr_id());
            const Expression::Ptr expression = value == values.end() ? Expression::Ptr(column) : value->second;
            if (!write_schema_description::compatible_type(expression->data_type(), column->data_type(),
                    expression->type_annotations(), column->type_annotations()) ||
                    (!column->nullable() && expression->nullable())) return {};
            aligned.push_back(NodeFactory<Assignment>::make(access, column, expression));
        }
        const auto replacement = NodeFactory<UpdateTable>::make(access, table, std::move(aligned), update->condition());
        replacement->copy_tags_from(*update);
        return replacement;
    });
}
} // namespace lemo::catalyst
