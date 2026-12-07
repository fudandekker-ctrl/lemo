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
}

LogicalPlan::Ptr RewriteMergeIntoTable::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null MERGE rewrite plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::COMMAND);
    }, unknown_rule_id, [](const Ptr &node) -> std::optional<Ptr> {
        auto access = CurrentAccess::get();
        const auto merge = access.cast<const MergeIntoTable>(node);
        if (!merge || !merge->resolved() || !merge->duplicate_resolved() || !merge->rewritable() ||
            merge->skip_schema_resolution() || merge->with_schema_evolution() ||
            !merge->matched_actions().empty() || !merge->not_matched_by_source_actions().empty()) return {};

        const auto actions = merge->not_matched_actions();
        if (actions.empty()) return {};

        auto target = merge->target_table();
        while (const auto alias = access.cast<const SubqueryAlias>(target)) target = alias->child();
        const auto relation = access.cast<const DataSourceV2Relation>(target);
        if (!relation) return {};
        const auto output = relation->output();
        for (const auto &column : output)
            if (column->metadata().contains("__CHAR_VARCHAR_TYPE_STRING")) return {};
        if (!merge->aligned()) return {};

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
