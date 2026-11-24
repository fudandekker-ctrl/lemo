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
#include "cspark/catalyst/analysis/resolve_inline_tables.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/expressions/eval_helper.hpp"
namespace cspark::catalyst {
namespace {
[[noreturn]] void fail(const std::string &kind, std::map<std::string,std::string> params, const Origin &origin) {
    throw AnalysisException("INVALID_INLINE_TABLE."+kind,"42000",std::move(params),origin,kind);
}
}
EvaluateUnresolvedInlineTable::GCArgs EvaluateUnresolvedInlineTable::prepare(PlanningOwnerAccess &access,PlanningBorrow<const InlineTableTypeCoercion> coercion,
    PlanningBorrow<const InlineTableEvaluator> evaluator) {
    if (!coercion || !evaluator) throw std::invalid_argument("inline analysis requires native binding and evaluation");
    return {{access.member(coercion),access.member(evaluator)}};
}
LogicalPlan::Ptr EvaluateUnresolvedInlineTable::evaluate(const PlanningBorrow<const UnresolvedInlineTable> &table) const {
    if (!table) throw std::invalid_argument("null inline table");
    return table->expressions_resolved() ? evaluate_unresolved_inline_table(*table) : table;
}
void EvaluateUnresolvedInlineTable::validate_input_dimension(const UnresolvedInlineTable &table) const {
    for (size_t r=0;r<table.rows().size();++r) if (table.rows()[r].size()!=table.names().size())
        fail("NUM_COLUMNS_MISMATCH",{{"expectedNumCols",std::to_string(table.names().size())},
            {"actualNumCols",std::to_string(table.rows()[r].size())},{"rowIndex",std::to_string(r)}},table.origin());
}
void EvaluateUnresolvedInlineTable::validate_input_evaluable(const UnresolvedInlineTable &table) const {
    for (const auto &row:table.rows()) for (const auto &e:row) {
        if (e->tree_pattern_bits().contains_pattern(TreePattern::CURRENT_LIKE)) continue;
        const auto prepared=trim_aliases(EvalHelper::prepare_for_eval(e));
        if (!e->resolved() || !prepared->foldable() || !coercion()->evaluable(prepared))
            fail("CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE",{{"expr",AnyTreeNode::quote_json(e->sql())}},e->origin());
    }
}
PlanningBorrow<const ResolvedInlineTable> EvaluateUnresolvedInlineTable::find_common_types_and_cast(const UnresolvedInlineTable &table) const {
    if (table.rows().empty() && !table.names().empty()) throw CatalystInternalError("inline columns/empty rows mismatch",table.origin());
    ResolvedInlineTable::Rows rows(table.rows().size()); LogicalPlan::Attributes output;
    for (size_t col=0;col<table.names().size();++col) {
        Expression::Children column; bool nullable=false;
        for (const auto &row:table.rows()) { column.push_back(row.at(col)); nullable |= row.at(col)->nullable(); }
        const auto target=coercion()->common_type(column);
        if (!target) {
            auto name=table.names()[col]; size_t pos=0;
            while ((pos=name.find('`',pos))!=std::string::npos) { name.insert(pos,1,'`'); pos+=2; }
            fail("INCOMPATIBLE_TYPES_IN_INLINE_TABLE",{{"colName","`"+name+"`"}},table.origin());
        }
        for (size_t r=0;r<column.size();++r)
            rows[r].push_back(column[r]->data_type().EqualsIncludingCollation(target->native_type) ? column[r] : coercion()->cast(column[r],*target));
        output.push_back([&] { auto planning_access = CurrentAccess::get(); return NodeFactory<AttributeReference>::make(planning_access, table.names()[col],target->native_type,nullable,
            Metadata{},ExprId::new_expr_id(),std::vector<std::string>{},target->annotations); }());
    }
    return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<ResolvedInlineTable>::make(planning_access, std::move(rows),std::move(output)); }();
}
LogicalPlan::Ptr EvaluateUnresolvedInlineTable::evaluate_unresolved_inline_table(const UnresolvedInlineTable &table) const {
    validate_input_dimension(table); validate_input_evaluable(table);
    const auto resolved=find_common_types_and_cast(table);
    for (const auto &row:resolved->rows()) for (const auto &e:row)
        if (e->tree_pattern_bits().contains_pattern(TreePattern::CURRENT_LIKE)) return resolved;
    return evaluator()->eval(*resolved);
}
LogicalPlan::Ptr ResolveInlineTables::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null inline analysis plan");
    return plan->resolve_operators_with_pruning([](const TreePatternBits &){return true;},rule_id(),
        [&](const Ptr &p)->std::optional<Ptr> {
            const auto table=CurrentAccess::get().cast<const UnresolvedInlineTable>(p);
            if (table && table->expressions_resolved()) return evaluate()->evaluate_unresolved_inline_table(*table);
            return {};
        });
}
} // namespace cspark::catalyst
