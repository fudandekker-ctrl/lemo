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
#include "lemo/catalyst/optimizer/replace_null_with_false_in_predicate.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/in.hpp"
#include "lemo/catalyst/expressions/in_set.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include <iostream>
#include "lemo/catalyst/expressions/higher_order_functions.hpp"
#include "lemo/catalyst/plans/logical/v2_write_commands.hpp"
#include "lemo/catalyst/plans/logical/row_level_predicate_commands.hpp"
namespace lemo::catalyst {
namespace {
bool null_literal(const Expression::Ptr &expression) {
    const auto literal = CurrentAccess::get().cast<const Literal>(expression);
    return literal && literal->value().IsNull();
}
bool true_literal(const Expression::Ptr &expression) {
    const auto literal = CurrentAccess::get().cast<const Literal>(expression);
    return literal && literal->data_type()==duckdb::LogicalType::BOOLEAN && !literal->value().IsNull() && literal->value().GetValue<bool>();
}
void qualify_elimination(const Expression::Ptr &expression, bool empty) {
    // User-approved native adaptation: preserve errors/volatility and reject
    // residual empty membership, whose default NOT result may be TRUE.
    if (empty || !expression->deterministic() || expression->throwable())
        throw UnsupportedOptimizerPath("ReplaceNullWithFalseInPredicate: NOT membership elimination requires nonempty deterministic nonthrowing native predicate");
}
bool any_search_pattern(const TreePatternBits &bits) {
    return bits.contains_any_pattern({TreePattern::NULL_LITERAL,TreePattern::TRUE_OR_FALSE_LITERAL,TreePattern::INSET});
}
bool any_expression_pattern(const TreePatternBits &bits) {
    return bits.contains_any_pattern({TreePattern::NULL_LITERAL,TreePattern::TRUE_OR_FALSE_LITERAL});
}
}
Expression::Ptr ReplaceNullWithFalseInPredicate::replace_null_with_false(const Expression::Ptr &expression) const {
    if (null_literal(expression) && expression->data_type()==duckdb::LogicalType::BOOLEAN) return Literal::false_literal();
    if (const auto negation = CurrentAccess::get().cast<const Not>(expression)) {
        if (const auto in = CurrentAccess::get().cast<const In>(negation->child())) {
            if (null_literal(in->value()) || std::any_of(in->list().begin(),in->list().end(),null_literal)) {
                qualify_elimination(expression,in->list().empty());
                return Literal::false_literal();
            }
        }
        if (const auto in = CurrentAccess::get().cast<const InSet>(negation->child())) {
            if (null_literal(in->child()) || in->hset().has_null()) {
                qualify_elimination(expression,in->hset().empty());
                return Literal::false_literal();
            }
        }
    }
    if (CurrentAccess::get().cast<const And>(expression) || CurrentAccess::get().cast<const Or>(expression)) {
        return expression->with_new_children({replace_null_with_false(expression->children()[0]),replace_null_with_false(expression->children()[1])});
    }
    if (const auto conditional = CurrentAccess::get().cast<const CaseWhen>(expression); conditional && expression->data_type()==duckdb::LogicalType::BOOLEAN) {
        CaseWhen::Branches branches;
        for (const auto &branch:conditional->branches()) branches.emplace_back(replace_null_with_false(branch.first),replace_null_with_false(branch.second));
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<CaseWhen>::make(access, std::move(branches),conditional->else_value()?replace_null_with_false(conditional->else_value()):Literal::false_literal()); }();
    }
    if (const auto conditional = CurrentAccess::get().cast<const If>(expression); conditional && expression->data_type()==duckdb::LogicalType::BOOLEAN) {
        return expression->with_new_children({replace_null_with_false(conditional->predicate()),replace_null_with_false(conditional->true_value()),replace_null_with_false(conditional->false_value())});
    }
    if (expression->data_type()==duckdb::LogicalType::BOOLEAN) return expression;
    const auto detail="dataType="+expression->data_type().ToString()+", expr="+expression->sql();
    if (options_value().testing) throw std::invalid_argument("_LEGACY_ERROR_TEMP_3215: "+detail);
    const auto message="Expected a Boolean type expression in replaceNullWithFalse, "+detail;
    if (options_value().warning) options_value().warning(message); else std::clog<<message<<'\n';
    return expression;
}
LogicalPlan::Ptr ReplaceNullWithFalseInPredicate::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ReplaceNullWithFalseInPredicate plan");
    return plan->transform_with_pruning(any_search_pattern,rule_id(),[&](const Ptr &node)->std::optional<Ptr> {
        if (const auto filter = CurrentAccess::get().cast<const Filter>(node))
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, replace_null_with_false(filter->condition()),filter->child(),filter->projection_options()); }();
        if (const auto join = CurrentAccess::get().cast<const Join>(node); join && join->condition())
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, join->left(),join->right(),join->join_type(),replace_null_with_false(*join->condition()),join->hint()); }();
        if (CurrentAccess::get().cast<const ReplaceData>(node) || CurrentAccess::get().cast<const WriteDelta>(node) ||
                CurrentAccess::get().cast<const DeleteFromTable>(node))
            return node->map_expressions([&](const Expression::Ptr &expression) { return replace_null_with_false(expression); });
        if (const auto update = CurrentAccess::get().cast<const UpdateTable>(node); update && update->condition()) {
            size_t index = 0;
            const auto count = update->assignments().size();
            return node->map_expressions([&](const Expression::Ptr &expression) {
                return index++ == count ? replace_null_with_false(expression) : expression;
            });
        }
        if (const auto merge = CurrentAccess::get().cast<const MergeIntoTable>(node)) {
            size_t index = 0;
            return node->map_expressions([&](const Expression::Ptr &expression) -> Expression::Ptr {
                if (index++ == 0) return replace_null_with_false(expression);
                const auto action = CurrentAccess::get().cast<const MergeAction>(expression);
                if (!action) throw std::logic_error("MergeIntoTable requires MergeAction");
                auto access = CurrentAccess::get();
                if (!access.cast<const UpdateAction>(action) && !access.cast<const UpdateStarAction>(action) &&
                        !access.cast<const DeleteAction>(action) && !access.cast<const InsertAction>(action) &&
                        !access.cast<const InsertStarAction>(action)) return expression;
                if (!action->condition()) return expression;
                return action->with_condition(replace_null_with_false(*action->condition()));
            });
        }
        return node->transform_expressions_with_pruning(any_expression_pattern,rule_id(),[&](const Expression::Ptr &expression)->std::optional<Expression::Ptr> {
            if (const auto equality = CurrentAccess::get().cast<const EqualNullSafe>(expression)) {
                if (true_literal(equality->right())) return expression->with_new_children({replace_null_with_false(equality->left()),equality->right()});
                if (true_literal(equality->left())) return expression->with_new_children({equality->left(),replace_null_with_false(equality->right())});
            }
            if (const auto conditional = CurrentAccess::get().cast<const If>(expression))
                return expression->with_new_children({replace_null_with_false(conditional->predicate()),conditional->true_value(),conditional->false_value()});
            if (const auto conditional = CurrentAccess::get().cast<const CaseWhen>(expression)) {
                CaseWhen::Branches branches;
                for (const auto &branch:conditional->branches()) branches.emplace_back(replace_null_with_false(branch.first),branch.second);
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<CaseWhen>::make(access, std::move(branches),conditional->else_value()); }();
            }
            const auto higher = CurrentAccess::get().cast<const SimpleHigherOrderFunction>(expression);
            const auto exists = CurrentAccess::get().cast<const ArrayExists>(expression);
            const bool search_lambda = CurrentAccess::get().cast<const ArrayFilter>(expression) ||
                CurrentAccess::get().cast<const MapFilter>(expression) || (exists && !exists->follow_three_valued_logic());
            if (higher && search_lambda) {
                if (const auto lambda = CurrentAccess::get().cast<const LambdaFunction>(higher->function())) {
                    auto children = lambda->children().to_vector();
                    children[0] = replace_null_with_false(lambda->function());
                    return expression->with_new_children({higher->argument(), lambda->with_new_children(std::move(children))});
                }
            }
            return {};
        });
    });
}
} // namespace lemo::catalyst
