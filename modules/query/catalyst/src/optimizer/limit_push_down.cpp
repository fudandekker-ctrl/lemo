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
#include "lemo/catalyst/optimizer/limit_push_down.hpp"
#include "lemo/catalyst/optimizer/eliminate_sorts.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/python_logical_operators.hpp"

namespace lemo::catalyst {
AliasProjectionOptions LimitPushDown::projection_options() const {
    auto result = options_value().projection;
    result.empty_to_null_ordering_compatible = false;
    return result;
}
LogicalPlan::Ptr LimitPushDown::maybe_push_local_limit(const Expression::Ptr &limit, const Ptr &plan) const {
    const auto bound = plan->max_rows_per_partition();
    const auto value = IntegerLiteral::unapply(*limit);
    if (!bound || (value && *value < *bound)) {
        const auto global = CurrentAccess::get().cast<const GlobalLimit>(plan);
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<LocalLimit>::make(access, limit, global ? global->child() : plan, projection_options()); }();
    }
    return plan;
}
LogicalPlan::Ptr LimitPushDown::push_local_limit_through_join(const Expression::Ptr &limit,
    const PlanningBorrow<const Join> &join) const {
    const auto &type = join->join_type();
    auto left = join->left(), right = join->right();
    if (dynamic_cast<const RightOuter *>([&] { const auto planning_checked_borrow = type; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && join->condition()) right = maybe_push_local_limit(limit, right);
    else if (dynamic_cast<const LeftOuter *>([&] { const auto planning_checked_borrow = type; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && join->condition()) left = maybe_push_local_limit(limit, left);
    else if (!join->condition()) {
        if (dynamic_cast<const InnerLike *>([&] { const auto planning_checked_borrow = type; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const RightOuter *>([&] { const auto planning_checked_borrow = type; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ||
                dynamic_cast<const LeftOuter *>([&] { const auto planning_checked_borrow = type; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const FullOuter *>([&] { const auto planning_checked_borrow = type; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            left = maybe_push_local_limit(limit, left); right = maybe_push_local_limit(limit, right);
        } else if (dynamic_cast<const LeftSemi *>([&] { const auto planning_checked_borrow = type; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const LeftAnti *>([&] { const auto planning_checked_borrow = type; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            left = maybe_push_local_limit(limit, left);
        }
    }
    return join->with_new_children({left, right});
}
LogicalPlan::Ptr LimitPushDown::group_only_limit_one(const Expression::Ptr &limit,
    const PlanningBorrow<const Aggregate> &aggregate) const {
    const auto local = [&] { auto access = CurrentAccess::get(); return NodeFactory<LocalLimit>::make(access, limit, aggregate->child(), projection_options()); }();
    const auto updated = aggregate->with_new_children({local});
    const auto cleaned = CurrentAccess::get().cast<const Aggregate>([&] { auto access = CurrentAccess::get(); return NodeFactory<EliminateSorts>::make(access); }()->apply(updated));
    if (!cleaned) throw std::logic_error("EliminateSorts changed Aggregate node kind");
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, cleaned->aggregate_expressions(), cleaned->child(), projection_options()); }();
}
LogicalPlan::Ptr LimitPushDown::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null LimitPushDown plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_any_pattern({TreePattern::LIMIT, TreePattern::LEFT_SEMI_OR_ANTI_JOIN});
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        const auto local = CurrentAccess::get().cast<const LocalLimit>(node);
        if (local && local->limit_expr()->data_type() == duckdb::LogicalType::BIGINT) return {};
        if (local) {
            if (const auto u = CurrentAccess::get().cast<const Union>(local->child())) {
                LogicalPlan::Children children;
                for (const auto &child : u->children()) children.push_back(maybe_push_local_limit(local->limit_expr(), child));
                return local->with_new_children({u->with_new_children(std::move(children))});
            }
            if (const auto join = CurrentAccess::get().cast<const Join>(local->child()))
                return local->with_new_children({push_local_limit_through_join(local->limit_expr(), join)});
            if (const auto project = CurrentAccess::get().cast<const Project>(local->child())) {
                if (const auto join = CurrentAccess::get().cast<const Join>(project->child()))
                    return local->with_new_children({project->with_new_children({push_local_limit_through_join(local->limit_expr(), join)})});
            }
        }
        if (const auto global = CurrentAccess::get().cast<const GlobalLimit>(node)) {
            if (const auto matched = Limit::unapply(*global)) {
                const auto value = IntegerLiteral::unapply(*matched->first);
                if (value && *value == 1) {
                    if (const auto aggregate = CurrentAccess::get().cast<const Aggregate>(matched->second);
                            aggregate && aggregate->group_only())
                        return Limit::apply(matched->first, group_only_limit_one(matched->first, aggregate));
                    if (const auto project = CurrentAccess::get().cast<const Project>(matched->second)) {
                        if (const auto aggregate = CurrentAccess::get().cast<const Aggregate>(project->child());
                                aggregate && aggregate->group_only())
                            return Limit::apply(matched->first, project->with_new_children({group_only_limit_one(matched->first, aggregate)}));
                    }
                }
            }
        }
        if (local) {
            if (const auto offset = CurrentAccess::get().cast<const Offset>(local->child())) {
                if (offset->offset_expr()->data_type() == duckdb::LogicalType::BIGINT) return {};
                if (!options_value().bind_add) throw std::logic_error("LimitPushDown Offset requires native Add binding");
                const auto description = [&] { auto access = CurrentAccess::get(); return NodeFactory<Add>::make(access, local->limit_expr(), offset->offset_expr(), options_value().arithmetic_mode); }();
                const auto add = options_value().bind_add(description);
                if (!add || !add->binding_matches_input() || add->left() != description->left() || add->right() != description->right() ||
                        add->eval_mode() != options_value().arithmetic_mode || add->data_type() != duckdb::LogicalType::INTEGER)
                    throw std::logic_error("LimitPushDown requires the original INTEGER Add operands/mode and valid native binding");
                return offset->with_new_children({[&] { auto access = CurrentAccess::get(); return NodeFactory<LocalLimit>::make(access, add, offset->child(), projection_options()); }()});
            }
        }
        if (const auto join = CurrentAccess::get().cast<const Join>(node)) {
            if (!join->condition() && (dynamic_cast<const LeftSemi *>([&] { const auto planning_checked_borrow = join->join_type(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ||
                    dynamic_cast<const LeftAnti *>([&] { const auto planning_checked_borrow = join->join_type(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))) {
                const auto bound = join->right()->max_rows();
                if (!bound || *bound > 1) return join->with_new_children({join->left(),
                    maybe_push_local_limit([&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(1)); }(), join->right())});
            }
        }
        // Source four Batch/Arrow cases: preserve the original LocalLimit and
        // optional Project, and only insert the inner local bound as needed.
        if (local) {
            auto access = CurrentAccess::get();
            const auto child = local->child();
            if (const auto eval = access.cast<const BaseEvalPython>(child); eval &&
                    (access.cast<const BatchEvalPython>(child) || access.cast<const ArrowEvalPython>(child))) {
                const auto updated = eval->with_new_children({maybe_push_local_limit(local->limit_expr(), eval->child())});
                return local->with_new_children({updated});
            }
            if (const auto project = access.cast<const Project>(child)) {
                if (const auto eval = access.cast<const BaseEvalPython>(project->child()); eval &&
                        (access.cast<const BatchEvalPython>(project->child()) || access.cast<const ArrowEvalPython>(project->child()))) {
                    const auto updated = eval->with_new_children({maybe_push_local_limit(local->limit_expr(), eval->child())});
                    return local->with_new_children({project->with_new_children({updated})});
                }
            }
        }
        return {};
    });
}
} // namespace lemo::catalyst
