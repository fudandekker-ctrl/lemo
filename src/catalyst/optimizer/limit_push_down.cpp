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
#include "cspark/catalyst/optimizer/limit_push_down.hpp"
#include "cspark/catalyst/optimizer/eliminate_sorts.hpp"
#include "cspark/catalyst/expressions/literal.hpp"

namespace cspark::catalyst {
AliasProjectionOptions LimitPushDown::projection_options() const {
    auto result = options_.projection;
    result.empty_to_null_ordering_compatible = false;
    return result;
}
LogicalPlan::Ptr LimitPushDown::maybe_push_local_limit(const Expression::Ptr &limit, const Ptr &plan) const {
    const auto bound = plan->max_rows_per_partition();
    const auto value = IntegerLiteral::unapply(*limit);
    if (!bound || (value && *value < *bound)) {
        const auto global = std::dynamic_pointer_cast<const GlobalLimit>(plan);
        return std::make_shared<LocalLimit>(limit, global ? global->child() : plan, projection_options());
    }
    return plan;
}
LogicalPlan::Ptr LimitPushDown::push_local_limit_through_join(const Expression::Ptr &limit,
    const std::shared_ptr<const Join> &join) const {
    const auto &type = join->join_type();
    auto left = join->left(), right = join->right();
    if (dynamic_cast<const RightOuter *>(type.get()) && join->condition()) right = maybe_push_local_limit(limit, right);
    else if (dynamic_cast<const LeftOuter *>(type.get()) && join->condition()) left = maybe_push_local_limit(limit, left);
    else if (!join->condition()) {
        if (dynamic_cast<const InnerLike *>(type.get()) || dynamic_cast<const RightOuter *>(type.get()) ||
                dynamic_cast<const LeftOuter *>(type.get()) || dynamic_cast<const FullOuter *>(type.get())) {
            left = maybe_push_local_limit(limit, left); right = maybe_push_local_limit(limit, right);
        } else if (dynamic_cast<const LeftSemi *>(type.get()) || dynamic_cast<const LeftAnti *>(type.get())) {
            left = maybe_push_local_limit(limit, left);
        }
    }
    return join->with_new_children({left, right});
}
LogicalPlan::Ptr LimitPushDown::group_only_limit_one(const Expression::Ptr &limit,
    const std::shared_ptr<const Aggregate> &aggregate) const {
    const auto local = std::make_shared<LocalLimit>(limit, aggregate->child(), projection_options());
    const auto updated = aggregate->with_new_children({local});
    const auto cleaned = std::dynamic_pointer_cast<const Aggregate>([&] { auto access = CurrentAccess::get(); return NodeFactory<EliminateSorts>::make(access); }()->apply(updated));
    if (!cleaned) throw std::logic_error("EliminateSorts changed Aggregate node kind");
    return std::make_shared<Project>(cleaned->aggregate_expressions(), cleaned->child(), projection_options());
}
LogicalPlan::Ptr LimitPushDown::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null LimitPushDown plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_any_pattern({TreePattern::LIMIT, TreePattern::LEFT_SEMI_OR_ANTI_JOIN});
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        const auto local = std::dynamic_pointer_cast<const LocalLimit>(node);
        if (local) {
            if (const auto u = std::dynamic_pointer_cast<const Union>(local->child())) {
                LogicalPlan::Children children;
                for (const auto &child : u->children()) children.push_back(maybe_push_local_limit(local->limit_expr(), child));
                return local->with_new_children({u->with_new_children(std::move(children))});
            }
            if (const auto join = std::dynamic_pointer_cast<const Join>(local->child()))
                return local->with_new_children({push_local_limit_through_join(local->limit_expr(), join)});
            if (const auto project = std::dynamic_pointer_cast<const Project>(local->child())) {
                if (const auto join = std::dynamic_pointer_cast<const Join>(project->child()))
                    return local->with_new_children({project->with_new_children({push_local_limit_through_join(local->limit_expr(), join)})});
            }
        }
        if (const auto global = std::dynamic_pointer_cast<const GlobalLimit>(node)) {
            if (const auto matched = Limit::unapply(*global)) {
                const auto value = IntegerLiteral::unapply(*matched->first);
                if (value && *value == 1) {
                    if (const auto aggregate = std::dynamic_pointer_cast<const Aggregate>(matched->second);
                            aggregate && aggregate->group_only())
                        return Limit::apply(matched->first, group_only_limit_one(matched->first, aggregate));
                    if (const auto project = std::dynamic_pointer_cast<const Project>(matched->second)) {
                        if (const auto aggregate = std::dynamic_pointer_cast<const Aggregate>(project->child());
                                aggregate && aggregate->group_only())
                            return Limit::apply(matched->first, project->with_new_children({group_only_limit_one(matched->first, aggregate)}));
                    }
                }
            }
        }
        if (local) {
            if (const auto offset = std::dynamic_pointer_cast<const Offset>(local->child())) {
                if (!options_.bind_add) throw std::logic_error("LimitPushDown Offset requires native Add binding");
                const auto description = std::make_shared<Add>(local->limit_expr(), offset->offset_expr(), options_.arithmetic_mode);
                const auto add = options_.bind_add(description);
                if (!add || !add->binding_matches_input() || add->left() != description->left() || add->right() != description->right() ||
                        add->eval_mode() != options_.arithmetic_mode || add->data_type() != duckdb::LogicalType::INTEGER)
                    throw std::logic_error("LimitPushDown requires the original INTEGER Add operands/mode and valid native binding");
                return offset->with_new_children({std::make_shared<LocalLimit>(add, offset->child(), projection_options())});
            }
        }
        if (const auto join = std::dynamic_pointer_cast<const Join>(node)) {
            if (!join->condition() && (dynamic_cast<const LeftSemi *>(join->join_type().get()) ||
                    dynamic_cast<const LeftAnti *>(join->join_type().get()))) {
                const auto bound = join->right()->max_rows();
                if (!bound || *bound > 1) return join->with_new_children({join->left(),
                    maybe_push_local_limit(std::make_shared<Literal>(duckdb::Value::INTEGER(1)), join->right())});
            }
        }
        // Python evaluation descriptors are outside the admitted native batch
        // domain; the frontend/backend reject them, no class-name fallback here.
        return {};
    });
}
} // namespace cspark::catalyst
