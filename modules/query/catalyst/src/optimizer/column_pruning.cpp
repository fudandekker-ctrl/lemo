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
#include "lemo/catalyst/optimizer/column_pruning.hpp"
#include "lemo/catalyst/plans/logical/attach_distributed_sequence.hpp"
#include "lemo/catalyst/plans/logical/merge_rows.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include <limits>
#include "lemo/catalyst/plans/logical/event_time_watermark.hpp"
#include "lemo/catalyst/plans/logical/python_logical_operators.hpp"
namespace lemo::catalyst {
namespace {
bool contains_structurally(const LogicalPlan::Attributes &attrs, const AttributePtr &attribute) {
    return std::any_of(attrs.begin(), attrs.end(), [&](const AttributePtr &a) { return a->fast_equals(*attribute); });
}
template<class T> std::vector<T> selected(const std::vector<T> &fields, const AttributeSet &references) {
    std::vector<T> result; for (const auto &field : fields) if (references.contains(*field)) result.push_back(field); return result;
}
}
LogicalPlan::Ptr ColumnPruning::pruned_child(const Ptr &child, const AttributeSet &required) const {
    if (child->output_set().subset_of(required)) return child;
    auto options = options_value().projection; options.empty_to_null_ordering_compatible = false;
    const auto attrs = selected(child->output(), required);
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList(attrs.begin(), attrs.end()), child, options); }();
}
std::optional<LogicalPlan::Ptr> ColumnPruning::apply_locally(const Ptr &plan) const {
    const auto *project = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    if (project) {
        const auto &child = project->child(); const auto required = project->references();
        if (const auto *lower = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = child; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (!lower->output_set().subset_of(required)) return project->with_new_children({[&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, selected(lower->project_list().to_vector(), required), lower->child(), lower->projection_options()); }()});
        }
        if (const auto *aggregate = dynamic_cast<const Aggregate *>([&] { const auto planning_checked_borrow = child; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (!aggregate->output_set().subset_of(required)) return project->with_new_children({[&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, aggregate->grouping_expressions(), selected(aggregate->aggregate_expressions(), required), aggregate->child(), aggregate->hint()); }()});
        }
        if (const auto *expand = dynamic_cast<const Expand *>([&] { const auto planning_checked_borrow = child; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (!expand->output_set().subset_of(required)) {
                const auto output = selected(expand->output(), required); const auto old = expand->output(); Expand::Projections projections;
                for (const auto &projection : expand->projections()) {
                    LogicalPlan::Expressions fields;
                    for (size_t i = 0; i < std::min(projection.size(), old.size()); ++i) if (contains_structurally(output, old[i])) fields.push_back(projection[i]);
                    projections.push_back(std::move(fields));
                }
                return project->with_new_children({[&] { auto access = CurrentAccess::get(); return NodeFactory<Expand>::make(access, std::move(projections), output, expand->child()); }()});
            }
        }
        if (const auto *sequence = dynamic_cast<const AttachDistributedSequence *>([&] { const auto planning_checked_borrow = child; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
            if (!required.contains(*sequence->sequence_attr())) return project->with_new_children({pruned_child(sequence->child(), required)});
    }
    if (const auto *deserializer = dynamic_cast<const DeserializeToObject *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
        if (!deserializer->child()->output_set().subset_of(deserializer->references())) return deserializer->with_new_children({pruned_child(deserializer->child(), deserializer->references())});
    if (const auto *aggregate = dynamic_cast<const Aggregate *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
        if (!aggregate->child()->output_set().subset_of(aggregate->references())) return aggregate->with_new_children({pruned_child(aggregate->child(), aggregate->references())});
    if (const auto pandas = CurrentAccess::get().cast<const FlatMapGroupsInPandas>(plan))
        if (!pandas->child()->output_set().subset_of(pandas->references()))
            return pandas->with_new_children({pruned_child(pandas->child(), pandas->references())});
    if (const auto *expand = dynamic_cast<const Expand *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
        if (!expand->child()->output_set().subset_of(expand->references())) return expand->with_new_children({pruned_child(expand->child(), expand->references())});
    if (const auto *merge = dynamic_cast<const MergeRows *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
        if (!merge->child()->output_set().subset_of(merge->references())) return merge->with_new_children({pruned_child(merge->child(), merge->references())});
    if (project) {
        if (const auto *generate = dynamic_cast<const Generate *>([&] { const auto planning_checked_borrow = project->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (!(project->references() == generate->output_set())) {
                const auto required = project->references().difference(generate->produced_attributes()).united(generate->generator()->references());
                const auto child = pruned_child(generate->child(), required);
                const auto unrequired = generate->generator()->references().difference(project->references());
                const auto output = child->output(); std::vector<int32_t> indices;
                for (size_t i = 0; i < output.size(); ++i) if (unrequired.contains(*output[i])) {
                    if (i > static_cast<size_t>(std::numeric_limits<int32_t>::max())) throw std::overflow_error("Generate child output exceeds source index domain");
                    indices.push_back(static_cast<int32_t>(i));
                }
                return project->with_new_children({[&] { auto access = CurrentAccess::get(); return NodeFactory<Generate>::make(access, generate->generator(), std::move(indices), generate->outer(), generate->qualifier(), generate->generator_output(), child); }()});
            }
        }
    }
    if (auto result = [&] { auto access = CurrentAccess::get(); return NodeFactory<GeneratorNestedColumnAliasing>::make(access, options_value()); }()->unapply(plan)) return result;
    if (const auto *join = dynamic_cast<const Join *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
        if (LeftExistence::unapply(join->join_type())) return join->with_new_children({join->left(), pruned_child(join->right(), join->references())});
    if (project) {
        const auto &child = project->child(); const auto required = project->references();
        if (dynamic_cast<const SetOperation *>([&] { const auto planning_checked_borrow = child; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const Distinct *>([&] { const auto planning_checked_borrow = child; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return plan;
        if (const auto *u = dynamic_cast<const Union *>([&] { const auto planning_checked_borrow = child; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (!u->output_set().subset_of(required)) {
                const auto &first = u->children()[0]; const auto output = pruned_child(first, required)->output(); const auto original = first->output(); LogicalPlan::Children children;
                for (const auto &branch : u->children()) {
                    Project::ProjectList fields; const auto branch_output = branch->output();
                    for (size_t i = 0; i < branch_output.size(); ++i) if (contains_structurally(output, original.at(i))) fields.push_back(branch_output[i]);
                    auto options = options_value().projection; options.empty_to_null_ordering_compatible = false;
                    children.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(fields), branch, options); }());
                }
                return project->with_new_children({u->with_new_children(std::move(children))});
            }
            return plan;
        }
        if (const auto *window = dynamic_cast<const Window *>([&] { const auto planning_checked_borrow = child; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (!window->window_output_set().subset_of(required)) {
                auto fields = selected(window->window_expressions(), required);
                const Ptr next = fields.empty() ? window->child() : [&] { auto access = CurrentAccess::get(); return NodeFactory<Window>::make(access, std::move(fields), window->partition_spec(), window->order_spec(), window->child(), window->hint()); }();
                return project->with_new_children({next});
            }
        }
        if (const auto *cte = dynamic_cast<const WithCTE *>([&] { const auto planning_checked_borrow = child; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (!cte->output_set().subset_of(required)) return project->with_new_children({cte->with_new_plan(pruned_child(cte->plan(), required))});
            return plan;
        }
        if (dynamic_cast<const LeafNode *>([&] { const auto planning_checked_borrow = child; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return plan;
        if (CurrentAccess::get().cast<const UpdateEventTimeWatermarkColumn>(child)) return plan;
    }
    if (auto result = [&] { auto access = CurrentAccess::get(); return NodeFactory<NestedColumnAliasing>::make(access, options_value()); }()->unapply(plan)) return result;
    if (project && !dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = project->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        const auto &child = project->child(); const auto required = child->references().united(project->references());
        if (!child->input_set().subset_of(required)) {
            auto access = CurrentAccess::get();
            if (const auto filter = access.cast<const Filter>(child)) {
                const auto input = filter->child();
                if (!project->projection_options().empty_to_null_ordering_compatible &&
                    !filter->projection_options().empty_to_null_ordering_compatible &&
                    access.cast<const LeafNode>(input) &&
                    !filter->condition()->tree_pattern_bits().contains_pattern(TreePattern::PLAN_EXPRESSION)) {
                    const auto output = input->output();
                    // A Project over a leaf cannot expose further column pruning.
                    // The bottom-up cleanup removes this attribute-only projection.
                    if (std::all_of(output.begin(), output.end(), [&](const auto &attribute) {
                            return bool(access.cast<const AttributeReference>(attribute));
                        })) return plan;
                }
            }
            LogicalPlan::Children children; for (const auto &grandchild : child->children()) children.push_back(pruned_child(grandchild, required));
            return project->with_new_children({child->with_new_children(std::move(children))});
        }
        return plan;
    }
    return {};
}
LogicalPlan::Ptr ColumnPruning::remove_project_before_filter(const Ptr &plan) {
    return plan->transform_up([](const Ptr &node) -> std::optional<Ptr> {
        const auto *upper = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); if (!upper) return {};
        const auto *filter = dynamic_cast<const Filter *>([&] { const auto planning_checked_borrow = upper->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); if (!filter) return {};
        const auto *lower = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = filter->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); if (!lower) return {};
        if (!lower->output_set().subset_of(lower->child()->output_set())) return {};
        if (![&] { const auto planning_range_0 = lower->project_list(); return std::all_of(planning_range_0.begin(), planning_range_0.end(), [](const auto &field) { return dynamic_cast<const AttributeReference *>([&] { const auto planning_checked_borrow = field; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) != nullptr; }); }()) return {};
        const auto child_output = lower->child()->output_set();
        const bool conflict = filter->condition()->exists([&](const Expression::Ptr &e) { const auto *query = dynamic_cast<const SubqueryExpression<LogicalPlan> *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); return query && !query->plan()->output_set().intersect(child_output).empty(); });
        if (conflict) return {};
        return upper->with_new_children({filter->with_new_children({lower->child()})});
    });
}
LogicalPlan::Ptr ColumnPruning::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ColumnPruning plan");
    const auto rewritten = plan->transform_with_pruning([](const TreePatternBits &) { return true; }, rule_id(), [&](const Ptr &node) { return apply_locally(node); });
    return remove_project_before_filter(rewritten);
}
} // namespace lemo::catalyst
