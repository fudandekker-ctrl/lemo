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
#include "lemo/catalyst/optimizer/push_projection_through_union.hpp"

namespace lemo::catalyst {
LogicalPlan::Children PushProjectionThroughUnion::push_projection_through_union(
    const Project::ProjectList &project_list,const Union &u,AliasProjectionOptions options) {
    if (u.children().empty()) throw std::invalid_argument("Union projection pushdown requires a child");
    // The candidate limit is a query snapshot; this backend proof belongs to
    // the old child relation and cannot cross to newly selected branches.
    options.empty_to_null_ordering_compatible=false;
    const auto first=u.children().front();
    LogicalPlan::Children result{[&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, project_list,first,options); }()};
    for (size_t i=1;i<u.children().size();++i) {
        const auto &child=u.children()[i];
        const auto left_output=first->output();
        const auto right_output=child->output();
        if (left_output.size()!=right_output.size()) throw std::invalid_argument("Union projection rewrite output arity");
        AttributeMap<AttributePtr>::Entries entries;
        for (size_t j=0;j<left_output.size();++j) entries.emplace_back(left_output[j],right_output[j]);
        const AttributeMap<AttributePtr> rewrites(std::move(entries));
        Project::ProjectList mapped;
        for (const auto &expression:project_list) {
            auto rewritten=expression->transform([&](const Expression::Ptr &node)->std::optional<Expression::Ptr> {
                if (const auto attribute = CurrentAccess::get().cast<const Attribute>(node)) {
                    auto replacement=rewrites.get(*attribute);
                    if (!replacement) throw std::out_of_range("Union projection attribute missing from first output");
                    return *replacement;
                }
                return {};
            });
            // Match source Alias(child, name)(): only the top-level Alias is
            // reconstructed, with fresh identity and default optional fields.
            if (const auto alias = CurrentAccess::get().cast<const Alias>(rewritten))
                rewritten=[&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, alias->child(),alias->name()); }();
            auto named=CurrentAccess::get().cast<const NamedExpression>(rewritten);
            if (!named) throw std::logic_error("Union projection rewrite lost NamedExpression");
            mapped.push_back(std::move(named));
        }
        result.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(mapped),child,options); }());
    }
    return result;
}
LogicalPlan::Ptr PushProjectionThroughUnion::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null Union projection pushdown plan");
    // The source intentionally uses the default unknown RuleId, rather than
    // assigning this rule a synthetic entry in RuleIdCollection.
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_all_patterns({TreePattern::UNION,TreePattern::PROJECT});
    },unknown_rule_id,[](const Ptr &node)->std::optional<Ptr> {
        const auto project = CurrentAccess::get().cast<const Project>(node);
        if (!project) return {};
        const auto u = CurrentAccess::get().cast<const Union>(project->child());
        if (!u || u->children().empty()) return {};
        for (const auto &expression:project->project_list()) if (!expression->deterministic()) return {};
        if (!project->references().intersect(u->incompatible_pushdown_attributes()).empty()) return {};
        return u->with_new_children(push_projection_through_union(project->project_list().to_vector(),*u,project->projection_options()));
    });
}
} // namespace lemo::catalyst
