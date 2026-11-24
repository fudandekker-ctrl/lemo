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
#include "cspark/catalyst/analysis/resolve_lateral_column_alias_reference.hpp"
#include "cspark/catalyst/analysis/unresolved_having.hpp"
#include "cspark/catalyst/analysis/name_resolution_error.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/expressions/lateral_column_alias_reference.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/expression_set.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
#include "cspark/catalyst/util/pretty_expression.hpp"
#include <unordered_map>
namespace cspark::catalyst {
namespace {
bool contains_lca(const Expression::Ptr &e) { return e->tree_pattern_bits().contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE); }
std::vector<LogicalPlan::Named> named_list(const Expression::Children &expressions) {
    std::vector<LogicalPlan::Named> result;
    for(const auto &e:expressions) {
        auto named=CurrentAccess::get().cast<const NamedExpression>(e);
        if(!named)throw std::logic_error("LCA rewrite must retain NamedExpression");
        result.push_back(std::move(named));
    }
    return result;
}
}
LogicalPlan::Named ResolveLateralColumnAliasReference::assign_alias(const Expression::Ptr &e) {
    if(auto named=CurrentAccess::get().cast<const NamedExpression>(e))return named;
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, e,to_pretty_sql(e)); }();
}
bool ResolveLateralColumnAliasReference::rule_applicable_on_operator(const Ptr &p,const std::vector<LogicalPlan::Named> &list) {
    return p->resolved() || (std::any_of(list.begin(),list.end(),[](const auto &e) {
        return e->exists([](const Expression::Ptr &x){return dynamic_cast<const WindowExpression *>([&] { const auto planning_checked_borrow = x; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())!=nullptr;});
    }) && p->children_resolved() && [&] { const auto planning_range_0 = p->expressions(); return std::all_of(planning_range_0.begin(),planning_range_0.end(),[](const auto &e){return e->resolved();}); }());
}
LogicalPlan::Ptr ResolveLateralColumnAliasReference::apply(const Ptr &plan) const {
    if(!plan)throw std::invalid_argument("null LCA plan");
    if(!enabled_value() || plan->tree_pattern_bits().contains_pattern(TreePattern::TEMP_RESOLVED_COLUMN))return plan;
    return apply0(plan);
}
LogicalPlan::Ptr ResolveLateralColumnAliasReference::apply0(const Ptr &plan) const {
    if(!plan->tree_pattern_bits().contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE))return plan;
    if(const auto having=CurrentAccess::get().cast<const UnresolvedHaving>(plan)) {
        if(const auto aggregate=CurrentAccess::get().cast<const Aggregate>(having->child()))
            return having->with_new_children({aggregate->map_children([&](const Ptr &p){return apply0(p);})});
    }
    if(const auto original=CurrentAccess::get().cast<const Project>(plan);
            original && rule_applicable_on_operator(plan,original->project_list().to_vector()) &&
            [&] { const auto planning_range_0 = original->project_list(); return std::any_of(planning_range_0.begin(),planning_range_0.end(),contains_lca); }()) {
        const auto p=CurrentAccess::get().cast<const Project>(original->map_children([&](const Ptr &child){return apply0(child);}));
        struct Entry { PlanningBorrow<const Alias> alias; size_t index; };
        std::unordered_map<ExprId,Entry,ExprIdHash> aliases;
        std::vector<Entry> referenced;
        Project::ProjectList rewritten;
        for(size_t i=0;i<p->project_list().size();++i) {
            const auto &e=p->project_list()[i];
            auto result=e->transform_with_pruning([](const TreePatternBits &bits){return bits.contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE);},unknown_rule_id,
                [&](const Expression::Ptr &x)->std::optional<Expression::Ptr> {
                    const auto marker=CurrentAccess::get().cast<const LateralColumnAliasReference>(x);
                    if(!marker)return {};
                    const auto found=aliases.find(marker->a()->expr_id());
                    if(found==aliases.end())return [&] { auto access = CurrentAccess::get(); return NodeFactory<UnresolvedAttribute>::make(access, marker->name_parts()); }();
                    const auto &entry=found->second;
                    if(contains_lca(entry.alias))return marker;
                    if(std::none_of(referenced.begin(),referenced.end(),[&](const Entry &existing){return existing.index==entry.index;}))referenced.push_back(entry);
                    return marker->ne();
                });
            auto list=named_list({result});rewritten.push_back(list[0]);
            if(const auto alias=CurrentAccess::get().cast<const Alias>(e))aliases.insert_or_assign(alias->expr_id(),Entry{alias,i});
        }
        if(referenced.empty())return p;
        const auto output=p->child()->output();
        Project::ProjectList inner(output.begin(),output.end());
        for(const auto &entry:referenced) {rewritten[entry.index]=entry.alias->to_attribute();inner.push_back(entry.alias);}
        auto result=[&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(rewritten),[&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(inner),p->child()); }(),p->projection_options()); }();
        result->copy_tags_from(*p);return result;
    }
    if(const auto original=CurrentAccess::get().cast<const Aggregate>(plan);
            original && rule_applicable_on_operator(plan,original->aggregate_expressions()) &&
            [&] { const auto planning_range_0 = original->aggregate_expressions(); return std::any_of(planning_range_0.begin(),planning_range_0.end(),contains_lca); }()) {
        const auto agg=CurrentAccess::get().cast<const Aggregate>(original->map_children([&](const Ptr &child){return apply0(child);}));
        const auto is_group=[&](const Expression::Ptr &e) {
            return [&] { const auto planning_range_0 = agg->grouping_expressions(); return std::any_of(planning_range_0.begin(),planning_range_0.end(),[&](const auto &g){return g->semantic_equals(*e);}); }();
        };
        std::function<bool(const Expression::Ptr &)> eligible;
        eligible=[&](const Expression::Ptr &e) {
            if(dynamic_cast<const AggregateExpression *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || is_group(e))return true;
            if(dynamic_cast<const Attribute *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))return false;
            if(dynamic_cast<const ScalarSubquery *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && !e->children().empty())return false;
            if(const auto window=CurrentAccess::get().cast<const WindowExpression>(e))
                return [&] { const auto planning_range_0 = window->window_function()->children(); return std::all_of(planning_range_0.begin(),planning_range_0.end(),eligible); }() && eligible(window->window_spec());
            return [&] { const auto planning_range_0 = e->children(); return std::all_of(planning_range_0.begin(),planning_range_0.end(),eligible); }();
        };
        if(![&] { const auto planning_range_0 = agg->aggregate_expressions(); return std::all_of(planning_range_0.begin(),planning_range_0.end(),eligible); }())return agg;
        std::unordered_map<Expression::Ptr,LogicalPlan::Named,ExpressionHash,StructuralExpressionEquals> expressions;
        Aggregate::AggregateList new_aggregates;
        const auto extract_named=[&](const Expression::Ptr &e)->Expression::Ptr {
            const auto key=e->canonicalized();auto found=expressions.find(key);
            if(found==expressions.end())found=expressions.emplace(key,assign_alias(e)).first;
            const auto &named=found->second;
            if(std::none_of(new_aggregates.begin(),new_aggregates.end(),[&](const auto &other){return other->fast_equals(*named);}))new_aggregates.push_back(named);
            return named->to_attribute();
        };
        std::function<Expression::Ptr(const Expression::Ptr &)> extract;
        extract=[&](const Expression::Ptr &e)->Expression::Ptr {
            if(const auto window=CurrentAccess::get().cast<const WindowExpression>(e))
                return window->with_new_children({window->window_function()->map_children(extract),extract(window->window_spec())});
            if(dynamic_cast<const AggregateExpression *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
                if(contains_lca(e)) {
                    const auto marker=CurrentAccess::get().cast<const LateralColumnAliasReference>(e->find([](const Expression::Ptr &x){return dynamic_cast<const LateralColumnAliasReference *>([&] { const auto planning_checked_borrow = x; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())!=nullptr;}));
                    if(!marker)throw std::logic_error("LCA pattern without marker");
                    throw AnalysisException("UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_AGGREGATE_FUNC","0A000",
                        {{"lca",quote_resolution_name(marker->name_parts())},{"aggFunc","\""+e->sql()+"\""}},marker->origin(),"LCA in aggregate function is unsupported");
                }
                return extract_named(e);
            }
            if(is_group(e))return extract_named(e);
            return e->map_children(extract);
        };
        Expression::Children projected;
        for(const auto &e:agg->aggregate_expressions())projected.push_back(extract(e));
        auto lower=[&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, agg->grouping_expressions(),std::move(new_aggregates),agg->child(),agg->hint()); }();
        auto result=[&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, named_list(projected),std::move(lower)); }();result->copy_tags_from(*agg);return result;
    }
    return plan->map_children([&](const Ptr &child){return apply0(child);});
}
} // namespace cspark::catalyst
