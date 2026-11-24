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
#include "cspark/catalyst/analysis/alias_resolution.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/util/pretty_expression.hpp"

namespace cspark::catalyst {
bool AliasResolution::has_unresolved_alias(const NamedList &expressions) {
    for (const auto &expression : expressions) {
        if (expression->exists([](const Expression::Ptr &e) { return dynamic_cast<const UnresolvedAlias *>(&*e); })) return true;
    }
    return false;
}
AliasResolution::NamedList AliasResolution::assign_aliases(const NamedList &expressions) {
    NamedList result;
    for (const auto &expression : expressions) {
        auto resolved = expression->transform_up_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_pattern(TreePattern::UNRESOLVED_ALIAS);
        }, unknown_rule_id, [](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
            if (auto alias = CurrentAccess::get().cast<const UnresolvedAlias>(e)) return resolve(alias);
            return {};
        });
        auto named = CurrentAccess::get().cast<const NamedExpression>(resolved);
        if (!named) throw std::logic_error("alias assignment lost NamedExpression");
        result.push_back(std::move(named));
    }
    return result;
}
Expression::Ptr AliasResolution::resolve(const PlanningBorrow<const UnresolvedAlias> &alias) {
    if (!alias) throw std::invalid_argument("null unresolved alias");
    const auto &child = alias->child();
    if (CurrentAccess::get().cast<const NamedExpression>(child)) return child;
    if (const auto *outer = dynamic_cast<const GeneratorOuter *>(&*child); outer && outer->generator()->resolved())
        return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<MultiAlias>::make(planning_access, child, std::vector<std::string>{}); }();
    if (!child->resolved()) return alias;
    if (dynamic_cast<const Generator *>(&*child)) return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<MultiAlias>::make(planning_access, child, std::vector<std::string>{}); }();
    if (const auto *cast = dynamic_cast<const Cast *>(&*child)) {
        if (auto named = CurrentAccess::get().cast<const NamedExpression>(cast->child()))
            return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Alias>::make(planning_access, child, named->name()); }();
    }
    if (dynamic_cast<const ExtractValue *>(&*child) && extract_only(child))
        return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Alias>::make(planning_access, child, to_pretty_sql(child)); }();
    if (alias->alias_function()) return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Alias>::make(planning_access, child, (*alias->alias_function())(child)); }();
    if (dynamic_cast<const Literal *>(&*child)) return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Alias>::make(planning_access, child, to_pretty_sql(child)); }();
    return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Alias>::make(planning_access, child, to_pretty_sql(child), ExprId::new_expr_id(), std::vector<std::string>{},
        MetadataBuilder().put(auto_generated_alias, std::string("true")).build()); }();
}
bool AliasResolution::extract_only(const Expression::Ptr &e) {
    if (dynamic_cast<const ExtractValue *>(&*e))
        return std::all_of(e->children().begin(), e->children().end(), [](const Expression::Ptr &child) { return extract_only(child); });
    return dynamic_cast<const Literal *>(&*e) || dynamic_cast<const Attribute *>(&*e);
}
} // namespace cspark::catalyst
