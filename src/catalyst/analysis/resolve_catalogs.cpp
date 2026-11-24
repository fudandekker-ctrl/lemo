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
#include "cspark/catalyst/analysis/resolve_catalogs.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/plans/logical/v2_resolution_plans.hpp"
#include "cspark/catalyst/plans/logical/v2_commands.hpp"
#include "cspark/catalyst/catalog/supports_namespaces.hpp"
namespace cspark::catalyst {
ResolveCatalogs::GCArgs ResolveCatalogs::prepare(PlanningOwnerAccess &access,PlanningBorrow<const CatalogManager> catalog,LookupCatalogSettings settings) {
    std::string name="org.apache.spark.sql.catalyst.analysis.ResolveCatalogs";
    auto lookup=prepare_lookup_base(access,std::move(settings));
    if (!catalog) throw std::invalid_argument("null ResolveCatalogs catalog manager");
    return {std::move(name),std::move(lookup),{access.member(catalog)}};
}
LogicalPlan::Ptr ResolveCatalogs::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ResolveCatalogs plan");
    return plan->resolve_operators_down([&](const Ptr &node) -> std::optional<Ptr> {
        // Source variable parent cases must precede generic identifier descent.
        if ((dynamic_cast<const CreateVariable *>(&*node) || dynamic_cast<const DropVariable *>(&*node)) &&
            dynamic_cast<const UnresolvedIdentifier *>(&*node->children()[0]))
            throw UnsupportedAnalysisPath("ResolveCatalogs variable qualification and SQL scripting");
        if (const auto *id = dynamic_cast<const UnresolvedIdentifier *>(&*node)) {
            if (id->name_parts().empty()) throw std::invalid_argument("empty catalog identifier");
            if (id->allow_temp() && catalog_manager()->v1_session_catalog()->is_temp_view(id->name_parts())) {
                auto parts = id->name_parts(); auto name = parts.back(); parts.pop_back();
                return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<ResolvedIdentifier>::make(planning_access, FakeSystemCatalog::instance(), Identifier::of(std::move(parts), std::move(name))); }();
            }
            const auto located = catalog_and_identifier(id->name_parts());
            return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<ResolvedIdentifier>::make(planning_access, located->first, located->second); }();
        }
        if (dynamic_cast<const CurrentNamespace *>(&*node))
            return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<ResolvedNamespace>::make(planning_access, current_catalog(), catalog_manager()->current_namespace()); }();
        if (const auto *ns = dynamic_cast<const UnresolvedNamespace *>(&*node)) {
            auto located = ns->multipart_identifier().empty()
                ? std::make_pair(current_catalog(), std::vector<std::string>{})
                : catalog_and_namespace(ns->multipart_identifier());
            ResolvedNamespace::Properties metadata;
            const auto capability = CurrentAccess::get().cast<const SupportsNamespaces>(located.first);
            if (capability && ns->fetch_metadata()) metadata = capability->load_namespace_metadata(located.second);
            return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<ResolvedNamespace>::make(planning_access, std::move(located.first), std::move(located.second), std::move(metadata)); }();
        }
        return {};
    });
}
} // namespace cspark::catalyst
