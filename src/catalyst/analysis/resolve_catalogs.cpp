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
ResolveCatalogs::ResolveCatalogs(std::shared_ptr<CatalogManager> catalog, LookupCatalogSettings settings)
    : Rule("org.apache.spark.sql.catalyst.analysis.ResolveCatalogs"), LookupCatalog(std::move(settings)), catalog_manager_(std::move(catalog)) {
    if (!catalog_manager_) throw std::invalid_argument("null ResolveCatalogs catalog manager");
}
LogicalPlan::Ptr ResolveCatalogs::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ResolveCatalogs plan");
    return plan->resolve_operators_down([&](const Ptr &node) -> std::optional<Ptr> {
        // Source variable parent cases must precede generic identifier descent.
        if ((dynamic_cast<const CreateVariable *>(node.get()) || dynamic_cast<const DropVariable *>(node.get())) &&
            dynamic_cast<const UnresolvedIdentifier *>(node->children()[0].get()))
            throw UnsupportedAnalysisPath("ResolveCatalogs variable qualification and SQL scripting");
        if (const auto *id = dynamic_cast<const UnresolvedIdentifier *>(node.get())) {
            if (id->name_parts().empty()) throw std::invalid_argument("empty catalog identifier");
            if (id->allow_temp() && catalog_manager_->v1_session_catalog->is_temp_view(id->name_parts())) {
                auto parts = id->name_parts(); auto name = parts.back(); parts.pop_back();
                return std::make_shared<ResolvedIdentifier>(FakeSystemCatalog::instance(), Identifier::of(std::move(parts), std::move(name)));
            }
            const auto located = catalog_and_identifier(id->name_parts());
            return std::make_shared<ResolvedIdentifier>(located->first, located->second);
        }
        if (dynamic_cast<const CurrentNamespace *>(node.get()))
            return std::make_shared<ResolvedNamespace>(current_catalog(), catalog_manager_->current_namespace());
        if (const auto *ns = dynamic_cast<const UnresolvedNamespace *>(node.get())) {
            auto located = ns->multipart_identifier().empty()
                ? std::make_pair(current_catalog(), std::vector<std::string>{})
                : catalog_and_namespace(ns->multipart_identifier());
            ResolvedNamespace::Properties metadata;
            const auto capability = std::dynamic_pointer_cast<SupportsNamespaces>(located.first);
            if (capability && ns->fetch_metadata()) metadata = capability->load_namespace_metadata(located.second);
            return std::make_shared<ResolvedNamespace>(std::move(located.first), std::move(located.second), std::move(metadata));
        }
        return {};
    });
}
} // namespace cspark::catalyst
