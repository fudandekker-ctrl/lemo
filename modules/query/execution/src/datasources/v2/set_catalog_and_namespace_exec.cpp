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
// Apache Spark 4.0.1 SetCatalogAndNamespaceExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/set_catalog_and_namespace_exec.hpp"
#include <functional>

namespace lemo::execution::datasources::v2 {
SetCatalogAndNamespaceExec::GCArgs SetCatalogAndNamespaceExec::prepare(PlanningOwnerAccess &access,
        QueryExecutionSession::Ptr session, PlanningBorrow<const catalyst::CatalogManager> catalog_manager,
        std::optional<std::string> catalog_name, std::optional<Namespace> namespace_parts) {
    if (!catalog_manager) throw std::invalid_argument("SetCatalogAndNamespaceExec requires its catalog manager");
    return {capture_origin(), prepare_children(access, {}), prepare_session(access, session),
        {access.member(catalog_manager), std::move(catalog_name), std::move(namespace_parts)}};
}
std::string SetCatalogAndNamespaceExec::arg_string(int32_t max_fields) const {
    std::string result = "CatalogManager, " + (catalog_name() ? "Some(" + *catalog_name() + ')' : "None") + ", ";
    if (!namespace_parts()) return result + "None";
    result += "Some([";
    const auto &parts = *namespace_parts();
    for (size_t i = 0; i < parts.size() && i < lemo::catalyst::diagnostic_field_count(max_fields); ++i) {
        if (i) result += ", ";
        result += parts[i];
    }
    if (parts.size() > lemo::catalyst::diagnostic_field_count(max_fields)) {
        if (max_fields > 0) result += ", ";
        result += "... " + std::to_string(parts.size() - lemo::catalyst::diagnostic_field_count(max_fields)) + " more fields";
    }
    return result + "])";
}
SparkPlan::JsonFields SetCatalogAndNamespaceExec::json_fields() const {
    std::string parts = "null";
    if (namespace_parts()) {
        parts = "[";
        for (const auto &part : *namespace_parts()) {
            if (parts.size() > 1) parts += ',';
            parts += quote_json(part);
        }
        parts += ']';
    }
    return {{"catalogManager", quote_json("CatalogManager")},
        {"catalogName", catalog_name() ? quote_json(*catalog_name()) : "null"}, {"namespace", std::move(parts)}};
}
SparkPlan::Ptr SetCatalogAndNamespaceExec::copy_with_children(Children replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("SetCatalogAndNamespaceExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<SetCatalogAndNamespaceExec>::make(access, session(), catalog_manager(), catalog_name(), namespace_parts());
}
SparkPlan::Ptr SetCatalogAndNamespaceExec::copy_with_expressions(Expressions replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("SetCatalogAndNamespaceExec has no expressions");
    return copy_with_children({});
}
bool SetCatalogAndNamespaceExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const SetCatalogAndNamespaceExec &>(other);
    return catalyst::CurrentAccess::get().same_identity(catalog_manager(), plan.catalog_manager()) &&
        catalog_name() == plan.catalog_name() && namespace_parts() == plan.namespace_parts();
}
size_t SetCatalogAndNamespaceExec::parameter_hash() const {
    size_t hash = catalyst::CurrentAccess::get().identity_hash(catalog_manager());
    hash = hash * 31 + size_t(catalog_name().has_value());
    if (catalog_name()) hash = hash * 31 + std::hash<std::string>{}(*catalog_name());
    hash = hash * 31 + size_t(namespace_parts().has_value());
    if (namespace_parts()) for (const auto &part : *namespace_parts()) hash = hash * 31 + std::hash<std::string>{}(part);
    return hash;
}
CollectedPlanResult::Ptr SetCatalogAndNamespaceExec::run() const {
    auto result = CollectedPlanResult::empty(output());
    if (const auto name = catalog_name()) catalog_manager()->set_current_catalog(*name);
    if (const auto parts = namespace_parts()) catalog_manager()->set_current_namespace(*parts);
    return result;
}
} // namespace lemo::execution::datasources::v2
