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
// Apache Spark 4.0.1 AlterNamespaceSetPropertiesExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/alter_namespace_set_properties_exec.hpp"
#include "lemo/catalyst/catalog/namespace_change.hpp"
#include <functional>

namespace lemo::execution::datasources::v2 {
AlterNamespaceSetPropertiesExec::GCArgs AlterNamespaceSetPropertiesExec::prepare(PlanningOwnerAccess &access,
        QueryExecutionSession::Ptr session, PlanningBorrow<const catalyst::SupportsNamespaces> catalog,
        Namespace namespace_parts, Properties props) {
    if (!catalog) throw std::invalid_argument("AlterNamespaceSetPropertiesExec requires its namespace catalog");
    return {capture_origin(), prepare_children(access, {}), prepare_session(access, session),
        {access.member(catalog), std::move(namespace_parts), std::move(props)}};
}
std::string AlterNamespaceSetPropertiesExec::catalog_display_name() const {
    // Existing connector roles are cppgc mixins. Keep the capability view as
    // the source field; a cross-cast is only for native diagnostics.
    auto plugin = catalyst::CurrentAccess::get().cast<const catalyst::CatalogPlugin>(catalog());
    return plugin ? plugin->name() : "SupportsNamespaces";
}
std::string AlterNamespaceSetPropertiesExec::arg_string(int32_t max_fields) const {
    std::string result = catalog_display_name() + ", [";
    const auto &parts = namespace_parts();
    for (size_t i = 0; i < parts.size() && i < lemo::catalyst::diagnostic_field_count(max_fields); ++i) {
        if (i) result += ", ";
        result += parts[i];
    }
    if (parts.size() > lemo::catalyst::diagnostic_field_count(max_fields)) {
        if (max_fields > 0) result += ", ";
        result += "... " + std::to_string(parts.size() - lemo::catalyst::diagnostic_field_count(max_fields)) + " more fields";
    }
    result += "], [";
    size_t count = 0;
    for (const auto &entry : props()) {
        if (count == lemo::catalyst::diagnostic_field_count(max_fields)) break;
        if (count++) result += ", ";
        result += entry.first + "=" + entry.second;
    }
    if (props().size() > lemo::catalyst::diagnostic_field_count(max_fields)) {
        if (count) result += ", ";
        result += "... " + std::to_string(props().size() - lemo::catalyst::diagnostic_field_count(max_fields)) + " more fields";
    }
    return result + ']';
}
SparkPlan::JsonFields AlterNamespaceSetPropertiesExec::json_fields() const {
    std::string parts = "[", properties = "{";
    for (const auto &part : namespace_parts()) {
        if (parts.size() > 1) parts += ',';
        parts += quote_json(part);
    }
    for (const auto &entry : props()) {
        if (properties.size() > 1) properties += ',';
        properties += quote_json(entry.first) + ':' + quote_json(entry.second);
    }
    return {{"catalog", quote_json(catalog_display_name())}, {"namespace", parts + ']'}, {"props", properties + '}'}};
}
SparkPlan::Ptr AlterNamespaceSetPropertiesExec::copy_with_children(Children replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("AlterNamespaceSetPropertiesExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<AlterNamespaceSetPropertiesExec>::make(access, session(), catalog(), namespace_parts(), props());
}
SparkPlan::Ptr AlterNamespaceSetPropertiesExec::copy_with_expressions(Expressions replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("AlterNamespaceSetPropertiesExec has no expressions");
    return copy_with_children({});
}
bool AlterNamespaceSetPropertiesExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const AlterNamespaceSetPropertiesExec &>(other);
    return catalyst::CurrentAccess::get().same_identity(catalog(), plan.catalog()) &&
        namespace_parts() == plan.namespace_parts() && props() == plan.props();
}
size_t AlterNamespaceSetPropertiesExec::parameter_hash() const {
    size_t hash = catalyst::CurrentAccess::get().identity_hash(catalog());
    for (const auto &part : namespace_parts()) hash = hash * 31 + std::hash<std::string>{}(part);
    // std::map provides a deterministic traversal independent of insertion order;
    // source Map equality likewise depends on entries, not insertion history.
    for (const auto &entry : props()) {
        hash = hash * 31 + std::hash<std::string>{}(entry.first);
        hash = hash * 31 + std::hash<std::string>{}(entry.second);
    }
    return hash;
}
CollectedPlanResult::Ptr AlterNamespaceSetPropertiesExec::run() const {
    auto result = CollectedPlanResult::empty(output());
    std::vector<std::shared_ptr<const catalyst::NamespaceChange>> changes;
    changes.reserve(props().size());
    for (const auto &[property, value] : props())
        changes.push_back(std::make_shared<const catalyst::NamespaceChange::SetProperty>(property, value));
    catalog()->alter_namespace(namespace_parts(), changes);
    return result;
}
} // namespace lemo::execution::datasources::v2
