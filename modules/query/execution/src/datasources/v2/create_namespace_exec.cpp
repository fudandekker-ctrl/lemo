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
// Apache Spark 4.0.1 CreateNamespaceExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/create_namespace_exec.hpp"
#include "lemo/catalyst/current_user_context.hpp"
#include "lemo/catalyst/errors/data_type_errors_base.hpp"
#include <functional>

namespace lemo::execution::datasources::v2 {
CreateNamespaceExec::GCArgs CreateNamespaceExec::prepare(PlanningOwnerAccess &access,
        QueryExecutionSession::Ptr session, PlanningBorrow<const catalyst::SupportsNamespaces> catalog,
        Namespace namespace_parts, bool if_not_exists, Properties properties) {
    if (!catalog) throw std::invalid_argument("CreateNamespaceExec requires its namespace catalog");
    return {capture_origin(), prepare_children(access, {}), prepare_session(access, session),
        {access.member(catalog), std::move(namespace_parts), if_not_exists}, {std::move(properties)}};
}
std::string CreateNamespaceExec::catalog_display_name() const {
    auto plugin = catalyst::CurrentAccess::get().cast<const catalyst::CatalogPlugin>(catalog());
    return plugin ? plugin->name() : "SupportsNamespaces";
}
std::string CreateNamespaceExec::arg_string(int32_t max_fields) const {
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
    result += std::string("], ") + (if_not_exists() ? "true" : "false") + ", [";
    size_t count = 0;
    for (const auto &entry : properties()) {
        if (count == lemo::catalyst::diagnostic_field_count(max_fields)) break;
        if (count++) result += ", ";
        result += entry.first + "=" + entry.second;
    }
    if (properties().size() > lemo::catalyst::diagnostic_field_count(max_fields)) {
        if (count) result += ", ";
        result += "... " + std::to_string(properties().size() - lemo::catalyst::diagnostic_field_count(max_fields)) + " more fields";
    }
    return result + ']';
}
SparkPlan::JsonFields CreateNamespaceExec::json_fields() const {
    std::string parts = "[", props = "{";
    for (const auto &part : namespace_parts()) {
        if (parts.size() > 1) parts += ',';
        parts += quote_json(part);
    }
    for (const auto &entry : properties()) {
        if (props.size() > 1) props += ',';
        props += quote_json(entry.first) + ':' + quote_json(entry.second);
    }
    return {{"catalog", quote_json(catalog_display_name())}, {"namespace", parts + ']'},
        {"ifNotExists", if_not_exists() ? "true" : "false"}, {"properties", props + '}'}};
}
SparkPlan::Ptr CreateNamespaceExec::copy_with_children(Children replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("CreateNamespaceExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<CreateNamespaceExec>::make(access, session(), catalog(), namespace_parts(), if_not_exists(), properties());
}
SparkPlan::Ptr CreateNamespaceExec::copy_with_expressions(Expressions replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("CreateNamespaceExec has no expressions");
    return copy_with_children({});
}
bool CreateNamespaceExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const CreateNamespaceExec &>(other);
    return catalyst::CurrentAccess::get().same_identity(catalog(), plan.catalog()) &&
        namespace_parts() == plan.namespace_parts() && if_not_exists() == plan.if_not_exists() && properties() == plan.properties();
}
size_t CreateNamespaceExec::parameter_hash() const {
    size_t hash = catalyst::CurrentAccess::get().identity_hash(catalog());
    for (const auto &part : namespace_parts()) hash = hash * 31 + std::hash<std::string>{}(part);
    hash = hash * 31 + size_t(if_not_exists());
    for (const auto &entry : properties()) {
        hash = hash * 31 + std::hash<std::string>{}(entry.first);
        hash = hash * 31 + std::hash<std::string>{}(entry.second);
    }
    return hash;
}
CollectedPlanResult::Ptr CreateNamespaceExec::run() const {
    auto result = CollectedPlanResult::empty(output());
    if (catalog()->namespace_exists(namespace_parts())) {
        if (!if_not_exists()) {
            struct NamespaceErrorFormatter final : lemo::sql::errors::DataTypeErrorsBase {};
            const auto name = NamespaceErrorFormatter{}.to_sql_id(namespace_parts());
            throw catalyst::AnalysisException("SCHEMA_ALREADY_EXISTS", "42P06", {{"schemaName", name}},
                origin(), "Namespace already exists: " + name);
        }
        return result;
    }

    auto requested = properties();
    requested.insert_or_assign(catalyst::SupportsNamespaces::PROP_OWNER,
        catalyst::CurrentUserContext::get_current_user());
    try {
        catalog()->create_namespace(namespace_parts(), requested);
    } catch (const catalyst::AnalysisException &error) {
        if (!if_not_exists() || error.condition != "SCHEMA_ALREADY_EXISTS") throw;
    }
    return result;
}
} // namespace lemo::execution::datasources::v2
