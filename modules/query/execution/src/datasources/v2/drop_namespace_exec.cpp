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
// Apache Spark 4.0.1 DropNamespaceExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/drop_namespace_exec.hpp"
#include "lemo/catalyst/catalog/supports_namespaces.hpp"
#include <functional>

namespace lemo::execution::datasources::v2 {
DropNamespaceExec::GCArgs DropNamespaceExec::prepare(PlanningOwnerAccess &access,
        QueryExecutionSession::Ptr session, PlanningBorrow<const catalyst::CatalogPlugin> catalog,
        Namespace namespace_parts, bool if_exists, bool cascade) {
    if (!catalog) throw std::invalid_argument("DropNamespaceExec requires its catalog");
    return {capture_origin(), prepare_children(access, {}), prepare_session(access, session),
        {access.member(catalog), std::move(namespace_parts), if_exists, cascade}};
}
std::string DropNamespaceExec::arg_string(int32_t max_fields) const {
    std::string result = catalog()->name() + ", [";
    const auto &parts = namespace_parts();
    for (size_t i = 0; i < parts.size() && i < lemo::catalyst::diagnostic_field_count(max_fields); ++i) {
        if (i) result += ", ";
        result += parts[i];
    }
    if (parts.size() > lemo::catalyst::diagnostic_field_count(max_fields)) {
        if (max_fields > 0) result += ", ";
        result += "... " + std::to_string(parts.size() - lemo::catalyst::diagnostic_field_count(max_fields)) + " more fields";
    }
    return result + "], " + (if_exists() ? "true" : "false") + ", " + (cascade() ? "true" : "false");
}
SparkPlan::JsonFields DropNamespaceExec::json_fields() const {
    std::string parts = "[";
    for (const auto &part : namespace_parts()) {
        if (parts.size() > 1) parts += ',';
        parts += quote_json(part);
    }
    parts += ']';
    return {{"catalog", quote_json(catalog()->name())}, {"namespace", std::move(parts)},
        {"ifExists", if_exists() ? "true" : "false"}, {"cascade", cascade() ? "true" : "false"}};
}
SparkPlan::Ptr DropNamespaceExec::copy_with_children(Children replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("DropNamespaceExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<DropNamespaceExec>::make(access, session(), catalog(), namespace_parts(), if_exists(), cascade());
}
SparkPlan::Ptr DropNamespaceExec::copy_with_expressions(Expressions replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("DropNamespaceExec has no expressions");
    return copy_with_children({});
}
bool DropNamespaceExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const DropNamespaceExec &>(other);
    return catalyst::CurrentAccess::get().same_identity(catalog(), plan.catalog()) &&
        namespace_parts() == plan.namespace_parts() && if_exists() == plan.if_exists() && cascade() == plan.cascade();
}
size_t DropNamespaceExec::parameter_hash() const {
    size_t hash = catalyst::CurrentAccess::get().identity_hash(catalog());
    for (const auto &part : namespace_parts()) hash = hash * 31 + std::hash<std::string>{}(part);
    hash = hash * 31 + size_t(if_exists());
    return hash * 31 + size_t(cascade());
}
CollectedPlanResult::Ptr DropNamespaceExec::run() const {
    const auto namespaces = catalyst::CurrentAccess::get().cast<const catalyst::SupportsNamespaces>(catalog());
    if (!namespaces) throw catalyst::UnsupportedMetadataOperation("catalog does not support namespaces");
    auto result = CollectedPlanResult::empty(output());
    if (namespaces->namespace_exists(namespace_parts())) {
        (void)namespaces->drop_namespace(namespace_parts(), cascade());
    } else if (!if_exists()) {
        auto qualified = namespace_parts();
        qualified.insert(qualified.begin(), catalog()->name());
        throw catalyst::NoSuchNamespaceException(qualified);
    }
    return result;
}
} // namespace lemo::execution::datasources::v2
