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
// Apache Spark 4.0.1 RefreshTableExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/refresh_table_exec.hpp"

namespace lemo::execution::datasources::v2 {
RefreshTableExec::GCArgs RefreshTableExec::prepare(PlanningOwnerAccess &access,
        QueryExecutionSession::Ptr session, PlanningBorrow<const catalyst::TableCatalog> catalog,
        std::shared_ptr<const catalyst::Identifier> ident, UnitFunction0::Ptr refresh_cache) {
    if (!catalog || !ident || !refresh_cache) throw std::invalid_argument("RefreshTableExec requires its catalog, identifier and refresh callback");
    return {capture_origin(), prepare_children(access, {}), prepare_session(access, session),
        {access.member(catalog), catalyst::qualify_native(std::move(ident)), access.member(refresh_cache)}};
}
std::string RefreshTableExec::catalog_display_name() const {
    auto plugin = catalyst::CurrentAccess::get().cast<const catalyst::CatalogPlugin>(catalog());
    return plugin ? plugin->name() : "TableCatalog";
}
std::string RefreshTableExec::arg_string(int32_t) const {
    return catalog_display_name() + ", " + ident()->to_string() + ", " + refresh_cache()->to_string();
}
SparkPlan::JsonFields RefreshTableExec::json_fields() const {
    return {{"catalog", quote_json(catalog_display_name())}, {"ident", quote_json(ident()->to_string())},
        {"refreshCache", quote_json(refresh_cache()->to_string())}};
}
SparkPlan::Ptr RefreshTableExec::copy_with_children(Children replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("RefreshTableExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<RefreshTableExec>::make(access, session(), catalog(), ident(), refresh_cache());
}
SparkPlan::Ptr RefreshTableExec::copy_with_expressions(Expressions replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("RefreshTableExec has no expressions");
    return copy_with_children({});
}
bool RefreshTableExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const RefreshTableExec &>(other);
    auto access = catalyst::CurrentAccess::get();
    return access.same_identity(catalog(), plan.catalog()) && ident()->equals(*plan.ident()) &&
        access.same_identity(refresh_cache(), plan.refresh_cache());
}
size_t RefreshTableExec::parameter_hash() const {
    auto access = catalyst::CurrentAccess::get();
    size_t hash = access.identity_hash(catalog());
    hash = hash * 31 + ident()->hash_code();
    return hash * 31 + access.identity_hash(refresh_cache());
}
CollectedPlanResult::Ptr RefreshTableExec::run() const {
    auto result = CollectedPlanResult::empty(output());
    catalog()->invalidate_table(*ident());
    refresh_cache()->apply();
    return result;
}
} // namespace lemo::execution::datasources::v2
