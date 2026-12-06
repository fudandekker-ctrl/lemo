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
// Apache Spark 4.0.1 DropTableExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/drop_table_exec.hpp"
#include "lemo/catalyst/catalog/catalog_errors.hpp"

namespace lemo::execution::datasources::v2 {
DropTableExec::GCArgs DropTableExec::prepare(PlanningOwnerAccess &access,
        QueryExecutionSession::Ptr session, PlanningBorrow<const catalyst::TableCatalog> catalog,
        std::shared_ptr<const catalyst::Identifier> ident, bool if_exists, bool purge, UnitFunction0::Ptr invalidate_cache) {
    if (!catalog || !ident || !invalidate_cache) throw std::invalid_argument("DropTableExec requires its catalog, identifier and invalidation callback");
    return {capture_origin(), prepare_children(access, {}), prepare_session(access, session),
        {access.member(catalog), catalyst::qualify_native(std::move(ident)), if_exists, purge, access.member(invalidate_cache)}};
}
std::string DropTableExec::catalog_display_name() const {
    auto plugin = catalyst::CurrentAccess::get().cast<const catalyst::CatalogPlugin>(catalog());
    return plugin ? plugin->name() : "TableCatalog";
}
std::string DropTableExec::arg_string(int32_t) const {
    return catalog_display_name() + ", " + ident()->to_string() + ", " + (if_exists() ? "true" : "false") +
        ", " + (purge() ? "true" : "false") + ", " + invalidate_cache()->to_string();
}
SparkPlan::JsonFields DropTableExec::json_fields() const {
    return {{"catalog", quote_json(catalog_display_name())}, {"ident", quote_json(ident()->to_string())},
        {"ifExists", if_exists() ? "true" : "false"}, {"purge", purge() ? "true" : "false"},
        {"invalidateCache", quote_json(invalidate_cache()->to_string())}};
}
SparkPlan::Ptr DropTableExec::copy_with_children(Children replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("DropTableExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<DropTableExec>::make(access, session(), catalog(), ident(), if_exists(), purge(), invalidate_cache());
}
SparkPlan::Ptr DropTableExec::copy_with_expressions(Expressions replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("DropTableExec has no expressions");
    return copy_with_children({});
}
bool DropTableExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const DropTableExec &>(other);
    auto access = catalyst::CurrentAccess::get();
    return access.same_identity(catalog(), plan.catalog()) && ident()->equals(*plan.ident()) &&
        if_exists() == plan.if_exists() && purge() == plan.purge() && access.same_identity(invalidate_cache(), plan.invalidate_cache());
}
size_t DropTableExec::parameter_hash() const {
    auto access = catalyst::CurrentAccess::get();
    size_t hash = access.identity_hash(catalog());
    hash = hash * 31 + ident()->hash_code();
    hash = hash * 31 + size_t(if_exists());
    hash = hash * 31 + size_t(purge());
    return hash * 31 + access.identity_hash(invalidate_cache());
}
CollectedPlanResult::Ptr DropTableExec::run() const {
    auto result = CollectedPlanResult::empty(output());
    if (catalog()->table_exists(*ident())) {
        invalidate_cache()->apply();
        if (purge()) {
            (void)catalog()->purge_table(*ident());
        } else {
            (void)catalog()->drop_table(*ident());
        }
    } else if (!if_exists()) {
        auto qualified = ident()->name_space();
        const auto plugin = catalyst::CurrentAccess::get().cast<const catalyst::CatalogPlugin>(catalog());
        if (plugin) qualified.insert(qualified.begin(), plugin->name());
        qualified.push_back(ident()->name());
        throw catalyst::NoSuchTableException(qualified);
    }
    return result;
}
} // namespace lemo::execution::datasources::v2
