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
// Apache Spark 4.0.1 RenameTableExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/rename_table_exec.hpp"

namespace lemo::execution::datasources::v2 {
RenameTableExec::GCArgs RenameTableExec::prepare(PlanningOwnerAccess &access,
        QueryExecutionSession::Ptr session, PlanningBorrow<const catalyst::TableCatalog> catalog,
        std::shared_ptr<const catalyst::Identifier> old_ident, std::shared_ptr<const catalyst::Identifier> new_ident,
        StorageLevelFunction0::Ptr invalidate_cache, CacheTableFunction4::Ptr cache_table) {
    if (!catalog || !old_ident || !new_ident || !invalidate_cache || !cache_table)
        throw std::invalid_argument("RenameTableExec requires its catalog, identifiers and both callbacks");
    return {capture_origin(), prepare_children(access, {}), prepare_session(access, session),
        {access.member(catalog), catalyst::qualify_native(std::move(old_ident)), catalyst::qualify_native(std::move(new_ident)),
            access.member(invalidate_cache), access.member(cache_table)}};
}
std::string RenameTableExec::catalog_display_name() const {
    auto plugin = catalyst::CurrentAccess::get().cast<const catalyst::CatalogPlugin>(catalog());
    return plugin ? plugin->name() : "TableCatalog";
}
std::string RenameTableExec::arg_string(int32_t) const {
    return catalog_display_name() + ", " + old_ident()->to_string() + ", " + new_ident()->to_string() + ", " +
        invalidate_cache()->to_string() + ", " + cache_table()->to_string();
}
SparkPlan::JsonFields RenameTableExec::json_fields() const {
    return {{"catalog", quote_json(catalog_display_name())}, {"oldIdent", quote_json(old_ident()->to_string())},
        {"newIdent", quote_json(new_ident()->to_string())}, {"invalidateCache", quote_json(invalidate_cache()->to_string())},
        {"cacheTable", quote_json(cache_table()->to_string())}};
}
SparkPlan::Ptr RenameTableExec::copy_with_children(Children replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("RenameTableExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<RenameTableExec>::make(access, session(), catalog(), old_ident(), new_ident(), invalidate_cache(), cache_table());
}
SparkPlan::Ptr RenameTableExec::copy_with_expressions(Expressions replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("RenameTableExec has no expressions");
    return copy_with_children({});
}
bool RenameTableExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const RenameTableExec &>(other);
    auto access = catalyst::CurrentAccess::get();
    return access.same_identity(catalog(), plan.catalog()) && old_ident()->equals(*plan.old_ident()) &&
        new_ident()->equals(*plan.new_ident()) && access.same_identity(invalidate_cache(), plan.invalidate_cache()) &&
        access.same_identity(cache_table(), plan.cache_table());
}
size_t RenameTableExec::parameter_hash() const {
    auto access = catalyst::CurrentAccess::get();
    size_t hash = access.identity_hash(catalog());
    hash = hash * 31 + old_ident()->hash_code();
    hash = hash * 31 + new_ident()->hash_code();
    hash = hash * 31 + access.identity_hash(invalidate_cache());
    return hash * 31 + access.identity_hash(cache_table());
}
CollectedPlanResult::Ptr RenameTableExec::run() const {
    throw std::logic_error("RenameTableExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution::datasources::v2
