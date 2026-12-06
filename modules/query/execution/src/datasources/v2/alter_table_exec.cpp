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
// Apache Spark 4.0.1 AlterTableExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/alter_table_exec.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"

namespace lemo::execution::datasources::v2 {
AlterTableExec::GCArgs AlterTableExec::prepare(PlanningOwnerAccess &access,
        QueryExecutionSession::Ptr session, PlanningBorrow<const catalyst::TableCatalog> catalog,
        std::shared_ptr<const catalyst::Identifier> ident, Changes changes) {
    if (!catalog || !ident) throw std::invalid_argument("AlterTableExec requires its catalog and identifier");
    StoredChanges stored;
    stored.reserve(changes.size());
    // Seq retains order and duplicates. A null element is retained as in the
    // source descriptor; the mock never submits the batch to a provider.
    for (auto change : changes) stored.push_back(access.member(change));
    return {capture_origin(), prepare_children(access, {}), prepare_session(access, session),
        {access.member(catalog), catalyst::qualify_native(std::move(ident)), std::move(stored)}};
}
std::string AlterTableExec::catalog_display_name() const {
    auto plugin = catalyst::CurrentAccess::get().cast<const catalyst::CatalogPlugin>(catalog());
    return plugin ? plugin->name() : "TableCatalog";
}
std::string AlterTableExec::arg_string(int32_t) const {
    // Native diagnostic labels; Java descriptor Object.toString identities are
    // not stable source text and are not structural keys.
    return catalog_display_name() + ", " + ident()->to_string() + ", changes=" + std::to_string(changes().size());
}
SparkPlan::JsonFields AlterTableExec::json_fields() const {
    return {{"catalog", quote_json(catalog_display_name())}, {"ident", quote_json(ident()->to_string())},
        {"changes", quote_json("Seq[TableChange](" + std::to_string(changes().size()) + ")")}};
}
SparkPlan::Ptr AlterTableExec::copy_with_children(Children replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("AlterTableExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<AlterTableExec>::make(access, session(), catalog(), ident(), changes());
}
SparkPlan::Ptr AlterTableExec::copy_with_expressions(Expressions replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("AlterTableExec has no expressions");
    return copy_with_children({});
}
bool AlterTableExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const AlterTableExec &>(other);
    auto access = catalyst::CurrentAccess::get();
    if (!access.same_identity(catalog(), plan.catalog()) || !ident()->equals(*plan.ident())) return false;
    const auto left = changes(), right = plan.changes();
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i)
        if (!catalyst::table_change_detail::value_equal(left[i], right[i])) return false;
    return true;
}
size_t AlterTableExec::parameter_hash() const {
    auto access = catalyst::CurrentAccess::get();
    size_t hash = access.identity_hash(catalog()) * 31 + ident()->hash_code();
    for (auto change : changes()) hash = hash * 31 + catalyst::table_change_detail::value_hash(change);
    return hash;
}
CollectedPlanResult::Ptr AlterTableExec::run() const {
    auto result = CollectedPlanResult::empty(output());
    const auto requested = changes();
    try {
        (void)catalog()->alter_table(*ident(), requested);
    } catch (const std::invalid_argument &error) {
        if (dynamic_cast<const catalyst::PlanningFailureSource *>(&error)) throw;
        throw catalyst::AnalysisException("_LEGACY_ERROR_TEMP_2045", "0A000",
            {{"message", error.what()}}, origin(), error.what(), std::current_exception());
    }
    return result;
}
} // namespace lemo::execution::datasources::v2
