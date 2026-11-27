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
// Spark 4.0.1 WriteToDataSourceV2Exec.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/atomic_replace_table_as_select_exec.hpp"
#include "lemo/execution/datasources/v2/data_source_v2_utils.hpp"
namespace lemo::execution::datasources::v2 {
AtomicReplaceTableAsSelectExec::GCArgs AtomicReplaceTableAsSelectExec::prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session,
        PlanningBorrow<const catalyst::StagingTableCatalog> catalog, std::shared_ptr<const catalyst::Identifier> id, Partitioning partitions,
        catalyst::LogicalPlan::Ptr query, catalyst::TableSpec::Ptr spec, catalyst::TableSpec::Properties options, bool or_create, InvalidateTableCacheFunction3::Ptr invalidate) {
    auto origin = capture_origin(); auto children = prepare_children(access, {}); auto captured = prepare_session(access, session);
    if (!catalog || !id || !query || !spec || !invalidate) throw std::invalid_argument("AtomicReplaceTableAsSelectExec requires catalog, identifier, logical query, TableSpec and invalidation callback");
    StoredPartitioning stored;
    for (auto partition : partitions) {
        if (!partition) throw std::invalid_argument("null AtomicReplaceTableAsSelectExec partition transform");
        stored.push_back(access.member(partition));
    }
    auto properties = catalyst::CatalogV2Util::convert_table_properties(spec);
    auto context = session->spark_context();
    if (!context) throw std::logic_error("AtomicReplaceTableAsSelectExec requires the actual SparkContext");
    auto metrics = DataSourceV2Utils::commit_metrics(*context, catalog);
    return {std::move(origin), std::move(children), captured, Fields(std::make_tuple(access.member(catalog), catalyst::qualify_native(std::move(id)),
        std::move(stored), access.member(query), access.member(spec), std::move(options), or_create, access.member(invalidate), std::move(properties), catalyst::qualify_native(metric::SQLMetricMapLease::acquire(metrics))))};
}
SparkPlan::Ptr AtomicReplaceTableAsSelectExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("AtomicReplaceTableAsSelectExec is a physical leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<AtomicReplaceTableAsSelectExec>::make(access, session(), catalog(), ident(), partitioning(), query(), table_spec(), write_options(), or_create(), invalidate_cache());
}
SparkPlan::Ptr AtomicReplaceTableAsSelectExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("AtomicReplaceTableAsSelectExec has no expression fields");
    return copy_with_children({});
}
bool AtomicReplaceTableAsSelectExec::same_parameters(const SparkPlan &other) const {
    const auto &value = static_cast<const AtomicReplaceTableAsSelectExec &>(other);
    auto access = catalyst::CurrentAccess::get();
    if (!access.same_identity(catalog(), value.catalog()) || !ident()->equals(*value.ident()) || !query()->fast_equals(*value.query()) ||
        !table_spec()->equals(*value.table_spec()) || write_options() != value.write_options() || or_create() != value.or_create() || !access.same_identity(invalidate_cache(), value.invalidate_cache())) return false;
    const auto ours = partitioning(), theirs = value.partitioning();
    if (ours.size() != theirs.size()) return false;
    for (size_t i = 0; i < ours.size(); ++i) if (!ours[i]->equals(*theirs[i])) return false;
    return true;
}
size_t AtomicReplaceTableAsSelectExec::parameter_hash() const {
    auto access = catalyst::CurrentAccess::get(); size_t hash = access.identity_hash(catalog()) * 31U + ident()->hash_code();
    auto partitions = partitioning(); hash = hash * 31U + partitions.size();
    for (auto partition : partitions) hash = hash * 31U + partition->hash_code();
    hash = hash * 31U + query()->hash_code(); hash = hash * 31U + table_spec()->hash_code();
    for (const auto &option : write_options()) { hash = hash * 31U + std::hash<std::string>{}(option.first); hash = hash * 31U + std::hash<std::string>{}(option.second); }
    hash = hash * 31U + size_t(or_create()); return hash * 31U + access.identity_hash(invalidate_cache());
}
CollectedPlanResult::Ptr AtomicReplaceTableAsSelectExec::run() const {
    throw std::logic_error("AtomicReplaceTableAsSelectExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution::datasources::v2
