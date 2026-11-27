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
// Spark 4.0.1 ReplaceTableExec.scala (AtomicReplaceTableExec), fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/atomic_replace_table_exec.hpp"
#include "lemo/execution/datasources/v2/data_source_v2_utils.hpp"
namespace lemo::execution::datasources::v2 {
AtomicReplaceTableExec::GCArgs AtomicReplaceTableExec::prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session,
        PlanningBorrow<const catalyst::StagingTableCatalog> catalog, std::shared_ptr<const catalyst::Identifier> identifier,
        catalyst::ColumnArray::Ptr columns, Partitioning partitioning, catalyst::TableSpec::Ptr spec, bool or_create, InvalidateTableCacheFunction3::Ptr invalidate) {
    auto origin = capture_origin();
    auto children = prepare_children(access, {});
    auto prepared_session = prepare_session(access, session);
    if (!catalog || !identifier || !columns || !spec || !invalidate) throw std::invalid_argument("AtomicReplaceTableExec requires its catalog, identifier, Column array, TableSpec and invalidation callback");
    auto native_identifier = catalyst::qualify_native(std::move(identifier));
    StoredPartitioning transforms;
    for (auto transform : partitioning) {
        if (!transform) throw std::invalid_argument("null AtomicReplaceTableExec partition transform");
        transforms.push_back(access.member(transform));
    }
    // Source eager val: evaluate once during construction and again on copy.
    auto properties = catalyst::CatalogV2Util::convert_table_properties(spec);
    auto context = session->spark_context();
    if (!context) throw std::logic_error("AtomicReplaceTableExec requires the actual SparkContext");
    auto metrics = DataSourceV2Utils::commit_metrics(*context, catalog);
    return {std::move(origin), std::move(children), prepared_session,
        Fields(std::make_tuple(access.member(catalog), std::move(native_identifier), access.member(columns),
            std::move(transforms), access.member(spec), or_create, access.member(invalidate), std::move(properties), catalyst::qualify_native(metric::SQLMetricMapLease::acquire(metrics))))};
}
SparkPlan::Ptr AtomicReplaceTableExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("AtomicReplaceTableExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<AtomicReplaceTableExec>::make(access, session(), catalog(), identifier(), columns(), partitioning(), table_spec(), or_create(), invalidate_cache());
}
SparkPlan::Ptr AtomicReplaceTableExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("AtomicReplaceTableExec has no expression fields");
    return copy_with_children({});
}
bool AtomicReplaceTableExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const AtomicReplaceTableExec &>(other);
    auto access = catalyst::CurrentAccess::get();
    if (!access.same_identity(catalog(), plan.catalog()) || !identifier()->equals(*plan.identifier()) ||
            !access.same_identity(columns(), plan.columns()) || !table_spec()->equals(*plan.table_spec()) || or_create() != plan.or_create() ||
            !access.same_identity(invalidate_cache(), plan.invalidate_cache())) return false;
    const auto ours = partitioning(), theirs = plan.partitioning();
    if (ours.size() != theirs.size()) return false;
    for (size_t index = 0; index < ours.size(); ++index) if (!ours[index]->equals(*theirs[index])) return false;
    return true;
}
size_t AtomicReplaceTableExec::parameter_hash() const {
    auto access = catalyst::CurrentAccess::get();
    size_t hash = access.identity_hash(catalog());
    hash = hash * 31U + identifier()->hash_code();
    hash = hash * 31U + access.identity_hash(columns());
    const auto transforms = partitioning(); hash = hash * 31U + transforms.size();
    for (auto transform : transforms) hash = hash * 31U + transform->hash_code();
    hash = hash * 31U + table_spec()->hash_code();
    hash = hash * 31U + or_create();
    return hash * 31U + access.identity_hash(invalidate_cache());
}
CollectedPlanResult::Ptr AtomicReplaceTableExec::run() const {
    throw std::logic_error("AtomicReplaceTableExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution::datasources::v2
