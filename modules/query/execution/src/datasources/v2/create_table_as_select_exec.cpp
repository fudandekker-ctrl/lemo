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
#include "lemo/execution/datasources/v2/create_table_as_select_exec.hpp"
namespace lemo::execution::datasources::v2 {
CreateTableAsSelectExec::GCArgs CreateTableAsSelectExec::prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session,
        PlanningBorrow<const catalyst::TableCatalog> catalog, std::shared_ptr<const catalyst::Identifier> id, Partitioning partitions,
        catalyst::LogicalPlan::Ptr query, catalyst::TableSpec::Ptr spec, catalyst::TableSpec::Properties options, bool if_not_exists) {
    auto origin = capture_origin(); auto children = prepare_children(access, {}); auto captured = prepare_session(access, session);
    if (!catalog || !id || !query || !spec) throw std::invalid_argument("CreateTableAsSelectExec requires catalog, identifier, logical query and TableSpec");
    StoredPartitioning stored;
    for (auto partition : partitions) {
        if (!partition) throw std::invalid_argument("null CreateTableAsSelectExec partition transform");
        stored.push_back(access.member(partition));
    }
    auto properties = catalyst::CatalogV2Util::convert_table_properties(spec);
    return {std::move(origin), std::move(children), captured, Fields(std::make_tuple(access.member(catalog), catalyst::qualify_native(std::move(id)),
        std::move(stored), access.member(query), access.member(spec), std::move(options), if_not_exists, std::move(properties)))};
}
SparkPlan::Ptr CreateTableAsSelectExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("CreateTableAsSelectExec is a physical leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<CreateTableAsSelectExec>::make(access, session(), catalog(), ident(), partitioning(), query(), table_spec(), write_options(), if_not_exists());
}
SparkPlan::Ptr CreateTableAsSelectExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("CreateTableAsSelectExec has no expression fields");
    return copy_with_children({});
}
bool CreateTableAsSelectExec::same_parameters(const SparkPlan &other) const {
    const auto &value = static_cast<const CreateTableAsSelectExec &>(other);
    auto access = catalyst::CurrentAccess::get();
    if (!access.same_identity(catalog(), value.catalog()) || !ident()->equals(*value.ident()) || !query()->fast_equals(*value.query()) ||
        !table_spec()->equals(*value.table_spec()) || write_options() != value.write_options() || if_not_exists() != value.if_not_exists()) return false;
    const auto ours = partitioning(), theirs = value.partitioning();
    if (ours.size() != theirs.size()) return false;
    for (size_t i = 0; i < ours.size(); ++i) if (!ours[i]->equals(*theirs[i])) return false;
    return true;
}
size_t CreateTableAsSelectExec::parameter_hash() const {
    auto access = catalyst::CurrentAccess::get(); size_t hash = access.identity_hash(catalog()) * 31U + ident()->hash_code();
    auto partitions = partitioning(); hash = hash * 31U + partitions.size();
    for (auto partition : partitions) hash = hash * 31U + partition->hash_code();
    hash = hash * 31U + query()->hash_code(); hash = hash * 31U + table_spec()->hash_code();
    for (const auto &option : write_options()) { hash = hash * 31U + std::hash<std::string>{}(option.first); hash = hash * 31U + std::hash<std::string>{}(option.second); }
    return hash * 31U + size_t(if_not_exists());
}
CollectedPlanResult::Ptr CreateTableAsSelectExec::run() const {
    throw std::logic_error("CreateTableAsSelectExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution::datasources::v2
