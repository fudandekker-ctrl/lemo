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
// Apache Spark 4.0.1 TruncateTableExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/truncate_table_exec.hpp"

namespace lemo::execution::datasources::v2 {
TruncateTableExec::GCArgs TruncateTableExec::prepare(PlanningOwnerAccess &access,
        QueryExecutionSession::Ptr session, PlanningBorrow<const catalyst::TruncatableTable> table,
        UnitFunction0::Ptr refresh_cache) {
    if (!table || !refresh_cache) throw std::invalid_argument("TruncateTableExec requires its table and refresh callback");
    return {capture_origin(), prepare_children(access, {}), prepare_session(access, session),
        {access.member(table), access.member(refresh_cache)}};
}
std::string TruncateTableExec::table_display_name() const {
    auto value = catalyst::CurrentAccess::get().cast<const catalyst::Table>(table());
    return value ? value->name() : "TruncatableTable";
}
std::string TruncateTableExec::arg_string(int32_t) const {
    return table_display_name() + ", " + refresh_cache()->to_string();
}
SparkPlan::JsonFields TruncateTableExec::json_fields() const {
    return {{"table", quote_json(table_display_name())}, {"refreshCache", quote_json(refresh_cache()->to_string())}};
}
SparkPlan::Ptr TruncateTableExec::copy_with_children(Children replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("TruncateTableExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<TruncateTableExec>::make(access, session(), table(), refresh_cache());
}
SparkPlan::Ptr TruncateTableExec::copy_with_expressions(Expressions replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("TruncateTableExec has no expressions");
    return copy_with_children({});
}
bool TruncateTableExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const TruncateTableExec &>(other);
    auto access = catalyst::CurrentAccess::get();
    return access.same_identity(table(), plan.table()) && access.same_identity(refresh_cache(), plan.refresh_cache());
}
size_t TruncateTableExec::parameter_hash() const {
    auto access = catalyst::CurrentAccess::get();
    return access.identity_hash(table()) * 31 + access.identity_hash(refresh_cache());
}
CollectedPlanResult::Ptr TruncateTableExec::run() const {
    auto result = CollectedPlanResult::empty(output());
    if (table()->truncate_table()) refresh_cache()->apply();
    return result;
}
} // namespace lemo::execution::datasources::v2
