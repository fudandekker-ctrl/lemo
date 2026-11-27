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
// Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/overwrite_by_expression_exec_v1.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
namespace lemo::execution::datasources::v2 {
OverwriteByExpressionExecV1::GCArgs OverwriteByExpressionExecV1::prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session,
        PlanningBorrow<const catalyst::SupportsWrite> table, PlanningBorrow<const catalyst::LogicalPlan> plan,
        UnitFunction0::Ptr refresh, PlanningBorrow<const catalyst::connector::V1Write> write) {
    if (!table || !plan || !refresh || !write) throw std::invalid_argument("OverwriteByExpressionExecV1 requires its four source fields");
    auto base = V1FallbackWriters::prepare_base(access, session, write);
    return {std::move(base), Fields(std::make_tuple(access.member(table), access.member(plan), access.member(refresh), access.member(write)))};
}
SparkPlan::Ptr OverwriteByExpressionExecV1::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("OverwriteByExpressionExecV1 is a physical leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<OverwriteByExpressionExecV1>::make(access, session(), table(), plan(), refresh_cache(), write());
}
SparkPlan::Ptr OverwriteByExpressionExecV1::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("OverwriteByExpressionExecV1 has no expression fields");
    return copy_with_children({});
}
bool OverwriteByExpressionExecV1::same_parameters(const SparkPlan &other) const {
    const auto &value = static_cast<const OverwriteByExpressionExecV1 &>(other);
    auto access = catalyst::CurrentAccess::get();
    return access.same_identity(table(), value.table()) && plan()->fast_equals(*value.plan()) &&
        access.same_identity(refresh_cache(), value.refresh_cache()) && access.same_identity(write(), value.write());
}
size_t OverwriteByExpressionExecV1::parameter_hash() const {
    auto access = catalyst::CurrentAccess::get();
    size_t hash = access.identity_hash(table()); hash = hash * 31U + plan()->hash_code();
    hash = hash * 31U + access.identity_hash(refresh_cache()); return hash * 31U + access.identity_hash(write());
}
std::string OverwriteByExpressionExecV1::code_arguments() const { return plan()->as_code() + ',' + refresh_cache()->to_string(); }
SparkPlan::JsonFields OverwriteByExpressionExecV1::json_fields() const {
    return {{"plan", plan()->to_json()}, {"refreshCache", quote_json(refresh_cache()->to_string())}};
}
} // namespace lemo::execution::datasources::v2
