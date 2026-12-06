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
// Apache Spark 4.0.1 DeleteFromTableExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/delete_from_table_exec.hpp"

namespace lemo::execution::datasources::v2 {
DeleteFromTableExec::GCArgs DeleteFromTableExec::prepare(PlanningOwnerAccess &access,
        QueryExecutionSession::Ptr session, PlanningBorrow<const catalyst::SupportsDeleteV2> table,
        PredicateArray::Ptr condition, UnitFunction0::Ptr refresh_cache) {
    if (!table || !condition || !refresh_cache)
        throw std::invalid_argument("DeleteFromTableExec requires its table, predicate array and refresh callback");
    return {capture_origin(), prepare_children(access, {}), prepare_session(access, session),
        {access.member(table), access.member(condition), access.member(refresh_cache)}};
}
std::string DeleteFromTableExec::table_display_name() const {
    auto value = catalyst::CurrentAccess::get().cast<const catalyst::Table>(table());
    return value ? value->name() : "SupportsDeleteV2";
}
std::string DeleteFromTableExec::arg_string(int32_t max_fields) const {
    std::string result = table_display_name() + ", [";
    auto array = condition();
    const auto count = static_cast<size_t>(array->length());
    for (size_t i = 0; i < count && i < lemo::catalyst::diagnostic_field_count(max_fields); ++i) {
        if (i) result += ", ";
        auto predicate = array->apply(static_cast<int32_t>(i));
        result += predicate ? predicate->describe() : "null";
    }
    if (count > lemo::catalyst::diagnostic_field_count(max_fields)) {
        if (max_fields > 0) result += ", ";
        result += "... " + std::to_string(count - lemo::catalyst::diagnostic_field_count(max_fields)) + " more fields";
    }
    return result + "], " + refresh_cache()->to_string();
}
SparkPlan::JsonFields DeleteFromTableExec::json_fields() const {
    std::string values = "[";
    auto array = condition();
    for (int32_t i = 0; i < array->length(); ++i) {
        if (i) values += ',';
        auto predicate = array->apply(i);
        values += predicate ? quote_json(predicate->describe()) : "null";
    }
    return {{"table", quote_json(table_display_name())}, {"condition", values + ']'},
        {"refreshCache", quote_json(refresh_cache()->to_string())}};
}
SparkPlan::Ptr DeleteFromTableExec::copy_with_children(Children replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("DeleteFromTableExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<DeleteFromTableExec>::make(access, session(), table(), condition(), refresh_cache());
}
SparkPlan::Ptr DeleteFromTableExec::copy_with_expressions(Expressions replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("DeleteFromTableExec has no Catalyst expressions");
    return copy_with_children({});
}
bool DeleteFromTableExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const DeleteFromTableExec &>(other);
    auto access = catalyst::CurrentAccess::get();
    return access.same_identity(table(), plan.table()) && access.same_identity(condition(), plan.condition()) &&
        access.same_identity(refresh_cache(), plan.refresh_cache());
}
size_t DeleteFromTableExec::parameter_hash() const {
    auto access = catalyst::CurrentAccess::get();
    size_t hash = access.identity_hash(table());
    hash = hash * 31 + access.identity_hash(condition());
    return hash * 31 + access.identity_hash(refresh_cache());
}
CollectedPlanResult::Ptr DeleteFromTableExec::run() const {
    auto result = CollectedPlanResult::empty(output());
    const auto array = condition();
    catalyst::SupportsDeleteV2::Predicates predicates;
    predicates.reserve(array->length());
    for (int32_t i = 0; i < array->length(); ++i) {
        const auto predicate = array->apply(i);
        if (!predicate) throw std::invalid_argument("DeleteFromTableExec requires nonnull predicates");
        predicates.push_back(predicate);
    }
    table()->delete_where(predicates);
    refresh_cache()->apply();
    return result;
}
} // namespace lemo::execution::datasources::v2
