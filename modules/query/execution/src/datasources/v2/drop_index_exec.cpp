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
// Apache Spark 4.0.1 DropIndexExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/drop_index_exec.hpp"
#include <functional>

namespace lemo::execution::datasources::v2 {
DropIndexExec::GCArgs DropIndexExec::prepare(PlanningOwnerAccess &access,
        QueryExecutionSession::Ptr session, PlanningBorrow<const catalyst::index::SupportsIndex> table,
        std::string index_name, bool ignore_if_not_exists) {
    if (!table) throw std::invalid_argument("DropIndexExec requires its index-capable table");
    return {capture_origin(), prepare_children(access, {}), prepare_session(access, session),
        {access.member(table), std::move(index_name), ignore_if_not_exists}};
}
std::string DropIndexExec::table_display_name() const {
    auto value = catalyst::CurrentAccess::get().cast<const catalyst::Table>(table());
    return value ? value->name() : "SupportsIndex";
}
std::string DropIndexExec::arg_string(int32_t) const {
    return table_display_name() + ", " + index_name() + (ignore_if_not_exists() ? ", true" : ", false");
}
SparkPlan::JsonFields DropIndexExec::json_fields() const {
    return {{"table", quote_json(table_display_name())}, {"indexName", quote_json(index_name())},
        {"ignoreIfNotExists", ignore_if_not_exists() ? "true" : "false"}};
}
SparkPlan::Ptr DropIndexExec::copy_with_children(Children replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("DropIndexExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<DropIndexExec>::make(access, session(), table(), index_name(), ignore_if_not_exists());
}
SparkPlan::Ptr DropIndexExec::copy_with_expressions(Expressions replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("DropIndexExec has no expressions");
    return copy_with_children({});
}
bool DropIndexExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const DropIndexExec &>(other);
    return catalyst::CurrentAccess::get().same_identity(table(), plan.table()) && index_name() == plan.index_name() &&
        ignore_if_not_exists() == plan.ignore_if_not_exists();
}
size_t DropIndexExec::parameter_hash() const {
    size_t hash = catalyst::CurrentAccess::get().identity_hash(table());
    hash = hash * 31 + std::hash<std::string>{}(index_name());
    return hash * 31 + size_t(ignore_if_not_exists());
}
CollectedPlanResult::Ptr DropIndexExec::run() const {
    throw std::logic_error("DropIndexExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution::datasources::v2
