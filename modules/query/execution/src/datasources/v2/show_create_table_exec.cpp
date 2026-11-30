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
// Apache Spark 4.0.1 ShowCreateTableExec.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/show_create_table_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
namespace lemo::execution::datasources::v2 {
ShowCreateTableExec::GCArgs ShowCreateTableExec::prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session,
        Attributes output, PlanningBorrow<const catalyst::ResolvedTable> table) {
    auto base = prepare_base(access);
    auto prepared_session = prepare_session(access, session);
    if (!table) throw std::invalid_argument("null ShowCreateTableExec resolvedTable");
    StoredOutput stored;
    for (auto attribute : output) {
        if (!attribute) throw std::invalid_argument("null ShowCreateTableExec output attribute");
        stored.push_back(access.member(attribute));
    }
    return {std::move(base), prepared_session, Fields(std::make_tuple(std::move(stored), access.member(table)))};
}
SparkPlan::JsonFields ShowCreateTableExec::json_fields() const {
    std::string attributes = "[";
    for (auto attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->to_json(); }
    return {{"output", attributes + ']'}, {"resolvedTable", resolved_table()->to_json()}};
}
SparkPlan::Ptr ShowCreateTableExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("ShowCreateTableExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<ShowCreateTableExec>::make(access, session(), output(), resolved_table());
}
SparkPlan::Ptr ShowCreateTableExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto attributes = rewrite.rewrite(output());
    rewrite.require_consumed();
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<ShowCreateTableExec>::make(access, session(), std::move(attributes), resolved_table());
}
bool ShowCreateTableExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const ShowCreateTableExec &>(plan);
    if (!resolved_table()->fast_equals(*other.resolved_table())) return false;
    const auto ours = output(), theirs = other.output();
    if (ours.size() != theirs.size()) return false;
    for (size_t i = 0; i < ours.size(); ++i) if (!ours[i]->fast_equals(*theirs[i])) return false;
    return true;
}
size_t ShowCreateTableExec::parameter_hash() const {
    size_t hash = resolved_table()->hash_code();
    for (auto attribute : output()) hash = hash * 31 + attribute->hash_code();
    return hash;
}
CollectedPlanResult::Ptr ShowCreateTableExec::run() const {
    throw std::logic_error("ShowCreateTableExec execution is not implemented (definition-only translation)");
}
void ShowCreateTableExec::show_create_table(PlanningBorrow<const catalyst::ResolvedTable>, Builder) const {
    throw std::logic_error("ShowCreateTableExec show_create_table is not implemented (definition-only translation)");
}
void ShowCreateTableExec::show_table_data_columns(PlanningBorrow<const catalyst::Table>, Builder) const {
    throw std::logic_error("ShowCreateTableExec show_table_data_columns is not implemented (definition-only translation)");
}
void ShowCreateTableExec::show_table_using(PlanningBorrow<const catalyst::Table>, Builder) const {
    throw std::logic_error("ShowCreateTableExec show_table_using is not implemented (definition-only translation)");
}
void ShowCreateTableExec::show_table_options(Builder, const Options &) const {
    throw std::logic_error("ShowCreateTableExec show_table_options is not implemented (definition-only translation)");
}
void ShowCreateTableExec::show_table_partitioning(PlanningBorrow<const catalyst::Table>, Builder) const {
    throw std::logic_error("ShowCreateTableExec show_table_partitioning is not implemented (definition-only translation)");
}
void ShowCreateTableExec::show_table_location(PlanningBorrow<const catalyst::Table>, Builder) const {
    throw std::logic_error("ShowCreateTableExec show_table_location is not implemented (definition-only translation)");
}
void ShowCreateTableExec::show_table_properties(PlanningBorrow<const catalyst::Table>, Builder, const Options &) const {
    throw std::logic_error("ShowCreateTableExec show_table_properties is not implemented (definition-only translation)");
}
void ShowCreateTableExec::show_table_comment(PlanningBorrow<const catalyst::Table>, Builder) const {
    throw std::logic_error("ShowCreateTableExec show_table_comment is not implemented (definition-only translation)");
}
void ShowCreateTableExec::show_table_collation(PlanningBorrow<const catalyst::Table>, Builder) const {
    throw std::logic_error("ShowCreateTableExec show_table_collation is not implemented (definition-only translation)");
}
std::string ShowCreateTableExec::concat_by_multi_lines(Strings) const {
    throw std::logic_error("ShowCreateTableExec concat_by_multi_lines is not implemented (definition-only translation)");
}
} // namespace lemo::execution::datasources::v2
