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
// Apache Spark 4.0.1 ShowTablesExtendedExec.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/show_tables_extended_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
namespace lemo::execution::datasources::v2 {
ShowTablesExtendedExec::GCArgs ShowTablesExtendedExec::prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session,
        Attributes output, PlanningBorrow<const catalyst::TableCatalog> catalog, std::vector<std::string> name_space,
        std::string pattern) {
    auto base = prepare_base(access);
    auto prepared_session = prepare_session(access, session);
    if (!catalog || !access.cast<const catalyst::CatalogPlugin>(catalog))
        throw std::invalid_argument("ShowTablesExtendedExec requires its actual TableCatalog plugin");
    StoredOutput stored;
    for (auto attribute : output) {
        if (!attribute) throw std::invalid_argument("null ShowTablesExtendedExec output attribute");
        stored.push_back(access.member(attribute));
    }
    return {std::move(base), prepared_session, Fields(std::make_tuple(std::move(stored), access.member(catalog),
        std::move(name_space), std::move(pattern)))};
}
std::string ShowTablesExtendedExec::arg_string(int32_t) const {
    std::string parts = "[";
    for (const auto &part : name_space()) { if (parts.size() > 1) parts += ','; parts += quote_json(part); }
    return catalyst::CurrentAccess::get().cast<const catalyst::CatalogPlugin>(catalog())->name() +
        ", namespace=" + parts + "], pattern=" + quote_json(pattern());
}
SparkPlan::JsonFields ShowTablesExtendedExec::json_fields() const {
    std::string attributes = "[", parts = "[";
    for (auto attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->to_json(); }
    for (const auto &part : name_space()) { if (parts.size() > 1) parts += ','; parts += quote_json(part); }
    return {{"output", attributes + ']'}, {"catalog", quote_json(catalyst::CurrentAccess::get().cast<const catalyst::CatalogPlugin>(catalog())->name())},
        {"namespace", parts + ']'}, {"pattern", quote_json(pattern())}};
}
SparkPlan::Ptr ShowTablesExtendedExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("ShowTablesExtendedExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<ShowTablesExtendedExec>::make(access, session(), output(), catalog(), name_space(), pattern());
}
SparkPlan::Ptr ShowTablesExtendedExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto attributes = rewrite.rewrite(output());
    rewrite.require_consumed();
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<ShowTablesExtendedExec>::make(access, session(), std::move(attributes), catalog(), name_space(), pattern());
}
bool ShowTablesExtendedExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const ShowTablesExtendedExec &>(plan);
    if (!catalyst::CurrentAccess::get().same_identity(catalog(), other.catalog()) || name_space() != other.name_space() || pattern() != other.pattern()) return false;
    const auto ours = output(), theirs = other.output();
    if (ours.size() != theirs.size()) return false;
    for (size_t i = 0; i < ours.size(); ++i) if (!ours[i]->fast_equals(*theirs[i])) return false;
    return true;
}
size_t ShowTablesExtendedExec::parameter_hash() const {
    size_t hash = catalyst::CurrentAccess::get().identity_hash(catalog());
    for (const auto &part : name_space()) hash = hash * 31 + std::hash<std::string>{}(part);
    hash = hash * 31 + std::hash<std::string>{}(pattern());
    for (auto attribute : output()) hash = hash * 31 + attribute->hash_code();
    return hash;
}
CollectedPlanResult::Ptr ShowTablesExtendedExec::run() const {
    throw std::logic_error("ShowTablesExtendedExec execution is not implemented (definition-only translation)");
}
std::string ShowTablesExtendedExec::get_table_details(const std::string &, std::shared_ptr<const catalyst::Identifier>, PlanningBorrow<const catalyst::Table>) const {
    throw std::logic_error("ShowTablesExtendedExec getTableDetails is not implemented (definition-only translation)");
}
} // namespace lemo::execution::datasources::v2
