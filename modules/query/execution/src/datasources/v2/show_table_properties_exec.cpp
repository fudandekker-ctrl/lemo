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
// Apache Spark 4.0.1 ShowTablePropertiesExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/show_table_properties_exec.hpp"
#include <functional>

namespace lemo::execution::datasources::v2 {
ShowTablePropertiesExec::GCArgs ShowTablePropertiesExec::prepare(PlanningOwnerAccess &access,
        QueryExecutionSession::Ptr session, Attributes output, PlanningBorrow<const catalyst::Table> table,
        std::string table_name, std::optional<std::string> property_key) {
    if (!table) throw std::invalid_argument("ShowTablePropertiesExec requires its table");
    StoredOutput stored;
    stored.reserve(output.size());
    for (auto attribute : output) {
        if (!attribute) throw std::invalid_argument("ShowTablePropertiesExec requires output attributes");
        stored.push_back(access.member(attribute));
    }
    return {capture_origin(), prepare_children(access, {}), prepare_session(access, session),
        {std::move(stored), access.member(table), std::move(table_name), std::move(property_key)}};
}
std::string ShowTablePropertiesExec::arg_string(int32_t max_fields) const {
    const auto attributes = output();
    std::string result = "[";
    for (size_t i = 0; i < attributes.size() && i < lemo::catalyst::diagnostic_field_count(max_fields); ++i) {
        if (i) result += ", ";
        result += attributes[i]->simple_string(max_fields);
    }
    if (attributes.size() > lemo::catalyst::diagnostic_field_count(max_fields)) {
        if (max_fields > 0) result += ", ";
        result += "... " + std::to_string(attributes.size() - lemo::catalyst::diagnostic_field_count(max_fields)) + " more fields";
    }
    return result + "], " + catalog_table()->name() + ", " + table_name() + ", " +
        (property_key() ? "Some(" + *property_key() + ')' : "None");
}
SparkPlan::Ptr ShowTablePropertiesExec::copy_with_children(Children replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("ShowTablePropertiesExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<ShowTablePropertiesExec>::make(access, session(), output(), catalog_table(), table_name(), property_key());
}
SparkPlan::Ptr ShowTablePropertiesExec::copy_with_expressions(Expressions replacement) const {
    auto access = catalyst::CurrentAccess::get();
    Attributes attributes;
    attributes.reserve(replacement.size());
    for (auto expression : replacement) {
        auto attribute = access.cast<const catalyst::Attribute>(expression);
        if (!attribute) throw std::invalid_argument("ShowTablePropertiesExec output must remain Attributes");
        attributes.push_back(attribute);
    }
    return catalyst::NodeFactory<ShowTablePropertiesExec>::make(access, session(), std::move(attributes), catalog_table(), table_name(), property_key());
}
bool ShowTablePropertiesExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const ShowTablePropertiesExec &>(other);
    auto access = catalyst::CurrentAccess::get();
    if (!access.same_identity(catalog_table(), plan.catalog_table()) || table_name() != plan.table_name() ||
        property_key() != plan.property_key()) return false;
    const auto left = output(), right = plan.output();
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
size_t ShowTablePropertiesExec::parameter_hash() const {
    size_t hash = catalyst::CurrentAccess::get().identity_hash(catalog_table());
    hash = hash * 31 + std::hash<std::string>{}(table_name());
    hash = hash * 31 + size_t(property_key().has_value());
    if (property_key()) hash = hash * 31 + std::hash<std::string>{}(*property_key());
    for (auto attribute : output()) hash = hash * 31 + attribute->hash_code();
    return hash;
}
CollectedPlanResult::Ptr ShowTablePropertiesExec::run() const {
    throw std::logic_error("ShowTablePropertiesExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution::datasources::v2
