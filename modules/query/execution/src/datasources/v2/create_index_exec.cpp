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
// Apache Spark 4.0.1 CreateIndexExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/create_index_exec.hpp"
#include <functional>

namespace lemo::execution::datasources::v2 {
namespace {
std::string properties_json(const CreateIndexExec::Properties &properties) {
    std::string result = "{";
    for (const auto &entry : properties) {
        if (result.size() > 1) result += ',';
        result += SparkPlan::quote_json(entry.first) + ':' + SparkPlan::quote_json(entry.second);
    }
    return result + '}';
}
size_t properties_hash(const CreateIndexExec::Properties &properties, size_t hash) {
    for (const auto &entry : properties) {
        hash = hash * 31 + std::hash<std::string>{}(entry.first);
        hash = hash * 31 + std::hash<std::string>{}(entry.second);
    }
    return hash;
}
} // namespace
CreateIndexExec::GCArgs CreateIndexExec::prepare(PlanningOwnerAccess &access,
        QueryExecutionSession::Ptr session, PlanningBorrow<const catalyst::index::SupportsIndex> table,
        std::string index_name, std::string index_type, bool ignore_if_exists, Columns columns, Properties properties) {
    if (!table) throw std::invalid_argument("CreateIndexExec requires its index-capable table");
    StoredColumns stored;
    stored.reserve(columns.size());
    for (auto &entry : columns) {
        if (!entry.first) throw std::invalid_argument("CreateIndexExec requires named column references");
        stored.emplace_back(access.member(entry.first), std::move(entry.second));
    }
    return {capture_origin(), prepare_children(access, {}), prepare_session(access, session),
        {access.member(table), std::move(index_name), std::move(index_type), ignore_if_exists,
            std::move(stored), std::move(properties)}};
}
CreateIndexExec::Columns CreateIndexExec::columns() const {
    auto access = catalyst::CurrentAccess::get();
    Columns result;
    result.reserve(fields_.get<4>().size());
    for (const auto &entry : fields_.get<4>()) result.emplace_back(access.local(entry.first), entry.second);
    return result;
}
std::string CreateIndexExec::table_display_name() const {
    auto value = catalyst::CurrentAccess::get().cast<const catalyst::Table>(table());
    return value ? value->name() : "SupportsIndex";
}
std::string CreateIndexExec::arg_string(int32_t max_fields) const {
    std::string result = table_display_name() + ", " + index_name() + ", " + index_type() + ", " +
        (ignore_if_exists() ? "true" : "false") + ", [";
    const auto values = columns();
    for (size_t i = 0; i < values.size() && i < lemo::catalyst::diagnostic_field_count(max_fields); ++i) {
        if (i) result += ", ";
        result += '(' + values[i].first->describe() + ',' + properties_json(values[i].second) + ')';
    }
    if (values.size() > lemo::catalyst::diagnostic_field_count(max_fields)) {
        if (max_fields > 0) result += ", ";
        result += "... " + std::to_string(values.size() - lemo::catalyst::diagnostic_field_count(max_fields)) + " more fields";
    }
    return result + "], " + properties_json(properties());
}
SparkPlan::JsonFields CreateIndexExec::json_fields() const {
    std::string values = "[";
    for (const auto &entry : columns()) {
        if (values.size() > 1) values += ',';
        values += "{\"column\":" + quote_json(entry.first->describe()) + ",\"properties\":" + properties_json(entry.second) + '}';
    }
    return {{"table", quote_json(table_display_name())}, {"indexName", quote_json(index_name())},
        {"indexType", quote_json(index_type())}, {"ignoreIfExists", ignore_if_exists() ? "true" : "false"},
        {"columns", values + ']'}, {"properties", properties_json(properties())}};
}
SparkPlan::Ptr CreateIndexExec::copy_with_children(Children replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("CreateIndexExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<CreateIndexExec>::make(access, session(), table(), index_name(), index_type(), ignore_if_exists(), columns(), properties());
}
SparkPlan::Ptr CreateIndexExec::copy_with_expressions(Expressions replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("CreateIndexExec has no Catalyst expressions");
    return copy_with_children({});
}
bool CreateIndexExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const CreateIndexExec &>(other);
    if (!catalyst::CurrentAccess::get().same_identity(table(), plan.table()) || index_name() != plan.index_name() ||
        index_type() != plan.index_type() || ignore_if_exists() != plan.ignore_if_exists() || properties() != plan.properties()) return false;
    const auto left = columns(), right = plan.columns();
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) {
        if (!left[i].first->equals(*right[i].first) || left[i].second != right[i].second) return false;
    }
    return true;
}
size_t CreateIndexExec::parameter_hash() const {
    size_t hash = catalyst::CurrentAccess::get().identity_hash(table());
    hash = hash * 31 + std::hash<std::string>{}(index_name());
    hash = hash * 31 + std::hash<std::string>{}(index_type());
    hash = hash * 31 + size_t(ignore_if_exists());
    for (const auto &entry : columns()) {
        hash = hash * 31 + entry.first->hash_code();
        hash = properties_hash(entry.second, hash);
    }
    return properties_hash(properties(), hash);
}
CollectedPlanResult::Ptr CreateIndexExec::run() const {
    throw std::logic_error("CreateIndexExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution::datasources::v2
