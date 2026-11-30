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
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/catalyst/expressions/replicate_rows.hpp"

namespace lemo::catalyst {
ReplicateRows::Prepared ReplicateRows::prepare(PlanningOwnerAccess &access, Children children) {
    auto origin = capture_origin();
    if (children.empty()) throw std::invalid_argument("ReplicateRows requires a multiplier expression");
    std::vector<cppgc::Member<const Expression>> stored;
    stored.reserve(children.size());
    for (const auto &child : children) {
        if (!child) throw std::invalid_argument("null ReplicateRows child");
        stored.push_back(access.member(child));
    }
    return {{std::move(origin), Fields(std::make_tuple(std::move(stored)))}};
}
TypeCheckResult ReplicateRows::check_input_data_types() const {
    const auto type = this->children().front()->data_type();
    // The source multiplier is Long. Native SUM(BIGINT) may return HUGEINT;
    // keep the engine's integral domain rather than introduce a Spark type.
    if (!type.IsIntegral() || type.HasAlias())
        return {TypeCheckResult::Kind::DataTypeMismatch, "ReplicateRows requires a nonaliased native integral multiplier",
            {{"paramIndex", "first"}, {"inputType", type.ToString()}}};
    return {};
}
TypeAnnotationsPtr ReplicateRows::element_schema_annotations() const {
    duckdb::child_list_t<duckdb::LogicalType> types;
    std::vector<StructField> fields;
    for (size_t i = 1; i < this->children().size(); ++i) {
        const auto name = "col" + std::to_string(i - 1);
        const auto type = this->children()[i]->data_type();
        types.emplace_back(duckdb::Identifier(name), type);
        // Source StructField defaults nullable=true independently of the input
        // expression's nullable flag. Nested planning attachments survive.
        fields.push_back({name, type, true, {}, this->children()[i]->type_annotations()});
    }
    return TypeAnnotations::struct_type(duckdb::LogicalType::STRUCT(std::move(types)), std::move(fields));
}
duckdb::LogicalType ReplicateRows::element_schema() const { return element_schema_annotations()->data_type(); }
std::string ReplicateRows::arg_string(int32_t max_fields) const {
    std::string result;
    for (size_t i = 0; i < this->children().size() && i < lemo::catalyst::diagnostic_field_count(max_fields); ++i) {
        if (i) result += ", ";
        result += this->children()[i]->simple_string(max_fields);
    }
    return result;
}
std::string ReplicateRows::code_arguments() const {
    std::string result = "{";
    for (size_t i = 0; i < this->children().size(); ++i) {
        if (i) result += ", ";
        result += this->children()[i]->as_code();
    }
    return result + "}";
}
} // namespace lemo::catalyst
