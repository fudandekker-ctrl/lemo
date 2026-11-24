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
#include "cspark/catalyst/catalog/table.hpp"
#include "cspark/catalyst/plans/query_plan.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
namespace cspark::catalyst {
Column::Ptr Column::create(PlanningOwnerAccess &access, std::string name, AnnotatedType type, bool nullable) {
    return create(access, std::move(name), std::move(type), nullable, std::nullopt, std::nullopt);
}
Column::Ptr Column::create(PlanningOwnerAccess &access, std::string name, AnnotatedType type, bool nullable,
        std::optional<std::string> comment, std::optional<std::string> metadata_json) {
    return NodeFactory<ColumnImpl>::make(access, std::move(name), std::move(type), nullable,
        std::move(comment), std::shared_ptr<const ColumnDefaultValue>{}, std::nullopt, std::shared_ptr<const IdentityColumnSpec>{}, std::move(metadata_json));
}
Column::Ptr Column::create(PlanningOwnerAccess &access, std::string name, AnnotatedType type, bool nullable,
        std::optional<std::string> comment, std::shared_ptr<const ColumnDefaultValue> value,
        std::optional<std::string> metadata_json) {
    return NodeFactory<ColumnImpl>::make(access, std::move(name), std::move(type), nullable,
        std::move(comment), std::move(value), std::nullopt, std::shared_ptr<const IdentityColumnSpec>{}, std::move(metadata_json));
}
Column::Ptr Column::create(PlanningOwnerAccess &access, std::string name, AnnotatedType type, bool nullable,
        std::optional<std::string> comment, std::string generation,
        std::optional<std::string> metadata_json) {
    return NodeFactory<ColumnImpl>::make(access, std::move(name), std::move(type), nullable,
        std::move(comment), std::shared_ptr<const ColumnDefaultValue>{}, std::move(generation), std::shared_ptr<const IdentityColumnSpec>{}, std::move(metadata_json));
}
Column::Ptr Column::create(PlanningOwnerAccess &access, std::string name, AnnotatedType type, bool nullable,
        std::optional<std::string> comment, std::shared_ptr<const IdentityColumnSpec> identity,
        std::optional<std::string> metadata_json) {
    return NodeFactory<ColumnImpl>::make(access, std::move(name), std::move(type), nullable,
        std::move(comment), std::shared_ptr<const ColumnDefaultValue>{}, std::nullopt, std::move(identity), std::move(metadata_json));
}
std::vector<Column::Ptr> Table::columns() const {
    // Do not silently drop default/generated/identity/custom field metadata.
    if (schema().fields.empty()) return {};
    throw UnsupportedAnalysisPath("CatalogV2Util.structTypeToV2Columns");
}
} // namespace cspark::catalyst
