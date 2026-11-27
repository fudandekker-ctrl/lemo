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
#include "lemo/catalyst/catalog/staging_table_catalog.hpp"
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/plans/plan_schema.hpp"
namespace lemo::catalyst {
namespace {
PlanSchema schema_from_columns(ColumnArray::Ptr columns) {
    if (!columns) throw std::invalid_argument("null staging Column array");
    std::vector<Column::Ptr> values;
    for (int32_t i = 0; i < columns->length(); ++i) values.push_back(columns->apply(i));
    return CatalogV2Util::v2_columns_to_struct_type(values);
}
[[noreturn]] void must_override(const char *method) {
    throw std::logic_error(std::string("INTERNAL_ERROR: You must override one `") + method + "`. It's preferred to not override the deprecated one.");
}
}
StagingTableCatalog::StagedPtr StagingTableCatalog::stage_create(const Identifier &, const PlanSchema &, TransformArray::Ptr, const Properties &) const { must_override("stageCreate"); }
StagingTableCatalog::StagedPtr StagingTableCatalog::stage_create(const Identifier &id, ColumnArray::Ptr columns, TransformArray::Ptr partitions, const Properties &properties) const {
    return stage_create(id, schema_from_columns(columns), partitions, properties);
}
StagingTableCatalog::StagedPtr StagingTableCatalog::stage_replace(const Identifier &, const PlanSchema &, TransformArray::Ptr, const Properties &) const { must_override("stageReplace"); }
StagingTableCatalog::StagedPtr StagingTableCatalog::stage_replace(const Identifier &id, ColumnArray::Ptr columns, TransformArray::Ptr partitions, const Properties &properties) const {
    return stage_replace(id, schema_from_columns(columns), partitions, properties);
}
StagingTableCatalog::StagedPtr StagingTableCatalog::stage_create_or_replace(const Identifier &, const PlanSchema &, TransformArray::Ptr, const Properties &) const { must_override("stageCreateOrReplace"); }
StagingTableCatalog::StagedPtr StagingTableCatalog::stage_create_or_replace(const Identifier &id, ColumnArray::Ptr columns, TransformArray::Ptr partitions, const Properties &properties) const {
    return stage_create_or_replace(id, schema_from_columns(columns), partitions, properties);
}
} // namespace lemo::catalyst
