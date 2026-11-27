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
#pragma once
#include "lemo/catalyst/catalog/table_catalog.hpp"
#include "lemo/catalyst/catalog/staged_table.hpp"
#include "lemo/catalyst/catalog/column_array.hpp"
#include "lemo/catalyst/catalog/transform_array.hpp"
#include "lemo/catalyst/connector/metric/custom_metric.hpp"
namespace lemo::catalyst {
class StagingTableCatalog : public TableCatalog {
public:
    using StagedPtr = PlanningBorrow<const StagedTable>;
    virtual StagedPtr stage_create(const Identifier &, const PlanSchema &, TransformArray::Ptr, const Properties &) const;
    virtual StagedPtr stage_create(const Identifier &, ColumnArray::Ptr, TransformArray::Ptr, const Properties &) const;
    virtual StagedPtr stage_replace(const Identifier &, const PlanSchema &, TransformArray::Ptr, const Properties &) const;
    virtual StagedPtr stage_replace(const Identifier &, ColumnArray::Ptr, TransformArray::Ptr, const Properties &) const;
    virtual StagedPtr stage_create_or_replace(const Identifier &, const PlanSchema &, TransformArray::Ptr, const Properties &) const;
    virtual StagedPtr stage_create_or_replace(const Identifier &, ColumnArray::Ptr, TransformArray::Ptr, const Properties &) const;
    virtual std::vector<PlanningBorrow<const connector::CustomMetric>> supported_custom_metrics() const { return {}; }
};
} // namespace lemo::catalyst
