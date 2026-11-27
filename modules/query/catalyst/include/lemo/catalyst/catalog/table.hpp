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
#pragma once
#include "lemo/catalyst/catalog/column.hpp"
#include "lemo/catalyst/trees/planning_fields.hpp"
#include <map>
#include <set>
namespace lemo::catalyst {
struct PlanSchema;
class Transform;
enum class TableCapability {
    BATCH_READ, MICRO_BATCH_READ, CONTINUOUS_READ, BATCH_WRITE, STREAMING_WRITE,
    TRUNCATE, OVERWRITE_BY_FILTER, OVERWRITE_DYNAMIC, ACCEPT_ANY_SCHEMA, V1_BATCH_WRITE
};
class Table : public execution::PlanningHeapObject {
protected:
    explicit Table(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    using Ptr = PlanningBorrow<const Table>;
    virtual ~Table() = default;
    virtual std::string name() const = 0;
    virtual PlanSchema schema() const = 0;
    virtual std::vector<Column::Ptr> columns() const;
    virtual std::vector<std::shared_ptr<const Transform>> partitioning() const { return {}; }
    virtual std::map<std::string, std::string> properties() const { return {}; }
    virtual std::set<TableCapability> capabilities() const = 0;
};
} // namespace lemo::catalyst
