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
// Apache Spark 4.0.1 RenameTableExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Source callback signatures used by RenameTableExec. Managed native call
// interfaces, not SparkPlan nodes or a general Scala function runtime.
#pragma once
#include "lemo/execution/query_execution.hpp"
#include "lemo/rdd/storage_level.hpp"
#include <optional>

namespace lemo::execution::datasources::v2 {
class StorageLevelFunction0 : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const StorageLevelFunction0>;
    using Result = std::optional<storage::StorageLevel::Ptr>;
    virtual Result apply() const = 0;
    virtual std::string to_string() const { return "<function0>"; }
protected:
    explicit StorageLevelFunction0(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class CacheTableFunction4 : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const CacheTableFunction4>;
    // These are owner-local borrows. A concrete callback retaining its
    // captured/argument plans or Session must put them in traced Members.
    virtual void apply(QueryExecutionSession::Ptr, catalyst::LogicalPlan::Ptr,
        std::optional<std::string> table_name, storage::StorageLevel::Ptr) const = 0;
    virtual std::string to_string() const { return "<function4>"; }
protected:
    explicit CacheTableFunction4(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
} // namespace lemo::execution::datasources::v2
