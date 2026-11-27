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
// Spark 4.0.1 ReplaceTableExec.scala callback field; scala.Function3[TableCatalog, Table, Identifier, Unit].
// Fixed Spark 29434ea766b0fc3c3bf6eaadb43a8f931133649e / Scala 2.13.16.
#pragma once
#include "lemo/catalyst/catalog/table_catalog.hpp"
namespace lemo::execution::datasources::v2 {
// Managed callback value, not a PP or a general Scala function runtime.
class InvalidateTableCacheFunction3 : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const InvalidateTableCacheFunction3>;
    virtual void apply(PlanningBorrow<const catalyst::TableCatalog>, catalyst::Table::Ptr,
        std::shared_ptr<const catalyst::Identifier>) const = 0;
    virtual std::string to_string() const { return "<function3>"; }
protected:
    // Captured graph objects must be traced Members. Retained native Identifier
    // arguments need the existing closed qualification, not arbitrary shared ownership.
    explicit InvalidateTableCacheFunction3(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
} // namespace lemo::execution::datasources::v2
