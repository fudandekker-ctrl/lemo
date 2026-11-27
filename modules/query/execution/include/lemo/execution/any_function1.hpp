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
// Spark 4.0.1 objects.scala Any => Any fields / Scala 2.13.16 Function1.
// Fixed Spark 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/planning_heap.hpp"
#include <any>
#include <string>
namespace lemo::execution {
// Managed function value only. std::any is a transient call argument/result,
// following native type-erasure conventions; no erased value is retained in
// planning fields, shipped to Tasks or converted to a SQL row/value codec.
// Captured planning objects belong in the concrete function's traced Members.
class AnyFunction1 : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const AnyFunction1>;
    virtual std::any apply(const std::any &) const = 0;
    virtual std::string to_string() const { return "<function1>"; }
protected:
    explicit AnyFunction1(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
} // namespace lemo::execution
