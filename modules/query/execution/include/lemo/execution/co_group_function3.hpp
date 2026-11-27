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
// Spark 4.0.1 objects.scala CoGroupExec func, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/planning_heap.hpp"
#include "lemo/execution/object_iteration_domains.hpp"
#include <any>
#include <memory>
#include <string>
namespace lemo::execution {
class CoGroupFunction3 : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const CoGroupFunction3>;
    using IteratorPtr = std::shared_ptr<AnyIterator>;
    using Result = std::shared_ptr<AnyIterableOnce>;
    virtual Result apply(const std::any &key, IteratorPtr left, IteratorPtr right) const = 0;
    virtual std::string to_string() const { return "<function3>"; }
protected:
    // Call values remain transient. Concrete graph captures require Members;
    // these handles are not planning fields, native payloads or Task transport.
    explicit CoGroupFunction3(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
} // namespace lemo::execution
