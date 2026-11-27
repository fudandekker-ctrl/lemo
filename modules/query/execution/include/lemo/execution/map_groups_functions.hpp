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
// Spark 4.0.1 objects.scala MapGroupsExec function domains and batch adapter.
#pragma once
#include "lemo/execution/group_state_timeout.hpp"
#include "lemo/execution/object_iteration_domains.hpp"
#include <any>
#include <memory>
#include <string>
namespace lemo::execution {
class MapGroupsFunction2 : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const MapGroupsFunction2>;
    using IteratorPtr = std::shared_ptr<AnyIterator>;
    using Result = std::shared_ptr<AnyIterableOnce>;
    virtual Result apply(const std::any &key, IteratorPtr values) const = 0;
    virtual std::string to_string() const { return "<function2>"; }
protected:
    explicit MapGroupsFunction2(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class StatefulMapGroupsFunction3 : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const StatefulMapGroupsFunction3>;
    using StatePtr = std::shared_ptr<catalyst::LogicalGroupState<std::any>>;
    using IteratorPtr = MapGroupsFunction2::IteratorPtr;
    using Result = MapGroupsFunction2::Result;
    virtual Result apply(const std::any &key, IteratorPtr values, StatePtr state) const = 0;
    virtual std::string to_string() const { return "<function3>"; }
protected:
    explicit StatefulMapGroupsFunction3(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
// Native representation of the source companion's captured Function2. This is
// a callback implementation aid, not an extra PP or a streaming state operator.
class BatchMapGroupsFunction2 final : public MapGroupsFunction2 {
    using Fields = catalyst::PlanningFields<cppgc::Member<const StatefulMapGroupsFunction3>,
        cppgc::Member<const sql::streaming::GroupStateTimeout>, bool>;
    using GCArgs = Fields;
    friend struct catalyst::NodeFactory<BatchMapGroupsFunction2>;
    static GCArgs prepare(PlanningOwnerAccess &, StatefulMapGroupsFunction3::Ptr,
        sql::streaming::GroupStateTimeout::Ptr, bool);
public:
    BatchMapGroupsFunction2(PlanningOwnerAccess &access, GCArgs &&args) noexcept : MapGroupsFunction2(access), fields_(std::move(args)) {}
    StatefulMapGroupsFunction3::Ptr func() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    sql::streaming::GroupStateTimeout::Ptr timeout_conf() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    bool watermark_present() const { return fields_.get<2>(); }
    Result apply(const std::any &, IteratorPtr) const override;
    void Trace(cppgc::Visitor *visitor) const override { MapGroupsFunction2::Trace(visitor); fields_.Trace(visitor); }
private:
    Fields fields_;
};
} // namespace lemo::execution
