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
// Spark 4.0.1 GroupStateTimeout.java / groupStateTimeouts.scala; definition only.
#pragma once
#include "lemo/catalyst/trees/tree_node.hpp"
namespace lemo::sql::streaming {
class GroupStateTimeout : public execution::PlanningHeapObject {
    using GCArgs = std::tuple<>;
    friend struct catalyst::NodeFactory<GroupStateTimeout>;
    static GCArgs prepare(execution::PlanningOwnerAccess &) { return {}; }
public:
    using Ptr = execution::PlanningBorrow<const GroupStateTimeout>;
    GroupStateTimeout(execution::PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
    static Ptr no_timeout();
    static Ptr processing_time_timeout();
    static Ptr event_time_timeout();
protected:
    explicit GroupStateTimeout(execution::PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
} // namespace lemo::sql::streaming
namespace lemo::catalyst {
// Owner-local singleton identities adapt the three Scala case objects; no clock,
// timeout transitions or state store is installed by these nominal descriptors.
class NoTimeout final : public sql::streaming::GroupStateTimeout {
    using GCArgs = std::tuple<>;
    friend struct NodeFactory<NoTimeout>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    NoTimeout(PlanningOwnerAccess &access, GCArgs &&) noexcept : GroupStateTimeout(access) {}
};
class ProcessingTimeTimeout final : public sql::streaming::GroupStateTimeout {
    using GCArgs = std::tuple<>;
    friend struct NodeFactory<ProcessingTimeTimeout>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    ProcessingTimeTimeout(PlanningOwnerAccess &access, GCArgs &&) noexcept : GroupStateTimeout(access) {}
};
class EventTimeTimeout final : public sql::streaming::GroupStateTimeout {
    using GCArgs = std::tuple<>;
    friend struct NodeFactory<EventTimeTimeout>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    EventTimeTimeout(PlanningOwnerAccess &access, GCArgs &&) noexcept : GroupStateTimeout(access) {}
};
// LogicalGroupState[S] is an empty source trait, distinct from GroupStateImpl.
// Only transient callback handles refer to it; no state values are stored here.
template<class S> class LogicalGroupState {
public:
    virtual ~LogicalGroupState() = default;
};
} // namespace lemo::catalyst
