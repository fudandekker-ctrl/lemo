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
// Apache Spark 4.0.1 V1FallbackWriters.scala:91-97, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include <type_traits>

// The provider is deliberately opaque until its DataFrame contract is translated.
// This declaration preserves the source parameter domain without substituting a
// native file writer, catalog Table, or logical plan for InsertableRelation.
namespace lemo::sql::sources { class InsertableRelation; }
namespace lemo::execution::datasources::v2 {
template<class Base> class SupportsV1WriteNode;
class SupportsV1Write {
public:
    virtual ~SupportsV1Write() = default;
    virtual PlanningBorrow<const catalyst::LogicalPlan> plan() const = 0;
protected:
    virtual void write_with_v1(PlanningBorrow<const sql::sources::InsertableRelation>) const {
        throw std::logic_error("SupportsV1Write.writeWithV1 execution is not implemented (definition-only translation)");
    }
private:
    SupportsV1Write() = default;
    SupportsV1Write(const SupportsV1Write &) = delete;
    SupportsV1Write &operator=(const SupportsV1Write &) = delete;
    template<class Base> friend class SupportsV1WriteNode;
};
// Native trait composition aid, not another PP: enforce the source SparkPlan
// supertype while allowing the consumer's actual node family to own the tree.
template<class Base> class SupportsV1WriteNode : public Base, public SupportsV1Write {
    static_assert(std::is_base_of_v<SparkPlan, Base>, "SupportsV1Write requires a SparkPlan node family");
public:
    using Base::Base;
};
} // namespace lemo::execution::datasources::v2
