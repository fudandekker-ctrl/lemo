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
#include "cspark/catalyst/expressions/struct_field.hpp"
#include "cspark/catalyst/trees/planning_fields.hpp"
#include <memory>
namespace cspark::catalyst {
struct PlanSchema;
class Function : public execution::PlanningHeapObject {
protected:
    explicit Function(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~Function() = default;
    virtual std::string name() const = 0;
};
// Type/qualification metadata only; there is no row invocation API.
class BoundFunction : public Function {
protected:
    explicit BoundFunction(PlanningOwnerAccess &access) noexcept : Function(access) {}
public:
    virtual std::vector<AnnotatedType> input_types() const = 0;
    virtual AnnotatedType result_type() const = 0;
    virtual bool is_result_nullable() const { return true; }
    virtual bool is_deterministic() const { return true; }
    virtual std::string canonical_name() const;
};
class UnboundFunction : public Function {
protected:
    explicit UnboundFunction(PlanningOwnerAccess &access) noexcept : Function(access) {}
public:
    virtual PlanningBorrow<const BoundFunction> bind(const PlanSchema &) const = 0;
    virtual std::string description() const = 0;
};
} // namespace cspark::catalyst
