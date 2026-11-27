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
#include "lemo/catalyst/analysis/cast_support.hpp"
namespace lemo::catalyst {
// The helpers select source Cast placement. The query-owned backend factory
// binds Cast; neither helper converts values or selects a global plan.
class DateTimeOperationsTypeCoercion final : public execution::PlanningHeapObject, public CastSupport {
private:
    struct GCArgs { PreparedCast cast;  };
    friend struct NodeFactory<DateTimeOperationsTypeCoercion>;
    static GCArgs prepare(PlanningOwnerAccess &access, CastFactory factory = {}) { return {prepare_cast(access, factory)}; }
public:
    DateTimeOperationsTypeCoercion(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), CastSupport(access, std::move(args.cast)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); CastSupport::Trace(visitor); }
    Expression::Ptr apply(const Expression::Ptr &) const;
};
class AnsiDateTimeOperationsTypeCoercion final : public execution::PlanningHeapObject, public CastSupport {
private:
    struct GCArgs { PreparedCast cast;  };
    friend struct NodeFactory<AnsiDateTimeOperationsTypeCoercion>;
    static GCArgs prepare(PlanningOwnerAccess &access, CastFactory factory = {}) { return {prepare_cast(access, factory)}; }
public:
    AnsiDateTimeOperationsTypeCoercion(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), CastSupport(access, std::move(args.cast)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); CastSupport::Trace(visitor); }
    Expression::Ptr apply(const Expression::Ptr &) const;
};
// AnsiGetDateFieldOperationsTypeCoercion.scala: timestamp field extraction
// explicitly selects DATE even though ANSI implicit casts do not narrow it.
class AnsiGetDateFieldOperationsTypeCoercion final : public execution::PlanningHeapObject, public CastSupport {
private:
    struct GCArgs { PreparedCast cast; };
    friend struct NodeFactory<AnsiGetDateFieldOperationsTypeCoercion>;
    static GCArgs prepare(PlanningOwnerAccess &access, CastFactory factory = {}) { return {prepare_cast(access, factory)}; }
public:
    AnsiGetDateFieldOperationsTypeCoercion(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), CastSupport(access, std::move(args.cast)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); CastSupport::Trace(visitor); }
    Expression::Ptr apply(const Expression::Ptr &) const;
};
} // namespace lemo::catalyst
