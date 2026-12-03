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
#include "lemo/catalyst/trees/planning_callable.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include <functional>
namespace lemo::catalyst {
// Source analysis/timeZoneAnalysis.scala CastSupport. Session configuration and
// computational casting belong to the backend binding factory in C++.
class CastSupport {
public:
    using CastFactory = PlanningClosure<PlanningBorrow<const Cast>(Expression::Ptr, duckdb::LogicalType)>;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
protected:
    using PreparedCast = typename FieldCodec<CastFactory>::Stored;
    static PreparedCast prepare_cast(PlanningOwnerAccess &access, const CastFactory &factory) {
        return FieldCodec<CastFactory>::store(access, factory);
    }
    CastSupport(PlanningOwnerAccess &, PreparedCast &&factory) noexcept : fields_(std::tuple<PreparedCast>{std::move(factory)}) {}
    PlanningBorrow<const Cast> cast(Expression::Ptr child, duckdb::LogicalType type) const {
        const auto factory = cast_factory();
        if (!factory) throw std::logic_error("native Cast binding is not configured");
        auto result = factory(child, type);
        if (!result || !result->child()->fast_equals(*child) ||
            !result->data_type().EqualsIncludingCollation(type) || result->mode() != CastMode::Native ||
            !result->binding_matches_input() || !result->resolved())
            throw std::logic_error("native Cast factory returned an incompatible descriptor");
        return result;
    }
protected:
    CastFactory cast_factory() const { auto access = CurrentAccess::get(); return FieldRead<PreparedCast>::read(access, fields_.get<0>()); }
private:
    PlanningFields<PreparedCast> fields_;
};
} // namespace lemo::catalyst
