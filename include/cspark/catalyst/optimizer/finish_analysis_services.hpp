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
#include "cspark/catalyst/optimizer/compute_current_time.hpp"
#include "cspark/catalyst/optimizer/special_datetime_values.hpp"
#include "cspark/catalyst/analysis/inline_table_backend.hpp"
#include "cspark/catalyst/expressions/map_sort.hpp"
#include "cspark/catalyst/expressions/collation_key.hpp"
#include "cspark/catalyst/plans/logical/as_of_join.hpp"
#include "cspark/catalyst/plans/logical/hints.hpp"
namespace cspark::catalyst {
// Native construction/semantic collaborators, not replaceable rule slots.
// All are mandatory. Their owner pins the query's binding environment.
struct FinishAnalysisServices {
    PlanningBorrow<const HintErrorHandler> hint_errors;
    bool pull_hints_into_subqueries = true;
    PlanningBorrow<const MapSortBackend> map_sort;
    PlanningBorrow<const CurrentTimeProvider> current_time;
    PlanningBorrow<const SpecialDatetimeValueConverter> special_datetime;
    PlanningBorrow<const AsOfJoinBackend> as_of_join;
    PlanningBorrow<const InlineTableEvaluator> inline_tables;
    PlanningBorrow<const CollationJoinBackend> collation_join;
};
class FinishAnalysisServicesStored {
    friend struct FieldCodec<FinishAnalysisServices>;
    friend struct FieldRead<FinishAnalysisServicesStored>;
    using S0 = typename FieldCodec<decltype(FinishAnalysisServices::hint_errors)>::Stored;
    using S1 = typename FieldCodec<decltype(FinishAnalysisServices::pull_hints_into_subqueries)>::Stored;
    using S2 = typename FieldCodec<decltype(FinishAnalysisServices::map_sort)>::Stored;
    using S3 = typename FieldCodec<decltype(FinishAnalysisServices::current_time)>::Stored;
    using S4 = typename FieldCodec<decltype(FinishAnalysisServices::special_datetime)>::Stored;
    using S5 = typename FieldCodec<decltype(FinishAnalysisServices::as_of_join)>::Stored;
    using S6 = typename FieldCodec<decltype(FinishAnalysisServices::inline_tables)>::Stored;
    using S7 = typename FieldCodec<decltype(FinishAnalysisServices::collation_join)>::Stored;
    using Fields = PlanningFields<S0, S1, S2, S3, S4, S5, S6, S7>;
    explicit FinishAnalysisServicesStored(std::tuple<S0, S1, S2, S3, S4, S5, S6, S7> &&values) noexcept : fields_(std::move(values)) {}
public:
    FinishAnalysisServicesStored(FinishAnalysisServicesStored &&) noexcept = default;
    FinishAnalysisServicesStored(const FinishAnalysisServicesStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<FinishAnalysisServicesStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const FinishAnalysisServicesStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const FinishAnalysisServicesStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<FinishAnalysisServices> {
    using Stored = FinishAnalysisServicesStored;
    static Stored store(PlanningOwnerAccess &access, FinishAnalysisServices value) {
        return Stored({FieldCodec<decltype(FinishAnalysisServices::hint_errors)>::store(access, std::move(value.hint_errors)),
            FieldCodec<decltype(FinishAnalysisServices::pull_hints_into_subqueries)>::store(access, std::move(value.pull_hints_into_subqueries)),
            FieldCodec<decltype(FinishAnalysisServices::map_sort)>::store(access, std::move(value.map_sort)),
            FieldCodec<decltype(FinishAnalysisServices::current_time)>::store(access, std::move(value.current_time)),
            FieldCodec<decltype(FinishAnalysisServices::special_datetime)>::store(access, std::move(value.special_datetime)),
            FieldCodec<decltype(FinishAnalysisServices::as_of_join)>::store(access, std::move(value.as_of_join)),
            FieldCodec<decltype(FinishAnalysisServices::inline_tables)>::store(access, std::move(value.inline_tables)),
            FieldCodec<decltype(FinishAnalysisServices::collation_join)>::store(access, std::move(value.collation_join))});
    }
};
template<> struct FieldRead<FinishAnalysisServicesStored> {
    using Local = FinishAnalysisServices;
    static Local read(PlanningOwnerAccess &access, const FinishAnalysisServicesStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(FinishAnalysisServices::hint_errors)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(FinishAnalysisServices::pull_hints_into_subqueries)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(FinishAnalysisServices::map_sort)>::Stored>::read(access, value.fields_.get<2>()),
            FieldRead<typename FieldCodec<decltype(FinishAnalysisServices::current_time)>::Stored>::read(access, value.fields_.get<3>()),
            FieldRead<typename FieldCodec<decltype(FinishAnalysisServices::special_datetime)>::Stored>::read(access, value.fields_.get<4>()),
            FieldRead<typename FieldCodec<decltype(FinishAnalysisServices::as_of_join)>::Stored>::read(access, value.fields_.get<5>()),
            FieldRead<typename FieldCodec<decltype(FinishAnalysisServices::inline_tables)>::Stored>::read(access, value.fields_.get<6>()),
            FieldRead<typename FieldCodec<decltype(FinishAnalysisServices::collation_join)>::Stored>::read(access, value.fields_.get<7>())};
    }
};

} // namespace cspark::catalyst
