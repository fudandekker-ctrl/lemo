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
#include "cspark/catalyst/trees/planning_callable.hpp"
#include "cspark/catalyst/planning/operation_patterns.hpp"
#include "cspark/catalyst/planning/patterns.hpp"

namespace cspark::catalyst {
struct StarSchemaDetectionOptions {
    StatisticsOptions statistics;
    double fact_table_ratio = 0.9;
    double ndv_max_error = 0.05;
    CollapseProjectOptions collapse_project;
};
class StarSchemaDetectionOptionsStored {
    friend struct FieldCodec<StarSchemaDetectionOptions>;
    friend struct FieldRead<StarSchemaDetectionOptionsStored>;
    using S0 = typename FieldCodec<decltype(StarSchemaDetectionOptions::statistics)>::Stored;
    using S1 = typename FieldCodec<decltype(StarSchemaDetectionOptions::fact_table_ratio)>::Stored;
    using S2 = typename FieldCodec<decltype(StarSchemaDetectionOptions::ndv_max_error)>::Stored;
    using S3 = typename FieldCodec<decltype(StarSchemaDetectionOptions::collapse_project)>::Stored;
    using Fields = PlanningFields<S0, S1, S2, S3>;
    explicit StarSchemaDetectionOptionsStored(std::tuple<S0, S1, S2, S3> &&values) noexcept : fields_(std::move(values)) {}
public:
    StarSchemaDetectionOptionsStored(StarSchemaDetectionOptionsStored &&) noexcept = default;
    StarSchemaDetectionOptionsStored(const StarSchemaDetectionOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<StarSchemaDetectionOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const StarSchemaDetectionOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const StarSchemaDetectionOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<StarSchemaDetectionOptions> {
    using Stored = StarSchemaDetectionOptionsStored;
    static Stored store(PlanningOwnerAccess &access, StarSchemaDetectionOptions value) {
        return Stored({FieldCodec<decltype(StarSchemaDetectionOptions::statistics)>::store(access, std::move(value.statistics)),
            FieldCodec<decltype(StarSchemaDetectionOptions::fact_table_ratio)>::store(access, std::move(value.fact_table_ratio)),
            FieldCodec<decltype(StarSchemaDetectionOptions::ndv_max_error)>::store(access, std::move(value.ndv_max_error)),
            FieldCodec<decltype(StarSchemaDetectionOptions::collapse_project)>::store(access, std::move(value.collapse_project))});
    }
};
template<> struct FieldRead<StarSchemaDetectionOptionsStored> {
    using Local = StarSchemaDetectionOptions;
    static Local read(PlanningOwnerAccess &access, const StarSchemaDetectionOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(StarSchemaDetectionOptions::statistics)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(StarSchemaDetectionOptions::fact_table_ratio)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(StarSchemaDetectionOptions::ndv_max_error)>::Stored>::read(access, value.fields_.get<2>()),
            FieldRead<typename FieldCodec<decltype(StarSchemaDetectionOptions::collapse_project)>::Stored>::read(access, value.fields_.get<3>())};
    }
};

class StarSchemaDetection final : public execution::PlanningHeapObject, public PredicateHelper {
public:
    using Plans = std::vector<LogicalPlan::Ptr>;
    using Input = ExtractFiltersAndInnerJoins::Input;
private:
    struct GCArgs { std::tuple<StarSchemaDetectionOptionsStored> fields; };
    friend struct NodeFactory<StarSchemaDetection>;
    static GCArgs prepare(PlanningOwnerAccess &access, StarSchemaDetectionOptions options = {}) {
        return {{FieldCodec<StarSchemaDetectionOptions>::store(access, std::move(options))}};
    }
public:
    StarSchemaDetection(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    Plans find_star_joins(const Plans &, const Expression::Children &) const;
    std::vector<Input> reorder_star_joins(const std::vector<Input> &, const Expression::Children &) const;
private:
    bool is_unique(const AttributePtr &, const LogicalPlan::Ptr &) const;
    AttributePtr find_leaf_node_col(const AttributePtr &, const LogicalPlan::Ptr &) const;
    bool has_statistics(const AttributePtr &, const LogicalPlan::Ptr &) const;
    static Expression::Children find_join_conditions(const LogicalPlan::Ptr &, const LogicalPlan::Ptr &,
        const Expression::Children &);
    bool is_selective_star_join(const Plans &, const Expression::Children &) const;
    std::optional<BigInt> get_table_access_cardinality(const LogicalPlan::Ptr &) const;
    StarSchemaDetectionOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<StarSchemaDetectionOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<StarSchemaDetectionOptionsStored> fields_;
};
} // namespace cspark::catalyst
