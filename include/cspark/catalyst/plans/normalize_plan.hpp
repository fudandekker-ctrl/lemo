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
#include "cspark/catalyst/analysis/planning_native_error.hpp"
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
#include <map>
namespace cspark::catalyst {
class UnsupportedPlanNormalization;
template<> struct NativeQualification<UnsupportedPlanNormalization> {
    static UnsupportedPlanNormalization prepare(UnsupportedPlanNormalization);
    static void validate(const UnsupportedPlanNormalization &);
};

class UnsupportedPlanNormalization final : public std::runtime_error, public PlanningNativeError<UnsupportedPlanNormalization> {
public:
    explicit UnsupportedPlanNormalization(const std::string &feature)
        : std::runtime_error("Unsupported plan normalization: " + feature) {}
};
inline UnsupportedPlanNormalization NativeQualification<UnsupportedPlanNormalization>::prepare(UnsupportedPlanNormalization value) { return value; }
// The exact error owns only standard native diagnostic text and containers.
inline void NativeQualification<UnsupportedPlanNormalization>::validate(const UnsupportedPlanNormalization &) {}

class CteIdNormalizer {
public:
    PlanningBorrow<const CTERelationDef> normalize_def(const PlanningBorrow<const CTERelationDef> &);
    PlanningBorrow<const CTERelationRef> normalize_ref(const PlanningBorrow<const CTERelationRef> &) const;
private:
    int64_t counter_ = 0;
    std::map<int64_t,int64_t> mapping_;
};
class NormalizePlan {
public:
    using Ptr = LogicalPlan::Ptr;
    static Ptr apply(const Ptr &);
    static Ptr normalize_expressions(const Ptr &);
    static Ptr normalize_runtime_replaceable(const Ptr &);
    static Ptr normalize_expr_ids(const Ptr &);
    static Ptr normalize_plan(const Ptr &);
private:
    static Expression::Ptr rewrite_binary_comparison(const Expression::Ptr &);
};
} // namespace cspark::catalyst
