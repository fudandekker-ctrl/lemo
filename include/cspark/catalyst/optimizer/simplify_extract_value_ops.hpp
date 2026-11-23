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
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"

namespace cspark::catalyst {
class SimplifyExtractValueOps final : public Rule<LogicalPlan> {
public:
    // Backend proof of map key validation and equality compatibility only.
    // Matching, traversal, discarded-value and repeated-key policy stay here.
    using MapKeyProof = std::function<bool(const CreateMap &, const Expression::Ptr &)>;
    explicit SimplifyExtractValueOps(CaseKeyWhen::EqualityFactory equality = {}, MapKeyProof map_keys = {})
        : Rule("org.apache.spark.sql.catalyst.optimizer.SimplifyExtractValueOps"),
          equality_(std::move(equality)), map_keys_(std::move(map_keys)) {}
    Ptr apply(const Ptr &) const override;
private:
    static bool discardable(const Expression::Ptr &);
    static bool others_discardable(const Expression::Children &, std::optional<size_t> keep = {});
    std::optional<Expression::Ptr> simplify(const Expression::Ptr &) const;
    const CaseKeyWhen::EqualityFactory equality_;
    const MapKeyProof map_keys_;
};
} // namespace cspark::catalyst
