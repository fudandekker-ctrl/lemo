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
#include "cspark/catalyst/analysis/collation_rules_runner.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
class ResolveAggregateFunctions final : public Rule<LogicalPlan> {
public:
    using Expressions=Expression::Children;
    using ExtraExpressions=Aggregate::AggregateList;
    using BuildOperator=std::function<LogicalPlan::Ptr(const Expressions &,const std::shared_ptr<const Aggregate> &)>;
    explicit ResolveAggregateFunctions(std::shared_ptr<const CollationRulesRunner> collation={}, bool run_collation=true);
    Ptr apply(const Ptr &) const override;
    Ptr do_apply(const Ptr &) const;
    std::pair<ExtraExpressions,Expressions> resolve_exprs_with_aggregate(const Expressions &,const std::shared_ptr<const Aggregate> &) const;
    Ptr resolve_operator_with_aggregate(const Expressions &,const std::shared_ptr<const Aggregate> &,const BuildOperator &) const;
private:
    Expression::Ptr build_agg_expr_list(const Expression::Ptr &,const std::shared_ptr<const Aggregate> &,ExtraExpressions &) const;
    static Expression::Ptr trim_temp_resolved_column(const Expression::Ptr &);
    const std::shared_ptr<const CollationRulesRunner> collation_;
    const bool run_collation_;
};
} // namespace cspark::catalyst
