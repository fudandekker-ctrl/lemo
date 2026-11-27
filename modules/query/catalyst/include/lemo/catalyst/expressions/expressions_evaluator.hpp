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
// Spark 4.0.1 ExpressionsEvaluator.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/expressions/expression.hpp"
namespace lemo::catalyst {
class SubExprEvaluationRuntime;
// Source helper has no SparkPlan self type. It adds no graph root or evaluator
// for SQL values; runtime caching and partition initialization remain explicit
// unsupported execution dependencies rather than a C++ interpreter.
class ExpressionsEvaluator {
public:
    virtual ~ExpressionsEvaluator() = default;
    virtual void initialize(int32_t) const {}
protected:
    ExpressionsEvaluator() = default;
    using RuntimePtr = execution::PlanningBorrow<const SubExprEvaluationRuntime>;
    virtual RuntimePtr runtime() const;
    virtual Expression::Children prepare_expressions(const Expression::Children &, bool sub_expr_elimination_enabled) const;
    virtual void initialize_exprs(const Expression::Children &, int32_t partition_index) const;
};
} // namespace lemo::catalyst
