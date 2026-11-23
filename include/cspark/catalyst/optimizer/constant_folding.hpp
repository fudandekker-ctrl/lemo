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
#include "cspark/catalyst/expressions/constant_evaluation.hpp"

namespace cspark::catalyst {
class ConstantFolding final : public Rule<LogicalPlan> {
public:
    using Evaluator = ConstantEvaluator;
    inline static const TreeNodeTag<std::monostate> FAILED_TO_EVALUATE{"FAILED_TO_EVALUATE"};
    explicit ConstantFolding(Evaluator evaluator, bool prevent_count_bug_folding = true)
        : Rule("org.apache.spark.sql.catalyst.optimizer.ConstantFolding"),
          evaluator_(std::move(evaluator)), prevent_count_bug_folding_(prevent_count_bug_folding) {}
    Ptr apply(const Ptr &) const override;
private:
    static bool has_no_side_effect(const Expression::Ptr &);
    Expression::Ptr try_fold(const Expression::Ptr &, bool conditional) const;
    Expression::Ptr constant_folding(const Expression::Ptr &, bool conditional = false) const;
    const Evaluator evaluator_;
    const bool prevent_count_bug_folding_;
};
} // namespace cspark::catalyst
