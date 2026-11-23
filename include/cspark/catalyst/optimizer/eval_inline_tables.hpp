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
#include "cspark/catalyst/analysis/inline_table_backend.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/rules/rule.hpp"
namespace cspark::catalyst {
class EvalInlineTables final : public Rule<LogicalPlan> {
public:
    explicit EvalInlineTables(std::shared_ptr<const InlineTableEvaluator> evaluator)
        : Rule("org.apache.spark.sql.catalyst.optimizer.EvalInlineTables"), evaluator_(std::move(evaluator)) {
        if (!evaluator_) throw std::invalid_argument("inline table requires native evaluator");
    }
    Ptr apply(const Ptr &) const override;
    std::shared_ptr<const LocalRelation> eval(const ResolvedInlineTable &) const;
private:
    const std::shared_ptr<const InlineTableEvaluator> evaluator_;
};
} // namespace cspark::catalyst
