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
#include "cspark/catalyst/analysis/unresolved_inline_table.hpp"
#include "cspark/catalyst/analysis/inline_table_backend.hpp"
#include "cspark/catalyst/expressions/alias_helper.hpp"
#include "cspark/catalyst/rules/rule.hpp"
namespace cspark::catalyst {
class EvaluateUnresolvedInlineTable : protected AliasHelper {
public:
    EvaluateUnresolvedInlineTable(std::shared_ptr<const InlineTableTypeCoercion>, std::shared_ptr<const InlineTableEvaluator>);
    LogicalPlan::Ptr evaluate(const std::shared_ptr<const UnresolvedInlineTable> &) const;
    LogicalPlan::Ptr evaluate_unresolved_inline_table(const UnresolvedInlineTable &) const;
    void validate_input_dimension(const UnresolvedInlineTable &) const;
    void validate_input_evaluable(const UnresolvedInlineTable &) const;
    std::shared_ptr<const ResolvedInlineTable> find_common_types_and_cast(const UnresolvedInlineTable &) const;
private:
    const std::shared_ptr<const InlineTableTypeCoercion> coercion_;
    const std::shared_ptr<const InlineTableEvaluator> evaluator_;
};
class ResolveInlineTables final : public Rule<LogicalPlan> {
public:
    ResolveInlineTables(std::shared_ptr<const InlineTableTypeCoercion> coercion, std::shared_ptr<const InlineTableEvaluator> evaluator)
        : Rule("org.apache.spark.sql.catalyst.analysis.ResolveInlineTables"), evaluate_(std::move(coercion),std::move(evaluator)) {}
    Ptr apply(const Ptr &) const override;
private:
    const EvaluateUnresolvedInlineTable evaluate_;
};
} // namespace cspark::catalyst
