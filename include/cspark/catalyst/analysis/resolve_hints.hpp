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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/hint_nodes.hpp"
#include "cspark/catalyst/expressions/bound_attribute.hpp"
namespace cspark::catalyst {
// SQLConf snapshot and parser boundary, shared by Analyzer's hint rules.
// A missing SQL identifier parser rejects only string partition expressions.
struct ResolveHintsSettings {
    bool disable_hints = false;
    bool adaptive_execution_enabled = true;
    PartitionExpressionOptions partition_expression_options;
    AttributeSeq::Resolver resolver;
    std::function<std::vector<std::string>(const std::string &)> parse_multipart_identifier;
};
class ResolveHints {
public:
    class ResolveJoinStrategyHints final : public Rule<LogicalPlan> {
    public:
        explicit ResolveJoinStrategyHints(HintErrorHandler &handler, ResolveHintsSettings settings = {});
        Ptr apply(const Ptr &) const override;
    private:
        HintErrorHandler &handler_;
        const ResolveHintsSettings settings_;
    };
    class ResolveCoalesceHints final : public Rule<LogicalPlan> {
    public:
        explicit ResolveCoalesceHints(ResolveHintsSettings settings = {});
        Ptr apply(const Ptr &) const override;
    private:
        const ResolveHintsSettings settings_;
    };
    class RemoveAllHints : public Rule<LogicalPlan> {
    public:
        explicit RemoveAllHints(HintErrorHandler &handler);
        Ptr apply(const Ptr &) const override;
    protected:
        RemoveAllHints(HintErrorHandler &, std::string rule_name);
    private:
        HintErrorHandler &handler_;
    };
    class DisableHints final : public RemoveAllHints {
    public:
        explicit DisableHints(HintErrorHandler &handler, bool disabled = false);
        Ptr apply(const Ptr &) const override;
    private:
        const bool disabled_;
    };
};
} // namespace cspark::catalyst
