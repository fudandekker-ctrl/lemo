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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
namespace cspark::catalyst {
class WithWindowDefinition final : public UnaryNode {
public:
    using Definitions = std::map<std::string, std::shared_ptr<const WindowSpecDefinition>>;
    WithWindowDefinition(Definitions definitions, Ptr child, bool for_pipe_sql)
        : UnaryNode(std::move(child)), definitions_(std::move(definitions)), for_pipe_sql_(for_pipe_sql) {
        for (const auto &entry : definitions_) if (!entry.second) throw std::invalid_argument("null window definition");
    }
    const Definitions &window_definitions() const { return definitions_; }
    bool for_pipe_sql() const { return for_pipe_sql_; }
    Attributes output() const override { return child()->output(); }
    std::string node_name() const override { return "WithWindowDefinition"; }
    std::string arg_string(size_t) const override { return "definitions=" + std::to_string(definitions_.size()); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children c) const override { return std::make_shared<WithWindowDefinition>(definitions_, c.at(0), for_pipe_sql_); }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::WITH_WINDOW_DEFINITION}; }
private:
    const Definitions definitions_;
    const bool for_pipe_sql_;
};
} // namespace cspark::catalyst
