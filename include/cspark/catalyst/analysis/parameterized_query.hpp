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
#include "cspark/catalyst/analysis/unresolved_plan.hpp"
#include <unordered_map>
namespace cspark::catalyst {
class ParameterizedQuery : public UnresolvedUnaryNode {
protected:
    explicit ParameterizedQuery(Ptr child) : UnresolvedUnaryNode(std::move(child)) {}
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::PARAMETERIZED_QUERY}; }
};
class NameParameterizedQuery final : public ParameterizedQuery {
public:
    NameParameterizedQuery(Ptr, std::vector<std::string>, Expressions);
    static std::shared_ptr<const NameParameterizedQuery> from_args(Ptr, const std::unordered_map<std::string, Expression::Ptr> &);
    const auto &arg_names() const { return names_; }
    const auto &arg_values() const { return values_; }
    std::string node_name() const override { return "NameParameterizedQuery"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return values_; }
    Ptr copy_with_expressions(Expressions e) const override { return std::make_shared<NameParameterizedQuery>(child(), names_, std::move(e)); }
    Ptr copy_with_children(Children c) const override { return std::make_shared<NameParameterizedQuery>(c.at(0), names_, values_); }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const std::vector<std::string> names_;
    const Expressions values_;
};
class PosParameterizedQuery final : public ParameterizedQuery {
public:
    PosParameterizedQuery(Ptr, Expressions);
    const auto &args() const { return args_; }
    std::string node_name() const override { return "PosParameterizedQuery"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return args_; }
    Ptr copy_with_expressions(Expressions e) const override { return std::make_shared<PosParameterizedQuery>(child(), std::move(e)); }
    Ptr copy_with_children(Children c) const override { return std::make_shared<PosParameterizedQuery>(c.at(0), args_); }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const Expressions args_;
};
} // namespace cspark::catalyst
