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
#include "cspark/catalyst/catalog/sql_function.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
namespace cspark::catalyst {
class SQLFunctionNode final : public UnaryNode {
public:
    SQLFunctionNode(std::shared_ptr<const SQLFunction>,Ptr child);
    const auto &function() const { return function_; }
    Attributes output() const override { return child()->output(); }
    std::string node_name() const override { return "SQLFunctionNode"; }
    std::string arg_string(size_t) const override { return function_->name().to_string(); }
    std::string code_arguments() const override { return arg_string(0)+","+child()->as_code(); }
    JsonFields json_fields() const override { return {{"function",quote_json(function_->name().to_string())},{"child",child()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &p) const override { return *function_==*static_cast<const SQLFunctionNode &>(p).function_; }
    size_t parameter_hash() const override { return function_->hash_code(); }
private:const std::shared_ptr<const SQLFunction> function_;
};
class SQLTableFunction final : public LeafNode {
public:
    SQLTableFunction(std::string name,std::shared_ptr<const SQLFunction>,Expressions inputs,Attributes output);
    const auto &name() const { return name_; }
    const auto &function() const { return function_; }
    const auto &inputs() const { return inputs_; }
    Attributes output() const override { return output_; }
    std::string node_name() const override { return "SQLTableFunction"; }
    std::string arg_string(size_t) const override { return name_; }
    std::string code_arguments() const override { return quote_json(name_); }
    JsonFields json_fields() const override { return {{"name",quote_json(name_)}}; }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::SQL_TABLE_FUNCTION}; }
private:
    const std::string name_;
    const std::shared_ptr<const SQLFunction> function_;
    const Expressions inputs_;
    const Attributes output_;
};
} // namespace cspark::catalyst
