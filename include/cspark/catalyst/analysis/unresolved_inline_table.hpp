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
#include "cspark/catalyst/analysis/resolved_inline_table.hpp"
namespace cspark::catalyst {
class UnresolvedInlineTable final : public UnresolvedLeafNode {
public:
    using Rows = ResolvedInlineTable::Rows;
    UnresolvedInlineTable(std::vector<std::string> names, Rows rows);
    const std::vector<std::string> &names() const { return names_; }
    const Rows &rows() const { return rows_; }
    bool expressions_resolved() const;
    std::string node_name() const override { return "UnresolvedInlineTable"; }
    std::string arg_string(size_t) const override { return "rows=" + std::to_string(rows_.size()); }
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {{"rowCount", std::to_string(rows_.size())}}; }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const std::vector<std::string> names_;
    const Rows rows_;
};
} // namespace cspark::catalyst
