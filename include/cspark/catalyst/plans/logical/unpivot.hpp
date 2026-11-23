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
namespace cspark::catalyst {
class Unpivot final : public UnresolvedUnaryNode {
public:
    using NamedList = std::vector<Named>;
    using Values = std::vector<NamedList>;
    using Aliases = std::vector<std::optional<std::string>>;
    Unpivot(std::optional<NamedList> ids, std::optional<Values> values,
        std::optional<Aliases> aliases, std::string variable_column_name,
        std::vector<std::string> value_column_names, Ptr child);
    const auto &ids() const { return ids_; }
    const auto &values() const { return values_; }
    const auto &aliases() const { return aliases_; }
    const auto &variable_column_name() const { return variable_column_name_; }
    const auto &value_column_names() const { return value_column_names_; }
    Attributes metadata_output() const override { return {}; }
    bool can_be_coercioned() const;
    bool values_type_coercioned() const;
    std::string node_name() const override { return "Unpivot"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::UNPIVOT}; }
private:
    const std::optional<NamedList> ids_;
    const std::optional<Values> values_;
    const std::optional<Aliases> aliases_;
    const std::string variable_column_name_;
    const std::vector<std::string> value_column_names_;
};
} // namespace cspark::catalyst
