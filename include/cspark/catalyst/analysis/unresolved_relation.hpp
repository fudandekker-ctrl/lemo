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
#include "cspark/catalyst/catalog/table_write_privilege.hpp"
#include "cspark/catalyst/analysis/unresolved_plan.hpp"
#include "cspark/catalyst/analysis/named_relation.hpp"
#include "cspark/catalyst/util/case_insensitive_string_map.hpp"
namespace cspark::catalyst {
class UnresolvedRelation final : public UnresolvedLeafNode, public NamedRelation {
public:
    inline static constexpr const char *required_write_privileges="__required_write_privileges__";
    explicit UnresolvedRelation(std::vector<std::string> multipart_identifier, CaseInsensitiveStringMap options = CaseInsensitiveStringMap{}, bool is_streaming = false);
    const std::vector<std::string> &multipart_identifier() const { return identifier_; }
    const CaseInsensitiveStringMap &options() const { return options_; }
    bool is_streaming() const override { return streaming_; }
    std::string table_name() const;
    std::string name() const override { return table_name(); }
    std::shared_ptr<const UnresolvedRelation> require_write_privileges(const std::vector<TableWritePrivilege> &) const;
    std::shared_ptr<const UnresolvedRelation> clear_write_privileges() const;
    std::string node_name() const override { return "UnresolvedRelation"; }
    std::string arg_string(size_t) const override { return table_name() + (streaming_?", streaming=true":""); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_RELATION}; }
private:
    const std::vector<std::string> identifier_;
    const CaseInsensitiveStringMap options_;
    const bool streaming_;
};
} // namespace cspark::catalyst
