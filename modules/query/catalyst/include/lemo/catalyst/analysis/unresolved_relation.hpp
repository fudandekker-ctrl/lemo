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
#include "lemo/catalyst/catalog/table_write_privilege.hpp"
#include "lemo/catalyst/analysis/unresolved_plan.hpp"
#include "lemo/catalyst/analysis/named_relation.hpp"
#include "lemo/catalyst/util/case_insensitive_string_map.hpp"
#include "lemo/catalyst/plans/logical/planning_native_relations.hpp"
#include "lemo/catalyst/trees/planning_fields.hpp"
#include "lemo/catalyst/table_identifier.hpp"
namespace lemo::catalyst {
class UnresolvedRelation final : public UnresolvedLeafNode, public NamedRelation {
private:
    using NativeOptions = QualifiedNative<std::unique_ptr<const CaseInsensitiveStringMap>>;
    struct GCArgs {
        PreparedOrigin origin;
        LeafLike<LogicalPlan>::PreparedChildren children;
        std::tuple<std::vector<std::string>, NativeOptions, bool> fields;
    };
    friend struct NodeFactory<UnresolvedRelation>;
    static GCArgs prepare(PlanningOwnerAccess &, std::vector<std::string>,
        CaseInsensitiveStringMap = CaseInsensitiveStringMap{}, bool = false);
    static GCArgs prepare(PlanningOwnerAccess &access, const TableIdentifier &identifier) {
        return prepare(access, identifier.name_parts());
    }
    static GCArgs prepare(PlanningOwnerAccess &access, const TableIdentifier &identifier,
            CaseInsensitiveStringMap options, bool streaming) {
        return prepare(access, identifier.name_parts(), std::move(options), streaming);
    }
public:
    inline static constexpr const char *required_write_privileges="__required_write_privileges__";
    UnresolvedRelation(PlanningOwnerAccess &, GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *visitor) const { UnresolvedLeafNode::Trace(visitor); fields_.Trace(visitor); }
    const std::vector<std::string> &multipart_identifier() const { return fields_.get<0>(); }
    const CaseInsensitiveStringMap &options() const { return *fields_.get<1>().get(); }
    bool is_streaming() const override { return fields_.get<2>(); }
    std::string table_name() const;
    std::string name() const override { return table_name(); }
    PlanningBorrow<const UnresolvedRelation> require_write_privileges(const std::vector<TableWritePrivilege> &) const;
    PlanningBorrow<const UnresolvedRelation> clear_write_privileges() const;
    std::string node_name() const override { return "UnresolvedRelation"; }
    std::string arg_string(int32_t) const override { return table_name() + (is_streaming()?", streaming=true":""); }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_RELATION}; }
private:
    PlanningFields<std::vector<std::string>, NativeOptions, bool> fields_;
};
} // namespace lemo::catalyst
