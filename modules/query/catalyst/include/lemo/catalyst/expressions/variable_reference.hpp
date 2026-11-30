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
// Spark 4.0.1 VariableReference.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/catalog/variable_manager.hpp"
#include "lemo/catalyst/catalog/catalog_plugin.hpp"
namespace lemo::catalyst {
class VariableReference final : public LeafExpression {
    using Fields = PlanningFields<std::vector<std::string>, cppgc::Member<const CatalogPlugin>,
        QualifiedNative<std::shared_ptr<const Identifier>>, VariableDefinitionStored, bool>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; Fields fields; };
    friend struct NodeFactory<VariableReference>;
    static GCArgs prepare(PlanningOwnerAccess &, std::vector<std::string>, PlanningBorrow<const CatalogPlugin>,
        std::shared_ptr<const Identifier>, VariableDefinition, bool can_fold = true);
public:
    VariableReference(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &original_name_parts() const { return fields_.get<0>(); }
    PlanningBorrow<const CatalogPlugin> catalog() const { return CurrentAccess::get().local(fields_.get<1>()); }
    const std::shared_ptr<const Identifier> &identifier() const { return fields_.get<2>().get(); }
    VariableDefinition var_def() const { auto access = CurrentAccess::get(); return FieldRead<VariableDefinitionStored>::read(access, fields_.get<3>()); }
    bool can_fold() const { return fields_.get<4>(); }
    duckdb::LogicalType data_type() const override { return var_def().current_value->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return var_def().current_value->type_annotations(); }
    bool nullable() const override { return var_def().current_value->nullable(); }
    bool foldable() const override { return can_fold(); }
    std::string node_name() const override { return "VariableReference"; }
    std::string to_string() const;
    std::string simple_string(int32_t = 25) const override { return to_string(); }
    std::string sql() const override { return to_string(); }
    std::string arg_string(int32_t) const override { return to_string(); }
    std::string code_arguments() const override { return to_string(); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { LeafExpression::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    Fields fields_;
};
} // namespace lemo::catalyst
