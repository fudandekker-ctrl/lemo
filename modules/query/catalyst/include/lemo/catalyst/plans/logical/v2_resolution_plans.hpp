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
#include "lemo/catalyst/analysis/unresolved_plan.hpp"
#include "lemo/catalyst/catalog/catalog_plugin.hpp"
#include "lemo/catalyst/catalog/table_catalog.hpp"
#include "lemo/catalyst/catalog/identifier.hpp"
#include "lemo/catalyst/catalog/planning_native_properties.hpp"
#include "lemo/catalyst/plans/logical/planning_native_relations.hpp"
#include <map>
namespace lemo::catalyst {
class UnresolvedFunctionName final : public UnresolvedLeafNode {
private:
    struct GCArgs {
        PreparedOrigin origin;
        LeafLike<LogicalPlan>::PreparedChildren children;
        std::tuple<std::vector<std::string>, std::string, bool, std::optional<std::string>, std::optional<std::vector<std::string>>> fields;
    };
    friend struct NodeFactory<UnresolvedFunctionName>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<std::string> identifier, std::string command,
            bool persistent, std::optional<std::string> mismatch, std::optional<std::vector<std::string>> qualified = {}) {
        auto origin = capture_origin();
        auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(identifier), std::move(command), persistent, std::move(mismatch), std::move(qualified)}};
    }
public:
    UnresolvedFunctionName(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnresolvedLeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &multipart_identifier() const { return fields_.get<0>(); }
    const std::string &command_name() const { return fields_.get<1>(); }
    bool require_persistent() const { return fields_.get<2>(); }
    const std::optional<std::string> &func_type_mismatch_hint() const { return fields_.get<3>(); }
    const std::optional<std::vector<std::string>> &possible_qualified_name() const { return fields_.get<4>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnresolvedLeafNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "UnresolvedFunctionName"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_FUNC}; }
private:
    PlanningFields<std::vector<std::string>, std::string, bool, std::optional<std::string>, std::optional<std::vector<std::string>>> fields_;
};
class UnresolvedNamespace final : public UnresolvedLeafNode {
private:
    struct GCArgs { PreparedOrigin origin; LeafLike<LogicalPlan>::PreparedChildren children; std::tuple<std::vector<std::string>, bool> fields; };
    friend struct NodeFactory<UnresolvedNamespace>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<std::string> names, bool flag = false) {
        auto origin = capture_origin();
        auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(names), flag}};
    }
public:
    UnresolvedNamespace(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnresolvedLeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &multipart_identifier() const { return fields_.get<0>(); }
    bool fetch_metadata() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnresolvedLeafNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "UnresolvedNamespace"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<std::vector<std::string>, bool> fields_;
};
class UnresolvedIdentifier final : public UnresolvedLeafNode {
private:
    struct GCArgs { PreparedOrigin origin; LeafLike<LogicalPlan>::PreparedChildren children; std::tuple<std::vector<std::string>, bool> fields; };
    friend struct NodeFactory<UnresolvedIdentifier>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<std::string> names, bool flag = false) {
        auto origin = capture_origin();
        auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(names), flag}};
    }
public:
    UnresolvedIdentifier(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnresolvedLeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &name_parts() const { return fields_.get<0>(); }
    bool allow_temp() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnresolvedLeafNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "UnresolvedIdentifier"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<std::vector<std::string>, bool> fields_;
};
class CurrentNamespace final : public UnresolvedLeafNode {
private:
    struct GCArgs { PreparedOrigin origin; LeafLike<LogicalPlan>::PreparedChildren children; };
    friend struct NodeFactory<CurrentNamespace>;
    static GCArgs prepare(PlanningOwnerAccess &access) {
        auto origin = capture_origin();
        return {std::move(origin), LeafLike<LogicalPlan>::prepare_children(access, {})};
    }
public:
    CurrentNamespace(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnresolvedLeafNode(access, std::move(args.origin), std::move(args.children)) {}
    static PlanningBorrow<const CurrentNamespace> instance();
    std::string node_name() const override { return "CurrentNamespace"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
class LeafNodeWithoutStats : public LeafNode {
public:
    Statistics stats(const StatisticsOptions &) const override { return Statistics::dummy(); }
protected:
    using LeafNode::LeafNode;
};
class ResolvedNamespace final : public LeafNodeWithoutStats {
public:
    using Properties = std::map<std::string, std::string>;
private:
    struct GCArgs {
        PreparedOrigin origin;
        LeafLike<LogicalPlan>::PreparedChildren children;
        std::tuple<cppgc::Member<const CatalogPlugin>, std::vector<std::string>, QualifiedNative<Properties>> fields;
    };
    friend struct NodeFactory<ResolvedNamespace>;
    static GCArgs prepare(PlanningOwnerAccess &, PlanningBorrow<const CatalogPlugin>, std::vector<std::string>, Properties = {});
public:
    ResolvedNamespace(PlanningOwnerAccess &, GCArgs &&) noexcept;
    PlanningBorrow<const CatalogPlugin> catalog() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    const std::vector<std::string> &name_space() const { return fields_.get<1>(); }
    const Properties &metadata() const { return fields_.get<2>().get(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafNodeWithoutStats::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "ResolvedNamespace"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<cppgc::Member<const CatalogPlugin>, std::vector<std::string>, QualifiedNative<Properties>> fields_;
};
// Required metadata plan for ShowColumns/ShowCreateTable, not an executable scan.
class ResolvedTable final : public LeafNodeWithoutStats {
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    using Fields = PlanningFields<cppgc::Member<const TableCatalog>, QualifiedNative<std::shared_ptr<const Identifier>>,
        cppgc::Member<const Table>, StoredOutput>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; Fields fields; };
    friend struct NodeFactory<ResolvedTable>;
    static GCArgs prepare(PlanningOwnerAccess &, PlanningBorrow<const TableCatalog>, std::shared_ptr<const Identifier>,
        PlanningBorrow<const Table>, Attributes);
public:
    ResolvedTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafNodeWithoutStats(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    // Metadata factory is implemented in the existing analysis-owned V2
    // schema consumer, alongside DataSourceV2Relation::create.
    static PlanningBorrow<const ResolvedTable> create(PlanningOwnerAccess &, PlanningBorrow<const TableCatalog>,
        std::shared_ptr<const Identifier>, PlanningBorrow<const Table>);
    PlanningBorrow<const TableCatalog> catalog() const { return CurrentAccess::get().local(fields_.get<0>()); }
    const std::shared_ptr<const Identifier> &identifier() const { return fields_.get<1>().get(); }
    PlanningBorrow<const Table> table() const { return CurrentAccess::get().local(fields_.get<2>()); }
    Attributes output_attributes() const {
        auto access = CurrentAccess::get(); return FieldRead<StoredOutput>::read(access, fields_.get<3>());
    }
    Attributes output() const override;
    std::string name() const;
    std::string node_name() const override { return "ResolvedTable"; }
    std::string arg_string(int32_t) const override { return name(); }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { LeafNodeWithoutStats::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override {
        const auto attributes = output_attributes(); return {attributes.begin(), attributes.end()};
    }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
};
class ResolvedIdentifier final : public LeafNodeWithoutStats {
private:
    struct GCArgs {
        PreparedOrigin origin;
        LeafLike<LogicalPlan>::PreparedChildren children;
        std::tuple<cppgc::Member<const CatalogPlugin>, QualifiedNative<std::shared_ptr<const Identifier>>> fields;
    };
    friend struct NodeFactory<ResolvedIdentifier>;
    static GCArgs prepare(PlanningOwnerAccess &, PlanningBorrow<const CatalogPlugin>, std::shared_ptr<const Identifier>);
public:
    ResolvedIdentifier(PlanningOwnerAccess &, GCArgs &&) noexcept;
    PlanningBorrow<const CatalogPlugin> catalog() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    const std::shared_ptr<const Identifier> &identifier() const { return fields_.get<1>().get(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafNodeWithoutStats::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "ResolvedIdentifier"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<cppgc::Member<const CatalogPlugin>, QualifiedNative<std::shared_ptr<const Identifier>>> fields_;
};
// Per-host placeholder object, not an actual system catalog.
class FakeSystemCatalog final : public CatalogPlugin {
private:
    struct GCArgs {};
    friend struct NodeFactory<FakeSystemCatalog>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    FakeSystemCatalog(PlanningOwnerAccess &access, GCArgs &&) noexcept : CatalogPlugin(access) {}
    static PlanningBorrow<const FakeSystemCatalog> instance();
    void initialize(std::string, CaseInsensitiveStringMap) const override {}
    std::string name() const override { return "system"; }
};
} // namespace lemo::catalyst
