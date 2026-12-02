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
#include "lemo/catalyst/catalog/planning_native_catalog_table.hpp"
#include "lemo/catalyst/plans/logical/v2_resolution_plans.hpp"
#include "lemo/catalyst/plans/logical/planning_native_relations.hpp"
namespace lemo::catalyst {
class UnresolvedCatalogRelation final : public UnresolvedLeafNode {
private:
    struct GCArgs {
        PreparedOrigin origin;
        LeafLike<LogicalPlan>::PreparedChildren children;
        std::tuple<QualifiedNative<CatalogTable>, QualifiedNative<CaseInsensitiveStringMap>, bool> fields;
    };
    friend struct NodeFactory<UnresolvedCatalogRelation>;
    static GCArgs prepare(PlanningOwnerAccess &access, CatalogTable table_meta,
            CaseInsensitiveStringMap options = CaseInsensitiveStringMap{}, bool is_streaming = false) {
        auto origin = capture_origin();
        auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
        if (!table_meta.identifier.database.has_value()) throw std::invalid_argument("UnresolvedCatalogRelation requires a database");
        return {std::move(origin), std::move(children),
            {qualify_native(std::move(table_meta)), qualify_native(std::move(options)), is_streaming}};
    }
public:
    UnresolvedCatalogRelation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnresolvedLeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const CatalogTable &table_meta() const { return fields_.get<0>().get(); }
    const CaseInsensitiveStringMap &options() const { return fields_.get<1>().get(); }
    bool is_streaming() const override { return fields_.get<2>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnresolvedLeafNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "UnresolvedCatalogRelation"; }
    std::string arg_string(int32_t) const override { return table_meta().identifier.to_string() + (is_streaming() ? ", streaming=true" : ""); }
    std::string code_arguments() const override { return arg_string(0) + ',' + options_json(); }
    JsonFields json_fields() const override {
        return {{"tableMetaIdentifier", quote_json(table_meta().identifier.to_string())}, {"options", options_json()}, {"isStreaming", is_streaming() ? "true" : "false"}};
    }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("UnresolvedCatalogRelation is a leaf");
        auto access = CurrentAccess::get();
        return NodeFactory<UnresolvedCatalogRelation>::make(access, table_meta(), options(), is_streaming());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("UnresolvedCatalogRelation has no expression fields");
        return copy_with_children({});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const UnresolvedCatalogRelation &>(plan);
        return table_meta() == other.table_meta() && options() == other.options() && is_streaming() == other.is_streaming();
    }
    size_t parameter_hash() const override { return table_meta().hash_code() * 31U + options().hash_code() + size_t(is_streaming()); }
private:
    std::string options_json() const {
        std::string result = "{";
        for (const auto &entry : options().entries()) { if (result.size() > 1) result += ','; result += quote_json(entry.first) + ':' + quote_json(entry.second); }
        return result + '}';
    }
    PlanningFields<QualifiedNative<CatalogTable>, QualifiedNative<CaseInsensitiveStringMap>, bool> fields_;
};
class TemporaryViewRelation final : public UnresolvedLeafNode {
private:
    struct GCArgs {
        PreparedOrigin origin;
        LeafLike<LogicalPlan>::PreparedChildren children;
        std::tuple<QualifiedNative<CatalogTable>, cppgc::Member<const LogicalPlan>> fields;
    };
    friend struct NodeFactory<TemporaryViewRelation>;
    static GCArgs prepare(PlanningOwnerAccess &access, CatalogTable table_meta, std::optional<Ptr> plan = {}) {
        auto origin = capture_origin();
        auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
        cppgc::Member<const LogicalPlan> stored_plan;
        if (plan) {
            if (!*plan) throw std::invalid_argument("null temporary view plan");
            if (!(*plan)->resolved() || !table_meta.properties.count(CatalogTable::view_storing_analyzed_plan))
                throw std::invalid_argument("temporary view plan must be resolved and metadata must mark the stored analyzed plan");
            stored_plan = access.member(*plan);
        }
        return {std::move(origin), std::move(children), {qualify_native(std::move(table_meta)), std::move(stored_plan)}};
    }
public:
    TemporaryViewRelation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnresolvedLeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const CatalogTable &table_meta() const { return fields_.get<0>().get(); }
    std::optional<Ptr> plan() const {
        if (!fields_.get<1>()) return {};
        auto access = CurrentAccess::get();
        return access.local(fields_.get<1>());
    }
    void Trace(cppgc::Visitor *visitor) const override { UnresolvedLeafNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "TemporaryViewRelation"; }
    std::string arg_string(int32_t) const override { return table_meta().identifier.to_string(); }
    std::string code_arguments() const override { const auto value = plan(); return quote_json(arg_string(0)) + ',' + (value ? (*value)->as_code() : "None"); }
    JsonFields json_fields() const override { const auto value = plan(); return {{"tableMetaIdentifier", quote_json(arg_string(0))}, {"plan", value ? (*value)->to_json() : "null"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("TemporaryViewRelation is a leaf");
        auto access = CurrentAccess::get();
        return NodeFactory<TemporaryViewRelation>::make(access, table_meta(), plan());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("TemporaryViewRelation has no expression fields");
        return copy_with_children({});
    }
    bool same_parameters(const LogicalPlan &node) const override {
        const auto &other = static_cast<const TemporaryViewRelation &>(node);
        const auto own_plan = plan(), other_plan = other.plan();
        return table_meta() == other.table_meta() && own_plan.has_value() == other_plan.has_value() &&
            (!own_plan || (*own_plan)->fast_equals(**other_plan));
    }
    size_t parameter_hash() const override { const auto value = plan(); return table_meta().hash_code() * 31U + (value ? (*value)->hash_code() + 1U : 0U); }
private:
    PlanningFields<QualifiedNative<CatalogTable>, cppgc::Member<const LogicalPlan>> fields_;
};
class ResolvedPersistentView final : public LeafNodeWithoutStats {
private:
    struct GCArgs {
        PreparedOrigin origin;
        LeafLike<LogicalPlan>::PreparedChildren children;
        std::tuple<cppgc::Member<const CatalogPlugin>, QualifiedNative<std::shared_ptr<const Identifier>>, QualifiedNative<CatalogTable>> fields;
    };
    friend struct NodeFactory<ResolvedPersistentView>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const CatalogPlugin> catalog,
            std::shared_ptr<const Identifier> identifier, CatalogTable metadata) {
        auto origin = capture_origin();
        auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
        if (!catalog || !identifier) throw std::invalid_argument("null resolved view dependency");
        return {std::move(origin), std::move(children),
            {access.member(catalog), qualify_native(std::move(identifier)), qualify_native(std::move(metadata))}};
    }
public:
    ResolvedPersistentView(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafNodeWithoutStats(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const CatalogPlugin> catalog() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    const std::shared_ptr<const Identifier> &identifier() const { return fields_.get<1>().get(); }
    const CatalogTable &metadata() const { return fields_.get<2>().get(); }
    Attributes output() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafNodeWithoutStats::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ResolvedPersistentView"; }
    std::string arg_string(int32_t) const override { return catalog()->name() + ',' + identifier()->to_string(); }
    std::string code_arguments() const override { return arg_string(0) + ',' + metadata().identifier.to_string(); }
    JsonFields json_fields() const override { return {{"catalog", quote_json(catalog()->name())}, {"identifier", quote_json(identifier()->to_string())}, {"metadataIdentifier", quote_json(metadata().identifier.to_string())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ResolvedPersistentView is a leaf");
        auto access = CurrentAccess::get();
        return NodeFactory<ResolvedPersistentView>::make(access, catalog(), identifier(), metadata());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("ResolvedPersistentView has no expression fields");
        return copy_with_children({});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const ResolvedPersistentView &>(plan);
        auto access = CurrentAccess::get();
        return access.same_identity(catalog(), other.catalog()) && identifier()->equals(*other.identifier()) && metadata() == other.metadata();
    }
    size_t parameter_hash() const override {
        auto access = CurrentAccess::get();
        return access.identity_hash(catalog()) ^ identifier()->hash_code() ^ metadata().hash_code();
    }
private:
    PlanningFields<cppgc::Member<const CatalogPlugin>, QualifiedNative<std::shared_ptr<const Identifier>>, QualifiedNative<CatalogTable>> fields_;
};
class ResolvedTempView final : public LeafNodeWithoutStats {
private:
    struct GCArgs {
        PreparedOrigin origin;
        LeafLike<LogicalPlan>::PreparedChildren children;
        std::tuple<QualifiedNative<std::shared_ptr<const Identifier>>, QualifiedNative<CatalogTable>> fields;
    };
    friend struct NodeFactory<ResolvedTempView>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::shared_ptr<const Identifier> identifier, CatalogTable metadata) {
        auto origin = capture_origin();
        auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
        if (!identifier) throw std::invalid_argument("null resolved temporary view identifier");
        return {std::move(origin), std::move(children), {qualify_native(std::move(identifier)), qualify_native(std::move(metadata))}};
    }
public:
    ResolvedTempView(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafNodeWithoutStats(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::shared_ptr<const Identifier> &identifier() const { return fields_.get<0>().get(); }
    const CatalogTable &metadata() const { return fields_.get<1>().get(); }
    Attributes output() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafNodeWithoutStats::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ResolvedTempView"; }
    std::string arg_string(int32_t) const override { return identifier()->to_string(); }
    std::string code_arguments() const override { return arg_string(0) + ',' + metadata().identifier.to_string(); }
    JsonFields json_fields() const override { return {{"identifier", quote_json(identifier()->to_string())}, {"metadataIdentifier", quote_json(metadata().identifier.to_string())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ResolvedTempView is a leaf");
        auto access = CurrentAccess::get();
        return NodeFactory<ResolvedTempView>::make(access, identifier(), metadata());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("ResolvedTempView has no expression fields");
        return copy_with_children({});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const ResolvedTempView &>(plan);
        return identifier()->equals(*other.identifier()) && metadata() == other.metadata();
    }
    size_t parameter_hash() const override { return identifier()->hash_code() ^ metadata().hash_code(); }
private:
    PlanningFields<QualifiedNative<std::shared_ptr<const Identifier>>, QualifiedNative<CatalogTable>> fields_;
};
} // namespace lemo::catalyst
