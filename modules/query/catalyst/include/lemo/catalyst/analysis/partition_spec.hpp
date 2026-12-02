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
#include "lemo/catalyst/expressions/unevaluable.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
namespace lemo::catalyst {
class PartitionSpec : public UnevaluableExpression<LeafExpression> {
protected:
    using UnevaluableExpression<LeafExpression>::UnevaluableExpression;
public:
    using Ref = PlanningBorrow<const PartitionSpec>;
    virtual std::optional<std::string> location() const = 0;
    duckdb::LogicalType data_type() const override { throw CatalystInternalError("PartitionSpec.dataType should not be called.", origin()); }
    bool nullable() const override { throw CatalystInternalError("PartitionSpec.nullable should not be called.", origin()); }
};
class UnresolvedPartitionSpec final : public PartitionSpec {
public:
    using Spec = std::map<std::string, std::string>;
private:
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<Spec, std::optional<std::string>> fields; };
    friend struct NodeFactory<UnresolvedPartitionSpec>;
    static GCArgs prepare(PlanningOwnerAccess &access, Spec spec, std::optional<std::string> location = {}) {
        return {capture_origin(), LeafLike<Expression>::prepare_children(access, {}), {std::move(spec), std::move(location)}};
    }
public:
    UnresolvedPartitionSpec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PartitionSpec(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const Spec &spec() const { return fields_.get<0>(); }
    std::optional<std::string> location() const override { return fields_.get<1>(); }
    bool resolved() const override { return false; }
    void Trace(cppgc::Visitor *visitor) const override { PartitionSpec::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "UnresolvedPartitionSpec"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return spec_json() + ',' + (location() ? quote_json(*location()) : "null"); }
    JsonFields json_fields() const override { return {{"spec", spec_json()}, {"location", location() ? quote_json(*location()) : "null"}}; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("UnresolvedPartitionSpec is a leaf");
        auto access = CurrentAccess::get(); return NodeFactory<UnresolvedPartitionSpec>::make(access, spec(), location());
    }
    bool same_parameters(const Expression &expression) const override {
        const auto &other = static_cast<const UnresolvedPartitionSpec &>(expression); return spec() == other.spec() && location() == other.location();
    }
    size_t parameter_hash() const override {
        size_t hash = bool(location()); if (location()) hash = hash * 31 + std::hash<std::string>{}(*location());
        for (const auto &entry : spec()) hash = hash * 31 + std::hash<std::string>{}(entry.first) + std::hash<std::string>{}(entry.second); return hash;
    }
private:
    std::string spec_json() const {
        std::string text = "{"; for (const auto &entry : spec()) { if (text.size() > 1) text += ','; text += quote_json(entry.first) + ':' + quote_json(entry.second); } return text + '}';
    }
    PlanningFields<Spec, std::optional<std::string>> fields_;
};
class ResolvedPartitionSpec final : public PartitionSpec {
public:
    // One partition identity, held in the existing immutable native batch
    // contract. No InternalRow runtime, value conversion or serializer here.
    using Ident = PlanningBorrow<const LocalRelationData>;
private:
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::vector<std::string>, cppgc::Member<const LocalRelationData>, std::optional<std::string>> fields; };
    friend struct NodeFactory<ResolvedPartitionSpec>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<std::string> names, Ident ident, std::optional<std::string> location = {}) {
        if (!ident || ident->row_count() != 1) throw std::invalid_argument("ResolvedPartitionSpec native identity must contain exactly one record");
        return {capture_origin(), LeafLike<Expression>::prepare_children(access, {}), {std::move(names), access.member(ident), std::move(location)}};
    }
public:
    ResolvedPartitionSpec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PartitionSpec(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &names() const { return fields_.get<0>(); }
    Ident ident() const { return CurrentAccess::get().local(fields_.get<1>()); }
    std::optional<std::string> location() const override { return fields_.get<2>(); }
    bool resolved() const override { return true; }
    void Trace(cppgc::Visitor *visitor) const override { PartitionSpec::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ResolvedPartitionSpec"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return names_json() + ',' + ident_json() + ',' + (location() ? quote_json(*location()) : "null"); }
    JsonFields json_fields() const override { return {{"names", names_json()}, {"ident", ident_json()}, {"location", location() ? quote_json(*location()) : "null"}}; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ResolvedPartitionSpec is a leaf");
        auto access = CurrentAccess::get(); return NodeFactory<ResolvedPartitionSpec>::make(access, names(), ident(), location());
    }
    bool same_parameters(const Expression &expression) const override {
        const auto &other = static_cast<const ResolvedPartitionSpec &>(expression);
        return names() == other.names() && location() == other.location() && (ident() == other.ident() || ident()->equals(*other.ident()));
    }
    size_t parameter_hash() const override {
        // Existing LocalRelation uses shape buckets plus exact native equality.
        // No row fingerprint/codec or numerical JVM hash compatibility.
        size_t hash = bool(location()); if (location()) hash = hash * 31 + std::hash<std::string>{}(*location());
        for (const auto &name : names()) hash = hash * 31 + std::hash<std::string>{}(name); return hash;
    }
private:
    std::string names_json() const { std::string text = "["; for (const auto &name : names()) { if (text.size() > 1) text += ','; text += quote_json(name); } return text + ']'; }
    std::string ident_json() const {
        // The owned identity is retained; diagnostic output deliberately
        // summarizes native storage instead of rendering partition row values.
        return "{\"nativeIdentity\":" + std::to_string(CurrentAccess::get().identity_hash(ident())) + ",\"records\":1}";
    }
    PlanningFields<std::vector<std::string>, cppgc::Member<const LocalRelationData>, std::optional<std::string>> fields_;
};
} // namespace lemo::catalyst
