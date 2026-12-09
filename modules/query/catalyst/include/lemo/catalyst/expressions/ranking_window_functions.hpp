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
#include "lemo/catalyst/expressions/window_functions.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <optional>
namespace lemo::catalyst {
enum class RankingWindowKind { RowNumber, Rank, DenseRank, PercentRank, CumeDist, NTile };
// Immutable native function metadata. Ranking state belongs to DuckDB's
// window executor, and is never exposed as mergeable aggregate state.
class NativeRankingWindowDefinition : public execution::PlanningHeapObject {
protected:
    explicit NativeRankingWindowDefinition(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~NativeRankingWindowDefinition() = default;
    virtual RankingWindowKind kind() const = 0;
    virtual const duckdb::LogicalType &result_type() const = 0;
    virtual bool deterministic() const = 0;
    virtual bool throwable() const = 0;
    virtual bool equals(const NativeRankingWindowDefinition &) const = 0;
    virtual size_t hash_code() const = 0;
    virtual std::optional<int32_t> bucket_count() const { return {}; }
    virtual bool uses_runtime_buckets() const { return false; }
};
class RankingWindowFunction : public AggregateFunction {
public:
    using Definition = PlanningBorrow<const NativeRankingWindowDefinition>;
    virtual RankingWindowKind kind() const = 0;
    Definition definition() const { auto access = execution::CurrentAccess::get(); return access.local(definition_.get<0>()); }
    void Trace(cppgc::Visitor *v) const override { AggregateFunction::Trace(v); definition_.Trace(v); }
    bool binding_matches_input() const;
    bool accepts_frame(const SpecifiedWindowFrame &) const;
    bool resolved() const override { return binding_matches_input() && children_resolved(); }
    duckdb::LogicalType data_type() const override;
    bool nullable() const override { return false; }
    bool deterministic() const override;
    bool throwable() const override;
    duckdb::LogicalType agg_buffer_schema() const override;
    BufferAttributes agg_buffer_attributes() const override;
    BufferAttributes input_agg_buffer_attributes() const override;
    std::string pretty_name() const override;
    using AggregateFunction::sql;
    std::string sql() const override;
    std::string arg_string(int32_t fields) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    using PreparedDefinition = PlanningFields<cppgc::Member<const NativeRankingWindowDefinition>>;
    static PreparedDefinition prepare_definition(PlanningOwnerAccess &access, Definition definition) {
        return PreparedDefinition(std::make_tuple(definition ? access.member(definition) : cppgc::Member<const NativeRankingWindowDefinition>{}));
    }
    RankingWindowFunction(PlanningOwnerAccess &access, PreparedOrigin &&origin, PreparedDefinition &&definition) noexcept
        : AggregateFunction(access, std::move(origin)), definition_(std::move(definition)) {}
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const PreparedDefinition definition_;
};
class RowNumberLike : public RankingWindowFunction, public virtual AggregateWindowFunction {
public:
    // Merge the managed aggregate path and the official window mixin before
    // FixedArityLike delegates through this base.
    void Trace(cppgc::Visitor *v) const override {
        RankingWindowFunction::Trace(v);
        AggregateWindowFunction::Trace(v);
    }
protected:
    using RankingWindowFunction::RankingWindowFunction;
};
class RowNumber final : public LeafLike<RowNumberLike> {
public:
private:
    struct GCArgs { PreparedOrigin origin; LeafLike<RowNumberLike>::PreparedChildren children; PreparedDefinition definition; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<RowNumber>;
    static Prepared prepare(PlanningOwnerAccess &access, Definition definition = {}) {
        auto origin = capture_origin();
        auto children = LeafLike<RowNumberLike>::prepare_children(access, Children{});
        return {{std::move(origin), std::move(children), prepare_definition(access, std::move(definition))}};
    }
public:
    RowNumber(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafLike(access, std::move(args.children), std::move(args.origin), std::move(args.definition)) {}
    void Trace(cppgc::Visitor *v) const override { LeafLike<RowNumberLike>::Trace(v); }
    RankingWindowKind kind() const override { return RankingWindowKind::RowNumber; }
    std::string node_name() const override { return "RowNumber"; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("RowNumber expects zero children");
        auto access = execution::CurrentAccess::get(); return NodeFactory<RowNumber>::make(access, definition());
    }
};
class Rank final : public RankingWindowFunction, public RankLike {
public:
private:
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs { PreparedOrigin origin; PreparedDefinition definition; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Rank>;
    static Prepared prepare(PlanningOwnerAccess &, Children = {}, Definition = {});
public:
    Rank(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : RankingWindowFunction(access, std::move(args.origin), std::move(args.definition)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { RankingWindowFunction::Trace(v); RankLike::Trace(v); fields_.Trace(v); }
    RankingWindowKind kind() const override { return RankingWindowKind::Rank; }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    PlanningBorrow<const RankLike> with_order(const Children &order) const override;
    std::string node_name() const override { return "Rank"; }
protected:
    Ptr copy_with_children(Children) const override;
private:
    const Fields fields_;
};
class DenseRank final : public RankingWindowFunction, public RankLike {
public:
private:
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs { PreparedOrigin origin; PreparedDefinition definition; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<DenseRank>;
    static Prepared prepare(PlanningOwnerAccess &, Children = {}, Definition = {});
public:
    DenseRank(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : RankingWindowFunction(access, std::move(args.origin), std::move(args.definition)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { RankingWindowFunction::Trace(v); RankLike::Trace(v); fields_.Trace(v); }
    RankingWindowKind kind() const override { return RankingWindowKind::DenseRank; }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    PlanningBorrow<const RankLike> with_order(const Children &order) const override;
    std::string node_name() const override { return "DenseRank"; }
protected:
    Ptr copy_with_children(Children) const override;
private:
    const Fields fields_;
};
// The logical partition-size identity follows Spark's SizeBased mixin. The
// native window executor owns its actual count and never exports merge state.
class PercentRank final : public RankingWindowFunction, public RankLike, public SizeBasedWindowFunction {
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs { PreparedOrigin origin; PreparedDefinition definition; PreparedPartitionSize size; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<PercentRank>;
    static Prepared prepare(PlanningOwnerAccess &, Children = {}, Definition = {}, AttributePtr = {});
public:
    PercentRank(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : RankingWindowFunction(access, std::move(args.origin), std::move(args.definition)),
          SizeBasedWindowFunction(std::move(args.size)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {
        RankingWindowFunction::Trace(v); RankLike::Trace(v); SizeBasedWindowFunction::Trace(v); fields_.Trace(v);
    }
    RankingWindowKind kind() const override { return RankingWindowKind::PercentRank; }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    PlanningBorrow<const RankLike> with_order(const Children &) const override;
    std::string node_name() const override { return "PercentRank"; }
protected:
    Ptr copy_with_children(Children) const override;
private:
    const Fields fields_;
};
class CumeDist final : public LeafLike<RowNumberLike>, public SizeBasedWindowFunction {
    struct GCArgs {
        PreparedOrigin origin;
        LeafLike<RowNumberLike>::PreparedChildren children;
        PreparedDefinition definition;
        PreparedPartitionSize size;
    };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<CumeDist>;
    static Prepared prepare(PlanningOwnerAccess &access, Definition definition = {}, AttributePtr size = {}) {
        auto origin = capture_origin();
        auto children = LeafLike<RowNumberLike>::prepare_children(access, Children{});
        return {{std::move(origin), std::move(children), prepare_definition(access, std::move(definition)),
            prepare_partition_size(access, size ? size : default_partition_size())}};
    }
public:
    CumeDist(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafLike(access, std::move(args.children), std::move(args.origin), std::move(args.definition)),
          SizeBasedWindowFunction(std::move(args.size)) {}
    void Trace(cppgc::Visitor *v) const override {
        LeafLike<RowNumberLike>::Trace(v); SizeBasedWindowFunction::Trace(v);
    }
    RankingWindowKind kind() const override { return RankingWindowKind::CumeDist; }
    std::string node_name() const override { return "CumeDist"; }
    PlanningBorrow<const WindowFrame> frame() const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<SpecifiedWindowFrame>::make(access, RangeFrame,
            NodeFactory<UnboundedPreceding>::make(access), NodeFactory<CurrentRow>::make(access));
    }
protected:
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("CumeDist expects zero children");
        auto access = execution::CurrentAccess::get(); return NodeFactory<CumeDist>::make(access, definition(), n());
    }
};
class NTile final : public UnaryLike<RowNumberLike>, public SizeBasedWindowFunction {
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<RowNumberLike>::PreparedChildren children;
        PreparedDefinition definition;
        PreparedPartitionSize size;
    };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<NTile>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr buckets, Definition definition = {}, AttributePtr size = {}) {
        auto origin = capture_origin();
        auto children = UnaryLike<RowNumberLike>::prepare_children(access, Children{std::move(buckets)});
        return {{std::move(origin), std::move(children), prepare_definition(access, std::move(definition)),
            prepare_partition_size(access, size ? size : default_partition_size())}};
    }
    static Prepared prepare(PlanningOwnerAccess &access) {
        return prepare(access,NodeFactory<Literal>::make(access,duckdb::Value::INTEGER(1)));
    }
public:
    NTile(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryLike(access, std::move(args.children), std::move(args.origin), std::move(args.definition)),
          SizeBasedWindowFunction(std::move(args.size)) {}
    void Trace(cppgc::Visitor *v) const override {
        UnaryLike<RowNumberLike>::Trace(v); SizeBasedWindowFunction::Trace(v);
    }
    Ptr buckets() const { return child(); }
    bool nullable() const override { return definition() && definition()->uses_runtime_buckets() && buckets()->nullable(); }
    RankingWindowKind kind() const override { return RankingWindowKind::NTile; }
    std::string node_name() const override { return "NTile"; }
    TypeCheckResult check_input_data_types() const override;
protected:
    Ptr copy_with_children(Children children) const override {
        if(children.size()!=1)throw std::invalid_argument("NTile expects one bucket control");
        auto access = execution::CurrentAccess::get();
        return NodeFactory<NTile>::make(access, children.at(0), definition(), n());
    }
};
} // namespace lemo::catalyst
