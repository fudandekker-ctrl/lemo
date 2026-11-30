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
#include "lemo/catalyst/expressions/attribute_set.hpp"
namespace lemo::catalyst {
class BaseGroupingSets : public UnevaluableExpression<Expression> {
public:
    using Groups = std::vector<Children>;
    using Indexes = std::vector<std::vector<int32_t>>;
    virtual Groups grouping_sets() const = 0;
    virtual Groups selected_group_by_exprs() const = 0;
    Children group_by_exprs() const;
    bool resolved() const final { return false; }
    duckdb::LogicalType data_type() const final { throw std::logic_error("grouping sets must be replaced during analysis: dataType"); }
    bool nullable() const final { return true; }
    static Groups rollup_exprs(const Groups &);
    static Groups cube_exprs(const Groups &);
    static Indexes compute_grouping_set_indexes(const Groups &);
    static Children distinct_group_by_exprs(const Children &);
protected:
    BaseGroupingSets(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept : UnevaluableExpression(access, std::move(origin)) {}
    static Children flatten(const Groups &);
    static Groups select_groups(const Indexes &, const Children &);
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::GROUPING_ANALYTICS}; }
};
class Cube final : public BaseGroupingSets {
public:
private:
    using Fields = PlanningFields<Indexes, std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Cube>;
    static Prepared prepare(PlanningOwnerAccess &, Indexes, Children);
    static Prepared prepare(PlanningOwnerAccess &access, const Groups &groups) { return prepare(access, compute_grouping_set_indexes(groups), flatten(groups)); }
public:
    Cube(PlanningOwnerAccess &access, GCArgs &&args) noexcept : BaseGroupingSets(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<1>()); }
    const Indexes &grouping_set_indexes() const { return fields_.get<0>(); }
    Groups grouping_sets() const override { return select_groups(grouping_set_indexes(), Children(children().begin(), children().end())); }
    void Trace(cppgc::Visitor *v) const override { BaseGroupingSets::Trace(v); fields_.Trace(v); }
    Groups selected_group_by_exprs() const override { return cube_exprs(grouping_sets()); }
    std::string node_name() const override { return "Cube"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children children) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<Cube>::make(access, grouping_set_indexes(), std::move(children)); }
private: const Fields fields_;
};
class Rollup final : public BaseGroupingSets {
public:
private:
    using Fields = PlanningFields<Indexes, std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Rollup>;
    static Prepared prepare(PlanningOwnerAccess &, Indexes, Children);
    static Prepared prepare(PlanningOwnerAccess &access, const Groups &groups) { return prepare(access, compute_grouping_set_indexes(groups), flatten(groups)); }
public:
    Rollup(PlanningOwnerAccess &access, GCArgs &&args) noexcept : BaseGroupingSets(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<1>()); }
    const Indexes &grouping_set_indexes() const { return fields_.get<0>(); }
    Groups grouping_sets() const override { return select_groups(grouping_set_indexes(), Children(children().begin(), children().end())); }
    void Trace(cppgc::Visitor *v) const override { BaseGroupingSets::Trace(v); fields_.Trace(v); }
    Groups selected_group_by_exprs() const override { return rollup_exprs(grouping_sets()); }
    std::string node_name() const override { return "Rollup"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children children) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<Rollup>::make(access, grouping_set_indexes(), std::move(children)); }
private: const Fields fields_;
};
class GroupingSets final : public BaseGroupingSets {
public:
private:
    using Fields = PlanningFields<Indexes, std::vector<cppgc::Member<const Expression>>, std::vector<cppgc::Member<const Expression>>,
        bool, std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<GroupingSets>;
    static Prepared prepare(PlanningOwnerAccess &, Indexes, Children, Children = {}, bool = false);
    static Prepared prepare(PlanningOwnerAccess &access, const Groups &groups, Children user = {}, bool legacy = false) {
        return prepare(access, compute_grouping_set_indexes(groups), flatten(groups), std::move(user), legacy);
    }
public:
    GroupingSets(PlanningOwnerAccess &access, GCArgs &&args) noexcept : BaseGroupingSets(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<4>()); }
    const Indexes &grouping_set_indexes() const { return fields_.get<0>(); }
    PlanningChildrenView<const Expression> flat_grouping_sets() const { return member_view(fields_.get<1>()); }
    PlanningChildrenView<const Expression> user_given_group_by_exprs() const { return member_view(fields_.get<2>()); }
    bool legacy_appended_user_group_by() const { return fields_.get<3>(); }
    Groups grouping_sets() const override { auto flat = flat_grouping_sets(); return select_groups(grouping_set_indexes(), Children(flat.begin(), flat.end())); }
    void Trace(cppgc::Visitor *v) const override { BaseGroupingSets::Trace(v); fields_.Trace(v); }
    Groups selected_group_by_exprs() const override { return grouping_sets(); }
    std::string node_name() const override { return "GroupingSets"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
private:
    const Fields fields_;
};
class Grouping final : public UnevaluableExpression<UnaryExpression> {
public:
private:
    using Cache = PlanningFields<std::optional<AttributeSetStored>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Cache cache; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Grouping>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {{std::move(origin), std::move(children), Cache(std::make_tuple(std::optional<AttributeSetStored>{}))}};
    }
public:
    Grouping(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnevaluableExpression(access, std::move(args.origin), std::move(args.children)), cache_(std::move(args.cache)) {}
    void Trace(cppgc::Visitor *v) const override { UnevaluableExpression::Trace(v); cache_.Trace(v); }
    AttributeSet references() const override;
    // DuckDB 2.0.0 SelectBinder::BindGroupingFunction returns BIGINT.
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BIGINT; }
    bool nullable() const override { return false; }
    std::string node_name() const override { return "Grouping"; }
    std::string arg_string(int32_t n) const override { return child()->simple_string(n); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<Grouping>::make(access, children.at(0)); }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::GROUPING_ANALYTICS}; }
private:
    mutable std::once_flag references_once_;
    mutable Cache cache_;
};
class GroupingID final : public UnevaluableExpression<Expression> {
public:
private:
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>, bool, std::optional<AttributeSetStored>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<GroupingID>;
    static Prepared prepare(PlanningOwnerAccess &, Children, bool = false);
public:
    GroupingID(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnevaluableExpression(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    PlanningChildrenView<const Expression> group_by_exprs() const { return children(); }
    bool legacy_integer_grouping_id() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *v) const override { UnevaluableExpression::Trace(v); fields_.Trace(v); }
    static duckdb::LogicalType grouping_id_type(bool legacy_integer_grouping_id = false) {
        return legacy_integer_grouping_id ? duckdb::LogicalType::INTEGER : duckdb::LogicalType::BIGINT;
    }
    duckdb::LogicalType data_type() const override { return grouping_id_type(legacy_integer_grouping_id()); }
    AttributeSet references() const override;
    bool nullable() const override { return false; }
    std::string node_name() const override { return "GroupingID"; }
    std::string pretty_name() const override { return "grouping_id"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &e) const override { return legacy_integer_grouping_id() == static_cast<const GroupingID &>(e).legacy_integer_grouping_id(); }
    size_t parameter_hash() const override { return size_t(legacy_integer_grouping_id()); }
    Ptr copy_with_children(Children children) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<GroupingID>::make(access, std::move(children), legacy_integer_grouping_id()); }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::GROUPING_ANALYTICS}; }
private:
    mutable Fields fields_;
    mutable std::once_flag references_once_;
};
class GroupingAnalytics {
public:
    struct Result { BaseGroupingSets::Groups selected_group_by_exprs; Expression::Children group_by_exprs; };
    static std::optional<Result> unapply(const Expression::Children &);
};
} // namespace lemo::catalyst
