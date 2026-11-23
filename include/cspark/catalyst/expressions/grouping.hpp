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
#include "cspark/catalyst/expressions/unevaluable.hpp"
#include "cspark/catalyst/expressions/attribute_set.hpp"
namespace cspark::catalyst {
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
    static Children flatten(const Groups &);
    static Groups select_groups(const Indexes &, const Children &);
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::GROUPING_ANALYTICS}; }
};
class Cube final : public BaseGroupingSets {
public:
    Cube(Indexes indexes, Children children);
    explicit Cube(const Groups &groups) : Cube(compute_grouping_set_indexes(groups), flatten(groups)) {}
    const Children &children() const override { return children_; }
    const Indexes &grouping_set_indexes() const { return indexes_; }
    Groups grouping_sets() const override { return select_groups(indexes_, children_); }
    Groups selected_group_by_exprs() const override { return cube_exprs(grouping_sets()); }
    std::string node_name() const override { return "Cube"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children children) const override { return std::make_shared<Cube>(indexes_, std::move(children)); }
private: const Indexes indexes_; const Children children_;
};
class Rollup final : public BaseGroupingSets {
public:
    Rollup(Indexes indexes, Children children);
    explicit Rollup(const Groups &groups) : Rollup(compute_grouping_set_indexes(groups), flatten(groups)) {}
    const Children &children() const override { return children_; }
    const Indexes &grouping_set_indexes() const { return indexes_; }
    Groups grouping_sets() const override { return select_groups(indexes_, children_); }
    Groups selected_group_by_exprs() const override { return rollup_exprs(grouping_sets()); }
    std::string node_name() const override { return "Rollup"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children children) const override { return std::make_shared<Rollup>(indexes_, std::move(children)); }
private: const Indexes indexes_; const Children children_;
};
class GroupingSets final : public BaseGroupingSets {
public:
    GroupingSets(Indexes indexes, Children flat, Children user_given = {}, bool legacy_appended_user_group_by = false);
    explicit GroupingSets(const Groups &groups, Children user_given = {}, bool legacy_appended_user_group_by = false)
        : GroupingSets(compute_grouping_set_indexes(groups), flatten(groups), std::move(user_given), legacy_appended_user_group_by) {}
    const Children &children() const override { return children_; }
    const Indexes &grouping_set_indexes() const { return indexes_; }
    const Children &flat_grouping_sets() const { return flat_; }
    const Children &user_given_group_by_exprs() const { return user_; }
    bool legacy_appended_user_group_by() const { return legacy_; }
    Groups grouping_sets() const override { return select_groups(indexes_, flat_); }
    Groups selected_group_by_exprs() const override { return grouping_sets(); }
    std::string node_name() const override { return "GroupingSets"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
private:
    const Indexes indexes_; const Children flat_, user_; const bool legacy_; const Children children_;
};
class Grouping final : public UnevaluableExpression<UnaryExpression> {
public:
    explicit Grouping(Ptr child) : UnevaluableExpression(std::move(child)) {}
    AttributeSet references() const override;
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::TINYINT; }
    bool nullable() const override { return false; }
    std::string node_name() const override { return "Grouping"; }
    std::string arg_string(size_t n) const override { return child()->simple_string(n); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<Grouping>(children.at(0)); }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::GROUPING_ANALYTICS}; }
private:
    mutable std::once_flag references_once_;
    mutable AttributeSet references_;
};
class GroupingID final : public UnevaluableExpression<Expression> {
public:
    explicit GroupingID(Children group_by_exprs, bool legacy_integer_grouping_id = false)
        : children_(std::move(group_by_exprs)), integer_(legacy_integer_grouping_id) {
        for (const auto &child : children_) if (!child) throw std::invalid_argument("null grouping_id argument");
    }
    const Children &children() const override { return children_; }
    const Children &group_by_exprs() const { return children_; }
    bool legacy_integer_grouping_id() const { return integer_; }
    static duckdb::LogicalType grouping_id_type(bool legacy_integer_grouping_id = false) {
        return legacy_integer_grouping_id ? duckdb::LogicalType::INTEGER : duckdb::LogicalType::BIGINT;
    }
    duckdb::LogicalType data_type() const override { return grouping_id_type(integer_); }
    AttributeSet references() const override;
    bool nullable() const override { return false; }
    std::string node_name() const override { return "GroupingID"; }
    std::string pretty_name() const override { return "grouping_id"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &e) const override { return integer_ == static_cast<const GroupingID &>(e).integer_; }
    size_t parameter_hash() const override { return size_t(integer_); }
    Ptr copy_with_children(Children children) const override { return std::make_shared<GroupingID>(std::move(children), integer_); }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::GROUPING_ANALYTICS}; }
private:
    const Children children_; const bool integer_;
    mutable std::once_flag references_once_;
    mutable AttributeSet references_;
};
class GroupingAnalytics {
public:
    struct Result { BaseGroupingSets::Groups selected_group_by_exprs; Expression::Children group_by_exprs; };
    static std::optional<Result> unapply(const Expression::Children &);
};
} // namespace cspark::catalyst
