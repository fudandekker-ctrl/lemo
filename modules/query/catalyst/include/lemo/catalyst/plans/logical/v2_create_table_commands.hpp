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
#include "lemo/catalyst/plans/logical/command.hpp"
#include "lemo/catalyst/plans/logical/column_definition.hpp"
#include "lemo/catalyst/plans/logical/table_specification.hpp"
#include "lemo/catalyst/plans/logical/v2_resolution_plans.hpp"
namespace lemo::catalyst {
// C++ self-type composition: concrete nodes retain their actual LogicalPlan
// command family and expose this source role without a second GC plan base.
class V2CreateTablePlan {
public:
    using Columns = std::vector<ColumnDefinition::Ptr>;
    using Transforms = std::vector<PlanningBorrow<const connector::Transform>>;
    virtual ~V2CreateTablePlan() = default;
    virtual LogicalPlan::Ptr name() const = 0;
    virtual Columns columns() const = 0;
    virtual Transforms partitioning() const = 0;
    virtual PlanSchema table_schema() const = 0;
    virtual LogicalPlan::Ptr with_partitioning(Transforms) const = 0;
    std::shared_ptr<const Identifier> table_name() const {
        const auto plan = name();
        if (!plan->resolved()) throw std::logic_error("V2CreateTablePlan table name must be resolved");
        const auto identifier = CurrentAccess::get().cast<const ResolvedIdentifier>(plan);
        if (!identifier) throw std::invalid_argument("V2CreateTablePlan name requires ResolvedIdentifier");
        return identifier->identifier();
    }
};
namespace v2_create_detail {
using SpecMembers = std::pair<cppgc::Member<const TableSpec>, cppgc::Member<const UnresolvedTableSpec>>;
inline SpecMembers store_spec(PlanningOwnerAccess &access, TableSpecification specification) {
    return std::visit([&](const auto &value) -> SpecMembers {
        if (!value) throw std::invalid_argument("V2 table definition requires TableSpecBase metadata");
        using T = std::decay_t<decltype(value)>;
        if constexpr (std::is_same_v<T, TableSpec::Ptr>) return {access.member(value), {}};
        else return {{}, access.member(value)};
    }, specification);
}
inline TableSpecification read_spec(PlanningOwnerAccess &access, const SpecMembers &specification) {
    if (const auto resolved = access.local(specification.first)) return TableSpecification{resolved};
    return TableSpecification{access.local(specification.second)};
}
inline bool same_spec(const TableSpecification &a, const TableSpecification &b) {
    if (a.index() != b.index()) return false;
    if (a.index() == 0) return std::get<0>(a)->equals(*std::get<0>(b));
    return std::get<1>(a)->fast_equals(*std::get<1>(b));
}
inline size_t spec_hash(const TableSpecification &specification) { return std::visit([](const auto &value) { return value->hash_code(); }, specification); }
inline std::string resolved_spec_json(const TableSpec &specification) {
    using namespace table_specification_detail;
    return "{\"properties\":" + properties_json(specification.properties()) + ",\"provider\":" + text(specification.provider()) + ",\"options\":" + properties_json(specification.options()) +
        ",\"location\":" + text(specification.location()) + ",\"comment\":" + text(specification.comment()) + ",\"collation\":" + text(specification.collation()) +
        ",\"serde\":" + serde_json(specification.serde()) + ",\"external\":" + (specification.external() ? "true" : "false") + '}';
}
inline std::string spec_code(const TableSpecification &specification, bool code) {
    if (specification.index() == 0) return resolved_spec_json(*std::get<0>(specification));
    const auto value = std::get<1>(specification); return code ? value->as_code() : value->to_json();
}
}
class CreateTable final : public UnaryCommand, public V2CreateTablePlan {
    using StoredColumns = std::vector<cppgc::Member<const ColumnDefinition>>;
    using StoredTransforms = std::vector<cppgc::Member<const connector::Transform>>;
    using Fields = PlanningFields<StoredColumns, StoredTransforms, v2_create_detail::SpecMembers, bool, std::optional<QualifiedNative<PlanSchema>>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<CreateTable>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr name, Columns columns, Transforms partitioning, TableSpecification specification, bool ignore_if_exists) {
        auto origin = capture_origin(); auto children = UnaryLike<Command>::prepare_children(access, {std::move(name)});
        StoredColumns stored_columns; StoredTransforms stored_transforms;
        for (const auto &column : columns) {
            if (!column) throw std::invalid_argument("CreateTable requires ColumnDefinition entries");
            stored_columns.push_back(access.member(column));
        }
        for (const auto &transform : partitioning) {
            if (!transform) throw std::invalid_argument("CreateTable requires partition Transform entries");
            stored_transforms.push_back(access.member(transform));
        }
        return {std::move(origin), std::move(children), Fields(std::make_tuple(std::move(stored_columns), std::move(stored_transforms), v2_create_detail::store_spec(access, std::move(specification)), ignore_if_exists, std::optional<QualifiedNative<PlanSchema>>{}))};
    }
public:
    CreateTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr name() const override { return child(); }
    Columns columns() const override { auto access = CurrentAccess::get(); return FieldRead<StoredColumns>::read(access, fields_.get<0>()); }
    Transforms partitioning() const override { auto access = CurrentAccess::get(); return FieldRead<StoredTransforms>::read(access, fields_.get<1>()); }
    TableSpecification table_spec() const { auto access = CurrentAccess::get(); return v2_create_detail::read_spec(access, fields_.get<2>()); }
    bool ignore_if_exists() const { return fields_.get<3>(); }
    PlanSchema table_schema() const override {
        auto &cached = fields_.get<4>();
        if (!cached) {
            PlanSchema schema;
            for (const auto &column : columns()) schema.fields.push_back(column->to_v1_column());
            cached.emplace(qualify_native(std::move(schema)));
        }
        return cached->get();
    }
    Ptr with_partitioning(Transforms rewritten) const override {
        auto access = CurrentAccess::get(); return NodeFactory<CreateTable>::make(access, name(), columns(), std::move(rewritten), table_spec(), ignore_if_exists());
    }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "CreateTable"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return name()->as_code() + ',' + columns_text(true) + ',' + transforms_text() + ',' + v2_create_detail::spec_code(table_spec(), true) + ',' + (ignore_if_exists() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"name", name()->to_json()}, {"columns", columns_text(false)}, {"partitioning", transforms_text()}, {"tableSpec", v2_create_detail::spec_code(table_spec(), false)}, {"ignoreIfExists", ignore_if_exists() ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override {
        const auto values = columns(); Expressions expressions(values.begin(), values.end());
        const auto specification = table_spec(); if (specification.index() == 1) expressions.push_back(std::get<1>(specification));
        return expressions;
    }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get(); return NodeFactory<CreateTable>::make(access, children.at(0), columns(), partitioning(), table_spec(), ignore_if_exists());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        const auto specification = table_spec();
        if (expressions.size() != fields_.get<0>().size() + (specification.index() == 1 ? 1 : 0)) throw std::invalid_argument("CreateTable expression arity");
        auto access = CurrentAccess::get(); Columns columns;
        for (size_t i = 0; i < fields_.get<0>().size(); ++i) {
            const auto column = access.cast<const ColumnDefinition>(expressions[i]);
            if (!column) throw std::invalid_argument("CreateTable requires ColumnDefinition entries");
            columns.push_back(column);
        }
        auto replaced_specification = specification;
        if (specification.index() == 1) {
            const auto replacement = access.cast<const UnresolvedTableSpec>(expressions.back());
            if (!replacement) throw std::invalid_argument("CreateTable expression tableSpec requires UnresolvedTableSpec");
            replaced_specification = replacement;
        }
        return NodeFactory<CreateTable>::make(access, name(), std::move(columns), partitioning(), std::move(replaced_specification), ignore_if_exists());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const CreateTable &>(plan); const auto a = columns(), b = other.columns(); const auto x = partitioning(), y = other.partitioning();
        if (ignore_if_exists() != other.ignore_if_exists() || a.size() != b.size() || x.size() != y.size() || !v2_create_detail::same_spec(table_spec(), other.table_spec())) return false;
        for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
        for (size_t i = 0; i < x.size(); ++i) if (!x[i]->equals(*y[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = v2_create_detail::spec_hash(table_spec()) * 31 + size_t(ignore_if_exists());
        for (const auto &column : columns()) hash = hash * 31 + column->hash_code();
        for (const auto &transform : partitioning()) hash = hash * 31 + transform->hash_code();
        return hash;
    }
private:
    std::string columns_text(bool code) const {
        std::string text = "["; for (const auto &column : columns()) { if (text.size() > 1) text += ','; text += code ? column->as_code() : column->to_json(); } return text + ']';
    }
    std::string transforms_text() const {
        std::string text = "["; for (const auto &transform : partitioning()) { if (text.size() > 1) text += ','; text += quote_json(transform->describe()); } return text + ']';
    }
    mutable Fields fields_;
};
class ReplaceTable final : public UnaryCommand, public V2CreateTablePlan {
    using StoredColumns = std::vector<cppgc::Member<const ColumnDefinition>>;
    using StoredTransforms = std::vector<cppgc::Member<const connector::Transform>>;
    using Fields = PlanningFields<StoredColumns, StoredTransforms, v2_create_detail::SpecMembers, bool, std::optional<QualifiedNative<PlanSchema>>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<ReplaceTable>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr name, Columns columns, Transforms partitioning, TableSpecification specification, bool or_create) {
        auto origin = capture_origin(); auto children = UnaryLike<Command>::prepare_children(access, {std::move(name)});
        StoredColumns stored_columns; StoredTransforms stored_transforms;
        for (const auto &column : columns) {
            if (!column) throw std::invalid_argument("ReplaceTable requires ColumnDefinition entries");
            stored_columns.push_back(access.member(column));
        }
        for (const auto &transform : partitioning) {
            if (!transform) throw std::invalid_argument("ReplaceTable requires partition Transform entries");
            stored_transforms.push_back(access.member(transform));
        }
        return {std::move(origin), std::move(children), Fields(std::make_tuple(std::move(stored_columns), std::move(stored_transforms), v2_create_detail::store_spec(access, std::move(specification)), or_create, std::optional<QualifiedNative<PlanSchema>>{}))};
    }
public:
    ReplaceTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr name() const override { return child(); }
    Columns columns() const override { auto access = CurrentAccess::get(); return FieldRead<StoredColumns>::read(access, fields_.get<0>()); }
    Transforms partitioning() const override { auto access = CurrentAccess::get(); return FieldRead<StoredTransforms>::read(access, fields_.get<1>()); }
    TableSpecification table_spec() const { auto access = CurrentAccess::get(); return v2_create_detail::read_spec(access, fields_.get<2>()); }
    bool or_create() const { return fields_.get<3>(); }
    PlanSchema table_schema() const override {
        auto &cached = fields_.get<4>();
        if (!cached) {
            PlanSchema schema;
            for (const auto &column : columns()) schema.fields.push_back(column->to_v1_column());
            cached.emplace(qualify_native(std::move(schema)));
        }
        return cached->get();
    }
    Ptr with_partitioning(Transforms rewritten) const override {
        auto access = CurrentAccess::get(); return NodeFactory<ReplaceTable>::make(access, name(), columns(), std::move(rewritten), table_spec(), or_create());
    }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ReplaceTable"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return name()->as_code() + ',' + columns_text(true) + ',' + transforms_text() + ',' + v2_create_detail::spec_code(table_spec(), true) + ',' + (or_create() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"name", name()->to_json()}, {"columns", columns_text(false)}, {"partitioning", transforms_text()}, {"tableSpec", v2_create_detail::spec_code(table_spec(), false)}, {"orCreate", or_create() ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override {
        const auto values = columns(); Expressions expressions(values.begin(), values.end());
        const auto specification = table_spec(); if (specification.index() == 1) expressions.push_back(std::get<1>(specification));
        return expressions;
    }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get(); return NodeFactory<ReplaceTable>::make(access, children.at(0), columns(), partitioning(), table_spec(), or_create());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        const auto specification = table_spec();
        if (expressions.size() != fields_.get<0>().size() + (specification.index() == 1 ? 1 : 0)) throw std::invalid_argument("ReplaceTable expression arity");
        auto access = CurrentAccess::get(); Columns columns;
        for (size_t i = 0; i < fields_.get<0>().size(); ++i) {
            const auto column = access.cast<const ColumnDefinition>(expressions[i]);
            if (!column) throw std::invalid_argument("ReplaceTable requires ColumnDefinition entries");
            columns.push_back(column);
        }
        auto replaced_specification = specification;
        if (specification.index() == 1) {
            const auto replacement = access.cast<const UnresolvedTableSpec>(expressions.back());
            if (!replacement) throw std::invalid_argument("ReplaceTable expression tableSpec requires UnresolvedTableSpec");
            replaced_specification = replacement;
        }
        return NodeFactory<ReplaceTable>::make(access, name(), std::move(columns), partitioning(), std::move(replaced_specification), or_create());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const ReplaceTable &>(plan); const auto a = columns(), b = other.columns(); const auto x = partitioning(), y = other.partitioning();
        if (or_create() != other.or_create() || a.size() != b.size() || x.size() != y.size() || !v2_create_detail::same_spec(table_spec(), other.table_spec())) return false;
        for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
        for (size_t i = 0; i < x.size(); ++i) if (!x[i]->equals(*y[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = v2_create_detail::spec_hash(table_spec()) * 31 + size_t(or_create());
        for (const auto &column : columns()) hash = hash * 31 + column->hash_code();
        for (const auto &transform : partitioning()) hash = hash * 31 + transform->hash_code();
        return hash;
    }
private:
    std::string columns_text(bool code) const {
        std::string text = "["; for (const auto &column : columns()) { if (text.size() > 1) text += ','; text += code ? column->as_code() : column->to_json(); } return text + ']';
    }
    std::string transforms_text() const {
        std::string text = "["; for (const auto &transform : partitioning()) { if (text.size() > 1) text += ','; text += quote_json(transform->describe()); } return text + ']';
    }
    mutable Fields fields_;
};
} // namespace lemo::catalyst
