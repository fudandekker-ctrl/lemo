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
#include "lemo/catalyst/plans/logical/v2_alter_table_commands.hpp"
#include "lemo/catalyst/analysis/field_name.hpp"
namespace lemo::catalyst {
namespace column_identity_detail {
inline TableChange::StringArray::Ptr names_array(PlanningOwnerAccess &access, const FieldName &column) {
    TableChange::StringArray::Values names;
    for (const auto &name : column.name()) names.emplace_back(name);
    return NodeFactory<TableChange::StringArray>::make(access, std::move(names));
}
}
class DropColumns final : public AlterTableCommand {
    using StoredColumns = std::vector<cppgc::Member<const FieldName>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<StoredColumns, bool> fields; };
    friend struct NodeFactory<DropColumns>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, std::vector<PlanningBorrow<const FieldName>> columns_to_drop, bool if_exists) {
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, {std::move(table)});
        StoredColumns columns;
        for (const auto &column : columns_to_drop) {
            if (!column) throw std::invalid_argument("DropColumns requires FieldName entries");
            columns.push_back(access.member(column));
        }
        return {std::move(origin), std::move(children), {std::move(columns), std::move(if_exists)}};
    }
public:
    DropColumns(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AlterTableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    std::vector<PlanningBorrow<const FieldName>> columns_to_drop() const { auto access = CurrentAccess::get(); return FieldRead<StoredColumns>::read(access, fields_.get<0>()); }
    const bool &if_exists() const { return fields_.get<1>(); }
    Changes changes() const override {
        auto access = CurrentAccess::get(); Changes result;
        for (const auto &column : columns_to_drop()) {
            if (!column->resolved()) throw std::invalid_argument("FieldName should be resolved before it's converted to TableChange.");
            result.push_back(TableChange::delete_column(access, column_identity_detail::names_array(access, *column), TableChangeBoolean::value_of(access, if_exists())));
        }
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { AlterTableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "DropColumns"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table()->as_code() + ',' + columns_code() + ',' + (if_exists() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"table", table()->to_json()}, {"columnsToDrop", columns_json()}, {"ifExists", (if_exists() ? "true" : "false")}}; }
protected:
    Expressions expression_arguments() const override { const auto columns = columns_to_drop(); return {columns.begin(), columns.end()}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get(); return NodeFactory<DropColumns>::make(access, children.at(0), columns_to_drop(), if_exists());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        auto access = CurrentAccess::get();
        if (expressions.size() != fields_.get<0>().size()) throw std::invalid_argument("DropColumns expression arity");
        std::vector<PlanningBorrow<const FieldName>> columns;
        for (const auto &expr : expressions) {
            const auto column = access.cast<const FieldName>(expr);
            if (!column) throw std::invalid_argument("DropColumns requires FieldName entries");
            columns.push_back(column);
        }
        return NodeFactory<DropColumns>::make(access, table(), std::move(columns), if_exists());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const DropColumns &>(plan);
        const auto own = expression_arguments(), theirs = other.expression_arguments();
        if (if_exists() != other.if_exists() || own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = std::hash<bool>{}(if_exists());
        for (const auto &expr : expression_arguments()) hash = hash * 31 + expr->hash_code();
        return hash;
    }
private:
    std::string columns_code() const {
        std::string text = "["; for (const auto &column : columns_to_drop()) { if (text.size() > 1) text += ','; text += column->as_code(); } return text + ']';
    }
    std::string columns_json() const {
        std::string text = "["; for (const auto &column : columns_to_drop()) { if (text.size() > 1) text += ','; text += column->to_json(); } return text + ']';
    }
    PlanningFields<StoredColumns, bool> fields_;
};
class RenameColumn final : public AlterTableCommand {
    using StoredColumns = cppgc::Member<const FieldName>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<StoredColumns, std::string> fields; };
    friend struct NodeFactory<RenameColumn>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, PlanningBorrow<const FieldName> column, std::string new_name) {
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, {std::move(table)});
        if (!column) throw std::invalid_argument("RenameColumn requires FieldName");
        return {std::move(origin), std::move(children), {access.member(column), std::move(new_name)}};
    }
public:
    RenameColumn(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AlterTableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const FieldName> column() const { return CurrentAccess::get().local(fields_.get<0>()); }
    const std::string &new_name() const { return fields_.get<1>(); }
    Changes changes() const override {
        if (!column()->resolved()) throw std::invalid_argument("FieldName should be resolved before it's converted to TableChange.");
        auto access = CurrentAccess::get();
        return {TableChange::rename_column(access, column_identity_detail::names_array(access, *column()), new_name())};
    }
    void Trace(cppgc::Visitor *visitor) const override { AlterTableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "RenameColumn"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table()->as_code() + ',' + columns_code() + ',' + quote_json(new_name()); }
    JsonFields json_fields() const override { return {{"table", table()->to_json()}, {"column", columns_json()}, {"newName", quote_json(new_name())}}; }
protected:
    Expressions expression_arguments() const override { return {column()}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get(); return NodeFactory<RenameColumn>::make(access, children.at(0), column(), new_name());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        auto access = CurrentAccess::get();
        if (expressions.size() != 1) throw std::invalid_argument("RenameColumn expression arity");
        const auto replacement = access.cast<const FieldName>(expressions[0]);
        if (!replacement) throw std::invalid_argument("RenameColumn requires FieldName");
        return NodeFactory<RenameColumn>::make(access, table(), replacement, new_name());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const RenameColumn &>(plan);
        const auto own = expression_arguments(), theirs = other.expression_arguments();
        if (new_name() != other.new_name() || own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = std::hash<std::string>{}(new_name());
        for (const auto &expr : expression_arguments()) hash = hash * 31 + expr->hash_code();
        return hash;
    }
private:
    std::string columns_code() const {
        return column()->as_code();
    }
    std::string columns_json() const {
        return column()->to_json();
    }
    PlanningFields<StoredColumns, std::string> fields_;
};
} // namespace lemo::catalyst
