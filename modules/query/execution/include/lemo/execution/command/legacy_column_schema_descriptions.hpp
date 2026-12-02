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
#include "lemo/catalyst/plans/query_plan.hpp"
#include "lemo/execution/command/table_descriptions.hpp"
namespace lemo::execution::command {
namespace column_schema_detail {
inline std::string field_json(const catalyst::StructField &field) {
    return "{\"name\":" + catalyst::AnyTreeNode::quote_json(field.name) + ",\"dataType\":" + catalyst::AnyTreeNode::quote_json(field.data_type.ToString()) +
        ",\"nullable\":" + (field.nullable ? "true" : "false") + ",\"metadata\":{}}";
}
inline std::string schema_json(const catalyst::PlanSchema &schema) {
    std::string text = "[";
    for (const auto &field : schema.fields) { if (text.size() > 1) text += ','; text += field_json(field); }
    return text + ']';
}
}
class AlterTableAddColumnsCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<table_description_detail::IdentifierFields, catalyst::QualifiedNative<catalyst::PlanSchema>> fields; };
    friend struct catalyst::NodeFactory<AlterTableAddColumnsCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier table, std::vector<catalyst::StructField> cols_to_add) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {table_description_detail::store_identifier(std::move(table)), catalyst::qualify_native(catalyst::PlanSchema{std::move(cols_to_add)})}};
    }
public:
    AlterTableAddColumnsCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier table() const { return table_description_detail::identifier(fields_.get<0>()); }
    const std::vector<catalyst::StructField> &cols_to_add() const { return fields_.get<1>().get().fields; }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("AlterTableAddColumnsCommand LP has no enabled schema change consumer"); }
    std::string node_name() const override { return "AlterTableAddColumnsCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table_description_detail::json(fields_.get<0>()) + ',' + column_schema_detail::schema_json(fields_.get<1>().get()); }
    JsonFields json_fields() const override { return {{"table", table_description_detail::json(fields_.get<0>())}, {"colsToAdd", column_schema_detail::schema_json(fields_.get<1>().get())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("AlterTableAddColumnsCommand is a leaf");
        auto access = CurrentAccess::get(); return catalyst::NodeFactory<AlterTableAddColumnsCommand>::make(access, table(), cols_to_add());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AlterTableAddColumnsCommand has no Product expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const AlterTableAddColumnsCommand &>(plan);
        return fields_.get<0>() == other.fields_.get<0>() && cols_to_add() == other.cols_to_add();
    }
    size_t parameter_hash() const override {
        size_t hash = std::hash<std::string>{}(table_description_detail::json(fields_.get<0>()));
        for (const auto &field : cols_to_add()) hash = hash * 31 + field.hash_code();
        return hash;
    }
private:
    catalyst::PlanningFields<table_description_detail::IdentifierFields, catalyst::QualifiedNative<catalyst::PlanSchema>> fields_;
};
class AlterTableChangeColumnCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<table_description_detail::IdentifierFields, std::string, catalyst::QualifiedNative<catalyst::StructField>> fields; };
    friend struct catalyst::NodeFactory<AlterTableChangeColumnCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier table_name, std::string column_name, catalyst::StructField new_column) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {table_description_detail::store_identifier(std::move(table_name)), std::move(column_name), catalyst::qualify_native(std::move(new_column))}};
    }
public:
    AlterTableChangeColumnCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier table_name() const { return table_description_detail::identifier(fields_.get<0>()); }
    const std::string &column_name() const { return fields_.get<1>(); }
    const catalyst::StructField &new_column() const { return fields_.get<2>().get(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("AlterTableChangeColumnCommand LP has no enabled schema change consumer"); }
    std::string node_name() const override { return "AlterTableChangeColumnCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table_description_detail::json(fields_.get<0>()) + ',' + quote_json(column_name()) + ',' + column_schema_detail::field_json(new_column()); }
    JsonFields json_fields() const override { return {{"tableName", table_description_detail::json(fields_.get<0>())}, {"columnName", quote_json(column_name())}, {"newColumn", column_schema_detail::field_json(new_column())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("AlterTableChangeColumnCommand is a leaf");
        auto access = CurrentAccess::get(); return catalyst::NodeFactory<AlterTableChangeColumnCommand>::make(access, table_name(), column_name(), new_column());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AlterTableChangeColumnCommand has no Product expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const AlterTableChangeColumnCommand &>(plan);
        return fields_.get<0>() == other.fields_.get<0>() && new_column() == other.new_column() && column_name() == other.column_name();
    }
    size_t parameter_hash() const override {
        size_t hash = std::hash<std::string>{}(table_description_detail::json(fields_.get<0>()));
        hash = hash * 31 + std::hash<std::string>{}(column_name());
        hash = hash * 31 + new_column().hash_code();
        return hash;
    }
private:
    catalyst::PlanningFields<table_description_detail::IdentifierFields, std::string, catalyst::QualifiedNative<catalyst::StructField>> fields_;
};
} // namespace lemo::execution::command
