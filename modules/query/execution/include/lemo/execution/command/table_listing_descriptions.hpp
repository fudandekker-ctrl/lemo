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
#include "lemo/execution/command/table_descriptions.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
namespace lemo::execution::command {
class DescribeColumnCommand final : public LeafRunnableCommand {
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<table_description_detail::IdentifierFields, std::vector<std::string>, bool, StoredOutput> fields; };
    friend struct catalyst::NodeFactory<DescribeColumnCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier table, std::vector<std::string> col_name_parts, bool is_extended, Attributes output) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        StoredOutput stored_output;
        for (const auto &attr : output) {
            if (!attr) throw std::invalid_argument("DescribeColumnCommand requires output Attribute");
            stored_output.push_back(access.member(attr));
        }
        return {std::move(origin), std::move(children), {table_description_detail::store_identifier(std::move(table)), std::move(col_name_parts), std::move(is_extended), std::move(stored_output)}};
    }
public:
    DescribeColumnCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier table() const { return table_description_detail::identifier(fields_.get<0>()); }
    const std::vector<std::string> &col_name_parts() const { return fields_.get<1>(); }
    const bool &is_extended() const { return fields_.get<2>(); }
    Attributes output() const override { auto access = CurrentAccess::get(); return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<3>()); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("DescribeColumnCommand LP has no enabled table listing consumer"); }
    std::string node_name() const override { return "DescribeColumnCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table_description_detail::json(fields_.get<0>()) + ',' + table_description_detail::json(fields_.get<1>()) + ',' + table_description_detail::json(fields_.get<2>()) + ',' + output_json(); }
    JsonFields json_fields() const override { return {{"table", table_description_detail::json(fields_.get<0>())}, {"colNameParts", table_description_detail::json(fields_.get<1>())}, {"isExtended", table_description_detail::json(fields_.get<2>())}, {"output", output_json()}}; }
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("DescribeColumnCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<DescribeColumnCommand>::make(access, table(), col_name_parts(), is_extended(), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != fields_.get<3>().size()) throw std::invalid_argument("DescribeColumnCommand output arity");
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (const auto &expr : expressions) {
            const auto attr = access.cast<const catalyst::Attribute>(expr);
            if (!attr) throw std::invalid_argument("DescribeColumnCommand output requires Attribute");
            attrs.push_back(attr);
        }
        return catalyst::NodeFactory<DescribeColumnCommand>::make(access, table(), col_name_parts(), is_extended(), std::move(attrs));
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const DescribeColumnCommand &>(plan);
        if (fields_.get<0>() != other.fields_.get<0>() || fields_.get<1>() != other.fields_.get<1>() || fields_.get<2>() != other.fields_.get<2>()) return false;
        const auto own = output(), theirs = other.output();
        if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(std::hash<std::string>{}(table_description_detail::json(fields_.get<0>())));
        add(std::hash<std::string>{}(table_description_detail::json(fields_.get<1>())));
        add(std::hash<std::string>{}(table_description_detail::json(fields_.get<2>())));
        for (const auto &attr : output()) add(attr->hash_code());
        return hash;
    }
private:
    std::string output_json() const {
        std::string text = "[";
        for (const auto &attr : output()) { if (text.size() > 1) text += ','; text += attr->to_json(); }
        return text + ']';
    }
    catalyst::PlanningFields<table_description_detail::IdentifierFields, std::vector<std::string>, bool, StoredOutput> fields_;
};
class ShowTablesCommand final : public LeafRunnableCommand {
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::optional<std::string>, std::optional<std::string>, StoredOutput, bool, std::optional<std::map<std::string, std::string>>> fields; };
    friend struct catalyst::NodeFactory<ShowTablesCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::optional<std::string> database_name, std::optional<std::string> table_identifier_pattern, Attributes output, bool is_extended = false, std::optional<std::map<std::string, std::string>> partition_spec = {}) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        StoredOutput stored_output;
        for (const auto &attr : output) {
            if (!attr) throw std::invalid_argument("ShowTablesCommand requires output Attribute");
            stored_output.push_back(access.member(attr));
        }
        return {std::move(origin), std::move(children), {std::move(database_name), std::move(table_identifier_pattern), std::move(stored_output), std::move(is_extended), std::move(partition_spec)}};
    }
public:
    ShowTablesCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::optional<std::string> &database_name() const { return fields_.get<0>(); }
    const std::optional<std::string> &table_identifier_pattern() const { return fields_.get<1>(); }
    Attributes output() const override { auto access = CurrentAccess::get(); return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<2>()); }
    const bool &is_extended() const { return fields_.get<3>(); }
    const std::optional<std::map<std::string, std::string>> &partition_spec() const { return fields_.get<4>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("ShowTablesCommand LP has no enabled table listing consumer"); }
    std::string node_name() const override { return "ShowTablesCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table_description_detail::json(fields_.get<0>()) + ',' + table_description_detail::json(fields_.get<1>()) + ',' + output_json() + ',' + table_description_detail::json(fields_.get<3>()) + ',' + table_description_detail::json(fields_.get<4>()); }
    JsonFields json_fields() const override { return {{"databaseName", table_description_detail::json(fields_.get<0>())}, {"tableIdentifierPattern", table_description_detail::json(fields_.get<1>())}, {"output", output_json()}, {"isExtended", table_description_detail::json(fields_.get<3>())}, {"partitionSpec", table_description_detail::json(fields_.get<4>())}}; }
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ShowTablesCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<ShowTablesCommand>::make(access, database_name(), table_identifier_pattern(), output(), is_extended(), partition_spec());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != fields_.get<2>().size()) throw std::invalid_argument("ShowTablesCommand output arity");
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (const auto &expr : expressions) {
            const auto attr = access.cast<const catalyst::Attribute>(expr);
            if (!attr) throw std::invalid_argument("ShowTablesCommand output requires Attribute");
            attrs.push_back(attr);
        }
        return catalyst::NodeFactory<ShowTablesCommand>::make(access, database_name(), table_identifier_pattern(), std::move(attrs), is_extended(), partition_spec());
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const ShowTablesCommand &>(plan);
        if (fields_.get<0>() != other.fields_.get<0>() || fields_.get<1>() != other.fields_.get<1>() || fields_.get<3>() != other.fields_.get<3>() || fields_.get<4>() != other.fields_.get<4>()) return false;
        const auto own = output(), theirs = other.output();
        if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(std::hash<std::string>{}(table_description_detail::json(fields_.get<0>())));
        add(std::hash<std::string>{}(table_description_detail::json(fields_.get<1>())));
        for (const auto &attr : output()) add(attr->hash_code());
        add(std::hash<std::string>{}(table_description_detail::json(fields_.get<3>())));
        add(std::hash<std::string>{}(table_description_detail::json(fields_.get<4>())));
        return hash;
    }
private:
    std::string output_json() const {
        std::string text = "[";
        for (const auto &attr : output()) { if (text.size() > 1) text += ','; text += attr->to_json(); }
        return text + ']';
    }
    catalyst::PlanningFields<std::optional<std::string>, std::optional<std::string>, StoredOutput, bool, std::optional<std::map<std::string, std::string>>> fields_;
};
class ShowTablePropertiesCommand final : public LeafRunnableCommand {
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<table_description_detail::IdentifierFields, std::optional<std::string>, StoredOutput> fields; };
    friend struct catalyst::NodeFactory<ShowTablePropertiesCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier table, std::optional<std::string> property_key, Attributes output) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        StoredOutput stored_output;
        for (const auto &attr : output) {
            if (!attr) throw std::invalid_argument("ShowTablePropertiesCommand requires output Attribute");
            stored_output.push_back(access.member(attr));
        }
        return {std::move(origin), std::move(children), {table_description_detail::store_identifier(std::move(table)), std::move(property_key), std::move(stored_output)}};
    }
public:
    ShowTablePropertiesCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier table() const { return table_description_detail::identifier(fields_.get<0>()); }
    const std::optional<std::string> &property_key() const { return fields_.get<1>(); }
    Attributes output() const override { auto access = CurrentAccess::get(); return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<2>()); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("ShowTablePropertiesCommand LP has no enabled table listing consumer"); }
    std::string node_name() const override { return "ShowTablePropertiesCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table_description_detail::json(fields_.get<0>()) + ',' + table_description_detail::json(fields_.get<1>()) + ',' + output_json(); }
    JsonFields json_fields() const override { return {{"table", table_description_detail::json(fields_.get<0>())}, {"propertyKey", table_description_detail::json(fields_.get<1>())}, {"output", output_json()}}; }
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ShowTablePropertiesCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<ShowTablePropertiesCommand>::make(access, table(), property_key(), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != fields_.get<2>().size()) throw std::invalid_argument("ShowTablePropertiesCommand output arity");
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (const auto &expr : expressions) {
            const auto attr = access.cast<const catalyst::Attribute>(expr);
            if (!attr) throw std::invalid_argument("ShowTablePropertiesCommand output requires Attribute");
            attrs.push_back(attr);
        }
        return catalyst::NodeFactory<ShowTablePropertiesCommand>::make(access, table(), property_key(), std::move(attrs));
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const ShowTablePropertiesCommand &>(plan);
        if (fields_.get<0>() != other.fields_.get<0>() || fields_.get<1>() != other.fields_.get<1>()) return false;
        const auto own = output(), theirs = other.output();
        if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(std::hash<std::string>{}(table_description_detail::json(fields_.get<0>())));
        add(std::hash<std::string>{}(table_description_detail::json(fields_.get<1>())));
        for (const auto &attr : output()) add(attr->hash_code());
        return hash;
    }
private:
    std::string output_json() const {
        std::string text = "[";
        for (const auto &attr : output()) { if (text.size() > 1) text += ','; text += attr->to_json(); }
        return text + ']';
    }
    catalyst::PlanningFields<table_description_detail::IdentifierFields, std::optional<std::string>, StoredOutput> fields_;
};
class ShowColumnsCommand final : public LeafRunnableCommand {
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::optional<std::string>, table_description_detail::IdentifierFields, StoredOutput> fields; };
    friend struct catalyst::NodeFactory<ShowColumnsCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::optional<std::string> database_name, catalyst::TableIdentifier table_name, Attributes output) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        StoredOutput stored_output;
        for (const auto &attr : output) {
            if (!attr) throw std::invalid_argument("ShowColumnsCommand requires output Attribute");
            stored_output.push_back(access.member(attr));
        }
        return {std::move(origin), std::move(children), {std::move(database_name), table_description_detail::store_identifier(std::move(table_name)), std::move(stored_output)}};
    }
public:
    ShowColumnsCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::optional<std::string> &database_name() const { return fields_.get<0>(); }
    catalyst::TableIdentifier table_name() const { return table_description_detail::identifier(fields_.get<1>()); }
    Attributes output() const override { auto access = CurrentAccess::get(); return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<2>()); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("ShowColumnsCommand LP has no enabled table listing consumer"); }
    std::string node_name() const override { return "ShowColumnsCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table_description_detail::json(fields_.get<0>()) + ',' + table_description_detail::json(fields_.get<1>()) + ',' + output_json(); }
    JsonFields json_fields() const override { return {{"databaseName", table_description_detail::json(fields_.get<0>())}, {"tableName", table_description_detail::json(fields_.get<1>())}, {"output", output_json()}}; }
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ShowColumnsCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<ShowColumnsCommand>::make(access, database_name(), table_name(), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != fields_.get<2>().size()) throw std::invalid_argument("ShowColumnsCommand output arity");
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (const auto &expr : expressions) {
            const auto attr = access.cast<const catalyst::Attribute>(expr);
            if (!attr) throw std::invalid_argument("ShowColumnsCommand output requires Attribute");
            attrs.push_back(attr);
        }
        return catalyst::NodeFactory<ShowColumnsCommand>::make(access, database_name(), table_name(), std::move(attrs));
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const ShowColumnsCommand &>(plan);
        if (fields_.get<0>() != other.fields_.get<0>() || fields_.get<1>() != other.fields_.get<1>()) return false;
        const auto own = output(), theirs = other.output();
        if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(std::hash<std::string>{}(table_description_detail::json(fields_.get<0>())));
        add(std::hash<std::string>{}(table_description_detail::json(fields_.get<1>())));
        for (const auto &attr : output()) add(attr->hash_code());
        return hash;
    }
private:
    std::string output_json() const {
        std::string text = "[";
        for (const auto &attr : output()) { if (text.size() > 1) text += ','; text += attr->to_json(); }
        return text + ']';
    }
    catalyst::PlanningFields<std::optional<std::string>, table_description_detail::IdentifierFields, StoredOutput> fields_;
};
class ShowPartitionsCommand final : public LeafRunnableCommand {
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<table_description_detail::IdentifierFields, StoredOutput, std::optional<std::map<std::string, std::string>>> fields; };
    friend struct catalyst::NodeFactory<ShowPartitionsCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier table_name, Attributes output, std::optional<std::map<std::string, std::string>> spec) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        StoredOutput stored_output;
        for (const auto &attr : output) {
            if (!attr) throw std::invalid_argument("ShowPartitionsCommand requires output Attribute");
            stored_output.push_back(access.member(attr));
        }
        return {std::move(origin), std::move(children), {table_description_detail::store_identifier(std::move(table_name)), std::move(stored_output), std::move(spec)}};
    }
public:
    ShowPartitionsCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier table_name() const { return table_description_detail::identifier(fields_.get<0>()); }
    Attributes output() const override { auto access = CurrentAccess::get(); return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<1>()); }
    const std::optional<std::map<std::string, std::string>> &spec() const { return fields_.get<2>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("ShowPartitionsCommand LP has no enabled table listing consumer"); }
    std::string node_name() const override { return "ShowPartitionsCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table_description_detail::json(fields_.get<0>()) + ',' + output_json() + ',' + table_description_detail::json(fields_.get<2>()); }
    JsonFields json_fields() const override { return {{"tableName", table_description_detail::json(fields_.get<0>())}, {"output", output_json()}, {"spec", table_description_detail::json(fields_.get<2>())}}; }
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ShowPartitionsCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<ShowPartitionsCommand>::make(access, table_name(), output(), spec());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != fields_.get<1>().size()) throw std::invalid_argument("ShowPartitionsCommand output arity");
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (const auto &expr : expressions) {
            const auto attr = access.cast<const catalyst::Attribute>(expr);
            if (!attr) throw std::invalid_argument("ShowPartitionsCommand output requires Attribute");
            attrs.push_back(attr);
        }
        return catalyst::NodeFactory<ShowPartitionsCommand>::make(access, table_name(), std::move(attrs), spec());
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const ShowPartitionsCommand &>(plan);
        if (fields_.get<0>() != other.fields_.get<0>() || fields_.get<2>() != other.fields_.get<2>()) return false;
        const auto own = output(), theirs = other.output();
        if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(std::hash<std::string>{}(table_description_detail::json(fields_.get<0>())));
        for (const auto &attr : output()) add(attr->hash_code());
        add(std::hash<std::string>{}(table_description_detail::json(fields_.get<2>())));
        return hash;
    }
private:
    std::string output_json() const {
        std::string text = "[";
        for (const auto &attr : output()) { if (text.size() > 1) text += ','; text += attr->to_json(); }
        return text + ']';
    }
    catalyst::PlanningFields<table_description_detail::IdentifierFields, StoredOutput, std::optional<std::map<std::string, std::string>>> fields_;
};
class ShowViewsCommand final : public LeafRunnableCommand {
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::string, std::optional<std::string>, StoredOutput> fields; };
    friend struct catalyst::NodeFactory<ShowViewsCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string database_name, std::optional<std::string> table_identifier_pattern, Attributes output) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        StoredOutput stored_output;
        for (const auto &attr : output) {
            if (!attr) throw std::invalid_argument("ShowViewsCommand requires output Attribute");
            stored_output.push_back(access.member(attr));
        }
        return {std::move(origin), std::move(children), {std::move(database_name), std::move(table_identifier_pattern), std::move(stored_output)}};
    }
public:
    ShowViewsCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &database_name() const { return fields_.get<0>(); }
    const std::optional<std::string> &table_identifier_pattern() const { return fields_.get<1>(); }
    Attributes output() const override { auto access = CurrentAccess::get(); return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<2>()); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("ShowViewsCommand LP has no enabled table listing consumer"); }
    std::string node_name() const override { return "ShowViewsCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table_description_detail::json(fields_.get<0>()) + ',' + table_description_detail::json(fields_.get<1>()) + ',' + output_json(); }
    JsonFields json_fields() const override { return {{"databaseName", table_description_detail::json(fields_.get<0>())}, {"tableIdentifierPattern", table_description_detail::json(fields_.get<1>())}, {"output", output_json()}}; }
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ShowViewsCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<ShowViewsCommand>::make(access, database_name(), table_identifier_pattern(), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != fields_.get<2>().size()) throw std::invalid_argument("ShowViewsCommand output arity");
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (const auto &expr : expressions) {
            const auto attr = access.cast<const catalyst::Attribute>(expr);
            if (!attr) throw std::invalid_argument("ShowViewsCommand output requires Attribute");
            attrs.push_back(attr);
        }
        return catalyst::NodeFactory<ShowViewsCommand>::make(access, database_name(), table_identifier_pattern(), std::move(attrs));
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const ShowViewsCommand &>(plan);
        if (fields_.get<0>() != other.fields_.get<0>() || fields_.get<1>() != other.fields_.get<1>()) return false;
        const auto own = output(), theirs = other.output();
        if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(std::hash<std::string>{}(table_description_detail::json(fields_.get<0>())));
        add(std::hash<std::string>{}(table_description_detail::json(fields_.get<1>())));
        for (const auto &attr : output()) add(attr->hash_code());
        return hash;
    }
private:
    std::string output_json() const {
        std::string text = "[";
        for (const auto &attr : output()) { if (text.size() > 1) text += ','; text += attr->to_json(); }
        return text + ']';
    }
    catalyst::PlanningFields<std::string, std::optional<std::string>, StoredOutput> fields_;
};
} // namespace lemo::execution::command
