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
#include "lemo/catalyst/plans/logical/v2_describe_commands.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
namespace lemo::execution::command {
// Source LP composition only. Row-buffer and DDL formatting helpers belong
// to the disabled command consumers, not a second C++ row/result engine.
class DescribeCommandBase : public LeafRunnableCommand {
protected:
    using LeafRunnableCommand::LeafRunnableCommand;
};
class ShowCreateTableCommandBaseRole {
public:
    virtual ~ShowCreateTableCommandBaseRole() = default;
    virtual catalyst::TableIdentifier table() const = 0;
};
class DescribeTableCommand final : public DescribeCommandBase {
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<table_description_detail::IdentifierFields, std::map<std::string, std::string>, bool, StoredOutput> fields; };
    friend struct catalyst::NodeFactory<DescribeTableCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier table, std::map<std::string, std::string> partition_spec, bool is_extended, Attributes output) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        StoredOutput stored_output;
        for (const auto &attr : output) {
            if (!attr) throw std::invalid_argument("DescribeTableCommand requires output Attribute");
            stored_output.push_back(access.member(attr));
        }
        return {std::move(origin), std::move(children), {table_description_detail::store_identifier(std::move(table)), std::move(partition_spec), std::move(is_extended), std::move(stored_output)}};
    }
public:
    DescribeTableCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : DescribeCommandBase(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier table() const { return table_description_detail::identifier(fields_.get<0>()); }
    const std::map<std::string, std::string> &partition_spec() const { return fields_.get<1>(); }
    const bool &is_extended() const { return fields_.get<2>(); }
    Attributes output() const override { auto access = CurrentAccess::get(); return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<3>()); }
    void Trace(cppgc::Visitor *visitor) const override { DescribeCommandBase::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("DescribeTableCommand LP has no enabled description consumer"); }
    std::string node_name() const override { return "DescribeTableCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table_description_detail::json(fields_.get<0>()) + ',' + table_description_detail::json(fields_.get<1>()) + ',' + table_description_detail::json(fields_.get<2>()) + ',' + output_json(); }
    JsonFields json_fields() const override { return {{"table", table_description_detail::json(fields_.get<0>())}, {"partitionSpec", table_description_detail::json(fields_.get<1>())}, {"isExtended", table_description_detail::json(fields_.get<2>())}, {"output", output_json()}}; }
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("DescribeTableCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<DescribeTableCommand>::make(access, table(), partition_spec(), is_extended(), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != fields_.get<3>().size()) throw std::invalid_argument("DescribeTableCommand output arity");
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (const auto &expr : expressions) {
            const auto attr = access.cast<const catalyst::Attribute>(expr);
            if (!attr) throw std::invalid_argument("DescribeTableCommand output requires Attribute");
            attrs.push_back(attr);
        }
        return catalyst::NodeFactory<DescribeTableCommand>::make(access, table(), partition_spec(), is_extended(), std::move(attrs));
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const DescribeTableCommand &>(plan);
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
    catalyst::PlanningFields<table_description_detail::IdentifierFields, std::map<std::string, std::string>, bool, StoredOutput> fields_;
};
class ShowCreateTableCommand final : public LeafRunnableCommand, public ShowCreateTableCommandBaseRole {
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<table_description_detail::IdentifierFields, StoredOutput> fields; };
    friend struct catalyst::NodeFactory<ShowCreateTableCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier table, Attributes output) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        StoredOutput stored_output;
        for (const auto &attr : output) {
            if (!attr) throw std::invalid_argument("ShowCreateTableCommand requires output Attribute");
            stored_output.push_back(access.member(attr));
        }
        return {std::move(origin), std::move(children), {table_description_detail::store_identifier(std::move(table)), std::move(stored_output)}};
    }
public:
    ShowCreateTableCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier table() const override { return table_description_detail::identifier(fields_.get<0>()); }
    Attributes output() const override { auto access = CurrentAccess::get(); return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<1>()); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("ShowCreateTableCommand LP has no enabled description consumer"); }
    std::string node_name() const override { return "ShowCreateTableCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table_description_detail::json(fields_.get<0>()) + ',' + output_json(); }
    JsonFields json_fields() const override { return {{"table", table_description_detail::json(fields_.get<0>())}, {"output", output_json()}}; }
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ShowCreateTableCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<ShowCreateTableCommand>::make(access, table(), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != fields_.get<1>().size()) throw std::invalid_argument("ShowCreateTableCommand output arity");
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (const auto &expr : expressions) {
            const auto attr = access.cast<const catalyst::Attribute>(expr);
            if (!attr) throw std::invalid_argument("ShowCreateTableCommand output requires Attribute");
            attrs.push_back(attr);
        }
        return catalyst::NodeFactory<ShowCreateTableCommand>::make(access, table(), std::move(attrs));
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const ShowCreateTableCommand &>(plan);
        if (fields_.get<0>() != other.fields_.get<0>()) return false;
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
        return hash;
    }
private:
    std::string output_json() const {
        std::string text = "[";
        for (const auto &attr : output()) { if (text.size() > 1) text += ','; text += attr->to_json(); }
        return text + ']';
    }
    catalyst::PlanningFields<table_description_detail::IdentifierFields, StoredOutput> fields_;
};
class ShowCreateTableAsSerdeCommand final : public LeafRunnableCommand, public ShowCreateTableCommandBaseRole {
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<table_description_detail::IdentifierFields, StoredOutput> fields; };
    friend struct catalyst::NodeFactory<ShowCreateTableAsSerdeCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier table, Attributes output) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        StoredOutput stored_output;
        for (const auto &attr : output) {
            if (!attr) throw std::invalid_argument("ShowCreateTableAsSerdeCommand requires output Attribute");
            stored_output.push_back(access.member(attr));
        }
        return {std::move(origin), std::move(children), {table_description_detail::store_identifier(std::move(table)), std::move(stored_output)}};
    }
public:
    ShowCreateTableAsSerdeCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier table() const override { return table_description_detail::identifier(fields_.get<0>()); }
    Attributes output() const override { auto access = CurrentAccess::get(); return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<1>()); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("ShowCreateTableAsSerdeCommand LP has no enabled description consumer"); }
    std::string node_name() const override { return "ShowCreateTableAsSerdeCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table_description_detail::json(fields_.get<0>()) + ',' + output_json(); }
    JsonFields json_fields() const override { return {{"table", table_description_detail::json(fields_.get<0>())}, {"output", output_json()}}; }
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ShowCreateTableAsSerdeCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<ShowCreateTableAsSerdeCommand>::make(access, table(), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != fields_.get<1>().size()) throw std::invalid_argument("ShowCreateTableAsSerdeCommand output arity");
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (const auto &expr : expressions) {
            const auto attr = access.cast<const catalyst::Attribute>(expr);
            if (!attr) throw std::invalid_argument("ShowCreateTableAsSerdeCommand output requires Attribute");
            attrs.push_back(attr);
        }
        return catalyst::NodeFactory<ShowCreateTableAsSerdeCommand>::make(access, table(), std::move(attrs));
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const ShowCreateTableAsSerdeCommand &>(plan);
        if (fields_.get<0>() != other.fields_.get<0>()) return false;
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
        return hash;
    }
private:
    std::string output_json() const {
        std::string text = "[";
        for (const auto &attr : output()) { if (text.size() > 1) text += ','; text += attr->to_json(); }
        return text + ']';
    }
    catalyst::PlanningFields<table_description_detail::IdentifierFields, StoredOutput> fields_;
};
class DescribeQueryCommand final : public DescribeCommandBase, public catalyst::SupervisingCommandRole, public catalyst::CTEInChildrenMarker {
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::string, cppgc::Member<const catalyst::LogicalPlan>, StoredOutput> fields; };
    friend struct catalyst::NodeFactory<DescribeQueryCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string query_text, Ptr plan) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        if (!plan) throw std::invalid_argument("DescribeQueryCommand requires its supervised plan");
        StoredOutput output;
        for (const auto &attr : catalyst::DescribeCommandSchema::describe_table_attributes()) output.push_back(access.member(attr));
        return {std::move(origin), std::move(children), {std::move(query_text), access.member(plan), std::move(output)}};
    }
public:
    DescribeQueryCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : DescribeCommandBase(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &query_text() const { return fields_.get<0>(); }
    Ptr plan() const { return CurrentAccess::get().local(fields_.get<1>()); }
    Attributes output() const override { auto access = CurrentAccess::get(); return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<2>()); }
    void Trace(cppgc::Visitor *visitor) const override { DescribeCommandBase::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("DescribeQueryCommand LP has no enabled description consumer"); }
    Ptr with_cte_defs(const catalyst::WithCTE::Definitions &definitions) const override {
        auto access = CurrentAccess::get();
        const auto wrapped = catalyst::NodeFactory<catalyst::WithCTE>::make(access, plan(), definitions);
        return catalyst::NodeFactory<DescribeQueryCommand>::make(access, query_text(), wrapped);
    }
    Ptr with_transformed_supervised_plan(const std::function<Ptr(const Ptr &)> &transformer) const override {
        if (!transformer) throw std::invalid_argument("DescribeQueryCommand requires a plan transformer");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<DescribeQueryCommand>::make(access, query_text(), transformer(plan()));
    }
    std::string node_name() const override { return "DescribeQueryCommand"; }
    std::string simple_string(int32_t = 25) const override {
        std::string text = node_name() + ' ' + query_text();
        while (!text.empty() && static_cast<unsigned char>(text.back()) <= 0x20) text.pop_back();
        return text;
    }
    std::string arg_string(int32_t) const override { return query_text(); }
    std::string code_arguments() const override { return quote_json(query_text()) + ',' + plan()->as_code(); }
    JsonFields json_fields() const override { return {{"queryText", quote_json(query_text())}, {"plan", plan()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("DescribeQueryCommand is a leaf with a hidden supervised plan");
        auto access = CurrentAccess::get(); return catalyst::NodeFactory<DescribeQueryCommand>::make(access, query_text(), plan());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("DescribeQueryCommand has no Product expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &other) const override {
        const auto &command = static_cast<const DescribeQueryCommand &>(other);
        return query_text() == command.query_text() && plan()->fast_equals(*command.plan());
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(query_text()) ^ plan()->hash_code(); }
private:
    catalyst::PlanningFields<std::string, cppgc::Member<const catalyst::LogicalPlan>, StoredOutput> fields_;
};
} // namespace lemo::execution::command
