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
