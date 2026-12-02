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
#include "lemo/execution/command/runnable_command.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
namespace lemo::execution::command {
// LP declarations only. Resource loading, listing and mutation are disabled.
class AddJarsCommand final : public LeafRunnableCommand {
private:
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::vector<std::string>> fields; };
    friend struct catalyst::NodeFactory<AddJarsCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<std::string> paths) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(paths)}};
    }
public:
    AddJarsCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &paths() const { return fields_.get<0>(); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override {
        throw std::logic_error("AddJarsCommand LP has no enabled resource consumer");
    }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "AddJarsCommand"; }
    std::string arg_string(int32_t) const override { return paths_json(); }
    std::string code_arguments() const override { return paths_json(); }
    JsonFields json_fields() const override { return {{"paths", paths_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("AddJarsCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<AddJarsCommand>::make(access, paths());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AddJarsCommand has no expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        return paths() == static_cast<const AddJarsCommand &>(plan).paths();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        for (const auto &path : paths()) hash ^= std::hash<std::string>{}(path) + (hash << 6) + (hash >> 2);
        return hash;
    }
private:
    std::string paths_json() const {
        std::string result = "[";
        for (const auto &path : paths()) { if (result.size() > 1) result += ','; result += quote_json(path); }
        return result + ']';
    }
    catalyst::PlanningFields<std::vector<std::string>> fields_;
};
class AddFilesCommand final : public LeafRunnableCommand {
private:
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::vector<std::string>> fields; };
    friend struct catalyst::NodeFactory<AddFilesCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<std::string> paths) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(paths)}};
    }
public:
    AddFilesCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &paths() const { return fields_.get<0>(); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override {
        throw std::logic_error("AddFilesCommand LP has no enabled resource consumer");
    }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "AddFilesCommand"; }
    std::string arg_string(int32_t) const override { return paths_json(); }
    std::string code_arguments() const override { return paths_json(); }
    JsonFields json_fields() const override { return {{"paths", paths_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("AddFilesCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<AddFilesCommand>::make(access, paths());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AddFilesCommand has no expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        return paths() == static_cast<const AddFilesCommand &>(plan).paths();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        for (const auto &path : paths()) hash ^= std::hash<std::string>{}(path) + (hash << 6) + (hash >> 2);
        return hash;
    }
private:
    std::string paths_json() const {
        std::string result = "[";
        for (const auto &path : paths()) { if (result.size() > 1) result += ','; result += quote_json(path); }
        return result + ']';
    }
    catalyst::PlanningFields<std::vector<std::string>> fields_;
};
class AddArchivesCommand final : public LeafRunnableCommand {
private:
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::vector<std::string>> fields; };
    friend struct catalyst::NodeFactory<AddArchivesCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<std::string> paths) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(paths)}};
    }
public:
    AddArchivesCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &paths() const { return fields_.get<0>(); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override {
        throw std::logic_error("AddArchivesCommand LP has no enabled resource consumer");
    }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "AddArchivesCommand"; }
    std::string arg_string(int32_t) const override { return paths_json(); }
    std::string code_arguments() const override { return paths_json(); }
    JsonFields json_fields() const override { return {{"paths", paths_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("AddArchivesCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<AddArchivesCommand>::make(access, paths());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AddArchivesCommand has no expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        return paths() == static_cast<const AddArchivesCommand &>(plan).paths();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        for (const auto &path : paths()) hash ^= std::hash<std::string>{}(path) + (hash << 6) + (hash >> 2);
        return hash;
    }
private:
    std::string paths_json() const {
        std::string result = "[";
        for (const auto &path : paths()) { if (result.size() > 1) result += ','; result += quote_json(path); }
        return result + ']';
    }
    catalyst::PlanningFields<std::vector<std::string>> fields_;
};
class ListFilesCommand final : public LeafRunnableCommand {
private:
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::vector<std::string>, cppgc::Member<const catalyst::Attribute>> fields; };
    friend struct catalyst::NodeFactory<ListFilesCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<std::string> files = {}) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        const auto result = catalyst::NodeFactory<catalyst::AttributeReference>::make(access, "Results", duckdb::LogicalType::VARCHAR, false);
        return {std::move(origin), std::move(children), {std::move(files), access.member(result)}};
    }
public:
    ListFilesCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &files() const { return fields_.get<0>(); }
    Attributes output() const override { return {CurrentAccess::get().local(fields_.get<1>())}; }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override {
        throw std::logic_error("ListFilesCommand LP has no enabled resource consumer");
    }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ListFilesCommand"; }
    std::string arg_string(int32_t) const override { return paths_json(); }
    std::string code_arguments() const override { return paths_json(); }
    JsonFields json_fields() const override { return {{"files", paths_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ListFilesCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<ListFilesCommand>::make(access, files());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("ListFilesCommand has no expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        return files() == static_cast<const ListFilesCommand &>(plan).files();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        for (const auto &path : files()) hash ^= std::hash<std::string>{}(path) + (hash << 6) + (hash >> 2);
        return hash;
    }
private:
    std::string paths_json() const {
        std::string result = "[";
        for (const auto &path : files()) { if (result.size() > 1) result += ','; result += quote_json(path); }
        return result + ']';
    }
    catalyst::PlanningFields<std::vector<std::string>, cppgc::Member<const catalyst::Attribute>> fields_;
};
class ListJarsCommand final : public LeafRunnableCommand {
private:
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::vector<std::string>, cppgc::Member<const catalyst::Attribute>> fields; };
    friend struct catalyst::NodeFactory<ListJarsCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<std::string> jars = {}) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        const auto result = catalyst::NodeFactory<catalyst::AttributeReference>::make(access, "Results", duckdb::LogicalType::VARCHAR, false);
        return {std::move(origin), std::move(children), {std::move(jars), access.member(result)}};
    }
public:
    ListJarsCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &jars() const { return fields_.get<0>(); }
    Attributes output() const override { return {CurrentAccess::get().local(fields_.get<1>())}; }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override {
        throw std::logic_error("ListJarsCommand LP has no enabled resource consumer");
    }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ListJarsCommand"; }
    std::string arg_string(int32_t) const override { return paths_json(); }
    std::string code_arguments() const override { return paths_json(); }
    JsonFields json_fields() const override { return {{"jars", paths_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ListJarsCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<ListJarsCommand>::make(access, jars());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("ListJarsCommand has no expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        return jars() == static_cast<const ListJarsCommand &>(plan).jars();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        for (const auto &path : jars()) hash ^= std::hash<std::string>{}(path) + (hash << 6) + (hash >> 2);
        return hash;
    }
private:
    std::string paths_json() const {
        std::string result = "[";
        for (const auto &path : jars()) { if (result.size() > 1) result += ','; result += quote_json(path); }
        return result + ']';
    }
    catalyst::PlanningFields<std::vector<std::string>, cppgc::Member<const catalyst::Attribute>> fields_;
};
class ListArchivesCommand final : public LeafRunnableCommand {
private:
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::vector<std::string>, cppgc::Member<const catalyst::Attribute>> fields; };
    friend struct catalyst::NodeFactory<ListArchivesCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<std::string> archives = {}) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        const auto result = catalyst::NodeFactory<catalyst::AttributeReference>::make(access, "Results", duckdb::LogicalType::VARCHAR, false);
        return {std::move(origin), std::move(children), {std::move(archives), access.member(result)}};
    }
public:
    ListArchivesCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &archives() const { return fields_.get<0>(); }
    Attributes output() const override { return {CurrentAccess::get().local(fields_.get<1>())}; }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override {
        throw std::logic_error("ListArchivesCommand LP has no enabled resource consumer");
    }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ListArchivesCommand"; }
    std::string arg_string(int32_t) const override { return paths_json(); }
    std::string code_arguments() const override { return paths_json(); }
    JsonFields json_fields() const override { return {{"archives", paths_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ListArchivesCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<ListArchivesCommand>::make(access, archives());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("ListArchivesCommand has no expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        return archives() == static_cast<const ListArchivesCommand &>(plan).archives();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        for (const auto &path : archives()) hash ^= std::hash<std::string>{}(path) + (hash << 6) + (hash >> 2);
        return hash;
    }
private:
    std::string paths_json() const {
        std::string result = "[";
        for (const auto &path : archives()) { if (result.size() > 1) result += ','; result += quote_json(path); }
        return result + ']';
    }
    catalyst::PlanningFields<std::vector<std::string>, cppgc::Member<const catalyst::Attribute>> fields_;
};
} // namespace lemo::execution::command
