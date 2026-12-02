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
#include "lemo/catalyst/analysis/unresolved_plan.hpp"

namespace lemo::catalyst {
// v2ResolutionPlans.scala: identifiers remain unresolved declaration values.
class UnresolvedTable final : public UnresolvedLeafNode {
private:
    struct GCArgs { PreparedOrigin origin; LeafLike<LogicalPlan>::PreparedChildren children; std::tuple<std::vector<std::string>, std::string, bool> fields; };
    friend struct NodeFactory<UnresolvedTable>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<std::string> multipart_identifier, std::string command_name, bool suggest_alternative = false) {
        auto origin = capture_origin();
        auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(multipart_identifier), std::move(command_name), suggest_alternative}};
    }
public:
    UnresolvedTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnresolvedLeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &multipart_identifier() const { return fields_.get<0>(); }
    const std::string &command_name() const { return fields_.get<1>(); }
    bool suggest_alternative() const { return fields_.get<2>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnresolvedLeafNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "UnresolvedTable"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return names_json() + ',' + quote_json(command_name()) + ',' + (suggest_alternative() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"multipartIdentifier", names_json()}, {"commandName", quote_json(command_name())}, {"suggestAlternative", suggest_alternative() ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("UnresolvedTable is a leaf");
        auto access = CurrentAccess::get();
        return NodeFactory<UnresolvedTable>::make(access, multipart_identifier(), command_name(), suggest_alternative());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("UnresolvedTable has no expression fields");
        return copy_with_children({});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const UnresolvedTable &>(plan);
        return multipart_identifier() == other.multipart_identifier() && command_name() == other.command_name() && suggest_alternative() == other.suggest_alternative();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        for (const auto &part : multipart_identifier()) add(std::hash<std::string>{}(part));
        add(std::hash<std::string>{}(command_name()));
        add(suggest_alternative());
        return hash;
    }
private:
    std::string names_json() const {
        std::string result = "[";
        for (const auto &part : multipart_identifier()) { if (result.size() > 1) result += ','; result += quote_json(part); }
        return result + ']';
    }
    PlanningFields<std::vector<std::string>, std::string, bool> fields_;
};
class UnresolvedView final : public UnresolvedLeafNode {
private:
    struct GCArgs { PreparedOrigin origin; LeafLike<LogicalPlan>::PreparedChildren children; std::tuple<std::vector<std::string>, std::string, bool, bool> fields; };
    friend struct NodeFactory<UnresolvedView>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<std::string> multipart_identifier, std::string command_name, bool allow_temp, bool suggest_alternative = false) {
        auto origin = capture_origin();
        auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(multipart_identifier), std::move(command_name), allow_temp, suggest_alternative}};
    }
public:
    UnresolvedView(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnresolvedLeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &multipart_identifier() const { return fields_.get<0>(); }
    const std::string &command_name() const { return fields_.get<1>(); }
    bool allow_temp() const { return fields_.get<2>(); }
    bool suggest_alternative() const { return fields_.get<3>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnresolvedLeafNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "UnresolvedView"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return names_json() + ',' + quote_json(command_name()) + ',' + (allow_temp() ? "true" : "false") + ',' + (suggest_alternative() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"multipartIdentifier", names_json()}, {"commandName", quote_json(command_name())}, {"allowTemp", allow_temp() ? "true" : "false"}, {"suggestAlternative", suggest_alternative() ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("UnresolvedView is a leaf");
        auto access = CurrentAccess::get();
        return NodeFactory<UnresolvedView>::make(access, multipart_identifier(), command_name(), allow_temp(), suggest_alternative());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("UnresolvedView has no expression fields");
        return copy_with_children({});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const UnresolvedView &>(plan);
        return multipart_identifier() == other.multipart_identifier() && command_name() == other.command_name() && allow_temp() == other.allow_temp() && suggest_alternative() == other.suggest_alternative();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        for (const auto &part : multipart_identifier()) add(std::hash<std::string>{}(part));
        add(std::hash<std::string>{}(command_name()));
        add(allow_temp());
        add(suggest_alternative());
        return hash;
    }
private:
    std::string names_json() const {
        std::string result = "[";
        for (const auto &part : multipart_identifier()) { if (result.size() > 1) result += ','; result += quote_json(part); }
        return result + ']';
    }
    PlanningFields<std::vector<std::string>, std::string, bool, bool> fields_;
};
class UnresolvedTableOrView final : public UnresolvedLeafNode {
private:
    struct GCArgs { PreparedOrigin origin; LeafLike<LogicalPlan>::PreparedChildren children; std::tuple<std::vector<std::string>, std::string, bool> fields; };
    friend struct NodeFactory<UnresolvedTableOrView>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<std::string> multipart_identifier, std::string command_name, bool allow_temp_view) {
        auto origin = capture_origin();
        auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(multipart_identifier), std::move(command_name), allow_temp_view}};
    }
public:
    UnresolvedTableOrView(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnresolvedLeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &multipart_identifier() const { return fields_.get<0>(); }
    const std::string &command_name() const { return fields_.get<1>(); }
    bool allow_temp_view() const { return fields_.get<2>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnresolvedLeafNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "UnresolvedTableOrView"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return names_json() + ',' + quote_json(command_name()) + ',' + (allow_temp_view() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"multipartIdentifier", names_json()}, {"commandName", quote_json(command_name())}, {"allowTempView", allow_temp_view() ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("UnresolvedTableOrView is a leaf");
        auto access = CurrentAccess::get();
        return NodeFactory<UnresolvedTableOrView>::make(access, multipart_identifier(), command_name(), allow_temp_view());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("UnresolvedTableOrView has no expression fields");
        return copy_with_children({});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const UnresolvedTableOrView &>(plan);
        return multipart_identifier() == other.multipart_identifier() && command_name() == other.command_name() && allow_temp_view() == other.allow_temp_view();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        for (const auto &part : multipart_identifier()) add(std::hash<std::string>{}(part));
        add(std::hash<std::string>{}(command_name()));
        add(allow_temp_view());
        return hash;
    }
private:
    std::string names_json() const {
        std::string result = "[";
        for (const auto &part : multipart_identifier()) { if (result.size() > 1) result += ','; result += quote_json(part); }
        return result + ']';
    }
    PlanningFields<std::vector<std::string>, std::string, bool> fields_;
};
class UnresolvedProcedure final : public UnresolvedLeafNode {
private:
    struct GCArgs { PreparedOrigin origin; LeafLike<LogicalPlan>::PreparedChildren children; std::tuple<std::vector<std::string>> fields; };
    friend struct NodeFactory<UnresolvedProcedure>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<std::string> name_parts) {
        auto origin = capture_origin();
        auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(name_parts)}};
    }
public:
    UnresolvedProcedure(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnresolvedLeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &name_parts() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnresolvedLeafNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "UnresolvedProcedure"; }
    std::string arg_string(int32_t) const override { return names_json(); }
    std::string code_arguments() const override { return names_json(); }
    JsonFields json_fields() const override { return {{"nameParts", names_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("UnresolvedProcedure is a leaf");
        auto access = CurrentAccess::get();
        return NodeFactory<UnresolvedProcedure>::make(access, name_parts());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("UnresolvedProcedure has no expression fields");
        return copy_with_children({});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const UnresolvedProcedure &>(plan);
        return name_parts() == other.name_parts();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        for (const auto &part : name_parts()) add(std::hash<std::string>{}(part));
        return hash;
    }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_PROCEDURE}; }
private:
    std::string names_json() const {
        std::string result = "[";
        for (const auto &part : name_parts()) { if (result.size() > 1) result += ','; result += quote_json(part); }
        return result + ']';
    }
    PlanningFields<std::vector<std::string>> fields_;
};
} // namespace lemo::catalyst
