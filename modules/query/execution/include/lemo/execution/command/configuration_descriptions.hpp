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
#include "lemo/catalyst/plans/logical/ignore_cached_data.hpp"
namespace lemo::execution::command {
class SetCommand final : public LeafRunnableCommand {
public:
    using KeyValue = std::optional<std::pair<std::string, std::optional<std::string>>>;
private:
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<KeyValue, StoredOutput> fields; };
    friend struct catalyst::NodeFactory<SetCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, KeyValue kv) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        std::vector<std::string> names{"key", "value"};
        if (kv && kv->first == "-v" && !kv->second) { names.push_back("meaning"); names.push_back("Since version"); }
        StoredOutput output;
        for (const auto &name : names) output.push_back(access.member(catalyst::NodeFactory<catalyst::AttributeReference>::make(access, name, duckdb::LogicalType::VARCHAR, false)));
        return {std::move(origin), std::move(children), {std::move(kv), std::move(output)}};
    }
public:
    SetCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const KeyValue &kv() const { return fields_.get<0>(); }
    Attributes output() const override { auto access = CurrentAccess::get(); return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<1>()); }
    static std::optional<std::string> variable_name(const std::string &key) {
        // Exact full-match equivalent of Spark's fixed hivevar:([^=]+) regex.
        constexpr size_t prefix_size = 8;
        if (key.compare(0, prefix_size, "hivevar:") != 0 || key.size() == prefix_size || key.find('=', prefix_size) != std::string::npos) return {};
        return key.substr(prefix_size);
    }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("SetCommand LP has no enabled configuration consumer"); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "SetCommand"; }
    std::string arg_string(int32_t) const override { return kv_json(); }
    std::string code_arguments() const override { return kv_json(); }
    JsonFields json_fields() const override { return {{"kv", kv_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("SetCommand is a leaf");
        auto access = CurrentAccess::get(); return catalyst::NodeFactory<SetCommand>::make(access, kv());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("SetCommand has no Product expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override { return kv() == static_cast<const SetCommand &>(plan).kv(); }
    size_t parameter_hash() const override { return std::hash<std::string>{}(kv_json()); }
private:
    std::string kv_json() const {
        if (!kv()) return "null";
        return '[' + quote_json(kv()->first) + ',' + (kv()->second ? quote_json(*kv()->second) : "null") + ']';
    }
    catalyst::PlanningFields<KeyValue, StoredOutput> fields_;
};
class ResetCommand final : public LeafRunnableCommand, public catalyst::IgnoreCachedData {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::optional<std::string>> fields; };
    friend struct catalyst::NodeFactory<ResetCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::optional<std::string> config) {
        return {capture_origin(), catalyst::LeafLike<RunnableCommand>::prepare_children(access, {}), {std::move(config)}};
    }
public:
    ResetCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::optional<std::string> &config() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("ResetCommand LP has no enabled configuration consumer"); }
    std::string node_name() const override { return "ResetCommand"; }
    std::string arg_string(int32_t) const override { return config_json(); }
    std::string code_arguments() const override { return config_json(); }
    JsonFields json_fields() const override { return {{"config", config_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ResetCommand is a leaf");
        auto access = CurrentAccess::get(); return catalyst::NodeFactory<ResetCommand>::make(access, config());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("ResetCommand has no Product expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override { return config() == static_cast<const ResetCommand &>(plan).config(); }
    size_t parameter_hash() const override { return std::hash<std::string>{}(config_json()); }
private:
    std::string config_json() const { return config() ? quote_json(*config()) : "null"; }
    catalyst::PlanningFields<std::optional<std::string>> fields_;
};
} // namespace lemo::execution::command
