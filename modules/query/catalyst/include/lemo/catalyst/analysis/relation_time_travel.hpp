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
// RelationTimeTravel.scala. relation is a declaration field, not a tree child.
class RelationTimeTravel final : public UnresolvedLeafNode {
private:
    using StoredTimestamp = cppgc::Member<const Expression>;
    struct GCArgs {
        PreparedOrigin origin;
        LeafLike<LogicalPlan>::PreparedChildren children;
        std::tuple<cppgc::Member<const LogicalPlan>, StoredTimestamp, std::optional<std::string>> fields;
    };
    friend struct NodeFactory<RelationTimeTravel>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr relation,
            std::optional<Expression::Ptr> timestamp, std::optional<std::string> version) {
        auto origin = capture_origin();
        auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
        if (!relation) throw std::invalid_argument("null time travel relation");
        if (timestamp && !*timestamp) throw std::invalid_argument("null time travel timestamp expression");
        StoredTimestamp stored_timestamp;
        if (timestamp) stored_timestamp = access.member(*timestamp);
        return {std::move(origin), std::move(children),
            {access.member(relation), std::move(stored_timestamp), std::move(version)}};
    }
public:
    RelationTimeTravel(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnresolvedLeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr relation() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    std::optional<Expression::Ptr> timestamp() const {
        if (!fields_.get<1>()) return {};
        auto access = CurrentAccess::get();
        return access.local(fields_.get<1>());
    }
    const std::optional<std::string> &version() const { return fields_.get<2>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnresolvedLeafNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "RelationTimeTravel"; }
    std::string arg_string(int32_t) const override { return timestamp_json() + ',' + version_json(); }
    std::string code_arguments() const override { return relation()->as_code() + ',' + arg_string(0); }
    JsonFields json_fields() const override {
        return {{"relation", relation()->to_json()}, {"timestamp", timestamp_json()}, {"version", version_json()}};
    }
protected:
    Expressions expression_arguments() const override {
        const auto value = timestamp();
        return value ? Expressions{*value} : Expressions{};
    }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("RelationTimeTravel is a leaf");
        auto access = CurrentAccess::get();
        return NodeFactory<RelationTimeTravel>::make(access, relation(), timestamp(), version());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != (timestamp() ? 1u : 0u)) throw std::invalid_argument("time travel timestamp expression arity");
        auto access = CurrentAccess::get();
        return NodeFactory<RelationTimeTravel>::make(access, relation(),
            expressions.empty() ? std::optional<Expression::Ptr>{} : std::optional<Expression::Ptr>{expressions[0]}, version());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const RelationTimeTravel &>(plan);
        const auto own_timestamp = timestamp(), other_timestamp = other.timestamp();
        return relation()->fast_equals(*other.relation()) && version() == other.version() &&
            own_timestamp.has_value() == other_timestamp.has_value() &&
            (!own_timestamp || (*own_timestamp)->fast_equals(**other_timestamp));
    }
    size_t parameter_hash() const override {
        size_t hash = relation()->hash_code();
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        const auto value = timestamp();
        add(value.has_value());
        if (value) add((*value)->hash_code());
        add(version().has_value());
        if (version()) add(std::hash<std::string>{}(*version()));
        return hash;
    }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::RELATION_TIME_TRAVEL}; }
private:
    std::string timestamp_json() const { const auto value = timestamp(); return value ? (*value)->to_json() : "null"; }
    std::string version_json() const { return version() ? quote_json(*version()) : "null"; }
    PlanningFields<cppgc::Member<const LogicalPlan>, StoredTimestamp, std::optional<std::string>> fields_;
};
} // namespace lemo::catalyst
