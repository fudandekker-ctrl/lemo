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
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
namespace lemo::catalyst {
// Spark 4.0.1 statements.scala:43-56. C++ exposes closed typed Product
// fields, not an arbitrary Scala Any iterator. The concrete partition map
// below has Option[String] values; Utils.redact leaves that source map intact.
class ParsedStatement : public CTEInChildren<LogicalPlan> {
public:
    Attributes output() const override { return {}; }
    bool resolved() const final { return false; }
protected:
    using CTEInChildren<LogicalPlan>::CTEInChildren;
};
class LeafParsedStatement : public LeafLike<ParsedStatement> {
protected:
    using LeafLike<ParsedStatement>::LeafLike;
};
class UnaryParsedStatement : public UnaryLike<ParsedStatement> {
protected:
    using UnaryLike<ParsedStatement>::UnaryLike;
};
// The table is a Product plan field, not an ordinary/inner child. Only
// query participates in the UnaryParsedStatement child/CTE contract.
class InsertIntoStatement final : public UnaryParsedStatement {
public:
    using PartitionSpec = std::map<std::string, std::optional<std::string>>;
private:
    using Fields = PlanningFields<cppgc::Member<const LogicalPlan>, PartitionSpec, std::vector<std::string>, bool, bool, bool>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; Fields fields; };
    friend struct NodeFactory<InsertIntoStatement>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, PartitionSpec partition_spec, std::vector<std::string> user_specified_cols,
            Ptr query, bool overwrite, bool if_partition_not_exists, bool by_name = false) {
        auto origin = capture_origin();
        auto children = UnaryLike<ParsedStatement>::prepare_children(access, {std::move(query)});
        if (!table) throw std::invalid_argument("InsertIntoStatement requires a table plan");
        if (!overwrite && if_partition_not_exists) throw std::invalid_argument("IF NOT EXISTS is only valid in INSERT OVERWRITE");
        if (if_partition_not_exists) for (const auto &entry : partition_spec)
            if (!entry.second) throw std::invalid_argument("IF NOT EXISTS is only valid with static partitions");
        if (!user_specified_cols.empty() && by_name) throw std::invalid_argument("BY NAME is only valid without specified cols");
        return {std::move(origin), std::move(children), Fields(std::make_tuple(access.member(table), std::move(partition_spec), std::move(user_specified_cols), overwrite, if_partition_not_exists, by_name))};
    }
public:
    InsertIntoStatement(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryParsedStatement(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr table() const { return CurrentAccess::get().local(fields_.get<0>()); }
    const PartitionSpec &partition_spec() const { return fields_.get<1>(); }
    const std::vector<std::string> &user_specified_cols() const { return fields_.get<2>(); }
    Ptr query() const { return child(); }
    bool overwrite() const { return fields_.get<3>(); }
    bool if_partition_not_exists() const { return fields_.get<4>(); }
    bool by_name() const { return fields_.get<5>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryParsedStatement::Trace(visitor); fields_.Trace(visitor); }
    Ptr clone() const override {
        return CurrentOrigin::with_origin(origin(), [&]() -> Ptr {
            // Source TreeNode.clone inspects every Product plan field against
            // containsChild (structural set membership), not just child slots.
            // A hidden table structurally equal to query is cloned too.
            const auto target = table()->fast_equals(*query()) ? table()->clone() : table();
            auto access = CurrentAccess::get();
            const auto result = NodeFactory<InsertIntoStatement>::make(access, target, partition_spec(), user_specified_cols(), query()->clone(), overwrite(), if_partition_not_exists(), by_name());
            result->copy_tags_from(*this);
            return result;
        });
    }
    std::string node_name() const override { return "InsertIntoStatement"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table()->as_code() + ',' + partitions_text() + ',' + columns_text() + ',' + query()->as_code() + ',' + (overwrite() ? "true" : "false") + ',' + (if_partition_not_exists() ? "true" : "false") + ',' + (by_name() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"table", table()->to_json()}, {"partitionSpec", partitions_text()}, {"userSpecifiedCols", columns_text()}, {"query", query()->to_json()}, {"overwrite", overwrite() ? "true" : "false"}, {"ifPartitionNotExists", if_partition_not_exists() ? "true" : "false"}, {"byName", by_name() ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("InsertIntoStatement requires one query child");
        auto access = CurrentAccess::get(); return NodeFactory<InsertIntoStatement>::make(access, table(), partition_spec(), user_specified_cols(), children[0], overwrite(), if_partition_not_exists(), by_name());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("InsertIntoStatement has no expression fields");
        return copy_with_children({query()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const InsertIntoStatement &>(plan);
        return table()->fast_equals(*other.table()) && partition_spec() == other.partition_spec() && user_specified_cols() == other.user_specified_cols() &&
            overwrite() == other.overwrite() && if_partition_not_exists() == other.if_partition_not_exists() && by_name() == other.by_name();
    }
    size_t parameter_hash() const override {
        size_t hash = table()->hash_code();
        for (const auto &entry : partition_spec()) { hash = hash * 31 + std::hash<std::string>{}(entry.first); hash = hash * 31 + entry.second.has_value(); if (entry.second) hash = hash * 31 + std::hash<std::string>{}(*entry.second); }
        for (const auto &column : user_specified_cols()) hash = hash * 31 + std::hash<std::string>{}(column);
        return ((hash * 31 + size_t(overwrite())) * 31 + size_t(if_partition_not_exists())) * 31 + size_t(by_name());
    }
private:
    std::string partitions_text() const { std::string text = "{"; for (const auto &entry : partition_spec()) { if (text.size() > 1) text += ','; text += quote_json(entry.first) + ':' + (entry.second ? quote_json(*entry.second) : "null"); } return text + '}'; }
    std::string columns_text() const { std::string text = "["; for (const auto &column : user_specified_cols()) { if (text.size() > 1) text += ','; text += quote_json(column); } return text + ']'; }
    Fields fields_;
};
} // namespace lemo::catalyst
