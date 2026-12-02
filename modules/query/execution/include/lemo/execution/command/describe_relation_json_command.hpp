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
class DescribeRelationJsonCommand final : public UnaryRunnableCommand {
public:
    using PartitionSpec = std::map<std::string, std::string>;
    static Attributes get_output_attrs() {
        auto access = CurrentAccess::get();
        const auto metadata = catalyst::MetadataBuilder{}.put("comment", std::string("JSON metadata of the table")).build();
        return {catalyst::NodeFactory<catalyst::AttributeReference>::make(access, "json_metadata", duckdb::LogicalType::VARCHAR, false, metadata)};
    }
private:
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<PartitionSpec, bool, StoredOutput> fields; };
    friend struct catalyst::NodeFactory<DescribeRelationJsonCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, PartitionSpec partition_spec, bool is_extended, Attributes output) {
        auto origin = capture_origin();
        auto children = catalyst::UnaryLike<RunnableCommand>::prepare_children(access, {std::move(child)});
        StoredOutput stored;
        for (const auto &attr : output) {
            if (!attr) throw std::invalid_argument("DescribeRelationJsonCommand requires output Attributes");
            stored.push_back(access.member(attr));
        }
        return {std::move(origin), std::move(children), {std::move(partition_spec), is_extended, std::move(stored)}};
    }
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, PartitionSpec partition_spec, bool is_extended) {
        return prepare(access, std::move(child), std::move(partition_spec), is_extended, get_output_attrs());
    }
public:
    DescribeRelationJsonCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const PartitionSpec &partition_spec() const { return fields_.get<0>(); }
    bool is_extended() const { return fields_.get<1>(); }
    Attributes output() const override { auto access = CurrentAccess::get(); return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<2>()); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("DescribeRelationJsonCommand LP has no enabled metadata JSON consumer"); }
    std::string node_name() const override { return "DescribeRelationJsonCommand"; }
    std::string arg_string(int32_t) const override { return table_description_detail::json(partition_spec()) + ',' + (is_extended() ? "true" : "false"); }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(0) + ',' + output_json(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"partitionSpec", table_description_detail::json(partition_spec())}, {"isExtended", is_extended() ? "true" : "false"}, {"output", output_json()}}; }
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<DescribeRelationJsonCommand>::make(access, children.at(0), partition_spec(), is_extended(), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != fields_.get<2>().size()) throw std::invalid_argument("DescribeRelationJsonCommand output arity");
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (const auto &expr : expressions) {
            const auto attr = access.cast<const catalyst::Attribute>(expr);
            if (!attr) throw std::invalid_argument("DescribeRelationJsonCommand output requires Attribute");
            attrs.push_back(attr);
        }
        return catalyst::NodeFactory<DescribeRelationJsonCommand>::make(access, child(), partition_spec(), is_extended(), std::move(attrs));
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const DescribeRelationJsonCommand &>(plan);
        if (partition_spec() != other.partition_spec() || is_extended() != other.is_extended()) return false;
        const auto own = output(), theirs = other.output();
        if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = std::hash<std::string>{}(table_description_detail::json(partition_spec()));
        hash ^= size_t(is_extended()) + (hash << 6) + (hash >> 2);
        for (const auto &attr : output()) hash ^= attr->hash_code() + (hash << 6) + (hash >> 2);
        return hash;
    }
private:
    std::string output_json() const {
        std::string text = "[";
        for (const auto &attr : output()) { if (text.size() > 1) text += ','; text += attr->to_json(); }
        return text + ']';
    }
    catalyst::PlanningFields<PartitionSpec, bool, StoredOutput> fields_;
};
} // namespace lemo::execution::command
