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
#include "lemo/catalyst/plans/logical/command.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
namespace lemo::catalyst {
struct DescribeCommandSchema final {
    static LogicalPlan::Attributes describe_json_table_attributes() {
        return {attribute("json_metadata", false, "JSON metadata of the table")};
    }
    static LogicalPlan::Attributes describe_table_attributes() {
        return {attribute("col_name", false, "name of the column"),
            attribute("data_type", false, "data type of the column"),
            attribute("comment", true, "comment of the column")};
    }
    static LogicalPlan::Attributes describe_column_attributes() {
        return {attribute("info_name", false, "name of the column info"),
            attribute("info_value", false, "value of the column info")};
    }
private:
    static AttributePtr attribute(std::string name, bool nullable, std::string comment) {
        auto access = CurrentAccess::get();
        return NodeFactory<AttributeReference>::make(access, std::move(name), duckdb::LogicalType::VARCHAR, nullable,
            MetadataBuilder().put("comment", std::move(comment)).build());
    }
};
class DescribeRelation final : public UnaryCommand {
public:
    using PartitionSpec = std::map<std::string, std::string>;
    static Attributes get_output_attrs() { return DescribeCommandSchema::describe_table_attributes(); }
private:
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<Command>::PreparedChildren children;
        std::tuple<PartitionSpec, bool, StoredOutput> fields;
    };
    friend struct NodeFactory<DescribeRelation>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr relation, PartitionSpec partition_spec,
            bool is_extended, Attributes output = get_output_attrs()) {
        Children raw_children{std::move(relation)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        StoredOutput stored;
        for (const auto &attribute : output) {
            if (!attribute) throw std::invalid_argument("null describe output Attribute");
            stored.push_back(access.member(attribute));
        }
        return {std::move(origin), std::move(children), {std::move(partition_spec), is_extended, std::move(stored)}};
    }
public:
    DescribeRelation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr relation() const { return child(); }
    const PartitionSpec &partition_spec() const { return fields_.get<0>(); }
    bool is_extended() const { return fields_.get<1>(); }
    Attributes output() const override {
        auto access = CurrentAccess::get();
        Attributes result;
        for (const auto &attribute : fields_.get<2>()) result.push_back(access.local(attribute));
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "DescribeRelation"; }
    std::string arg_string(int32_t) const override { return partition_json() + ',' + (is_extended() ? "true" : "false"); }
    std::string code_arguments() const override { return relation()->as_code() + ',' + arg_string(0) + ',' + output_json(); }
    JsonFields json_fields() const override {
        return {{"relation", relation()->to_json()}, {"partitionSpec", partition_json()},
            {"isExtended", is_extended() ? "true" : "false"}, {"output", output_json()}};
    }
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<DescribeRelation>::make(access, children.at(0), partition_spec(), is_extended(), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (const auto &expression : expressions) {
            auto attribute = access.cast<const Attribute>(expression);
            if (!attribute) throw std::invalid_argument("describe output must contain Attributes");
            attrs.push_back(std::move(attribute));
        }
        return NodeFactory<DescribeRelation>::make(access, relation(), partition_spec(), is_extended(), std::move(attrs));
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const DescribeRelation &>(plan);
        if (partition_spec() != other.partition_spec() || is_extended() != other.is_extended()) return false;
        const auto own = output(), theirs = other.output();
        if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = is_extended();
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        for (const auto &entry : partition_spec()) { add(std::hash<std::string>{}(entry.first)); add(std::hash<std::string>{}(entry.second)); }
        for (const auto &attribute : output()) add(attribute->hash_code());
        return hash;
    }
private:
    std::string partition_json() const {
        std::string result = "{";
        for (const auto &entry : partition_spec()) { if (result.size() > 1) result += ','; result += quote_json(entry.first) + ':' + quote_json(entry.second); }
        return result + '}';
    }
    std::string output_json() const {
        std::string result = "[";
        for (const auto &attribute : output()) { if (result.size() > 1) result += ','; result += attribute->to_json(); }
        return result + ']';
    }
    PlanningFields<PartitionSpec, bool, StoredOutput> fields_;
};
class DescribeColumn final : public UnaryCommand {
public:
    static Attributes get_output_attrs() { return DescribeCommandSchema::describe_column_attributes(); }
private:
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<Command>::PreparedChildren children;
        std::tuple<cppgc::Member<const Expression>, bool, StoredOutput> fields;
    };
    friend struct NodeFactory<DescribeColumn>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr relation, Expression::Ptr column,
            bool is_extended, Attributes output = get_output_attrs()) {
        Children raw_children{std::move(relation)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        if (!column) throw std::invalid_argument("null described column expression");
        StoredOutput stored;
        for (const auto &attribute : output) {
            if (!attribute) throw std::invalid_argument("null describe output Attribute");
            stored.push_back(access.member(attribute));
        }
        return {std::move(origin), std::move(children), {access.member(column), is_extended, std::move(stored)}};
    }
public:
    DescribeColumn(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr relation() const { return child(); }
    Expression::Ptr column() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    bool is_extended() const { return fields_.get<1>(); }
    Attributes output() const override {
        auto access = CurrentAccess::get();
        Attributes result;
        for (const auto &attribute : fields_.get<2>()) result.push_back(access.local(attribute));
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "DescribeColumn"; }
    std::string arg_string(int32_t max_fields) const override { return column()->simple_string(max_fields) + ',' + (is_extended() ? "true" : "false"); }
    std::string code_arguments() const override { return relation()->as_code() + ',' + column()->as_code() + ',' + (is_extended() ? "true" : "false") + ',' + output_json(); }
    JsonFields json_fields() const override { return {{"relation", relation()->to_json()}, {"column", column()->to_json()}, {"isExtended", is_extended() ? "true" : "false"}, {"output", output_json()}}; }
protected:
    Expressions expression_arguments() const override {
        Expressions result{column()};
        const auto attrs = output();
        result.insert(result.end(), attrs.begin(), attrs.end());
        return result;
    }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<DescribeColumn>::make(access, children.at(0), column(), is_extended(), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.empty()) throw std::invalid_argument("described column expression is required");
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (size_t i = 1; i < expressions.size(); ++i) {
            auto attribute = access.cast<const Attribute>(expressions[i]);
            if (!attribute) throw std::invalid_argument("describe output must contain Attributes");
            attrs.push_back(std::move(attribute));
        }
        return NodeFactory<DescribeColumn>::make(access, relation(), expressions[0], is_extended(), std::move(attrs));
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const DescribeColumn &>(plan);
        if (!column()->fast_equals(*other.column()) || is_extended() != other.is_extended()) return false;
        const auto own = output(), theirs = other.output();
        if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = column()->hash_code() * 31U + size_t(is_extended());
        for (const auto &attribute : output()) hash ^= attribute->hash_code() + (hash << 6) + (hash >> 2);
        return hash;
    }
private:
    std::string output_json() const {
        std::string result = "[";
        for (const auto &attribute : output()) { if (result.size() > 1) result += ','; result += attribute->to_json(); }
        return result + ']';
    }
    PlanningFields<cppgc::Member<const Expression>, bool, StoredOutput> fields_;
};
} // namespace lemo::catalyst
