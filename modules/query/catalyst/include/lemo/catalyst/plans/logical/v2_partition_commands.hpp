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
#include "lemo/catalyst/analysis/partition_spec.hpp"
#include "lemo/catalyst/plans/logical/v2_show_commands.hpp"
namespace lemo::catalyst {
class V2PartitionCommand : public UnaryCommand {
protected:
    using UnaryCommand::UnaryCommand;
public:
    Ptr table() const { return child(); }
    virtual bool allow_partial_partition_spec() const { return false; }
};
namespace partition_command_detail {
using SpecRef = PartitionSpec::Ref;
using Parts = std::vector<SpecRef>;
using StoredParts = std::vector<cppgc::Member<const PartitionSpec>>;
using StoredAttrs = std::vector<cppgc::Member<const Attribute>>;
inline cppgc::Member<const PartitionSpec> store(PlanningOwnerAccess &access, const SpecRef &spec) {
    if (!spec) throw std::invalid_argument("partition command requires PartitionSpec fields"); return access.member(spec);
}
inline StoredParts store(PlanningOwnerAccess &access, const Parts &parts) {
    StoredParts result; for (const auto &part : parts) result.push_back(store(access, part)); return result;
}
inline StoredAttrs store(PlanningOwnerAccess &access, const LogicalPlan::Attributes &attrs) {
    StoredAttrs result; for (const auto &attr : attrs) { if (!attr) throw std::invalid_argument("partition command output requires Attributes"); result.push_back(access.member(attr)); } return result;
}
inline SpecRef spec(const Expression::Ptr &expression) {
    const auto result = CurrentAccess::get().cast<const PartitionSpec>(expression);
    if (!result) throw std::invalid_argument("partition command expression must be PartitionSpec"); return result;
}
inline AttributePtr attr(const Expression::Ptr &expression) {
    const auto result = CurrentAccess::get().cast<const Attribute>(expression);
    if (!result) throw std::invalid_argument("partition command output expression must be Attribute"); return result;
}
inline std::string specs_json(const Parts &parts, bool code = false) {
    std::string text = "["; for (const auto &part : parts) { if (text.size() > 1) text += ','; text += code ? part->as_code() : part->to_json(); } return text + ']';
}
inline std::string attrs_json(const LogicalPlan::Attributes &attrs, bool code = false) {
    std::string text = "["; for (const auto &attr : attrs) { if (text.size() > 1) text += ','; text += code ? attr->as_code() : attr->to_json(); } return text + ']';
}
}
class ShowTablePartition final : public V2PartitionCommand {
private:
    using Fields = PlanningFields<cppgc::Member<const PartitionSpec>, partition_command_detail::StoredAttrs>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<ShowTablePartition>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, PartitionSpec::Ref partition_spec, Attributes output = ShowTablesUtils::get_output_attrs()) {
        return {capture_origin(), UnaryLike<Command>::prepare_children(access, {std::move(table)}),
            Fields(std::make_tuple(partition_command_detail::store(access, partition_spec), partition_command_detail::store(access, output)))};
    }
public:
    ShowTablePartition(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : V2PartitionCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    PartitionSpec::Ref partition_spec() const { return CurrentAccess::get().local(fields_.get<0>()); }
    Attributes output() const override { auto access = CurrentAccess::get(); return FieldRead<partition_command_detail::StoredAttrs>::read(access, fields_.get<1>()); }
    void Trace(cppgc::Visitor *visitor) const override { V2PartitionCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ShowTablePartition"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table()->as_code() + ',' + partition_spec()->as_code() + ',' + partition_command_detail::attrs_json(output(), true); }
    JsonFields json_fields() const override { return {{"table", table()->to_json()}, {"partitionSpec", partition_spec()->to_json()}, {"output", partition_command_detail::attrs_json(output())}}; }
protected:
    Expressions expression_arguments() const override {
        Expressions result;
        result.push_back(partition_spec());
        for (const auto &value : output()) result.push_back(value);
        return result;
    }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get(); return NodeFactory<ShowTablePartition>::make(access, children.at(0), partition_spec(), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("partition command expression arity");
        size_t index = 0;
        const auto new_partition_spec = partition_command_detail::spec(expressions.at(index++));
        Attributes new_output; for (size_t i = 0; i < output().size(); ++i) new_output.push_back(partition_command_detail::attr(expressions.at(index++)));
        auto access = CurrentAccess::get(); return NodeFactory<ShowTablePartition>::make(access, table(), std::move(new_partition_spec), std::move(new_output));
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const ShowTablePartition &>(plan);
        if (!partition_spec()->fast_equals(*other.partition_spec())) return false;
        const auto own_output = output(), their_output = other.output();
        if (own_output.size() != their_output.size()) return false;
        for (size_t i = 0; i < own_output.size(); ++i) if (!own_output[i]->fast_equals(*their_output[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0; const auto mix = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        mix(partition_spec()->hash_code());
        for (const auto &value : output()) mix(value->hash_code());
        return hash;
    }
private:
    Fields fields_;
};
class AddPartitions final : public V2PartitionCommand {
private:
    using Fields = PlanningFields<partition_command_detail::StoredParts, bool>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<AddPartitions>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, partition_command_detail::Parts parts, bool if_not_exists) {
        return {capture_origin(), UnaryLike<Command>::prepare_children(access, {std::move(table)}),
            Fields(std::make_tuple(partition_command_detail::store(access, parts), if_not_exists))};
    }
public:
    AddPartitions(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : V2PartitionCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    partition_command_detail::Parts parts() const { auto access = CurrentAccess::get(); return FieldRead<partition_command_detail::StoredParts>::read(access, fields_.get<0>()); }
    bool if_not_exists() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { V2PartitionCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "AddPartitions"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table()->as_code() + ',' + partition_command_detail::specs_json(parts(), true) + ',' + (if_not_exists() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"table", table()->to_json()}, {"parts", partition_command_detail::specs_json(parts())}, {"ifNotExists", (if_not_exists() ? "true" : "false")}}; }
protected:
    Expressions expression_arguments() const override {
        Expressions result;
        for (const auto &value : parts()) result.push_back(value);
        return result;
    }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get(); return NodeFactory<AddPartitions>::make(access, children.at(0), parts(), if_not_exists());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("partition command expression arity");
        size_t index = 0;
        partition_command_detail::Parts new_parts; for (size_t i = 0; i < parts().size(); ++i) new_parts.push_back(partition_command_detail::spec(expressions.at(index++)));
        auto access = CurrentAccess::get(); return NodeFactory<AddPartitions>::make(access, table(), std::move(new_parts), if_not_exists());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const AddPartitions &>(plan);
        const auto own_parts = parts(), their_parts = other.parts();
        if (own_parts.size() != their_parts.size()) return false;
        for (size_t i = 0; i < own_parts.size(); ++i) if (!own_parts[i]->fast_equals(*their_parts[i])) return false;
        if (if_not_exists() != other.if_not_exists()) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0; const auto mix = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        for (const auto &value : parts()) mix(value->hash_code());
        mix(size_t(if_not_exists()));
        return hash;
    }
private:
    Fields fields_;
};
class DropPartitions final : public V2PartitionCommand {
private:
    using Fields = PlanningFields<partition_command_detail::StoredParts, bool, bool>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<DropPartitions>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, partition_command_detail::Parts parts, bool if_exists, bool purge) {
        return {capture_origin(), UnaryLike<Command>::prepare_children(access, {std::move(table)}),
            Fields(std::make_tuple(partition_command_detail::store(access, parts), if_exists, purge))};
    }
public:
    DropPartitions(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : V2PartitionCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    partition_command_detail::Parts parts() const { auto access = CurrentAccess::get(); return FieldRead<partition_command_detail::StoredParts>::read(access, fields_.get<0>()); }
    bool if_exists() const { return fields_.get<1>(); }
    bool purge() const { return fields_.get<2>(); }
    void Trace(cppgc::Visitor *visitor) const override { V2PartitionCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "DropPartitions"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table()->as_code() + ',' + partition_command_detail::specs_json(parts(), true) + ',' + (if_exists() ? "true" : "false") + ',' + (purge() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"table", table()->to_json()}, {"parts", partition_command_detail::specs_json(parts())}, {"ifExists", (if_exists() ? "true" : "false")}, {"purge", (purge() ? "true" : "false")}}; }
protected:
    Expressions expression_arguments() const override {
        Expressions result;
        for (const auto &value : parts()) result.push_back(value);
        return result;
    }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get(); return NodeFactory<DropPartitions>::make(access, children.at(0), parts(), if_exists(), purge());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("partition command expression arity");
        size_t index = 0;
        partition_command_detail::Parts new_parts; for (size_t i = 0; i < parts().size(); ++i) new_parts.push_back(partition_command_detail::spec(expressions.at(index++)));
        auto access = CurrentAccess::get(); return NodeFactory<DropPartitions>::make(access, table(), std::move(new_parts), if_exists(), purge());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const DropPartitions &>(plan);
        const auto own_parts = parts(), their_parts = other.parts();
        if (own_parts.size() != their_parts.size()) return false;
        for (size_t i = 0; i < own_parts.size(); ++i) if (!own_parts[i]->fast_equals(*their_parts[i])) return false;
        if (if_exists() != other.if_exists()) return false;
        if (purge() != other.purge()) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0; const auto mix = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        for (const auto &value : parts()) mix(value->hash_code());
        mix(size_t(if_exists()));
        mix(size_t(purge()));
        return hash;
    }
private:
    Fields fields_;
};
class RenamePartitions final : public V2PartitionCommand {
private:
    using Fields = PlanningFields<cppgc::Member<const PartitionSpec>, cppgc::Member<const PartitionSpec>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<RenamePartitions>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, PartitionSpec::Ref from, PartitionSpec::Ref to) {
        return {capture_origin(), UnaryLike<Command>::prepare_children(access, {std::move(table)}),
            Fields(std::make_tuple(partition_command_detail::store(access, from), partition_command_detail::store(access, to)))};
    }
public:
    RenamePartitions(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : V2PartitionCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    PartitionSpec::Ref from() const { return CurrentAccess::get().local(fields_.get<0>()); }
    PartitionSpec::Ref to() const { return CurrentAccess::get().local(fields_.get<1>()); }
    void Trace(cppgc::Visitor *visitor) const override { V2PartitionCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "RenamePartitions"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table()->as_code() + ',' + from()->as_code() + ',' + to()->as_code(); }
    JsonFields json_fields() const override { return {{"table", table()->to_json()}, {"from", from()->to_json()}, {"to", to()->to_json()}}; }
protected:
    Expressions expression_arguments() const override {
        Expressions result;
        result.push_back(from());
        result.push_back(to());
        return result;
    }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get(); return NodeFactory<RenamePartitions>::make(access, children.at(0), from(), to());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("partition command expression arity");
        size_t index = 0;
        const auto new_from = partition_command_detail::spec(expressions.at(index++));
        const auto new_to = partition_command_detail::spec(expressions.at(index++));
        auto access = CurrentAccess::get(); return NodeFactory<RenamePartitions>::make(access, table(), std::move(new_from), std::move(new_to));
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const RenamePartitions &>(plan);
        if (!from()->fast_equals(*other.from())) return false;
        if (!to()->fast_equals(*other.to())) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0; const auto mix = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        mix(from()->hash_code());
        mix(to()->hash_code());
        return hash;
    }
private:
    Fields fields_;
};
class TruncatePartition final : public V2PartitionCommand {
private:
    using Fields = PlanningFields<cppgc::Member<const PartitionSpec>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<TruncatePartition>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, PartitionSpec::Ref partition_spec) {
        return {capture_origin(), UnaryLike<Command>::prepare_children(access, {std::move(table)}),
            Fields(std::make_tuple(partition_command_detail::store(access, partition_spec)))};
    }
public:
    TruncatePartition(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : V2PartitionCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    PartitionSpec::Ref partition_spec() const { return CurrentAccess::get().local(fields_.get<0>()); }
    bool allow_partial_partition_spec() const override { return true; }
    void Trace(cppgc::Visitor *visitor) const override { V2PartitionCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "TruncatePartition"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table()->as_code() + ',' + partition_spec()->as_code(); }
    JsonFields json_fields() const override { return {{"table", table()->to_json()}, {"partitionSpec", partition_spec()->to_json()}}; }
protected:
    Expressions expression_arguments() const override {
        Expressions result;
        result.push_back(partition_spec());
        return result;
    }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get(); return NodeFactory<TruncatePartition>::make(access, children.at(0), partition_spec());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("partition command expression arity");
        size_t index = 0;
        const auto new_partition_spec = partition_command_detail::spec(expressions.at(index++));
        auto access = CurrentAccess::get(); return NodeFactory<TruncatePartition>::make(access, table(), std::move(new_partition_spec));
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const TruncatePartition &>(plan);
        if (!partition_spec()->fast_equals(*other.partition_spec())) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0; const auto mix = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        mix(partition_spec()->hash_code());
        return hash;
    }
private:
    Fields fields_;
};
class ShowPartitions final : public V2PartitionCommand {
public:
    static Attributes get_output_attrs() { auto access = CurrentAccess::get(); return {NodeFactory<AttributeReference>::make(access, "partition", duckdb::LogicalType::VARCHAR, false)}; }
private:
    using Fields = PlanningFields<std::optional<cppgc::Member<const PartitionSpec>>, partition_command_detail::StoredAttrs>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<ShowPartitions>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, std::optional<PartitionSpec::Ref> pattern, Attributes output = get_output_attrs()) {
        std::optional<cppgc::Member<const PartitionSpec>> stored_pattern; if (pattern) stored_pattern = partition_command_detail::store(access, *pattern);
        return {capture_origin(), UnaryLike<Command>::prepare_children(access, {std::move(table)}),
            Fields(std::make_tuple(std::move(stored_pattern), partition_command_detail::store(access, output)))};
    }
public:
    ShowPartitions(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : V2PartitionCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    std::optional<PartitionSpec::Ref> pattern() const { return fields_.get<0>() ? std::optional<PartitionSpec::Ref>(CurrentAccess::get().local(*fields_.get<0>())) : std::nullopt; }
    Attributes output() const override { auto access = CurrentAccess::get(); return FieldRead<partition_command_detail::StoredAttrs>::read(access, fields_.get<1>()); }
    bool allow_partial_partition_spec() const override { return true; }
    void Trace(cppgc::Visitor *visitor) const override { V2PartitionCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ShowPartitions"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table()->as_code() + ',' + (pattern() ? (*pattern())->as_code() : "null") + ',' + partition_command_detail::attrs_json(output(), true); }
    JsonFields json_fields() const override { return {{"table", table()->to_json()}, {"pattern", (pattern() ? (*pattern())->to_json() : "null")}, {"output", partition_command_detail::attrs_json(output())}}; }
protected:
    Expressions expression_arguments() const override {
        Expressions result;
        if (pattern()) result.push_back(*pattern());
        for (const auto &value : output()) result.push_back(value);
        return result;
    }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get(); return NodeFactory<ShowPartitions>::make(access, children.at(0), pattern(), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("partition command expression arity");
        size_t index = 0;
        std::optional<PartitionSpec::Ref> new_pattern; if (pattern()) new_pattern = partition_command_detail::spec(expressions.at(index++));
        Attributes new_output; for (size_t i = 0; i < output().size(); ++i) new_output.push_back(partition_command_detail::attr(expressions.at(index++)));
        auto access = CurrentAccess::get(); return NodeFactory<ShowPartitions>::make(access, table(), std::move(new_pattern), std::move(new_output));
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const ShowPartitions &>(plan);
        if (bool(pattern()) != bool(other.pattern()) || (pattern() && !(*pattern())->fast_equals(**other.pattern()))) return false;
        const auto own_output = output(), their_output = other.output();
        if (own_output.size() != their_output.size()) return false;
        for (size_t i = 0; i < own_output.size(); ++i) if (!own_output[i]->fast_equals(*their_output[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0; const auto mix = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        mix(bool(pattern())); if (pattern()) mix((*pattern())->hash_code());
        for (const auto &value : output()) mix(value->hash_code());
        return hash;
    }
private:
    Fields fields_;
};
} // namespace lemo::catalyst
