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

// Apache Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/detail/batch_pp_fields.hpp"
#include "lemo/execution/datasources/v2/v2_command_exec.hpp"
#include "lemo/execution/unit_function0.hpp"
#include "lemo/catalyst/catalog/supports_partition_management.hpp"
#include "lemo/catalyst/catalog/table_catalog.hpp"
#include "lemo/catalyst/analysis/partition_spec.hpp"
namespace lemo::execution::datasources::v2 {
class AddPartitionExec final : public LeafV2CommandExec {
    using Shape = LeafV2CommandExec;
    using Field0 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::SupportsPartitionManagement>>::Stored;
    using Field1 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::ResolvedPartitionSpec>>>::Stored;
    using Field2 = typename catalyst::FieldCodec<bool>::Stored;
    using Field3 = typename catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1, Field2, Field3>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; PreparedSession session; Fields fields; };
    friend struct catalyst::NodeFactory<AddPartitionExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            QueryExecutionSession::Ptr session,
            PlanningBorrow<const catalyst::SupportsPartitionManagement> table,
            std::vector<PlanningBorrow<const catalyst::ResolvedPartitionSpec>> part_specs,
            bool ignore_if_exists,
            PlanningBorrow<const UnitFunction0> refresh_cache) {
        if (!table || !access.cast<const catalyst::Table>(table)) throw std::invalid_argument("AddPartitionExec requires table");
        for (auto v : part_specs) if (!v) throw std::invalid_argument("AddPartitionExec has null part_specs element");
        if (!refresh_cache) throw std::invalid_argument("AddPartitionExec requires refresh_cache");
        auto base = prepare_children(access, {});

        return {capture_origin(), std::move(base), prepare_session(access, session), Fields(std::make_tuple(catalyst::FieldCodec<PlanningBorrow<const catalyst::SupportsPartitionManagement>>::store(access, table),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::ResolvedPartitionSpec>>>::store(access, part_specs),
            catalyst::FieldCodec<bool>::store(access, ignore_if_exists),
            catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::store(access, refresh_cache)))};
    }
public:
    AddPartitionExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.children), std::move(args.origin), args.session), fields_(std::move(args.fields)) {}
    PlanningBorrow<const catalyst::SupportsPartitionManagement> table() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    std::vector<PlanningBorrow<const catalyst::ResolvedPartitionSpec>> part_specs() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field1>::read(access, fields_.get<1>()); }
    bool ignore_if_exists() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field2>::read(access, fields_.get<2>()); }
    PlanningBorrow<const UnitFunction0> refresh_cache() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field3>::read(access, fields_.get<3>()); }
    std::string node_name() const override { return "AddPartition"; }
    std::string arg_string(int32_t max_fields) const override {
        return "table=" + batch_pp_detail::describe(table(), max_fields) + ", " +
            "part_specs=" + batch_pp_detail::describe(part_specs(), max_fields) + ", " +
            "ignore_if_exists=" + batch_pp_detail::describe(ignore_if_exists(), max_fields) + ", " +
            "refresh_cache=" + batch_pp_detail::describe(refresh_cache(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"table", batch_pp_detail::json(table())},
            {"partSpecs", batch_pp_detail::json(part_specs())},
            {"ignoreIfExists", batch_pp_detail::json(ignore_if_exists())},
            {"refreshCache", batch_pp_detail::json(refresh_cache())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    Attributes output() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(part_specs()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 0) throw std::invalid_argument("AddPartitionExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<AddPartitionExec>::make(access, session(), table(), part_specs(), ignore_if_exists(), refresh_cache());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto part_specs_new = rewrite.rewrite(part_specs());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<AddPartitionExec>::make(access, session(), table(), part_specs_new, ignore_if_exists(), refresh_cache());
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const AddPartitionExec &>(plan);
        return batch_pp_detail::same(table(), other.table()) && batch_pp_detail::same(part_specs(), other.part_specs()) && batch_pp_detail::same(ignore_if_exists(), other.ignore_if_exists()) && batch_pp_detail::same(refresh_cache(), other.refresh_cache());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(table());
        hash = hash * 31U + batch_pp_detail::hash(part_specs());
        hash = hash * 31U + batch_pp_detail::hash(ignore_if_exists());
        hash = hash * 31U + batch_pp_detail::hash(refresh_cache());
        return hash;
    }
    CollectedPlanResult::Ptr run() const override;
private:
    Fields fields_;

};
class DropPartitionExec final : public LeafV2CommandExec {
    using Shape = LeafV2CommandExec;
    using Field0 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::SupportsPartitionManagement>>::Stored;
    using Field1 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::ResolvedPartitionSpec>>>::Stored;
    using Field2 = typename catalyst::FieldCodec<bool>::Stored;
    using Field3 = typename catalyst::FieldCodec<bool>::Stored;
    using Field4 = typename catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1, Field2, Field3, Field4>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; PreparedSession session; Fields fields; };
    friend struct catalyst::NodeFactory<DropPartitionExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            QueryExecutionSession::Ptr session,
            PlanningBorrow<const catalyst::SupportsPartitionManagement> table,
            std::vector<PlanningBorrow<const catalyst::ResolvedPartitionSpec>> part_specs,
            bool ignore_if_not_exists,
            bool purge,
            PlanningBorrow<const UnitFunction0> refresh_cache) {
        if (!table || !access.cast<const catalyst::Table>(table)) throw std::invalid_argument("DropPartitionExec requires table");
        for (auto v : part_specs) if (!v) throw std::invalid_argument("DropPartitionExec has null part_specs element");
        if (!refresh_cache) throw std::invalid_argument("DropPartitionExec requires refresh_cache");
        auto base = prepare_children(access, {});

        return {capture_origin(), std::move(base), prepare_session(access, session), Fields(std::make_tuple(catalyst::FieldCodec<PlanningBorrow<const catalyst::SupportsPartitionManagement>>::store(access, table),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::ResolvedPartitionSpec>>>::store(access, part_specs),
            catalyst::FieldCodec<bool>::store(access, ignore_if_not_exists),
            catalyst::FieldCodec<bool>::store(access, purge),
            catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::store(access, refresh_cache)))};
    }
public:
    DropPartitionExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.children), std::move(args.origin), args.session), fields_(std::move(args.fields)) {}
    PlanningBorrow<const catalyst::SupportsPartitionManagement> table() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    std::vector<PlanningBorrow<const catalyst::ResolvedPartitionSpec>> part_specs() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field1>::read(access, fields_.get<1>()); }
    bool ignore_if_not_exists() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field2>::read(access, fields_.get<2>()); }
    bool purge() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field2>::read(access, fields_.get<3>()); }
    PlanningBorrow<const UnitFunction0> refresh_cache() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field4>::read(access, fields_.get<4>()); }
    std::string node_name() const override { return "DropPartition"; }
    std::string arg_string(int32_t max_fields) const override {
        return "table=" + batch_pp_detail::describe(table(), max_fields) + ", " +
            "part_specs=" + batch_pp_detail::describe(part_specs(), max_fields) + ", " +
            "ignore_if_not_exists=" + batch_pp_detail::describe(ignore_if_not_exists(), max_fields) + ", " +
            "purge=" + batch_pp_detail::describe(purge(), max_fields) + ", " +
            "refresh_cache=" + batch_pp_detail::describe(refresh_cache(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"table", batch_pp_detail::json(table())},
            {"partSpecs", batch_pp_detail::json(part_specs())},
            {"ignoreIfNotExists", batch_pp_detail::json(ignore_if_not_exists())},
            {"purge", batch_pp_detail::json(purge())},
            {"refreshCache", batch_pp_detail::json(refresh_cache())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    Attributes output() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(part_specs()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 0) throw std::invalid_argument("DropPartitionExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<DropPartitionExec>::make(access, session(), table(), part_specs(), ignore_if_not_exists(), purge(), refresh_cache());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto part_specs_new = rewrite.rewrite(part_specs());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<DropPartitionExec>::make(access, session(), table(), part_specs_new, ignore_if_not_exists(), purge(), refresh_cache());
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const DropPartitionExec &>(plan);
        return batch_pp_detail::same(table(), other.table()) && batch_pp_detail::same(part_specs(), other.part_specs()) && batch_pp_detail::same(ignore_if_not_exists(), other.ignore_if_not_exists()) && batch_pp_detail::same(purge(), other.purge()) && batch_pp_detail::same(refresh_cache(), other.refresh_cache());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(table());
        hash = hash * 31U + batch_pp_detail::hash(part_specs());
        hash = hash * 31U + batch_pp_detail::hash(ignore_if_not_exists());
        hash = hash * 31U + batch_pp_detail::hash(purge());
        hash = hash * 31U + batch_pp_detail::hash(refresh_cache());
        return hash;
    }
    CollectedPlanResult::Ptr run() const override;
private:
    Fields fields_;

};
class RenamePartitionExec final : public LeafV2CommandExec {
    using Shape = LeafV2CommandExec;
    using Field0 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::SupportsPartitionManagement>>::Stored;
    using Field1 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::ResolvedPartitionSpec>>::Stored;
    using Field2 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::ResolvedPartitionSpec>>::Stored;
    using Field3 = typename catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1, Field2, Field3>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; PreparedSession session; Fields fields; };
    friend struct catalyst::NodeFactory<RenamePartitionExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            QueryExecutionSession::Ptr session,
            PlanningBorrow<const catalyst::SupportsPartitionManagement> table,
            PlanningBorrow<const catalyst::ResolvedPartitionSpec> from,
            PlanningBorrow<const catalyst::ResolvedPartitionSpec> to,
            PlanningBorrow<const UnitFunction0> refresh_cache) {
        if (!table || !access.cast<const catalyst::Table>(table)) throw std::invalid_argument("RenamePartitionExec requires table");
        if (!from) throw std::invalid_argument("RenamePartitionExec requires from");
        if (!to) throw std::invalid_argument("RenamePartitionExec requires to");
        if (!refresh_cache) throw std::invalid_argument("RenamePartitionExec requires refresh_cache");
        auto base = prepare_children(access, {});

        return {capture_origin(), std::move(base), prepare_session(access, session), Fields(std::make_tuple(catalyst::FieldCodec<PlanningBorrow<const catalyst::SupportsPartitionManagement>>::store(access, table),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::ResolvedPartitionSpec>>::store(access, from),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::ResolvedPartitionSpec>>::store(access, to),
            catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::store(access, refresh_cache)))};
    }
public:
    RenamePartitionExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.children), std::move(args.origin), args.session), fields_(std::move(args.fields)) {}
    PlanningBorrow<const catalyst::SupportsPartitionManagement> table() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    PlanningBorrow<const catalyst::ResolvedPartitionSpec> from() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field1>::read(access, fields_.get<1>()); }
    PlanningBorrow<const catalyst::ResolvedPartitionSpec> to() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field1>::read(access, fields_.get<2>()); }
    PlanningBorrow<const UnitFunction0> refresh_cache() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field3>::read(access, fields_.get<3>()); }
    std::string node_name() const override { return "RenamePartition"; }
    std::string arg_string(int32_t max_fields) const override {
        return "table=" + batch_pp_detail::describe(table(), max_fields) + ", " +
            "from=" + batch_pp_detail::describe(from(), max_fields) + ", " +
            "to=" + batch_pp_detail::describe(to(), max_fields) + ", " +
            "refresh_cache=" + batch_pp_detail::describe(refresh_cache(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"table", batch_pp_detail::json(table())},
            {"from", batch_pp_detail::json(from())},
            {"to", batch_pp_detail::json(to())},
            {"refreshCache", batch_pp_detail::json(refresh_cache())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    Attributes output() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(from(), to()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 0) throw std::invalid_argument("RenamePartitionExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<RenamePartitionExec>::make(access, session(), table(), from(), to(), refresh_cache());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto from_new = rewrite.rewrite(from());
        auto to_new = rewrite.rewrite(to());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<RenamePartitionExec>::make(access, session(), table(), from_new, to_new, refresh_cache());
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const RenamePartitionExec &>(plan);
        return batch_pp_detail::same(table(), other.table()) && batch_pp_detail::same(from(), other.from()) && batch_pp_detail::same(to(), other.to()) && batch_pp_detail::same(refresh_cache(), other.refresh_cache());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(table());
        hash = hash * 31U + batch_pp_detail::hash(from());
        hash = hash * 31U + batch_pp_detail::hash(to());
        hash = hash * 31U + batch_pp_detail::hash(refresh_cache());
        return hash;
    }
    CollectedPlanResult::Ptr run() const override;
private:
    Fields fields_;

};
class TruncatePartitionExec final : public LeafV2CommandExec {
    using Shape = LeafV2CommandExec;
    using Field0 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::SupportsPartitionManagement>>::Stored;
    using Field1 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::ResolvedPartitionSpec>>::Stored;
    using Field2 = typename catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1, Field2>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; PreparedSession session; Fields fields; };
    friend struct catalyst::NodeFactory<TruncatePartitionExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            QueryExecutionSession::Ptr session,
            PlanningBorrow<const catalyst::SupportsPartitionManagement> table,
            PlanningBorrow<const catalyst::ResolvedPartitionSpec> part_spec,
            PlanningBorrow<const UnitFunction0> refresh_cache) {
        if (!table || !access.cast<const catalyst::Table>(table)) throw std::invalid_argument("TruncatePartitionExec requires table");
        if (!part_spec) throw std::invalid_argument("TruncatePartitionExec requires part_spec");
        if (!refresh_cache) throw std::invalid_argument("TruncatePartitionExec requires refresh_cache");
        auto base = prepare_children(access, {});

        return {capture_origin(), std::move(base), prepare_session(access, session), Fields(std::make_tuple(catalyst::FieldCodec<PlanningBorrow<const catalyst::SupportsPartitionManagement>>::store(access, table),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::ResolvedPartitionSpec>>::store(access, part_spec),
            catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::store(access, refresh_cache)))};
    }
public:
    TruncatePartitionExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.children), std::move(args.origin), args.session), fields_(std::move(args.fields)) {}
    PlanningBorrow<const catalyst::SupportsPartitionManagement> table() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    PlanningBorrow<const catalyst::ResolvedPartitionSpec> part_spec() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field1>::read(access, fields_.get<1>()); }
    PlanningBorrow<const UnitFunction0> refresh_cache() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field2>::read(access, fields_.get<2>()); }
    std::string node_name() const override { return "TruncatePartition"; }
    std::string arg_string(int32_t max_fields) const override {
        return "table=" + batch_pp_detail::describe(table(), max_fields) + ", " +
            "part_spec=" + batch_pp_detail::describe(part_spec(), max_fields) + ", " +
            "refresh_cache=" + batch_pp_detail::describe(refresh_cache(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"table", batch_pp_detail::json(table())},
            {"partSpec", batch_pp_detail::json(part_spec())},
            {"refreshCache", batch_pp_detail::json(refresh_cache())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    Attributes output() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(part_spec()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 0) throw std::invalid_argument("TruncatePartitionExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<TruncatePartitionExec>::make(access, session(), table(), part_spec(), refresh_cache());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto part_spec_new = rewrite.rewrite(part_spec());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<TruncatePartitionExec>::make(access, session(), table(), part_spec_new, refresh_cache());
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const TruncatePartitionExec &>(plan);
        return batch_pp_detail::same(table(), other.table()) && batch_pp_detail::same(part_spec(), other.part_spec()) && batch_pp_detail::same(refresh_cache(), other.refresh_cache());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(table());
        hash = hash * 31U + batch_pp_detail::hash(part_spec());
        hash = hash * 31U + batch_pp_detail::hash(refresh_cache());
        return hash;
    }
    CollectedPlanResult::Ptr run() const override;
private:
    Fields fields_;

};
class ShowPartitionsExec final : public V2CommandExecNode<LeafExecNode> {
    using Shape = V2CommandExecNode<LeafExecNode>;
    using Field0 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Field1 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::TableCatalog>>::Stored;
    using Field2 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::SupportsPartitionManagement>>::Stored;
    using Field3 = typename catalyst::FieldCodec<std::optional<PlanningBorrow<const catalyst::ResolvedPartitionSpec>>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1, Field2, Field3>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; PreparedSession session; Fields fields; };
    friend struct catalyst::NodeFactory<ShowPartitionsExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            QueryExecutionSession::Ptr session,
            std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes,
            PlanningBorrow<const catalyst::TableCatalog> catalog,
            PlanningBorrow<const catalyst::SupportsPartitionManagement> table,
            std::optional<PlanningBorrow<const catalyst::ResolvedPartitionSpec>> partition_spec) {
        for (auto v : output_attributes) if (!v) throw std::invalid_argument("ShowPartitionsExec has null output_attributes element");
        if (!catalog) throw std::invalid_argument("ShowPartitionsExec requires catalog");
        if (!table || !access.cast<const catalyst::Table>(table)) throw std::invalid_argument("ShowPartitionsExec requires table");
        auto base = prepare_children(access, {});

        return {capture_origin(), std::move(base), prepare_session(access, session), Fields(std::make_tuple(catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, output_attributes),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::TableCatalog>>::store(access, catalog),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::SupportsPartitionManagement>>::store(access, table),
            catalyst::FieldCodec<std::optional<PlanningBorrow<const catalyst::ResolvedPartitionSpec>>>::store(access, partition_spec)))};
    }
public:
    ShowPartitionsExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, args.session, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    PlanningBorrow<const catalyst::TableCatalog> catalog() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field1>::read(access, fields_.get<1>()); }
    PlanningBorrow<const catalyst::SupportsPartitionManagement> table() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field2>::read(access, fields_.get<2>()); }
    std::optional<PlanningBorrow<const catalyst::ResolvedPartitionSpec>> partition_spec() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field3>::read(access, fields_.get<3>()); }
    std::string node_name() const override { return "ShowPartitions"; }
    std::string arg_string(int32_t max_fields) const override {
        return "output_attributes=" + batch_pp_detail::describe(output_attributes(), max_fields) + ", " +
            "catalog=" + batch_pp_detail::describe(catalog(), max_fields) + ", " +
            "table=" + batch_pp_detail::describe(table(), max_fields) + ", " +
            "partition_spec=" + batch_pp_detail::describe(partition_spec(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"output", batch_pp_detail::json(output_attributes())},
            {"catalog", batch_pp_detail::json(catalog())},
            {"table", batch_pp_detail::json(table())},
            {"partitionSpec", batch_pp_detail::json(partition_spec())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    Attributes output() const override { return output_attributes(); }
protected:
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(output_attributes(), partition_spec()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 0) throw std::invalid_argument("ShowPartitionsExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<ShowPartitionsExec>::make(access, session(), output_attributes(), catalog(), table(), partition_spec());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto output_attributes_new = rewrite.rewrite(output_attributes());
        auto partition_spec_new = rewrite.rewrite(partition_spec());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<ShowPartitionsExec>::make(access, session(), output_attributes_new, catalog(), table(), partition_spec_new);
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const ShowPartitionsExec &>(plan);
        return batch_pp_detail::same(output_attributes(), other.output_attributes()) && batch_pp_detail::same(catalog(), other.catalog()) && batch_pp_detail::same(table(), other.table()) && batch_pp_detail::same(partition_spec(), other.partition_spec());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(output_attributes());
        hash = hash * 31U + batch_pp_detail::hash(catalog());
        hash = hash * 31U + batch_pp_detail::hash(table());
        hash = hash * 31U + batch_pp_detail::hash(partition_spec());
        return hash;
    }
    CollectedPlanResult::Ptr run() const override;
private:
    Fields fields_;

};
class ShowTablePartitionExec final : public V2CommandExecNode<LeafExecNode> {
    using Shape = V2CommandExecNode<LeafExecNode>;
    using Field0 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Field1 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::TableCatalog>>::Stored;
    using Field2 = catalyst::QualifiedNative<std::shared_ptr<const catalyst::Identifier>>;
    using Field3 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::SupportsPartitionManagement>>::Stored;
    using Field4 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::ResolvedPartitionSpec>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1, Field2, Field3, Field4>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; PreparedSession session; Fields fields; };
    friend struct catalyst::NodeFactory<ShowTablePartitionExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            QueryExecutionSession::Ptr session,
            std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes,
            PlanningBorrow<const catalyst::TableCatalog> catalog,
            std::shared_ptr<const catalyst::Identifier> table_ident,
            PlanningBorrow<const catalyst::SupportsPartitionManagement> table,
            PlanningBorrow<const catalyst::ResolvedPartitionSpec> part_spec) {
        for (auto v : output_attributes) if (!v) throw std::invalid_argument("ShowTablePartitionExec has null output_attributes element");
        if (!catalog) throw std::invalid_argument("ShowTablePartitionExec requires catalog");
        if (!table || !access.cast<const catalyst::Table>(table)) throw std::invalid_argument("ShowTablePartitionExec requires table");
        if (!part_spec) throw std::invalid_argument("ShowTablePartitionExec requires part_spec");
        auto base = prepare_children(access, {});

        return {capture_origin(), std::move(base), prepare_session(access, session), Fields(std::make_tuple(catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, output_attributes),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::TableCatalog>>::store(access, catalog),
            catalyst::qualify_native(table_ident),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::SupportsPartitionManagement>>::store(access, table),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::ResolvedPartitionSpec>>::store(access, part_spec)))};
    }
public:
    ShowTablePartitionExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, args.session, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    PlanningBorrow<const catalyst::TableCatalog> catalog() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field1>::read(access, fields_.get<1>()); }
    const std::shared_ptr<const catalyst::Identifier> & table_ident() const { auto access = catalyst::CurrentAccess::get(); return fields_.get<2>().get(); }
    PlanningBorrow<const catalyst::SupportsPartitionManagement> table() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field3>::read(access, fields_.get<3>()); }
    PlanningBorrow<const catalyst::ResolvedPartitionSpec> part_spec() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field4>::read(access, fields_.get<4>()); }
    std::string node_name() const override { return "ShowTablePartition"; }
    std::string arg_string(int32_t max_fields) const override {
        return "output_attributes=" + batch_pp_detail::describe(output_attributes(), max_fields) + ", " +
            "catalog=" + batch_pp_detail::describe(catalog(), max_fields) + ", " +
            "table_ident=" + batch_pp_detail::describe(table_ident(), max_fields) + ", " +
            "table=" + batch_pp_detail::describe(table(), max_fields) + ", " +
            "part_spec=" + batch_pp_detail::describe(part_spec(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"output", batch_pp_detail::json(output_attributes())},
            {"catalog", batch_pp_detail::json(catalog())},
            {"tableIdent", batch_pp_detail::json(table_ident())},
            {"table", batch_pp_detail::json(table())},
            {"partSpec", batch_pp_detail::json(part_spec())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    Attributes output() const override { return output_attributes(); }
protected:
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(output_attributes(), part_spec()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 0) throw std::invalid_argument("ShowTablePartitionExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<ShowTablePartitionExec>::make(access, session(), output_attributes(), catalog(), table_ident(), table(), part_spec());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto output_attributes_new = rewrite.rewrite(output_attributes());
        auto part_spec_new = rewrite.rewrite(part_spec());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<ShowTablePartitionExec>::make(access, session(), output_attributes_new, catalog(), table_ident(), table(), part_spec_new);
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const ShowTablePartitionExec &>(plan);
        return batch_pp_detail::same(output_attributes(), other.output_attributes()) && batch_pp_detail::same(catalog(), other.catalog()) && batch_pp_detail::same(table_ident(), other.table_ident()) && batch_pp_detail::same(table(), other.table()) && batch_pp_detail::same(part_spec(), other.part_spec());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(output_attributes());
        hash = hash * 31U + batch_pp_detail::hash(catalog());
        hash = hash * 31U + batch_pp_detail::hash(table_ident());
        hash = hash * 31U + batch_pp_detail::hash(table());
        hash = hash * 31U + batch_pp_detail::hash(part_spec());
        return hash;
    }
    CollectedPlanResult::Ptr run() const override;
private:
    Fields fields_;

};
} // namespace lemo::execution::datasources::v2
