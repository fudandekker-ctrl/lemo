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
#include "lemo/execution/datasources/v2/v2_existing_table_write_exec.hpp"
#include "lemo/execution/datasources/v2/row_level_writing_tasks.hpp"
#include "lemo/catalyst/connector/write/delta_write.hpp"
namespace lemo::execution::datasources::v2 {
class AppendDataExec final : public V2ExistingTableWriteExec {
    using Shape = V2ExistingTableWriteExec;
    using Field0 = typename catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::Stored;
    using Fields = catalyst::PlanningFields<Field0>;
    struct GCArgs { GCBase base; Fields fields; PreparedSession session; PreparedExisting existing; };
    friend struct catalyst::NodeFactory<AppendDataExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            QueryExecutionSession::Ptr session,
            PlanningBorrow<const UnitFunction0> refresh_cache,
            PlanningBorrow<const catalyst::connector::Write> write,
            Ptr child) {
        if (!refresh_cache) throw std::invalid_argument("AppendDataExec requires refresh_cache");
        auto base = prepare_base(access, child);

        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::store(access, refresh_cache))), prepare_session(access, session), prepare_existing(access, session, write)};
    }
public:
    AppendDataExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base), args.session, std::move(args.existing)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const UnitFunction0> refresh_cache() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    catalyst::connector::Write::Ptr write() const override { return prepared_write(); }
    std::string node_name() const override { return "AppendData"; }
    std::string arg_string(int32_t max_fields) const override {
        return "query=" + batch_pp_detail::describe(query(), max_fields) + ", " +
            "refresh_cache=" + batch_pp_detail::describe(refresh_cache(), max_fields) + ", " +
            "write=" + batch_pp_detail::describe(write(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"query", batch_pp_detail::json(query())},
            {"refreshCache", batch_pp_detail::json(refresh_cache())},
            {"write", batch_pp_detail::json(write())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    Ptr query() const override { return UnaryExecNode::child(); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("AppendDataExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<AppendDataExec>::make(access, session(), refresh_cache(), write(), children[0]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AppendDataExec has no expression fields");
        return copy_with_children(Children(children().begin(), children().end()));
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const AppendDataExec &>(plan);
        return batch_pp_detail::same(refresh_cache(), other.refresh_cache()) && batch_pp_detail::same(write(), other.write());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(refresh_cache());
        hash = hash * 31U + batch_pp_detail::hash(write());
        return hash;
    }

private:
    Fields fields_;

};
class OverwriteByExpressionExec final : public V2ExistingTableWriteExec {
    using Shape = V2ExistingTableWriteExec;
    using Field0 = typename catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::Stored;
    using Fields = catalyst::PlanningFields<Field0>;
    struct GCArgs { GCBase base; Fields fields; PreparedSession session; PreparedExisting existing; };
    friend struct catalyst::NodeFactory<OverwriteByExpressionExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            QueryExecutionSession::Ptr session,
            PlanningBorrow<const UnitFunction0> refresh_cache,
            PlanningBorrow<const catalyst::connector::Write> write,
            Ptr child) {
        if (!refresh_cache) throw std::invalid_argument("OverwriteByExpressionExec requires refresh_cache");
        auto base = prepare_base(access, child);

        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::store(access, refresh_cache))), prepare_session(access, session), prepare_existing(access, session, write)};
    }
public:
    OverwriteByExpressionExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base), args.session, std::move(args.existing)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const UnitFunction0> refresh_cache() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    catalyst::connector::Write::Ptr write() const override { return prepared_write(); }
    std::string node_name() const override { return "OverwriteByExpression"; }
    std::string arg_string(int32_t max_fields) const override {
        return "query=" + batch_pp_detail::describe(query(), max_fields) + ", " +
            "refresh_cache=" + batch_pp_detail::describe(refresh_cache(), max_fields) + ", " +
            "write=" + batch_pp_detail::describe(write(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"query", batch_pp_detail::json(query())},
            {"refreshCache", batch_pp_detail::json(refresh_cache())},
            {"write", batch_pp_detail::json(write())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    Ptr query() const override { return UnaryExecNode::child(); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("OverwriteByExpressionExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<OverwriteByExpressionExec>::make(access, session(), refresh_cache(), write(), children[0]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("OverwriteByExpressionExec has no expression fields");
        return copy_with_children(Children(children().begin(), children().end()));
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const OverwriteByExpressionExec &>(plan);
        return batch_pp_detail::same(refresh_cache(), other.refresh_cache()) && batch_pp_detail::same(write(), other.write());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(refresh_cache());
        hash = hash * 31U + batch_pp_detail::hash(write());
        return hash;
    }

private:
    Fields fields_;

};
class OverwritePartitionsDynamicExec final : public V2ExistingTableWriteExec {
    using Shape = V2ExistingTableWriteExec;
    using Field0 = typename catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::Stored;
    using Fields = catalyst::PlanningFields<Field0>;
    struct GCArgs { GCBase base; Fields fields; PreparedSession session; PreparedExisting existing; };
    friend struct catalyst::NodeFactory<OverwritePartitionsDynamicExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            QueryExecutionSession::Ptr session,
            PlanningBorrow<const UnitFunction0> refresh_cache,
            PlanningBorrow<const catalyst::connector::Write> write,
            Ptr child) {
        if (!refresh_cache) throw std::invalid_argument("OverwritePartitionsDynamicExec requires refresh_cache");
        auto base = prepare_base(access, child);

        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::store(access, refresh_cache))), prepare_session(access, session), prepare_existing(access, session, write)};
    }
public:
    OverwritePartitionsDynamicExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base), args.session, std::move(args.existing)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const UnitFunction0> refresh_cache() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    catalyst::connector::Write::Ptr write() const override { return prepared_write(); }
    std::string node_name() const override { return "OverwritePartitionsDynamic"; }
    std::string arg_string(int32_t max_fields) const override {
        return "query=" + batch_pp_detail::describe(query(), max_fields) + ", " +
            "refresh_cache=" + batch_pp_detail::describe(refresh_cache(), max_fields) + ", " +
            "write=" + batch_pp_detail::describe(write(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"query", batch_pp_detail::json(query())},
            {"refreshCache", batch_pp_detail::json(refresh_cache())},
            {"write", batch_pp_detail::json(write())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    Ptr query() const override { return UnaryExecNode::child(); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("OverwritePartitionsDynamicExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<OverwritePartitionsDynamicExec>::make(access, session(), refresh_cache(), write(), children[0]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("OverwritePartitionsDynamicExec has no expression fields");
        return copy_with_children(Children(children().begin(), children().end()));
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const OverwritePartitionsDynamicExec &>(plan);
        return batch_pp_detail::same(refresh_cache(), other.refresh_cache()) && batch_pp_detail::same(write(), other.write());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(refresh_cache());
        hash = hash * 31U + batch_pp_detail::hash(write());
        return hash;
    }

private:
    Fields fields_;

};
class ReplaceDataExec final : public V2ExistingTableWriteExec {
    using Shape = V2ExistingTableWriteExec;
    using Field0 = typename catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::Stored;
    using Field1 = catalyst::QualifiedNative<catalyst::ReplaceDataProjections>;
    using Fields = catalyst::PlanningFields<Field0, Field1>;
    struct GCArgs { GCBase base; Fields fields; PreparedSession session; PreparedExisting existing; };
    friend struct catalyst::NodeFactory<ReplaceDataExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            QueryExecutionSession::Ptr session,
            PlanningBorrow<const UnitFunction0> refresh_cache,
            catalyst::ReplaceDataProjections projections,
            PlanningBorrow<const catalyst::connector::Write> write,
            Ptr child) {
        if (!refresh_cache) throw std::invalid_argument("ReplaceDataExec requires refresh_cache");
        auto base = prepare_base(access, child);

        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::store(access, refresh_cache),
            catalyst::qualify_native(projections))), prepare_session(access, session), prepare_existing(access, session, write)};
    }
public:
    ReplaceDataExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base), args.session, std::move(args.existing)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const UnitFunction0> refresh_cache() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    const catalyst::ReplaceDataProjections & projections() const { auto access = catalyst::CurrentAccess::get(); return fields_.get<1>().get(); }
    catalyst::connector::Write::Ptr write() const override { return prepared_write(); }
    std::string node_name() const override { return "ReplaceData"; }
    std::string arg_string(int32_t max_fields) const override {
        return "query=" + batch_pp_detail::describe(query(), max_fields) + ", " +
            "refresh_cache=" + batch_pp_detail::describe(refresh_cache(), max_fields) + ", " +
            "projections=" + batch_pp_detail::describe(projections(), max_fields) + ", " +
            "write=" + batch_pp_detail::describe(write(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"query", batch_pp_detail::json(query())},
            {"refreshCache", batch_pp_detail::json(refresh_cache())},
            {"projections", batch_pp_detail::json(projections())},
            {"write", batch_pp_detail::json(write())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    Ptr query() const override { return UnaryExecNode::child(); }
    AnyWritingSparkTask::Ptr writing_task() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("ReplaceDataExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<ReplaceDataExec>::make(access, session(), refresh_cache(), projections(), write(), children[0]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("ReplaceDataExec has no expression fields");
        return copy_with_children(Children(children().begin(), children().end()));
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const ReplaceDataExec &>(plan);
        return batch_pp_detail::same(refresh_cache(), other.refresh_cache()) && batch_pp_detail::same(projections(), other.projections()) && batch_pp_detail::same(write(), other.write());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(refresh_cache());
        hash = hash * 31U + batch_pp_detail::hash(projections());
        hash = hash * 31U + batch_pp_detail::hash(write());
        return hash;
    }

private:
    Fields fields_;

};
class WriteDeltaExec final : public V2ExistingTableWriteExec {
    using Shape = V2ExistingTableWriteExec;
    using Field0 = typename catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::Stored;
    using Field1 = catalyst::QualifiedNative<catalyst::WriteDeltaProjections>;
    using Fields = catalyst::PlanningFields<Field0, Field1>;
    struct GCArgs { GCBase base; Fields fields; PreparedSession session; PreparedExisting existing; };
    friend struct catalyst::NodeFactory<WriteDeltaExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            QueryExecutionSession::Ptr session,
            PlanningBorrow<const UnitFunction0> refresh_cache,
            catalyst::WriteDeltaProjections projections,
            PlanningBorrow<const catalyst::connector::DeltaWrite> write,
            Ptr child) {
        if (!refresh_cache) throw std::invalid_argument("WriteDeltaExec requires refresh_cache");
        auto base = prepare_base(access, child);

        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::store(access, refresh_cache),
            catalyst::qualify_native(projections))), prepare_session(access, session), prepare_existing(access, session, write)};
    }
public:
    WriteDeltaExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base), args.session, std::move(args.existing)), fields_(std::move(args.fields)), writing_task_(std::make_tuple(std::optional<catalyst::QualifiedNative<NativeWritingTaskLease>>{})) {}
    PlanningBorrow<const UnitFunction0> refresh_cache() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    const catalyst::WriteDeltaProjections & projections() const { auto access = catalyst::CurrentAccess::get(); return fields_.get<1>().get(); }
    catalyst::connector::Write::Ptr write() const override { return prepared_write(); }
    catalyst::connector::DeltaWrite::Ptr delta_write() const {
        auto value = catalyst::CurrentAccess::get().cast<const catalyst::connector::DeltaWrite>(prepared_write());
        if (!value) throw std::logic_error("WriteDeltaExec lost its DeltaWrite field");
        return value;
    }
    std::string node_name() const override { return "WriteDelta"; }
    std::string arg_string(int32_t max_fields) const override {
        return "query=" + batch_pp_detail::describe(query(), max_fields) + ", " +
            "refresh_cache=" + batch_pp_detail::describe(refresh_cache(), max_fields) + ", " +
            "projections=" + batch_pp_detail::describe(projections(), max_fields) + ", " +
            "delta_write=" + batch_pp_detail::describe(delta_write(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"query", batch_pp_detail::json(query())},
            {"refreshCache", batch_pp_detail::json(refresh_cache())},
            {"projections", batch_pp_detail::json(projections())},
            {"write", batch_pp_detail::json(delta_write())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); writing_task_.Trace(visitor); }

    Ptr query() const override { return UnaryExecNode::child(); }
    AnyWritingSparkTask::Ptr writing_task() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("WriteDeltaExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<WriteDeltaExec>::make(access, session(), refresh_cache(), projections(), delta_write(), children[0]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("WriteDeltaExec has no expression fields");
        return copy_with_children(Children(children().begin(), children().end()));
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const WriteDeltaExec &>(plan);
        return batch_pp_detail::same(refresh_cache(), other.refresh_cache()) && batch_pp_detail::same(projections(), other.projections()) && batch_pp_detail::same(write(), other.write());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(refresh_cache());
        hash = hash * 31U + batch_pp_detail::hash(projections());
        hash = hash * 31U + batch_pp_detail::hash(write());
        return hash;
    }

private:
    Fields fields_;
    mutable catalyst::PlanningFields<std::optional<catalyst::QualifiedNative<NativeWritingTaskLease>>> writing_task_;
};
} // namespace lemo::execution::datasources::v2
