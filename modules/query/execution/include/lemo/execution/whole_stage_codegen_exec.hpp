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

// Spark 4.0.1 WholeStageCodegenExec.scala; fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/codegen_support.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/catalyst/expressions/codegen/code_and_comment.hpp"
#include <variant>

namespace lemo::execution {
class WholeStageCodegenExec final : public CodegenSupportNode<UnaryExecNode> {
    using Shape = CodegenSupportNode<UnaryExecNode>;
    using Fields = catalyst::PlanningFields<int32_t, cppgc::Member<const QueryExecutionSession>>;
    struct GCArgs { GCBase base; Fields fields; };
    friend struct catalyst::NodeFactory<WholeStageCodegenExec>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr child, int32_t codegen_stage_id);
public:
    using Code = catalyst::codegen::CodeAndComment;
    using CodePtr = Code::Ptr;
    using CodegenResult = std::pair<std::shared_ptr<Context>, CodePtr>;
    using BroadcastCode = std::shared_ptr<broadcast::Broadcast<Code>>;
    // Only this source Either result domain is represented; no payload is
    // persisted in a plan and no generic broadcast qualification is granted.
    using BroadcastSource = std::variant<BroadcastCode, CodePtr>;
    inline static constexpr const char *PIPELINE_DURATION_METRIC = "duration";
    WholeStageCodegenExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base)), fields_(std::move(args.fields)),
          metrics_(std::make_tuple(std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>{})) {}
    int32_t codegen_stage_id() const { return fields_.get<0>(); }
    Attributes output() const override { return child()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return child()->output_ordering(); }
    bool supports_columnar() const override { return child()->supports_columnar(); }
    metric::SQLMetricMap metrics() const override;
    std::string node_name() const override { return "WholeStageCodegen (" + std::to_string(codegen_stage_id()) + ')'; }
    std::string class_name() const override { return "WholeStageCodegenExec"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", "0"}, {"codegenStageId", std::to_string(codegen_stage_id())}}; }
    virtual std::string generated_class_name() const;
    virtual CodegenResult do_code_gen() const;
    PlanningRDD::Ptr do_execute() const override;
    PlanningRDD::Ptr do_execute_columnar() const override { return child()->execute_columnar(); }
    InputRDDs input_rdds() const override;
    std::string do_produce(Context &) const override;
    std::string do_consume(Context &, const ExprCodes &, ExprCode) const override;
    using Shape::generate_tree_string;
    void generate_tree_string(int32_t depth, LastChildren last_children, TreeStringAppend append,
                               bool verbose, std::string prefix, bool add_suffix,
                               int32_t max_fields, bool print_node_id, int32_t indent = 0) const override;
    bool need_stop_check() const override { return true; }
    std::vector<std::string> limit_not_reached_checks() const override { return {}; }
    // Source private[spark] method. Right is fully descriptive; the actual
    // left/broadcast branch remains explicit mock, never an empty Broadcast.
    virtual BroadcastSource try_broadcast_cleaned_source(CodePtr) const;
    // The second source parameter list is required by case copy too.
    PlanningBorrow<const WholeStageCodegenExec> copy(Ptr replacement, int32_t stage_id) const;
    PlanningBorrow<const WholeStageCodegenExec> copy(int32_t stage_id) const { return copy(child(), stage_id); }
    static bool is_too_many_fields(const sql::internal::SQLConf &, const duckdb::LogicalType &);
    static void increase_code_gen_time(int64_t);
    static int64_t code_gen_time();
    static void reset_code_gen_time();
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); metrics_.Trace(visitor); }
protected:
    QueryExecutionSession::Ptr copy_context_session() const override { return captured_session(); }
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    // codegenStageId is outside Product/equality/hash; source otherCopyArgs
    // still supplies it to TreeNode JSON and all tree-copy constructors.
    bool same_parameters(const SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
private:
    QueryExecutionSession::Ptr captured_session() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    std::shared_ptr<const sql::internal::SQLConf> source_conf() const;
    static int32_t num_of_nested_fields(const duckdb::LogicalType &);
    Fields fields_;
    mutable catalyst::PlanningFields<std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>> metrics_;
};
} // namespace lemo::execution
