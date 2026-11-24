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
#include "cspark/catalyst/plans/logical/logical_query_stage.hpp"
#include "cspark/execution/spark_plan.hpp"
namespace cspark::execution::adaptive {
// LogicalQueryStage.scala:38-85. Both retained plans are traced non-child
// fields; physical execution and back-link admission remain separately guarded.
class LogicalQueryStage final : public catalyst::LogicalQueryStage {
private:
    using StoredOrdering=std::vector<cppgc::Member<const catalyst::SortOrder>>;
    struct GCArgs{PreparedOrigin origin;catalyst::LeafLike<catalyst::LogicalPlan>::PreparedChildren children;std::tuple<cppgc::Member<const catalyst::LogicalPlan>,cppgc::Member<const SparkPlan>,bool,StoredOrdering,catalyst::StatisticsOptionsStored> fields;};
    friend struct catalyst::NodeFactory<LogicalQueryStage>;
    static GCArgs prepare(PlanningOwnerAccess &,catalyst::LogicalPlan::Ptr,SparkPlan::Ptr,catalyst::StatisticsOptions = {});
public:
    LogicalQueryStage(PlanningOwnerAccess &access,GCArgs &&args)noexcept:catalyst::LogicalQueryStage(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{catalyst::LogicalQueryStage::Trace(v);fields_.Trace(v);}
    Ptr logical_plan()const override{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
    PlanningBorrow<const catalyst::QueryPlanNode> physical_plan()const override{return physical_spark_plan();}
    SparkPlan::Ptr physical_spark_plan()const{auto access=CurrentAccess::get();return access.local(fields_.get<1>());}
    Attributes output()const override{return logical_plan()->output();}
    bool is_streaming()const override{return fields_.get<2>();}
    catalyst::SortOrder::Ordering output_ordering()const override{auto access=CurrentAccess::get();return catalyst::FieldRead<StoredOrdering>::read(access,fields_.get<3>());}
    catalyst::Statistics compute_stats(const catalyst::StatisticsOptions &) const override;
    std::optional<int64_t> max_rows() const override;
    bool is_materialized() const override;
    bool is_direct_stage() const override;
    std::string node_name() const override { return "LogicalQueryStage"; }
    std::string arg_string(size_t fields) const override { return logical_plan()->simple_string(fields); }
    std::string code_arguments() const override { return logical_plan()->as_code() + ", " + physical_spark_plan()->as_code(); }
    JsonFields json_fields() const override { return {{"logicalPlan", logical_plan()->to_json()}, {"physicalPlan", physical_spark_plan()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const catalyst::LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<catalyst::TreePattern> node_patterns() const override;
private:
    catalyst::StatisticsOptions options()const{auto access=CurrentAccess::get();return catalyst::FieldRead<catalyst::StatisticsOptionsStored>::read(access,fields_.get<4>());}
    catalyst::PlanningFields<cppgc::Member<const catalyst::LogicalPlan>,cppgc::Member<const SparkPlan>,bool,StoredOrdering,catalyst::StatisticsOptionsStored> fields_;
};
} // namespace cspark::execution::adaptive
