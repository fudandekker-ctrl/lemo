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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include <unordered_map>
#include "cspark/catalyst/expressions/planning_native_values.hpp"
namespace cspark::catalyst {
class ExpressionIdAssigner final : public execution::PlanningHeapObject {
public:
    using Mapping=std::unordered_map<ExprId,ExprId,ExprIdHash>;
    using StackEntry=std::tuple<std::optional<Mapping>,bool>;
    using Stack=std::vector<StackEntry>;
private:
    struct GCArgs{std::tuple<Stack> fields;};friend struct NodeFactory<ExpressionIdAssigner>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{Stack{StackEntry{std::nullopt,true}}}};}
public:
    ExpressionIdAssigner(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    bool is_leftmost_branch()const{return std::get<1>(fields_.get<0>().back());}
    template<class F>decltype(auto)with_new_mapping(bool leftmost,F &&body)const{
        auto &stack=fields_.get<0>();stack.emplace_back(std::nullopt,leftmost&&is_leftmost_branch());
        struct Pop{Stack &stack;~Pop(){stack.pop_back();}}pop{stack};return std::forward<F>(body)();
    }
    template<class F>decltype(auto)with_new_mapping(F &&body)const{return with_new_mapping(false,std::forward<F>(body));}
    void create_mapping(const LogicalPlan::Attributes &new_output={},std::optional<LogicalPlan::Attributes> old_output={})const;
    PlanningBorrow<const NamedExpression> map_expression(const PlanningBorrow<const NamedExpression> &)const;
    static void assert_outputs_have_no_conflicting_expression_ids(const std::vector<LogicalPlan::Attributes> &);
private:
    static PlanningBorrow<const NamedExpression> reassign_expression_id(const PlanningBorrow<const NamedExpression> &,Mapping &);
    mutable PlanningFields<Stack> fields_;
};
} // namespace cspark::catalyst
