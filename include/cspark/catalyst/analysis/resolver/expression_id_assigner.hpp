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
namespace cspark::catalyst {
class ExpressionIdAssigner {
public:
    using Mapping=std::unordered_map<ExprId,ExprId,ExprIdHash>;
    struct StackEntry { std::optional<Mapping> mapping;bool is_leftmost_branch=false; };
    using Stack=std::vector<StackEntry>;
    bool is_leftmost_branch() const { return mapping_stack_.back().is_leftmost_branch; }
    template<class F> decltype(auto) with_new_mapping(bool is_leftmost_child,F &&body) {
        mapping_stack_.push_back({{},is_leftmost_child && is_leftmost_branch()});
        struct Pop { Stack &stack;~Pop() { stack.pop_back(); } } pop{mapping_stack_};
        return std::forward<F>(body)();
    }
    template<class F> decltype(auto) with_new_mapping(F &&body) { return with_new_mapping(false,std::forward<F>(body)); }
    void create_mapping(const LogicalPlan::Attributes &new_output={},std::optional<LogicalPlan::Attributes> old_output={});
    std::shared_ptr<const NamedExpression> map_expression(const std::shared_ptr<const NamedExpression> &);
    static void assert_outputs_have_no_conflicting_expression_ids(const std::vector<LogicalPlan::Attributes> &);
private:
    static std::shared_ptr<const NamedExpression> reassign_expression_id(const std::shared_ptr<const NamedExpression> &,Mapping &);
    Stack mapping_stack_{StackEntry{{},true}};
};
} // namespace cspark::catalyst
