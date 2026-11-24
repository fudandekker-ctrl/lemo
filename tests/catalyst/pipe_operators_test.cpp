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
#include "cspark/catalyst/expressions/pipe_operators.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
template<class T,class... Args>auto node(Args&&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto as(PlanningBorrow<U> value){auto access=CurrentAccess::get();return access.cast<const T>(value);}
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
void contracts() {
    auto a = node<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto input = node<LocalRelation>(LogicalPlan::Attributes{a});
    auto pipe = node<PipeOperator>(input);
    check(pipe->resolved() && pipe->output().size() == 1 && pipe->output()[0] == a &&
        pipe->tree_pattern_bits().contains_pattern(TreePattern::PIPE_OPERATOR), "source unary output and pattern");
    check(pipe->with_new_children({input}) == pipe, "unchanged child preserves source tree identity");
    auto b = node<AttributeReference>("b", duckdb::LogicalType::INTEGER);
    auto replacement = node<LocalRelation>(LogicalPlan::Attributes{b});
    auto rebuilt = as<PipeOperator>(pipe->with_new_children({replacement}));
    check(rebuilt && rebuilt->child() == replacement && rebuilt->output()[0] == b && pipe->child() == input, "immutable child rebuild keeps PipeOperator identity");
    auto row = node<OneRowRelation>();
    check(!node<PipeOperator>(row)->max_rows(), "source plain UnaryNode does not add max-row promise");
    auto eliminate=node<EliminatePipeOperators>();
    check(eliminate->apply(pipe) == input && eliminate->apply(input) == input, "remove boundary and prune plans with no boundary");
    auto projected = node<Project>(Project::ProjectList{a}, pipe);
    auto nested = node<PipeOperator>(projected); nested->set_analyzed();
    auto result = as<Project>(eliminate->apply(nested));
    check(result && result->child() == input && result->project_list()[0] == a,
        "ordinary optimizer traversal removes boundaries around operators even after analysis");
    check(eliminate->apply(result) == result, "elimination reaches stable result on ordinary operator chain");
    // Match Spark transformDown: do not add a separate root replacement loop.
    auto adjacent = node<PipeOperator>(pipe);
    check(eliminate->apply(adjacent) == pipe, "one source transform application does not revisit replacement root");
    auto exists = node<Exists>(pipe);
    auto subquery_host = node<Project>(Project::ProjectList{node<Alias>(exists, "exists")}, row);
    check(eliminate->apply(subquery_host) == subquery_host,
        "held subquery plans are left to FinishAnalysis explicit recursion");
    bool rejected = false;
    try { eliminate->apply({}); } catch (const std::invalid_argument &) { rejected = true; }
    check(rejected, "reject null rule input");
}
}
int main() {
    try { cspark::execution::PlanningHeapHost host;host.invoke([](PlanningOwnerAccess &){contracts();});host.close(); } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
    return 0;
}
