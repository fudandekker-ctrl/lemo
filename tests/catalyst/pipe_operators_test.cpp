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
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
void contracts() {
    auto a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a});
    auto pipe = std::make_shared<PipeOperator>(input);
    check(pipe->resolved() && pipe->output().size() == 1 && pipe->output()[0] == a &&
        pipe->tree_pattern_bits().contains_pattern(TreePattern::PIPE_OPERATOR), "source unary output and pattern");
    check(pipe->with_new_children({input}) == pipe, "unchanged child preserves source tree identity");
    auto b = std::make_shared<AttributeReference>("b", duckdb::LogicalType::INTEGER);
    auto replacement = std::make_shared<LocalRelation>(LogicalPlan::Attributes{b});
    auto rebuilt = std::dynamic_pointer_cast<const PipeOperator>(pipe->with_new_children({replacement}));
    check(rebuilt && rebuilt->child() == replacement && rebuilt->output()[0] == b && pipe->child() == input, "immutable child rebuild keeps PipeOperator identity");
    auto row = std::make_shared<OneRowRelation>();
    check(!std::make_shared<PipeOperator>(row)->max_rows(), "source plain UnaryNode does not add max-row promise");
    EliminatePipeOperators eliminate;
    check(eliminate.apply(pipe) == input && eliminate.apply(input) == input, "remove boundary and prune plans with no boundary");
    auto projected = std::make_shared<Project>(Project::ProjectList{a}, pipe);
    auto nested = std::make_shared<PipeOperator>(projected); nested->set_analyzed();
    auto result = std::dynamic_pointer_cast<const Project>(eliminate.apply(nested));
    check(result && result->child() == input && result->project_list()[0] == a,
        "ordinary optimizer traversal removes boundaries around operators even after analysis");
    check(eliminate.apply(result) == result, "elimination reaches stable result on ordinary operator chain");
    // Match Spark transformDown: do not add a separate root replacement loop.
    auto adjacent = std::make_shared<PipeOperator>(pipe);
    check(eliminate.apply(adjacent) == pipe, "one source transform application does not revisit replacement root");
    auto exists = std::make_shared<Exists>(pipe);
    auto subquery_host = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(exists, "exists")}, row);
    check(eliminate.apply(subquery_host) == subquery_host,
        "held subquery plans are left to FinishAnalysis explicit recursion");
    bool rejected = false;
    try { eliminate.apply({}); } catch (const std::invalid_argument &) { rejected = true; }
    check(rejected, "reject null rule input");
}
}
int main() {
    try { contracts(); } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
    return 0;
}
