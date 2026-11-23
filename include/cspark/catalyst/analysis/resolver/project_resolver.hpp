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
#include "cspark/catalyst/analysis/resolver/tree_node_resolver.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
class Resolver;
class ExpressionResolver;
class NameScopeStack;
class ProjectResolver : public TreeNodeResolver<Project, LogicalPlan> {
public:
    ProjectResolver(Resolver &, ExpressionResolver &);
    LogicalPlan::Ptr resolve(const std::shared_ptr<const Project> &) override;
private:
    LogicalPlan::Ptr build_project_with_resolved_lcas(const LogicalPlan::Ptr &,
                                                    const std::vector<LogicalPlan::Named> &);
    Resolver &operator_resolver_;
    ExpressionResolver &expression_resolver_;
    const bool is_lca_enabled_;
    NameScopeStack &scopes_;
};
} // namespace cspark::catalyst
