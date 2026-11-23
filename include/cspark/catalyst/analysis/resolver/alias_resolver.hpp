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
#include "cspark/catalyst/analysis/unresolved_alias.hpp"
#include "cspark/catalyst/analysis/resolver/tree_node_resolver.hpp"
#include "cspark/catalyst/analysis/resolver/resolves_expression_children.hpp"
namespace cspark::catalyst {
class ExpressionResolver;
class NameScopeStack;
class AliasResolver : public TreeNodeResolver<UnresolvedAlias, Expression>,
                      public ResolvesExpressionChildren {
public:
    explicit AliasResolver(ExpressionResolver &);
    Expression::Ptr resolve(const std::shared_ptr<const UnresolvedAlias> &) override;
    std::shared_ptr<const Alias> handle_resolved_alias(const std::shared_ptr<const Alias> &);
private:
    ExpressionResolver &expression_resolver_;
    NameScopeStack &scopes_;
};
} // namespace cspark::catalyst
