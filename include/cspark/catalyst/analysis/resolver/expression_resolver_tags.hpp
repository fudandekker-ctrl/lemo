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
#include "cspark/catalyst/trees/tree_node.hpp"
#include <variant>
namespace cspark::catalyst::expression_resolver_tags {
// C++ storage for the source ExpressionResolver companion object's Unit tags.
inline const TreeNodeTag<std::monostate> SINGLE_PASS_SUBTREE_BOUNDARY{
    "single_pass_subtree_boundary"};
inline const TreeNodeTag<std::monostate> SINGLE_PASS_IS_LCA{"single_pass_is_lca"};
} // namespace cspark::catalyst::expression_resolver_tags
