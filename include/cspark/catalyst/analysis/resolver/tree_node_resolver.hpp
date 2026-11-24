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
#include <type_traits>

namespace cspark::catalyst {
// SQLConf and diagnostics remain query-owned adapters; this trait owns only
// the source's typed resolution entry point, never a fallback execution path.
template<class UnresolvedNode,class ResolvedNode,class Owner=void>
class TreeNodeResolver : public cppgc::GarbageCollectedMixin {
    static_assert(std::is_base_of_v<AnyTreeNode,UnresolvedNode>);
    static_assert(std::is_base_of_v<AnyTreeNode,ResolvedNode>);
public:
    virtual ~TreeNodeResolver()=default;
    virtual PlanningBorrow<const ResolvedNode> resolve(PlanningBorrow<const Owner>,const PlanningBorrow<const UnresolvedNode> &)const=0;
    void Trace(cppgc::Visitor *)const override{}
};
template<class UnresolvedNode,class ResolvedNode>
class TreeNodeResolver<UnresolvedNode,ResolvedNode,void> : public cppgc::GarbageCollectedMixin {
    static_assert(std::is_base_of_v<AnyTreeNode,UnresolvedNode>);
    static_assert(std::is_base_of_v<AnyTreeNode,ResolvedNode>);
public:
    virtual ~TreeNodeResolver()=default;
    virtual PlanningBorrow<const ResolvedNode> resolve(const PlanningBorrow<const UnresolvedNode> &)const=0;
    void Trace(cppgc::Visitor *)const override{}
};
} // namespace cspark::catalyst
