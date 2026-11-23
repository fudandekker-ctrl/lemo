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
namespace cspark::catalyst {
template<class Base> class UnresolvedPlanNode;
class UnresolvedNode {
public:
    virtual ~UnresolvedNode() = default;
private:
    UnresolvedNode() = default;
    template<class Base> friend class UnresolvedPlanNode;
};
// Shape-preserving counterpart of unresolved.scala's composed plan traits.
template<class Base> class UnresolvedPlanNode : public Base, public UnresolvedNode {
public:
    using Base::Base;
    LogicalPlan::Attributes output() const override { return {}; }
    bool resolved() const override { return false; }
};
using UnresolvedLeafNode = UnresolvedPlanNode<LeafNode>;
using UnresolvedUnaryNode = UnresolvedPlanNode<UnaryNode>;
} // namespace cspark::catalyst
