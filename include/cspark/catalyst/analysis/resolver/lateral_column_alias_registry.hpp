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
#include "cspark/catalyst/expressions/named_expression.hpp"
#include <functional>
namespace cspark::catalyst {
class LateralColumnAliasRegistry : public execution::PlanningHeapObject {
public:
    using AliasPtr=PlanningBorrow<const Alias>;
    using Levels=std::vector<std::vector<AliasPtr>>;
    virtual ~LateralColumnAliasRegistry()=default;
    virtual AliasPtr with_new_lca_scope(const std::function<AliasPtr()> &) const=0;
    virtual std::optional<AttributePtr> get_attribute(const std::string &) const=0;
    virtual Levels get_alias_dependency_levels() const=0;
    virtual void mark_attribute_laterally_referenced(AttributePtr) const=0;
    virtual bool is_attribute_laterally_referenced(const AttributePtr &) const=0;
protected:
    explicit LateralColumnAliasRegistry(PlanningOwnerAccess &access) noexcept:PlanningHeapObject(access) {}
    [[noreturn]] static void throw_lca_resolution_not_enabled();
};
} // namespace cspark::catalyst
