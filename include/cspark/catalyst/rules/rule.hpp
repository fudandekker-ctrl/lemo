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
#include "cspark/catalyst/sql_conf_helper.hpp"

namespace cspark::catalyst {
template<class TreeType> class Rule : public execution::PlanningHeapObject, public SQLConfHelper {
public:
    using Ptr = typename TreeType::Ptr;
    explicit Rule(PlanningOwnerAccess &access, std::string &&canonical_name, bool testing_rules = false) noexcept
        : execution::PlanningHeapObject(access), name_(std::move(canonical_name)), testing_rules_(testing_rules) {}
    virtual ~Rule() = default;
    const std::string &rule_name() const { return name_; }
    virtual Ptr apply(const Ptr &) const = 0;
protected:
    RuleId rule_id() const {
        std::call_once(id_once_, [&] { id_ = RuleIdCollection(testing_rules_).get_rule_id(name_); });
        return id_;
    }
private:
    const std::string name_;
    const bool testing_rules_;
    mutable std::once_flag id_once_;
    mutable RuleId id_ = unknown_rule_id;
};
} // namespace cspark::catalyst
