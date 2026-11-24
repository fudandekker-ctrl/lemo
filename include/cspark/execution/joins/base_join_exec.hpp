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
#include "cspark/execution/spark_plan.hpp"
#include "cspark/catalyst/plans/join_types.hpp"
#include "cspark/catalyst/optimizer/join_selection_helper.hpp"

namespace cspark::catalyst {
template<> struct NativeQualification<BuildSide> {
    static BuildSide prepare(BuildSide value) { return value; }
    // The exact final source value contains one Kind enum and no object edge.
    static void validate(const BuildSide &) {}
};
}

namespace cspark::execution::joins {
class BaseJoinExec : public BinaryExecNode {
public:
    virtual catalyst::JoinType::Ptr join_type() const = 0;
    virtual std::optional<catalyst::Expression::Ptr> condition() const = 0;
    virtual Expressions left_keys() const = 0;
    virtual Expressions right_keys() const = 0;
    std::string simple_string_with_node_id() const override;
    std::string verbose_string_with_operator_id(size_t max_fields = 25) const override;
protected:
    BaseJoinExec(PlanningOwnerAccess &access, GCBase &&base) noexcept : BinaryExecNode(access, std::move(base)) {}
};
} // namespace cspark::execution::joins
