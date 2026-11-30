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

// Spark 4.0.1 JoinCodegenSupport.scala; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/codegen_support.hpp"
#include "lemo/execution/joins/base_join_exec.hpp"
#include <stdexcept>
#include <tuple>

namespace lemo::execution::joins {
template<class Base> class JoinCodegenSupportNode;
// Source CodegenSupport with BaseJoinExec. Closed composition below enforces
// the actual join root; this role never introduces another SparkPlan object.
class JoinCodegenSupport : public CodegenSupport {
public:
    using Ptr = PlanningBorrow<const JoinCodegenSupport>;
protected:
    using JoinCondition = std::tuple<std::string, std::string, ExprCodes>;
    virtual JoinCondition get_join_condition(Context &, const ExprCodes &, SparkPlan::Ptr, SparkPlan::Ptr,
            std::optional<std::string> = std::nullopt) const {
        throw std::logic_error("JoinCodegenSupport.getJoinCondition is definition-only");
    }
    virtual ExprCodes gen_one_side_join_vars(Context &, const std::string &, SparkPlan::Ptr, bool) const {
        throw std::logic_error("JoinCodegenSupport.genOneSideJoinVars is definition-only");
    }
private:
    JoinCodegenSupport() noexcept = default;
    JoinCodegenSupport(const JoinCodegenSupport &) = delete;
    JoinCodegenSupport &operator=(const JoinCodegenSupport &) = delete;
    template<class Base> friend class JoinCodegenSupportNode;
};
// Native composition aid only, not another source PP. Keep the exact BaseJoinExec
// family and one codegen parent edge, following existing InputRDD/Blocking roles.
template<class Base> class JoinCodegenSupportNode : public Base, public JoinCodegenSupport {
    static_assert(std::is_base_of_v<BaseJoinExec, Base> && std::is_convertible_v<const Base *, const SparkPlan *> &&
        !std::is_base_of_v<CodegenSupport, Base>, "join codegen requires one BaseJoinExec family and one codegen role");
public:
    using Ptr = typename Base::Ptr;
    using Base::Base;
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); JoinCodegenSupport::Trace(visitor); }
private:
    SparkPlan::Ptr codegen_plan() const final {
        auto access = catalyst::CurrentAccess::get();
        return access.template cast<const SparkPlan>(this->self());
    }
};
} // namespace lemo::execution::joins
