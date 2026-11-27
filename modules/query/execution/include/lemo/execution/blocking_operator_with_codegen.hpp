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

// Spark 4.0.1 BlockingOperatorWithCodegen, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/codegen_support.hpp"
namespace lemo::execution {
template<class Base> class BlockingOperatorWithCodegenNode;
class BlockingOperatorWithCodegen : public CodegenSupport {
public:
    using Ptr = PlanningBorrow<const BlockingOperatorWithCodegen>;
    bool need_copy_result() const override { return false; }
    bool need_stop_check() const override { return false; }
    std::vector<std::string> limit_not_reached_checks() const override { return {}; }
protected:
    bool can_check_limit_not_reached() const override { return true; }
private:
    BlockingOperatorWithCodegen() noexcept = default;
    BlockingOperatorWithCodegen(const BlockingOperatorWithCodegen &) = delete;
    BlockingOperatorWithCodegen &operator=(const BlockingOperatorWithCodegen &) = delete;
    template<class Base> friend class BlockingOperatorWithCodegenNode;
};
// Composition aid only. Preserve the concrete source node family and exactly
// one CodegenSupport parent Member/GC root, without creating a buffer or kernel.
template<class Base> class BlockingOperatorWithCodegenNode : public Base, public BlockingOperatorWithCodegen {
    static_assert(std::is_base_of_v<SparkPlan, Base> && std::is_convertible_v<const Base *, const SparkPlan *> &&
        !std::is_base_of_v<CodegenSupport, Base>, "blocking codegen requires one SparkPlan family and one codegen role chain");
public:
    using Ptr = typename Base::Ptr;
    using Base::Base;
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); BlockingOperatorWithCodegen::Trace(visitor); }
private:
    SparkPlan::Ptr codegen_plan() const final {
        auto access = catalyst::CurrentAccess::get();
        return access.template cast<const SparkPlan>(this->self());
    }
};
} // namespace lemo::execution
