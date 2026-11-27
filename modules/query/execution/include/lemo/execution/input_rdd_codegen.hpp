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

// Spark 4.0.1 InputRDDCodegen, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/codegen_support.hpp"
namespace lemo::execution {
template<class Base> class InputRDDCodegenNode;
class InputRDDCodegen : public CodegenSupport {
public:
    using Ptr = PlanningBorrow<const InputRDDCodegen>;
    virtual PlanningRDD::Ptr input_rdd() const = 0;
    InputRDDs input_rdds() const override;
    // The source override is public, widening protected CodegenSupport.doProduce.
    std::string do_produce(Context &) const override;
protected:
    // Source abstract protected val: implementations must provide a stable,
    // immutable value. There is no default false value in this trait.
    virtual bool create_unsafe_projection() const = 0;
private:
    InputRDDCodegen() noexcept = default;
    InputRDDCodegen(const InputRDDCodegen &) = delete;
    InputRDDCodegen &operator=(const InputRDDCodegen &) = delete;
    template<class Base> friend class InputRDDCodegenNode;
};
// Closed native composition, preserving the actual source node family and one
// InputRDDCodegen/CodegenSupport chain, parent Member and planning heap root.
template<class Base> class InputRDDCodegenNode : public Base, public InputRDDCodegen {
    static_assert(std::is_base_of_v<SparkPlan, Base> && std::is_convertible_v<const Base *, const SparkPlan *> &&
        !std::is_base_of_v<CodegenSupport, Base>, "InputRDDCodegen requires one SparkPlan family and one codegen role chain");
public:
    using Ptr = typename Base::Ptr;
    using Base::Base;
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); InputRDDCodegen::Trace(visitor); }
private:
    SparkPlan::Ptr codegen_plan() const final {
        auto access = catalyst::CurrentAccess::get();
        return access.template cast<const SparkPlan>(this->self());
    }
};
} // namespace lemo::execution
