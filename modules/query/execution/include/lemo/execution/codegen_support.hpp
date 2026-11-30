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

// Spark 4.0.1 CodegenSupport, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include <memory>
#include <optional>
#include <type_traits>

namespace lemo::catalyst::codegen {
class CodegenContext;
class ExprCode;
}
namespace lemo::execution {
namespace joins { class JoinCodegenSupport; }
template<class Base> class CodegenSupportNode;
class InputRDDCodegen;
class BlockingOperatorWithCodegen;
// Source trait's SparkPlan supertype constraint is enforced by closed native
// composition, following ObjectProducerExec. The mixin is not a second GC root.
class CodegenSupport : public cppgc::GarbageCollectedMixin {
public:
    using Ptr = PlanningBorrow<const CodegenSupport>;
    using Context = catalyst::codegen::CodegenContext;
    using ExprCode = std::shared_ptr<catalyst::codegen::ExprCode>;
    // Source permits a null Seq independently of Nil, and mutable ExprCode
    // references. Only nominal transient signatures are defined here.
    using ExprCodes = std::optional<std::vector<ExprCode>>;
    using InputRDDs = std::vector<PlanningRDD::Ptr>;
    using NamedExpressions = std::vector<PlanningBorrow<const catalyst::NamedExpression>>;
    virtual std::string metric_term(Context &, const std::string &) const;
    virtual bool support_codegen() const { return true; }
    virtual InputRDDs input_rdds() const = 0;
    virtual std::string produce(Context &, Ptr) const final;
    virtual std::string consume(Context &, const ExprCodes &, std::optional<std::string> row = std::nullopt) const final;
    virtual catalyst::AttributeSet used_inputs() const { return codegen_plan()->references(); }
    virtual std::string do_consume(Context &, const ExprCodes &, ExprCode) const;
    virtual bool need_copy_result() const;
    virtual bool need_stop_check() const;
    virtual std::string should_stop_check_code() const;
    virtual std::vector<std::string> limit_not_reached_checks() const;
    virtual std::string limit_not_reached_cond() const final;
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
protected:
    Ptr parent() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    void set_parent(Ptr value) const {
        auto access = catalyst::CurrentAccess::get();
        fields_.get<0>() = access.member(value);
    }
    virtual std::string do_produce(Context &) const = 0;
    virtual std::string evaluate_variables(const ExprCodes &) const;
    virtual std::string evaluate_required_variables(const SparkPlan::Attributes &, const ExprCodes &, const catalyst::AttributeSet &) const;
    virtual std::string evaluate_nondeterministic_variables(const SparkPlan::Attributes &, const ExprCodes &, const NamedExpressions &) const;
    virtual bool can_check_limit_not_reached() const { return codegen_plan()->children().empty(); }
private:
    CodegenSupport() noexcept : fields_(std::make_tuple(cppgc::Member<const CodegenSupport>{})) {}
    CodegenSupport(const CodegenSupport &) = delete;
    CodegenSupport &operator=(const CodegenSupport &) = delete;
    template<class Base> friend class CodegenSupportNode;
    friend class InputRDDCodegen;
    friend class BlockingOperatorWithCodegen;
    friend class joins::JoinCodegenSupport;
    virtual SparkPlan::Ptr codegen_plan() const = 0;
    Ptr require_parent() const;
    mutable catalyst::PlanningFields<cppgc::Member<const CodegenSupport>> fields_;
};
// Native composition helper only; not an extra Spark PP or runtime stage.
template<class Base> class CodegenSupportNode : public Base, public CodegenSupport {
    static_assert(std::is_base_of_v<SparkPlan, Base> && std::is_convertible_v<const Base *, const SparkPlan *> &&
        !std::is_base_of_v<CodegenSupport, Base>, "CodegenSupport requires one SparkPlan family and one role");
public:
    using Ptr = typename Base::Ptr;
    using Base::Base;
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); CodegenSupport::Trace(visitor); }
private:
    SparkPlan::Ptr codegen_plan() const final {
        auto access = catalyst::CurrentAccess::get();
        return access.template cast<const SparkPlan>(this->self());
    }
};
} // namespace lemo::execution
