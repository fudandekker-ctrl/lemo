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

// Spark 4.0.1 basicPhysicalOperators.scala GeneratePredicateHelper;
// fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/codegen_support.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include <stdexcept>

namespace lemo::execution {
template<class Base> class GeneratePredicateHelperNode;
// Source extends PredicateHelper, with a CodegenSupport self type (not a second
// CodegenSupport parent). Closed host composition enforces that distinction.
class GeneratePredicateHelper : public catalyst::PredicateHelper {
protected:
    virtual ~GeneratePredicateHelper() = default;
    virtual std::string generate_predicate_code(CodegenSupport::Context &, catalyst::Expression::Ptr,
            const SparkPlan::Attributes &, const CodegenSupport::ExprCodes &) const {
        throw std::logic_error("GeneratePredicateHelper.generatePredicateCode(condition) is definition-only");
    }
    virtual std::string generate_predicate_code(CodegenSupport::Context &, const SparkPlan::Attributes &,
            const CodegenSupport::ExprCodes &, const SparkPlan::Attributes &, const SparkPlan::Expressions &,
            const SparkPlan::Expressions &, const std::vector<catalyst::ExprId> &) const {
        throw std::logic_error("GeneratePredicateHelper.generatePredicateCode(predicates) is definition-only");
    }
private:
    GeneratePredicateHelper() noexcept = default;
    GeneratePredicateHelper(const GeneratePredicateHelper &) = delete;
    GeneratePredicateHelper &operator=(const GeneratePredicateHelper &) = delete;
    template<class Base> friend class GeneratePredicateHelperNode;
};
// Stateless native host aid, not a PP. The source self type is provided by Base;
// no second codegen role/parent, planning root or persistent field is added.
template<class Base> class GeneratePredicateHelperNode : public Base, public GeneratePredicateHelper {
    static_assert(std::is_base_of_v<SparkPlan, Base> && std::is_convertible_v<const Base *, const SparkPlan *> &&
        std::is_base_of_v<CodegenSupport, Base> && std::is_convertible_v<const Base *, const CodegenSupport *> &&
        !std::is_base_of_v<catalyst::PredicateHelper, Base>,
        "predicate codegen requires one plan/codegen self type and one PredicateHelper chain");
public:
    using Ptr = typename Base::Ptr;
    using Base::Base;
};
} // namespace lemo::execution
