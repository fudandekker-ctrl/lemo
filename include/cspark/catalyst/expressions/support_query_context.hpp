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
#include "cspark/catalyst/expressions/expression.hpp"
#include "cspark/catalyst/trees/query_context.hpp"
#include "cspark/catalyst/trees/planning_fields.hpp"
#include <typeinfo>

namespace cspark::catalyst {
// Only these two fixed final context implementations own native text/Origin.
// An arbitrary QueryContext subclass is not a qualified native attachment.
template<> struct NativeQualification<std::shared_ptr<const QueryContext>> {
    static std::shared_ptr<const QueryContext> prepare(std::shared_ptr<const QueryContext> context) {
        if (!context) return {};
        if (typeid(*context) == typeid(SQLQueryContext)) return std::make_shared<const SQLQueryContext>(static_cast<const SQLQueryContext &>(*context));
        if (typeid(*context) == typeid(DataFrameQueryContext)) return std::make_shared<const DataFrameQueryContext>(static_cast<const DataFrameQueryContext &>(*context));
        throw std::invalid_argument("unqualified planning query context");
    }
    static void validate(const std::shared_ptr<const QueryContext> &context) {
        if (context && typeid(*context) != typeid(SQLQueryContext) && typeid(*context) != typeid(DataFrameQueryContext))
            throw std::invalid_argument("unqualified planning query context");
    }
};
class SupportQueryContext {
public:
    using PreparedQueryContext = QualifiedNative<std::shared_ptr<const QueryContext>>;
    virtual ~SupportQueryContext() = default;
    virtual std::shared_ptr<const QueryContext> init_query_context() const = 0;
    std::shared_ptr<const QueryContext> get_context_or_null() const { return context_.get<0>().get(); }
protected:
    static PreparedQueryContext prepare_query_context(bool enabled) {
        return qualify_native(enabled ? CurrentOrigin::get().context() : std::shared_ptr<const QueryContext>{});
    }
    explicit SupportQueryContext(PreparedQueryContext &&context) noexcept
        : context_(std::make_tuple(std::move(context))) {}
    void copy_query_context(const SupportQueryContext &other) const {
        // Native copy may throw, but is a normal owner action, never GC construction.
        context_.get<0>() = other.context_.get<0>();
    }
    void trace_query_context(cppgc::Visitor *visitor) const { context_.Trace(visitor); }
private:
    mutable PlanningFields<PreparedQueryContext> context_;
};
template<class ExpressionBase> class SupportQueryContextExpression : public ExpressionBase, public SupportQueryContext {
public:
    void copy_tags_from(const AnyTreeNode &other) const override {
        if (const auto *context = dynamic_cast<const SupportQueryContext *>(&other)) this->copy_query_context(*context);
        ExpressionBase::copy_tags_from(other);
    }
    void Trace(cppgc::Visitor *visitor) const override {
        ExpressionBase::Trace(visitor);
        this->trace_query_context(visitor);
    }
protected:
    SupportQueryContextExpression(PlanningOwnerAccess &access, typename ExpressionBase::PreparedOrigin &&origin,
            typename ExpressionBase::PreparedChildren &&children, PreparedQueryContext &&context) noexcept
        : ExpressionBase(access, std::move(origin), std::move(children)), SupportQueryContext(std::move(context)) {}
};
} // namespace cspark::catalyst
