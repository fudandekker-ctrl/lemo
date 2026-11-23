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

namespace cspark::catalyst {
class SupportQueryContext {
public:
    virtual ~SupportQueryContext() = default;
    virtual std::shared_ptr<const QueryContext> init_query_context() const = 0;
    std::shared_ptr<const QueryContext> get_context_or_null() const { return query_context_; }
protected:
    // C++ cannot dispatch a virtual initializer to the derived class from a
    // base constructor. Concrete expression constructors call this once after
    // their constructor parameters have been initialized.
    void initialize_query_context() { query_context_ = init_query_context(); }
    mutable std::shared_ptr<const QueryContext> query_context_;
};
template<class ExpressionBase> class SupportQueryContextExpression : public ExpressionBase, public SupportQueryContext {
public:
    void copy_tags_from(const AnyTreeNode &other) const override {
        if (const auto *context = dynamic_cast<const SupportQueryContext *>(&other))
            this->query_context_ = context->get_context_or_null();
        ExpressionBase::copy_tags_from(other);
    }
protected:
    template<class... Args> explicit SupportQueryContextExpression(Args &&...args) : ExpressionBase(std::forward<Args>(args)...) {}
};
} // namespace cspark::catalyst
