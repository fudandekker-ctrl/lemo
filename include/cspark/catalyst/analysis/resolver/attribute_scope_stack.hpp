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
#include "cspark/catalyst/expressions/attribute_set.hpp"
namespace cspark::catalyst {
class AttributeScopeStack {
public:
    const AttributeSet &top() const { return scopes_.back(); }
    void overwrite_top(const std::vector<AttributePtr> &attributes) {
        scopes_.back()=AttributeSet::from_expressions(std::vector<Expression::Ptr>(attributes.begin(),attributes.end()));
    }
    template<class F> void with_new_scope(F &&body) {
        scopes_.emplace_back();
        struct Pop { std::vector<AttributeSet> &scopes; ~Pop() { scopes.pop_back(); } } pop{scopes_};
        std::forward<F>(body)();
    }
private:
    std::vector<AttributeSet> scopes_{AttributeSet{}};
};
} // namespace cspark::catalyst
