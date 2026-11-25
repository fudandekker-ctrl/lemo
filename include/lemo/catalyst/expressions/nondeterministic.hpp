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
#include "lemo/catalyst/expressions/expression.hpp"
namespace lemo::catalyst {
template<class Base> class NondeterministicExpression;
// Source Expression.scala Nondeterministic classification. Partition-local
// initialization and evaluation belong to DuckDB, not this planning trait.
class Nondeterministic {
public:
    virtual ~Nondeterministic() = default;
private:
    Nondeterministic() = default;
    template<class Base> friend class NondeterministicExpression;
};
template<class Base> class NondeterministicExpression : public Base, public Nondeterministic {
public:
    using Base::Base;
    bool deterministic() const final { return false; }
    bool foldable() const final { return false; }
};
// Source Expression.scala UserDefinedExpression. Name is owned by the native
// function descriptor; the trait does not implement a UDF or its binding.
class UserDefinedExpression {
public:
    virtual ~UserDefinedExpression() = default;
    virtual const std::string &name() const = 0;
};
// Typed backend counterpart of PythonUDTF in the source rule's dedicated-UDTF
// exemption. Native table-function evaluation/lowering remains backend-owned.
class UserDefinedGenerator : public Generator, public virtual UserDefinedExpression {
protected:
    UserDefinedGenerator(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept
        : Generator(access, std::move(origin)) {}
};
} // namespace lemo::catalyst
