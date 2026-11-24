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
#include "cspark/catalyst/analysis/resolved_inline_table.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
namespace cspark::catalyst {
class InlineTableEvaluator : public execution::PlanningHeapObject {
protected:
    explicit InlineTableEvaluator(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~InlineTableEvaluator() = default;
    virtual PlanningBorrow<const LocalRelationData> evaluate(const ResolvedInlineTable &) const = 0;
    PlanningBorrow<const LocalRelation> eval(const ResolvedInlineTable &table) const {
        auto data = evaluate(table);
        if (!data) throw std::logic_error("inline table evaluator returned no native data");
        auto access = CurrentAccess::get();
        return NodeFactory<LocalRelation>::make(access, table.output(), std::move(data));
    }
};
class InlineTableTypeCoercion : public execution::PlanningHeapObject {
protected:
    explicit InlineTableTypeCoercion(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~InlineTableTypeCoercion() = default;
    virtual bool evaluable(const Expression::Ptr &) const = 0;
    virtual std::optional<AnnotatedType> common_type(const Expression::Children &) const = 0;
    virtual Expression::Ptr cast(const Expression::Ptr &, const AnnotatedType &) const = 0;
};
} // namespace cspark::catalyst
