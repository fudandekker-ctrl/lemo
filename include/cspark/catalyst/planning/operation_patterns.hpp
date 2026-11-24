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
#include "cspark/catalyst/optimizer/collapse_project.hpp"

namespace cspark::catalyst {
// The source patterns.scala mechanisms that depend on optimizer policy belong
// to cspark_catalyst_optimizer; independent patterns remain in the plans library.
class OperationHelper : public execution::PlanningHeapObject, public PredicateHelper {
public:
    void Trace(cppgc::Visitor *visitor) const override { execution::PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    virtual ~OperationHelper() = default;
protected:
    using GCBase = std::tuple<cppgc::Member<const CollapseProject>, bool>;
    static GCBase prepare_base(PlanningOwnerAccess &access, CollapseProjectOptions options) {
        const bool always_inline = options.always_inline;
        auto collapse = NodeFactory<CollapseProject>::make(access, std::move(options));
        return {access.member(collapse), always_inline};
    }
    OperationHelper(PlanningOwnerAccess &access, GCBase &&base) noexcept
        : PlanningHeapObject(access), fields_(std::move(base)) {}
    using NamedList = CollapseProject::NamedList;
    struct IntermediateType {
        std::optional<NamedList> fields;
        Expression::Children filters;
        LogicalPlan::Ptr child;
        AliasMap aliases;
    };
    virtual bool collect_all_filters() const = 0;
    IntermediateType collect_projects_and_filters(const LogicalPlan::Ptr &, bool always_inline) const;
    bool always_inline() const { return fields_.get<1>(); }
    static NamedList final_fields(const IntermediateType &);
private:
    PlanningBorrow<const CollapseProject> collapse() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const CollapseProject>, bool> fields_;
};
class PhysicalOperation final : public OperationHelper {
private:
    struct GCArgs { GCBase base; };
    friend struct NodeFactory<PhysicalOperation>;
    static GCArgs prepare(PlanningOwnerAccess &access, CollapseProjectOptions options = {}) { return {prepare_base(access, std::move(options))}; }
public:
    PhysicalOperation(PlanningOwnerAccess &access, GCArgs &&args) noexcept : OperationHelper(access, std::move(args.base)) {}
    struct Result {
        CollapseProject::NamedList projects;
        Expression::Children filters;
        LogicalPlan::Ptr child;
    };
    std::optional<Result> unapply(const LogicalPlan::Ptr &) const;
protected:
    bool collect_all_filters() const override { return false; }
};
class ScanOperation final : public OperationHelper {
private:
    struct GCArgs { GCBase base; };
    friend struct NodeFactory<ScanOperation>;
    static GCArgs prepare(PlanningOwnerAccess &access, CollapseProjectOptions options = {}) { return {prepare_base(access, std::move(options))}; }
public:
    ScanOperation(PlanningOwnerAccess &access, GCArgs &&args) noexcept : OperationHelper(access, std::move(args.base)) {}
    struct Result {
        CollapseProject::NamedList projects;
        Expression::Children filters_stay_up, filters_to_push_down;
        LogicalPlan::Ptr child;
    };
    std::optional<Result> unapply(const LogicalPlan::Ptr &) const;
protected:
    bool collect_all_filters() const override { return true; }
};
} // namespace cspark::catalyst
