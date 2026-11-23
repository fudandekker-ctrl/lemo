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
class OperationHelper : public PredicateHelper {
public:
    explicit OperationHelper(CollapseProjectOptions options = {})
        : collapse_(options), always_inline_(options.always_inline) {}
    virtual ~OperationHelper() = default;
protected:
    using NamedList = CollapseProject::NamedList;
    struct IntermediateType {
        std::optional<NamedList> fields;
        Expression::Children filters;
        LogicalPlan::Ptr child;
        AliasMap aliases;
    };
    virtual bool collect_all_filters() const = 0;
    IntermediateType collect_projects_and_filters(const LogicalPlan::Ptr &, bool always_inline) const;
    bool always_inline() const { return always_inline_; }
    static NamedList final_fields(const IntermediateType &);
private:
    const CollapseProject collapse_;
    const bool always_inline_;
};
class PhysicalOperation final : public OperationHelper {
public:
    using OperationHelper::OperationHelper;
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
public:
    using OperationHelper::OperationHelper;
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
