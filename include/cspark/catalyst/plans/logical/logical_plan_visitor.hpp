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
#include <optional>
#include <stdexcept>
#include <utility>

namespace cspark::catalyst {
class LogicalPlan;
class Aggregate;
class Distinct;
class Except;
class Expand;
class Filter;
class Generate;
class GlobalLimit;
class Offset;
class Intersect;
class Join;
class LocalLimit;
class Pivot;
class Project;
class Repartition;
class RepartitionByExpression;
class RebalancePartitions;
class Sample;
class ScriptTransformation;
class Union;
class Window;
class Tail;
class Sort;
class WithCTE;

// C++ double-dispatch equivalent of the fixed Scala class-pattern match. The
// bridge carries one result per visit, so recursive visits cannot overwrite it.
class LogicalPlanVisitorDispatch {
public:
    virtual ~LogicalPlanVisitorDispatch() = default;
    virtual void visit_default(const LogicalPlan &) = 0;
    virtual void visit_aggregate(const Aggregate &) = 0;
    virtual void visit_distinct(const Distinct &) = 0;
    virtual void visit_except(const Except &) = 0;
    virtual void visit_expand(const Expand &) = 0;
    virtual void visit_filter(const Filter &) = 0;
    virtual void visit_generate(const Generate &) = 0;
    virtual void visit_global_limit(const GlobalLimit &) = 0;
    virtual void visit_offset(const Offset &) = 0;
    virtual void visit_intersect(const Intersect &) = 0;
    virtual void visit_join(const Join &) = 0;
    virtual void visit_local_limit(const LocalLimit &) = 0;
    virtual void visit_pivot(const Pivot &) = 0;
    virtual void visit_project(const Project &) = 0;
    virtual void visit_repartition(const Repartition &) = 0;
    virtual void visit_repartition_by_expr(const RepartitionByExpression &) = 0;
    virtual void visit_rebalance_partitions(const RebalancePartitions &) = 0;
    virtual void visit_sample(const Sample &) = 0;
    virtual void visit_script_transform(const ScriptTransformation &) = 0;
    virtual void visit_union(const Union &) = 0;
    virtual void visit_window(const Window &) = 0;
    virtual void visit_tail(const Tail &) = 0;
    virtual void visit_sort(const Sort &) = 0;
    virtual void visit_with_cte(const WithCTE &) = 0;
};
void dispatch_logical_plan(const LogicalPlan &, LogicalPlanVisitorDispatch &);
template<class Result> class LogicalPlanVisitor {
public:
    virtual ~LogicalPlanVisitor() = default;
    Result visit(const LogicalPlan &plan) const {
        Dispatch dispatch(*this);
        dispatch_logical_plan(plan,dispatch);
        if (!dispatch.result) throw std::logic_error("LogicalPlan did not select a visitor case");
        return std::move(*dispatch.result);
    }
    virtual Result visit_default(const LogicalPlan &) const = 0;
    virtual Result visit_aggregate(const Aggregate &) const = 0;
    virtual Result visit_distinct(const Distinct &) const = 0;
    virtual Result visit_except(const Except &) const = 0;
    virtual Result visit_expand(const Expand &) const = 0;
    virtual Result visit_filter(const Filter &) const = 0;
    virtual Result visit_generate(const Generate &) const = 0;
    virtual Result visit_global_limit(const GlobalLimit &) const = 0;
    virtual Result visit_offset(const Offset &) const = 0;
    virtual Result visit_intersect(const Intersect &) const = 0;
    virtual Result visit_join(const Join &) const = 0;
    virtual Result visit_local_limit(const LocalLimit &) const = 0;
    virtual Result visit_pivot(const Pivot &) const = 0;
    virtual Result visit_project(const Project &) const = 0;
    virtual Result visit_repartition(const Repartition &) const = 0;
    virtual Result visit_repartition_by_expr(const RepartitionByExpression &) const = 0;
    virtual Result visit_rebalance_partitions(const RebalancePartitions &) const = 0;
    virtual Result visit_sample(const Sample &) const = 0;
    virtual Result visit_script_transform(const ScriptTransformation &) const = 0;
    virtual Result visit_union(const Union &) const = 0;
    virtual Result visit_window(const Window &) const = 0;
    virtual Result visit_tail(const Tail &) const = 0;
    virtual Result visit_sort(const Sort &) const = 0;
    virtual Result visit_with_cte(const WithCTE &) const = 0;
private:
    class Dispatch final : public LogicalPlanVisitorDispatch {
    public:
        explicit Dispatch(const LogicalPlanVisitor &visitor) : visitor_(visitor) {}
        std::optional<Result> result;
        void visit_default(const LogicalPlan &plan) override { set(visitor_.visit_default(plan)); }
        void visit_aggregate(const Aggregate &plan) override { set(visitor_.visit_aggregate(plan)); }
        void visit_distinct(const Distinct &plan) override { set(visitor_.visit_distinct(plan)); }
        void visit_except(const Except &plan) override { set(visitor_.visit_except(plan)); }
        void visit_expand(const Expand &plan) override { set(visitor_.visit_expand(plan)); }
        void visit_filter(const Filter &plan) override { set(visitor_.visit_filter(plan)); }
        void visit_generate(const Generate &plan) override { set(visitor_.visit_generate(plan)); }
        void visit_global_limit(const GlobalLimit &plan) override { set(visitor_.visit_global_limit(plan)); }
        void visit_offset(const Offset &plan) override { set(visitor_.visit_offset(plan)); }
        void visit_intersect(const Intersect &plan) override { set(visitor_.visit_intersect(plan)); }
        void visit_join(const Join &plan) override { set(visitor_.visit_join(plan)); }
        void visit_local_limit(const LocalLimit &plan) override { set(visitor_.visit_local_limit(plan)); }
        void visit_pivot(const Pivot &plan) override { set(visitor_.visit_pivot(plan)); }
        void visit_project(const Project &plan) override { set(visitor_.visit_project(plan)); }
        void visit_repartition(const Repartition &plan) override { set(visitor_.visit_repartition(plan)); }
        void visit_repartition_by_expr(const RepartitionByExpression &plan) override { set(visitor_.visit_repartition_by_expr(plan)); }
        void visit_rebalance_partitions(const RebalancePartitions &plan) override { set(visitor_.visit_rebalance_partitions(plan)); }
        void visit_sample(const Sample &plan) override { set(visitor_.visit_sample(plan)); }
        void visit_script_transform(const ScriptTransformation &plan) override { set(visitor_.visit_script_transform(plan)); }
        void visit_union(const Union &plan) override { set(visitor_.visit_union(plan)); }
        void visit_window(const Window &plan) override { set(visitor_.visit_window(plan)); }
        void visit_tail(const Tail &plan) override { set(visitor_.visit_tail(plan)); }
        void visit_sort(const Sort &plan) override { set(visitor_.visit_sort(plan)); }
        void visit_with_cte(const WithCTE &plan) override { set(visitor_.visit_with_cte(plan)); }
    private:
        void set(Result value) {
            if (result) throw std::logic_error("LogicalPlan selected more than one visitor case");
            result.emplace(std::move(value));
        }
        const LogicalPlanVisitor &visitor_;
    };
};
} // namespace cspark::catalyst
