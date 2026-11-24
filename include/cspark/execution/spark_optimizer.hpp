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
// Fixed Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/execution/experimental_methods.hpp"
#include "cspark/catalyst/catalog/session_catalog.hpp"
namespace cspark::execution {
// SparkOptimizer.scala:31–127. Preserve the execution-layer optimizer and its
// original extension hooks; missing required batches refuse assembly.
class SparkOptimizer : public catalyst::Optimizer {
protected:
    struct GCBase { BaseGCArgs base; std::tuple<cppgc::Member<const catalyst::SessionCatalog>,
        cppgc::Member<const sql::ExperimentalMethods>> fields; };
    static GCBase prepare_optimizer(PlanningOwnerAccess &, PlanningBorrow<const catalyst::CatalogManager>,
        PlanningBorrow<const catalyst::SessionCatalog>, PlanningBorrow<const sql::ExperimentalMethods>,
        catalyst::OptimizerSettings = {});
    SparkOptimizer(PlanningOwnerAccess &, GCBase &&) noexcept;
private:
    struct GCArgs { GCBase base; };
    friend struct catalyst::NodeFactory<SparkOptimizer>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const catalyst::CatalogManager> manager,
        PlanningBorrow<const catalyst::SessionCatalog> catalog, PlanningBorrow<const sql::ExperimentalMethods> experimental,
        catalyst::OptimizerSettings settings = {}) {
        return {prepare_optimizer(access, manager, catalog, experimental, std::move(settings))};
    }
public:
    SparkOptimizer(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SparkOptimizer(access, std::move(args.base)) {}
    void Trace(cppgc::Visitor *visitor) const override { Optimizer::Trace(visitor); fields_.Trace(visitor); }
    RuleList early_scan_push_down_rules() const override;
    RuleList pre_cbo_rules() const override;
    std::vector<Batch> default_batches() const override;
    std::vector<std::string> non_excludable_rules() const override;
    virtual std::vector<Batch> pre_optimization_batches() const { return {}; }
    virtual std::vector<Batch> post_hoc_optimization_batches() const { return {}; }
protected:
    // Named assembly helpers are not additional extension or replacement slots.
    Batch optimize_metadata_only_query_batch() const;
    Batch partition_pruning_batch() const;
    Batch inject_runtime_filter_batch() const;
    Batch merge_scalar_subqueries_batch() const;
    Batch pushdown_partition_pruning_filters_batch() const;
    Batch cleanup_partition_pruning_filters_batch() const;
    Batch extract_python_udfs_batch() const;
    Batch infer_window_group_limit_batch() const;
    Batch user_provided_optimizers_batch() const;
    Batch replace_cte_with_repartition_batch() const;
    std::string name() const override { return "org.apache.spark.sql.execution.SparkOptimizer"; }
private:
    PlanningBorrow<const catalyst::SessionCatalog> catalog() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    PlanningBorrow<const sql::ExperimentalMethods> experimental_methods() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    catalyst::PlanningFields<cppgc::Member<const catalyst::SessionCatalog>, cppgc::Member<const sql::ExperimentalMethods>> fields_;
};
} // namespace cspark::execution
