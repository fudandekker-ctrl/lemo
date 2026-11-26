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
// C++ adaptation of Spark 4.0.1 AQEUtils.scala,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/adaptive/aqe_utils.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/collect_metrics_exec.hpp"
#include "lemo/execution/objects.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <algorithm>
namespace lemo::execution::adaptive {
namespace c = catalyst;
std::optional<PlanningBorrow<const c::Distribution>> AQEUtils::get_required_distribution(SparkPlan::Ptr plan) {
    if (!plan) throw std::invalid_argument("AQE distribution analysis requires a physical plan");
    auto access = c::CurrentAccess::get();
    if (auto shuffle = access.cast<const exchange::ShuffleExchangeExec>(plan)) {
        auto hash = access.cast<const c::HashPartitioning>(shuffle->output_partitioning());
        const auto origin = shuffle->shuffle_origin();
        if (hash && (origin == exchange::ShuffleOrigin::REPARTITION_BY_COL ||
                     origin == exchange::ShuffleOrigin::REPARTITION_BY_NUM)) {
            auto count = origin == exchange::ShuffleOrigin::REPARTITION_BY_NUM ?
                std::optional<int32_t>(hash->num_partitions()) : std::nullopt;
            return c::NodeFactory<c::ClusteredDistribution>::make(access, hash->expressions(),
                sql::internal::SQLConf::get()->require_all_cluster_keys_for_distribution(), count);
        }
    }
    if (auto filter = access.cast<const FilterExec>(plan)) return get_required_distribution(filter->child());
    if (auto object = access.cast<const DeserializeToObjectExec>(plan)) return get_required_distribution(object->child());
    if (auto sort = access.cast<const SortExec>(plan); sort && !sort->global())
        return get_required_distribution(sort->child());
    if (auto project = access.cast<const ProjectExec>(plan)) {
        auto distribution = get_required_distribution(project->child());
        if (!distribution) return {};
        if (auto clustered = access.cast<const c::ClusteredDistribution>(*distribution)) {
            const auto projects = project->project_list();
            for (auto key : clustered->clustering())
                if (std::none_of(projects.begin(), projects.end(), [&](const auto &expression) {
                        return expression->semantic_equals(*key);
                    })) return {};
        }
        return distribution;
    }
    if (auto collector = access.cast<const CollectMetricsExec>(plan)) return get_required_distribution(collector->child());
    return c::NodeFactory<c::UnspecifiedDistribution>::make(access);
}
} // namespace lemo::execution::adaptive
