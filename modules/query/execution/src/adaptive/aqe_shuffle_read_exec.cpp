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

#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/sql_execution.hpp"
#include "lemo/execution/adaptive/shuffle_partitions_util.hpp"
#include <algorithm>
#include <set>
namespace lemo::execution::adaptive {
namespace c = catalyst;
namespace {
bool coalesced_spec(const ShufflePartitionSpecPtr &spec) {
    const auto *p = dynamic_cast<const CoalescedPartitionSpec *>(spec.get());
    if (!p) return false;
    const auto difference = uint32_t(p->end_reducer_index) - uint32_t(p->start_reducer_index);
    return (p->start_reducer_index == 0 && p->end_reducer_index == 0) ||
        (difference <= uint32_t(INT32_MAX) && difference > 1);
}
}
AQEShuffleReadExec::GCArgs AQEShuffleReadExec::prepare(PlanningOwnerAccess &access, SparkPlan::Ptr child, PartitionSpecs specs) {
    if (specs.size() > size_t(INT32_MAX)) throw std::overflow_error("shuffle partition count exceeds Spark Int");
    if (specs.empty()) throw std::logic_error("AQEShuffleRead requires at least one partition");
    auto owned = NativePartitionSpecs::create(specs);
    const bool any_mapper = std::any_of(specs.begin(), specs.end(), [](const auto &s) { return dynamic_cast<const PartialMapperPartitionSpec *>(s.get()); });
    if (any_mapper && !std::all_of(specs.begin(), specs.end(), [](const auto &s) { return dynamic_cast<const PartialMapperPartitionSpec *>(s.get()); }))
        throw std::logic_error("local shuffle read must contain only PartialMapperPartitionSpec");
    return {UnaryExecNode::prepare_base(access, child), {c::qualify_native(std::move(owned))}};
}
bool AQEShuffleReadExec::has_coalesced_partition() const { return std::any_of(partition_specs().begin(), partition_specs().end(), coalesced_spec); }
bool AQEShuffleReadExec::has_skewed_partition() const {
    return std::any_of(partition_specs().begin(), partition_specs().end(), [](const auto &s) { return dynamic_cast<const PartialReducerPartitionSpec *>(s.get()); });
}
bool AQEShuffleReadExec::is_local_read() const {
    return std::any_of(partition_specs().begin(), partition_specs().end(), [](const auto &s) {
        return dynamic_cast<const PartialMapperPartitionSpec *>(s.get()) || dynamic_cast<const CoalescedMapperPartitionSpec *>(s.get());
    });
}
bool AQEShuffleReadExec::is_coalesced_read() const {
    const CoalescedPartitionSpec *previous = nullptr;
    for (const auto &s : partition_specs()) {
        const auto *current = dynamic_cast<const CoalescedPartitionSpec *>(s.get());
        if (!current || (previous && previous->end_reducer_index > current->start_reducer_index)) return false;
        previous = current;
    }
    return true;
}
c::PartitioningPtr AQEShuffleReadExec::output_partitioning() const {
    auto access = c::CurrentAccess::get();
    if (partitioning_) return access.local(partitioning_);
    const auto build = [&]() -> c::PartitioningPtr {
        std::set<int32_t> maps;
        bool mapper_only = true;
        for (const auto &s : partition_specs()) {
            const auto *p = dynamic_cast<const PartialMapperPartitionSpec *>(s.get());
            if (!p) { mapper_only = false; break; }
            maps.insert(p->map_index);
        }
        if (mapper_only && maps.size() == partition_specs().size()) {
            const auto stage = access.cast<const ShuffleQueryStageExec>(child());
            if (!stage) throw std::logic_error("operating on canonicalization plan");
            const auto shuffle = stage->shuffle();
            auto partitioning = shuffle->child()->output_partitioning();
            if (const auto reused = access.cast<const exchange::ReusedExchangeExec>(stage->plan())) {
                if (const auto expression = access.cast<const c::Expression>(partitioning)) {
                    auto result = access.cast<const c::Partitioning>(reused->update_attr(expression));
                    if (!result) throw std::logic_error("local shuffle partitioning rewrite lost its role");
                    return result;
                }
            }
            return partitioning;
        }
        const auto count = static_cast<int32_t>(partition_specs().size());
        if (is_coalesced_read()) {
            const auto original = child()->output_partitioning();
            if (auto hash = access.cast<const c::HashPartitioning>(original)) {
                std::vector<c::CoalescedBoundary> boundaries;
                for (const auto &s : partition_specs()) {
                    const auto &p = dynamic_cast<const CoalescedPartitionSpec &>(*s);
                    boundaries.push_back({p.start_reducer_index, p.end_reducer_index});
                }
                return c::CurrentOrigin::with_origin(hash->origin(), [&]() -> c::PartitioningPtr {
                    return c::NodeFactory<c::CoalescedHashPartitioning>::make(access, hash, boundaries);
                });
            }
            if (auto range = access.cast<const c::RangePartitioning>(original))
                return c::CurrentOrigin::with_origin(range->origin(), [&]() -> c::PartitioningPtr {
                    return c::NodeFactory<c::RangePartitioning>::make(access, range->ordering(), count);
                });
            if (access.cast<const c::RoundRobinPartitioning>(original)) return c::NodeFactory<c::RoundRobinPartitioning>::make(access, count);
            if (access.cast<const c::SinglePartition>(original)) throw std::logic_error("Unexpected SinglePartition for coalesced shuffle read");
        }
        return c::NodeFactory<c::UnknownPartitioning>::make(access, count);
    };
    auto value = build(); partitioning_ = access.member(value); return value;
}
std::optional<std::vector<int64_t>> AQEShuffleReadExec::partition_data_sizes() const {
    if (sizes_ready_) return sizes_;
    std::optional<std::vector<int64_t>> value;
    if (!is_local_read()) {
        const auto stage = c::CurrentAccess::get().cast<const ShuffleQueryStageExec>(child());
        if (!stage) throw std::logic_error("operating on canonicalization plan");
        if (stage->map_stats()) {
            value.emplace();
            for (const auto &s : partition_specs()) {
                if (const auto *p = dynamic_cast<const CoalescedPartitionSpec *>(s.get())) {
                    if (!p->data_size) throw std::logic_error("coalesced partition requires dataSize");
                    value->push_back(*p->data_size);
                } else if (const auto *p = dynamic_cast<const PartialReducerPartitionSpec *>(s.get())) value->push_back(p->data_size);
                else throw std::logic_error("unexpected shuffle partition specification");
            }
        }
    }
    sizes_ = value; sizes_ready_ = true; return value;
}
std::string AQEShuffleReadExec::arg_string(int32_t) const {
    if (is_local_read()) return "local";
    if (has_coalesced_partition() && has_skewed_partition()) return "coalesced and skewed";
    if (has_coalesced_partition()) return "coalesced";
    if (has_skewed_partition()) return "skewed";
    return {};
}
std::string AQEShuffleReadExec::code_arguments() const {
    std::string result = child()->as_code() + ", Seq(";
    for (size_t i = 0; i < partition_specs().size(); ++i) {
        if (i) result += ", ";
        const auto &s = partition_specs()[i];
        if (const auto *p = dynamic_cast<const CoalescedPartitionSpec *>(s.get()))
            result += "CoalescedPartitionSpec(" + std::to_string(p->start_reducer_index) + "," + std::to_string(p->end_reducer_index) + "," + (p->data_size ? std::to_string(*p->data_size) : "None") + ")";
        else if (const auto *p = dynamic_cast<const PartialReducerPartitionSpec *>(s.get()))
            result += "PartialReducerPartitionSpec(" + std::to_string(p->reducer_index) + "," + std::to_string(p->start_map_index) + "," + std::to_string(p->end_map_index) + "," + std::to_string(p->data_size) + ")";
        else if (const auto *p = dynamic_cast<const PartialMapperPartitionSpec *>(s.get()))
            result += "PartialMapperPartitionSpec(" + std::to_string(p->map_index) + "," + std::to_string(p->start_reducer_index) + "," + std::to_string(p->end_reducer_index) + ")";
        else if (const auto *p = dynamic_cast<const CoalescedMapperPartitionSpec *>(s.get()))
            result += "CoalescedMapperPartitionSpec(" + std::to_string(p->start_map_index) + "," + std::to_string(p->end_map_index) + "," + std::to_string(p->num_reducers) + ")";
    }
    return result + ")";
}
SparkPlan::JsonFields AQEShuffleReadExec::json_fields() const {
    std::string values = "[";
    for (size_t i = 0; i < partition_specs().size(); ++i) {
        if (i) values += ",";
        const auto &s = partition_specs()[i];
        if (const auto *p = dynamic_cast<const CoalescedPartitionSpec *>(s.get()))
            values += "{\"type\":\"CoalescedPartitionSpec\",\"startReducerIndex\":" + std::to_string(p->start_reducer_index) + ",\"endReducerIndex\":" + std::to_string(p->end_reducer_index) + ",\"dataSize\":" + (p->data_size ? std::to_string(*p->data_size) : "null") + "}";
        else if (const auto *p = dynamic_cast<const PartialReducerPartitionSpec *>(s.get()))
            values += "{\"type\":\"PartialReducerPartitionSpec\",\"reducerIndex\":" + std::to_string(p->reducer_index) + ",\"startMapIndex\":" + std::to_string(p->start_map_index) + ",\"endMapIndex\":" + std::to_string(p->end_map_index) + ",\"dataSize\":" + std::to_string(p->data_size) + "}";
        else if (const auto *p = dynamic_cast<const PartialMapperPartitionSpec *>(s.get()))
            values += "{\"type\":\"PartialMapperPartitionSpec\",\"mapIndex\":" + std::to_string(p->map_index) + ",\"startReducerIndex\":" + std::to_string(p->start_reducer_index) + ",\"endReducerIndex\":" + std::to_string(p->end_reducer_index) + "}";
        else if (const auto *p = dynamic_cast<const CoalescedMapperPartitionSpec *>(s.get()))
            values += "{\"type\":\"CoalescedMapperPartitionSpec\",\"startMapIndex\":" + std::to_string(p->start_map_index) + ",\"endMapIndex\":" + std::to_string(p->end_map_index) + ",\"numReducers\":" + std::to_string(p->num_reducers) + "}";
    }
    return {{"partitionSpecs", values + "]"}};
}
SparkPlan::Ptr AQEShuffleReadExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("AQEShuffleRead requires one child");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<AQEShuffleReadExec>::make(access, children[0], partition_specs());
}
bool AQEShuffleReadExec::same_parameters(const SparkPlan &other) const {
    const auto &specs = static_cast<const AQEShuffleReadExec &>(other).partition_specs();
    if (specs.size() != partition_specs().size()) return false;
    for (size_t i = 0; i < specs.size(); ++i) if (!same_partition_spec(*specs[i], *partition_specs()[i])) return false;
    return true;
}
size_t AQEShuffleReadExec::parameter_hash() const {
    size_t hash = 1;
    const auto add = [&](int64_t value) { hash = hash * 31U + std::hash<int64_t>{}(value); };
    for (const auto &s : partition_specs()) {
        if (const auto *p = dynamic_cast<const CoalescedPartitionSpec *>(s.get())) {
            add(0); add(p->start_reducer_index); add(p->end_reducer_index); add(bool(p->data_size)); if (p->data_size) add(*p->data_size);
        } else if (const auto *p = dynamic_cast<const PartialReducerPartitionSpec *>(s.get())) {
            add(1); add(p->reducer_index); add(p->start_map_index); add(p->end_map_index); add(p->data_size);
        } else if (const auto *p = dynamic_cast<const PartialMapperPartitionSpec *>(s.get())) {
            add(2); add(p->map_index); add(p->start_reducer_index); add(p->end_reducer_index);
        } else if (const auto *p = dynamic_cast<const CoalescedMapperPartitionSpec *>(s.get())) {
            add(3); add(p->start_map_index); add(p->end_map_index); add(p->num_reducers);
        }
    }
    return hash;
}
metric::SQLMetricMap AQEShuffleReadExec::metrics(SparkContext &context) const {
    if (metrics_) return metrics_->get().get();
    metric::SQLMetricMap result;
    if (c::CurrentAccess::get().cast<const ShuffleQueryStageExec>(child())) {
        result.emplace("numPartitions", metric::SQLMetrics::create_metric(context, "number of partitions"));
        if (!is_local_read()) result.emplace("partitionDataSize", metric::SQLMetrics::create_size_metric(context, "partition data size"));
        if (has_skewed_partition()) {
            result.emplace("numSkewedPartitions", metric::SQLMetrics::create_metric(context, "number of skewed partitions"));
            result.emplace("numSkewedSplits", metric::SQLMetrics::create_metric(context, "number of skewed partition splits"));
        }
        if (has_coalesced_partition()) result.emplace("numCoalescedPartitions", metric::SQLMetrics::create_metric(context, "number of coalesced partitions"));
    }
    metrics_.emplace(c::qualify_native(metric::SQLMetricMapLease::acquire(result)));
    return result;
}
metric::SQLMetricMap AQEShuffleReadExec::metrics() const {
    if (metrics_) return metrics_->get().get();
    if (!c::CurrentAccess::get().cast<const ShuffleQueryStageExec>(child())) return {};
    const auto session = QueryExecutionSession::active_session();
    if (!session) throw UnsupportedQueryExecutionPath("AQE Shuffle metrics require the actual active Session Context");
    const auto context = session->spark_context();
    if (!context) throw UnsupportedQueryExecutionPath("AQE Shuffle metrics require the actual SparkContext");
    return metrics(*context);
}
void AQEShuffleReadExec::send_driver_metrics(SparkContext &context) const {
    const auto values = metrics(context);
    std::vector<std::pair<int64_t,int64_t>> updates;
    const auto set = [&](const char *name, int64_t value) {
        const auto metric = values.at(name); metric->set(value); updates.emplace_back(metric->id(), value);
    };
    set("numPartitions", int64_t(partition_specs().size()));
    if (has_skewed_partition()) {
        std::set<int32_t> reducers; int64_t splits = 0;
        for (const auto &spec : partition_specs()) if (const auto *partial = dynamic_cast<const PartialReducerPartitionSpec *>(spec.get())) {
            reducers.insert(partial->reducer_index); ++splits;
        }
        set("numSkewedPartitions", int64_t(reducers.size())); set("numSkewedSplits", splits);
    }
    if (has_coalesced_partition()) set("numCoalescedPartitions", std::count_if(partition_specs().begin(), partition_specs().end(), coalesced_spec));
    if (const auto sizes = partition_data_sizes()) {
        const auto metric = values.at("partitionDataSize"); int64_t total = 0;
        for (auto bytes : *sizes) { updates.emplace_back(metric->id(), bytes); total = spark_long_add(total, bytes); }
        metric->set(total);
    }
    metric::SQLMetrics::post_driver_metrics_updated_by_value(context, context.get_local_property(SQLExecution::EXECUTION_ID_KEY), updates);
}
PlanningRDD::Ptr AQEShuffleReadExec::do_execute() const {
    return shuffle_rdd_.get([&] {
        const auto stage = c::CurrentAccess::get().cast<const ShuffleQueryStageExec>(child());
        if (!stage) throw std::logic_error("operating on canonicalized plan");
        const auto session = QueryExecutionSession::active_session();
        if (!session) throw UnsupportedQueryExecutionPath("AQE Shuffle execution requires its actual metrics Context");
        const auto context = session->spark_context();
        if (!context) throw UnsupportedQueryExecutionPath("AQE Shuffle execution requires its actual SparkContext");
        send_driver_metrics(*context);
        const auto rdd = stage->runtime()->get_shuffle_rdd(stage->shuffle(), partition_specs(), stage->read_source(), self());
        if (!rdd) throw std::logic_error("AQE Shuffle backend returned no actual RDD");
        return rdd;
    });
}
} // namespace lemo::execution::adaptive
