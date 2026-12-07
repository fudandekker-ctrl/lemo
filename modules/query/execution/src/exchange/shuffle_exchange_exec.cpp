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
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include <algorithm>
#include <typeinfo>
#include "lemo/execution/spark_plan_rdd_backend.hpp"

namespace lemo::execution::exchange {
namespace c = catalyst;
const char *shuffle_origin_name(ShuffleOrigin origin) {
    switch (origin) {
    case ShuffleOrigin::ENSURE_REQUIREMENTS: return "ENSURE_REQUIREMENTS";
    case ShuffleOrigin::REPARTITION_BY_COL: return "REPARTITION_BY_COL";
    case ShuffleOrigin::REPARTITION_BY_NUM: return "REPARTITION_BY_NUM";
    case ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE: return "REBALANCE_PARTITIONS_BY_NONE";
    case ShuffleOrigin::REBALANCE_PARTITIONS_BY_COL: return "REBALANCE_PARTITIONS_BY_COL";
    case ShuffleOrigin::REQUIRED_BY_STATEFUL_OPERATOR: return "REQUIRED_BY_STATEFUL_OPERATOR";
    }
    throw std::invalid_argument("invalid ShuffleOrigin");
}
NativeShuffleLayout native_shuffle_layout(const ShuffleExchangeExec &exchange) {
    auto access = c::CurrentAccess::get();
    const auto partitioning = exchange.output_partitioning();
    if (access.cast<const c::SinglePartition>(partitioning)) return NativeShuffleLayout::Single;
    if (auto hash = access.cast<const c::HashPartitioning>(partitioning)) {
        const auto keys = hash->expressions();
        if (hash->num_partitions() >= 1 && hash->num_partitions() <= 4096 && !keys.empty() &&
                std::all_of(keys.begin(), keys.end(), [&](const auto &key) {
                    return access.cast<const c::AttributeReference>(key) && key->deterministic();
                }))
            return NativeShuffleLayout::Hash;
    }
    if (access.cast<const c::RangePartitioning>(partitioning)) return NativeShuffleLayout::Range;
    if (access.cast<const c::RoundRobinPartitioning>(partitioning) &&
            partitioning->num_partitions() >= 2 && partitioning->num_partitions() <= 4096 &&
            exchange.shuffle_origin() == ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE)
        return NativeShuffleLayout::RoundRobin;
    return NativeShuffleLayout::Unsupported;
}
namespace {
std::string describe_partitioning(const c::PartitioningPtr &partitioning, int32_t fields) {
    if (auto expression = c::CurrentAccess::get().cast<const c::Expression>(partitioning))
        return expression->simple_string(fields);
    std::string name;
    if (c::CurrentAccess::get().cast<const c::SinglePartition>(partitioning)) return "SinglePartition";
    if (c::CurrentAccess::get().cast<const c::RoundRobinPartitioning>(partitioning)) name = "RoundRobinPartitioning";
    else if (c::CurrentAccess::get().cast<const c::UnknownPartitioning>(partitioning)) name = "UnknownPartitioning";
    else if (c::CurrentAccess::get().cast<const c::BroadcastPartitioning>(partitioning)) name = "BroadcastPartitioning";
    else name = "Partitioning";
    return name + "(" + std::to_string(partitioning->num_partitions()) + ")";
}
}
ShuffleExchangeExec::Prepared ShuffleExchangeExec::prepare(PlanningOwnerAccess &access,
        c::PartitioningPtr partitioning, Ptr child, ShuffleOrigin origin, std::optional<int64_t> advisory_size) {
    if (!partitioning) throw std::invalid_argument("ShuffleExchange requires output partitioning");
    (void)shuffle_origin_name(origin);
    auto stored = access.member(partitioning);
    return {{prepare_base(access, child), {stored, origin, advisory_size}}};
}
ShuffleExchangeExec::ShuffleExchangeExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : ShuffleExchangeLike(access, std::move(args.base)), fields_(std::make_tuple(std::move(args.fields))) {}
SparkPlan::Expressions ShuffleExchangeExec::expression_arguments() const {
    // Partitioning is not necessarily an Expression (Single/RoundRobin/Broadcast).
    // Source Product traversal enters the field only if its runtime type is one.
    auto expression = c::CurrentAccess::get().cast<const c::Expression>(output_partitioning());
    return expression ? Expressions{expression} : Expressions{};
}
SparkPlan::Ptr ShuffleExchangeExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("ShuffleExchange requires one child");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<ShuffleExchangeExec>::make(access, output_partitioning(), children[0], shuffle_origin(), advisory_partition_size());
}
SparkPlan::Ptr ShuffleExchangeExec::copy_with_expressions(Expressions expressions) const {
    auto partitioning = output_partitioning();
    if (c::CurrentAccess::get().cast<const c::Expression>(output_partitioning())) {
        if (expressions.size() != 1) throw std::invalid_argument("ShuffleExchange requires one partitioning expression field");
        partitioning = c::CurrentAccess::get().cast<const c::Partitioning>(expressions[0]);
        if (!partitioning) throw std::invalid_argument("ShuffleExchange replacement lost Partitioning role");
    } else if (!expressions.empty()) {
        throw std::invalid_argument("ShuffleExchange has no expression fields");
    }
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<ShuffleExchangeExec>::make(access, partitioning, child(), shuffle_origin(), advisory_partition_size());
}
bool ShuffleExchangeExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const ShuffleExchangeExec &>(plan);
    return *output_partitioning() == *other.output_partitioning() && shuffle_origin() == other.shuffle_origin() && advisory_partition_size() == other.advisory_partition_size();
}
size_t ShuffleExchangeExec::parameter_hash() const {
    const auto value = output_partitioning();
    size_t hash = typeid(*value).hash_code();
    hash = hash * 31 + static_cast<size_t>(output_partitioning()->num_partitions());
    if (auto expression = c::CurrentAccess::get().cast<const c::Expression>(output_partitioning()))
        hash = hash * 31 + expression->hash_code();
    hash = hash * 31 + static_cast<size_t>(shuffle_origin());
    hash = hash * 31 + advisory_partition_size().has_value();
    if (advisory_partition_size()) hash = hash * 31 + std::hash<int64_t>{}(*advisory_partition_size());
    return hash;
}
std::string ShuffleExchangeExec::arg_string(int32_t fields) const {
    return describe_partitioning(output_partitioning(), fields) + ", " + shuffle_origin_name(shuffle_origin()) +
        (advisory_partition_size() ? ", " + std::to_string(*advisory_partition_size()) : "") + ", " + Exchange::arg_string(fields);
}
std::string ShuffleExchangeExec::code_arguments() const {
    return describe_partitioning(output_partitioning(), 25) + "," + child()->as_code() + "," +
        shuffle_origin_name(shuffle_origin()) + "," + (advisory_partition_size() ? std::to_string(*advisory_partition_size()) : "None");
}
SparkPlan::JsonFields ShuffleExchangeExec::json_fields() const {
    // Actual expression fields are emitted by QueryPlan; non-expression values
    // have a diagnostic description, without converting them into expressions.
    JsonFields fields{{"shuffleOrigin", "\"" + std::string(shuffle_origin_name(shuffle_origin())) + "\""},
                      {"advisoryPartitionSize", advisory_partition_size() ? std::to_string(*advisory_partition_size()) : "null"}};
    if (!c::CurrentAccess::get().cast<const c::Expression>(output_partitioning()))
        fields.emplace_back("outputPartitioning", "\"" + describe_partitioning(output_partitioning(), 25) + "\"");
    return fields;
}
PlanningRDD::Ptr ShuffleExchangeExec::do_execute() const {
    auto backend = rdd_backend();
    auto result = backend->shuffle_exchange(c::CurrentAccess::get().cast<const ShuffleExchangeExec>(self()), child()->execute());
    if (!result) throw std::logic_error("ShuffleExchange RDD backend returned null");
    return result;
}
} // namespace lemo::execution::exchange
