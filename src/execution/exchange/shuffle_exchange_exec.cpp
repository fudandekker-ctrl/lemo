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
#include "cspark/execution/exchange/shuffle_exchange_exec.hpp"
#include <typeinfo>
#include "cspark/execution/spark_plan_rdd_backend.hpp"

namespace cspark::execution::exchange {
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
namespace {
std::string describe_partitioning(const c::PartitioningPtr &partitioning, size_t fields) {
    if (auto expression = std::dynamic_pointer_cast<const c::Expression>(partitioning))
        return expression->simple_string(fields);
    std::string name;
    if (dynamic_cast<const c::SinglePartition *>(partitioning.get())) return "SinglePartition";
    if (dynamic_cast<const c::RoundRobinPartitioning *>(partitioning.get())) name = "RoundRobinPartitioning";
    else if (dynamic_cast<const c::UnknownPartitioning *>(partitioning.get())) name = "UnknownPartitioning";
    else if (dynamic_cast<const c::BroadcastPartitioning *>(partitioning.get())) name = "BroadcastPartitioning";
    else name = "Partitioning";
    return name + "(" + std::to_string(partitioning->num_partitions()) + ")";
}
}
ShuffleExchangeExec::ShuffleExchangeExec(c::PartitioningPtr partitioning, Ptr child,
                                       ShuffleOrigin origin, std::optional<int64_t> advisory_size)
    : ShuffleExchangeLike(std::move(child)), partitioning_(std::move(partitioning)),
      origin_(origin), advisory_size_(advisory_size) {
    if (!partitioning_) throw std::invalid_argument("ShuffleExchange requires output partitioning");
    (void)shuffle_origin_name(origin_);
}
SparkPlan::Expressions ShuffleExchangeExec::expression_arguments() const {
    // Partitioning is not necessarily an Expression (Single/RoundRobin/Broadcast).
    // Source Product traversal enters the field only if its runtime type is one.
    auto expression = std::dynamic_pointer_cast<const c::Expression>(partitioning_);
    return expression ? Expressions{expression} : Expressions{};
}
SparkPlan::Ptr ShuffleExchangeExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("ShuffleExchange requires one child");
    return std::make_shared<ShuffleExchangeExec>(partitioning_, children[0], origin_, advisory_size_);
}
SparkPlan::Ptr ShuffleExchangeExec::copy_with_expressions(Expressions expressions) const {
    auto partitioning = partitioning_;
    if (std::dynamic_pointer_cast<const c::Expression>(partitioning_)) {
        if (expressions.size() != 1) throw std::invalid_argument("ShuffleExchange requires one partitioning expression field");
        partitioning = std::dynamic_pointer_cast<const c::Partitioning>(expressions[0]);
        if (!partitioning) throw std::invalid_argument("ShuffleExchange replacement lost Partitioning role");
    } else if (!expressions.empty()) {
        throw std::invalid_argument("ShuffleExchange has no expression fields");
    }
    return std::make_shared<ShuffleExchangeExec>(partitioning, child(), origin_, advisory_size_);
}
bool ShuffleExchangeExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const ShuffleExchangeExec &>(plan);
    return *partitioning_ == *other.partitioning_ && origin_ == other.origin_ && advisory_size_ == other.advisory_size_;
}
size_t ShuffleExchangeExec::parameter_hash() const {
    const auto *value = partitioning_.get();
    size_t hash = typeid(*value).hash_code();
    hash = hash * 31 + static_cast<size_t>(partitioning_->num_partitions());
    if (auto expression = std::dynamic_pointer_cast<const c::Expression>(partitioning_))
        hash = hash * 31 + expression->hash_code();
    hash = hash * 31 + static_cast<size_t>(origin_);
    hash = hash * 31 + advisory_size_.has_value();
    if (advisory_size_) hash = hash * 31 + std::hash<int64_t>{}(*advisory_size_);
    return hash;
}
std::string ShuffleExchangeExec::arg_string(size_t fields) const {
    return describe_partitioning(partitioning_, fields) + ", " + shuffle_origin_name(origin_) +
        (advisory_size_ ? ", " + std::to_string(*advisory_size_) : "") + ", " + Exchange::arg_string(fields);
}
std::string ShuffleExchangeExec::code_arguments() const {
    return describe_partitioning(partitioning_, 25) + "," + child()->as_code() + "," +
        shuffle_origin_name(origin_) + "," + (advisory_size_ ? std::to_string(*advisory_size_) : "None");
}
SparkPlan::JsonFields ShuffleExchangeExec::json_fields() const {
    // Actual expression fields are emitted by QueryPlan; non-expression values
    // have a diagnostic description, without converting them into expressions.
    JsonFields fields{{"shuffleOrigin", "\"" + std::string(shuffle_origin_name(origin_)) + "\""},
                      {"advisoryPartitionSize", advisory_size_ ? std::to_string(*advisory_size_) : "null"}};
    if (!std::dynamic_pointer_cast<const c::Expression>(partitioning_))
        fields.emplace_back("outputPartitioning", "\"" + describe_partitioning(partitioning_, 25) + "\"");
    return fields;
}
SparkPlan::BatchRDDPtr ShuffleExchangeExec::do_execute() const {
    auto backend = rdd_backend();
    auto result = backend->shuffle_exchange(std::dynamic_pointer_cast<const ShuffleExchangeExec>(self()), child()->execute());
    if (!result) throw std::logic_error("ShuffleExchange RDD backend returned null");
    return result;
}
} // namespace cspark::execution::exchange
