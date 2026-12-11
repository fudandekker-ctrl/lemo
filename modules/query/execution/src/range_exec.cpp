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
#include "lemo/execution/range_exec.hpp"
#include <limits>
#include "lemo/execution/spark_plan_rdd_backend.hpp"
namespace lemo::execution {
namespace {
RangeExec::LogicalRangePtr require_range(RangeExec::LogicalRangePtr range) {
    if (!range) throw std::invalid_argument("RangeExec requires logical Range");
    return range;
}
int32_t slices(const catalyst::Range &range, const std::optional<int32_t> &fallback) {
    if (range.num_slices()) return *range.num_slices();
    if (!fallback) throw std::logic_error("Range requires query-owned leafNodeDefaultParallelism when numSlices is absent");
    return *fallback;
}
int64_t safe_margin(const catalyst::BigInt &value) {
    if (value > std::numeric_limits<int64_t>::max()) return std::numeric_limits<int64_t>::max();
    if (value < std::numeric_limits<int64_t>::min()) return std::numeric_limits<int64_t>::min();
    return value.convert_to<int64_t>();
}
}
RangeExec::Prepared RangeExec::prepare(PlanningOwnerAccess &access, LogicalRangePtr range,
        std::optional<int32_t> default_parallelism) {
    range = require_range(std::move(range));
    const auto count = slices(*range, default_parallelism);
    return {{prepare_base(access), {access.member(range), default_parallelism, count}}};
}
RangeExec::RangeExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
catalyst::SortOrder::Ordering RangeExec::output_ordering() const {
    auto ordering = range()->output_ordering();
    for (auto &order : ordering) {
        const auto type = order->data_type();
        // The native Range emits plain BIGINT in its step order. Preparing
        // this key for DuckDB ordering preserves the input type.
        if (type.EqualsIncludingCollation(duckdb::LogicalType::BIGINT))
            order = order->with_native_binding({type, type});
    }
    return ordering;
}
catalyst::PartitioningPtr RangeExec::output_partitioning() const {
    auto access = catalyst::CurrentAccess::get();
    if (num_elements() <= 0) return catalyst::NodeFactory<catalyst::UnknownPartitioning>::make(access, 0);
    if (num_slices() == 1) return catalyst::SinglePartition::instance();
    return catalyst::NodeFactory<catalyst::RangePartitioning>::make(access, output_ordering(), num_slices());
}
RangePartitionBounds RangeExec::partition_bounds(int32_t partition) const {
    if (num_slices() < 1) throw std::invalid_argument("Range partition slicing requires a positive numSlices");
    if (partition < 0 || partition >= num_slices()) throw std::invalid_argument("Range partition index is outside numSlices");
    if (is_empty_range()) throw std::invalid_argument("Empty Range has no Task partitions");
    const catalyst::BigInt begin = (catalyst::BigInt(partition) * num_elements()) / num_slices() * step() + start();
    const catalyst::BigInt end = ((catalyst::BigInt(partition) + 1) * num_elements()) / num_slices() * step() + start();
    return {safe_margin(begin), safe_margin(end), step()};
}
std::string RangeExec::arg_string(int32_t) const {
    return std::to_string(start()) + ", " + std::to_string(end()) + ", step=" + std::to_string(step()) + ", splits=" + std::to_string(num_slices());
}
SparkPlan::Ptr RangeExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("RangeExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<RangeExec>::make(access, range(), default_parallelism());
}
SparkPlan::Ptr RangeExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("RangeExec range field is not an ordinary expression");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<RangeExec>::make(access, range(), default_parallelism());
}
SparkPlan::Ptr RangeExec::do_canonicalize() const {
    auto access = catalyst::CurrentAccess::get();
    auto normalized = access.cast<const catalyst::Range>(range()->canonicalized());
    if (!normalized) throw std::logic_error("RangeExec canonicalization lost logical Range");
    return catalyst::NodeFactory<RangeExec>::make(access, normalized, default_parallelism());
}
PlanningRDD::Ptr RangeExec::do_execute() const {
    auto result=rdd_backend()->range(catalyst::CurrentAccess::get().cast<const RangeExec>(self()));
    if (!result) throw std::logic_error("Range backend returned no actual RDD");
    return result;
}
} // namespace lemo::execution
