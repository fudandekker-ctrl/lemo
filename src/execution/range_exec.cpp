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
#include "cspark/execution/range_exec.hpp"
#include <limits>
#include "cspark/execution/spark_plan_rdd_backend.hpp"
namespace cspark::execution {
namespace {
std::shared_ptr<const catalyst::Range> require_range(std::shared_ptr<const catalyst::Range> range) {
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
RangeExec::RangeExec(std::shared_ptr<const catalyst::Range> range, std::optional<int32_t> default_parallelism)
    : range_(require_range(std::move(range))), default_parallelism_(default_parallelism),
      slices_(slices(*range_, default_parallelism_)) {}
catalyst::PartitioningPtr RangeExec::output_partitioning() const {
    if (num_elements() <= 0) return std::make_shared<catalyst::UnknownPartitioning>(0);
    if (slices_ == 1) return catalyst::SinglePartition::instance();
    return std::make_shared<catalyst::RangePartitioning>(output_ordering(), slices_);
}
RangePartitionBounds RangeExec::partition_bounds(int32_t partition) const {
    if (slices_ < 1) throw std::invalid_argument("Range partition slicing requires a positive numSlices");
    if (partition < 0 || partition >= slices_) throw std::invalid_argument("Range partition index is outside numSlices");
    if (is_empty_range()) throw std::invalid_argument("Empty Range has no Task partitions");
    const catalyst::BigInt begin = (catalyst::BigInt(partition) * num_elements()) / slices_ * step() + start();
    const catalyst::BigInt end = ((catalyst::BigInt(partition) + 1) * num_elements()) / slices_ * step() + start();
    return {safe_margin(begin), safe_margin(end), step()};
}
std::string RangeExec::arg_string(size_t) const {
    return std::to_string(start()) + ", " + std::to_string(end()) + ", step=" + std::to_string(step()) + ", splits=" + std::to_string(slices_);
}
SparkPlan::Ptr RangeExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("RangeExec is a leaf");
    return std::make_shared<RangeExec>(range_, default_parallelism_);
}
SparkPlan::Ptr RangeExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("RangeExec range field is not an ordinary expression");
    return std::make_shared<RangeExec>(range_, default_parallelism_);
}
SparkPlan::Ptr RangeExec::do_canonicalize() const {
    auto normalized = std::dynamic_pointer_cast<const catalyst::Range>(range_->canonicalized());
    if (!normalized) throw std::logic_error("RangeExec canonicalization lost logical Range");
    return std::make_shared<RangeExec>(normalized, default_parallelism_);
}
SparkPlan::BatchRDDPtr RangeExec::do_execute() const {
    auto result=rdd_backend()->range(std::dynamic_pointer_cast<const RangeExec>(self()));
    if (!result) throw std::logic_error("Range backend returned no actual RDD");
    return result;
}
} // namespace cspark::execution
