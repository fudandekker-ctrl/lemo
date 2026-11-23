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
#include "cspark/catalyst/plans/logical/range.hpp"
#include <limits>
namespace cspark::catalyst {
namespace {
BigInt num_elements(int64_t start, int64_t end, int64_t step) {
    if (step == 0) throw std::invalid_argument("Range step cannot be 0");
    const BigInt difference = BigInt(end) - start;
    BigInt count = difference / step;
    if (difference % step != 0 && ((end > start) == (step > 0))) ++count;
    return count;
}
bool valid_long(const BigInt &value) {
    return value >= std::numeric_limits<int64_t>::min() && value <= std::numeric_limits<int64_t>::max();
}
int64_t wrap_long(const BigInt &value) {
    const BigInt modulus = BigInt(1) << 64;
    BigInt result = value % modulus;
    if (result < 0) result += modulus;
    if (result >= (BigInt(1) << 63)) result -= modulus;
    return result.convert_to<int64_t>();
}
}
LogicalPlan::Attributes Range::get_output_attrs() {
    return {std::make_shared<AttributeReference>("id", duckdb::LogicalType::BIGINT, false)};
}
Range::Range(int64_t start, int64_t end, int64_t step, std::optional<int32_t> slices, Attributes output, bool streaming)
    : start_(start), end_(end), step_(step), slices_(slices), output_(std::move(output)), streaming_(streaming),
      count_(catalyst::num_elements(start, end, step)) {
    for (const auto &attribute : output_) if (!attribute) throw std::invalid_argument("Range output contains null Attribute");
}
SortOrder::Ordering Range::output_ordering() const {
    SortOrder::Ordering result;
    const auto direction = step_ > 0 ? SortDirection::ascending() : SortDirection::descending();
    for (const auto &attribute : output_) result.push_back(std::make_shared<SortOrder>(attribute, direction));
    return result;
}
LogicalPlan::Ptr Range::new_instance() const {
    Attributes output;
    for (const auto &attribute : output_) {
        auto fresh = std::dynamic_pointer_cast<const Attribute>(attribute->new_instance());
        if (!fresh) throw std::logic_error("Range newInstance requires Attributes");
        output.push_back(std::move(fresh));
    }
    return std::make_shared<Range>(start_, end_, step_, slices_, output, streaming_);
}
std::optional<int64_t> Range::max_rows() const {
    return valid_long(count_) ? std::optional<int64_t>(count_.convert_to<int64_t>()) : std::nullopt;
}
std::optional<int64_t> Range::max_rows_per_partition() const {
    if (!slices_) return max_rows();
    if (*slices_ == 0) throw std::domain_error("Range maxRowsPerPartition divides by zero numSlices");
    BigInt rows = count_ / *slices_;
    if (count_ % *slices_ != 0) ++rows;
    return valid_long(rows) ? std::optional<int64_t>(rows.convert_to<int64_t>()) : max_rows();
}
Statistics Range::compute_stats(const StatisticsOptions &options) const {
    if (count_ == 0) return Statistics(0, BigInt(0));
    if (options.histogram_enabled)
        throw std::logic_error("Range histogram statistics are not yet supported");
    ColumnStat column;
    column.distinct_count = count_; column.null_count = BigInt(0);
    column.avg_len = 8; column.max_len = 8;
    if (valid_long(count_)) {
        const int64_t last = wrap_long(BigInt(start_) + (count_ - 1) * step_);
        column.min = duckdb::Value::BIGINT(step_ > 0 ? start_ : last);
        column.max = duckdb::Value::BIGINT(step_ > 0 ? last : start_);
    }
    return Statistics(BigInt(8) * count_, count_, AttributeMap<ColumnStat>({{output_.at(0), column}}));
}
std::string Range::arg_string(size_t) const {
    return std::to_string(start_) + ", " + std::to_string(end_) + ", step=" + std::to_string(step_) +
        (slices_ ? ", splits=" + std::to_string(*slices_) : "");
}
Range::JsonFields Range::json_fields() const {
    return {{"start", std::to_string(start_)}, {"end", std::to_string(end_)}, {"step", std::to_string(step_)},
        {"numSlices", slices_ ? std::to_string(*slices_) : "null"}, {"isStreaming", streaming_ ? "true" : "false"}};
}
LogicalPlan::Ptr Range::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("Range is a leaf");
    return std::make_shared<Range>(start_, end_, step_, slices_, output_, streaming_);
}
LogicalPlan::Ptr Range::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != output_.size()) throw std::invalid_argument("Range output expression arity");
    Attributes output;
    for (const auto &expression : expressions) {
        auto attribute = std::dynamic_pointer_cast<const Attribute>(expression);
        if (!attribute) throw std::invalid_argument("Range requires output Attributes");
        output.push_back(std::move(attribute));
    }
    return std::make_shared<Range>(start_, end_, step_, slices_, output, streaming_);
}
bool Range::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const Range &>(plan);
    if (start_ != other.start_ || end_ != other.end_ || step_ != other.step_ || slices_ != other.slices_ ||
        streaming_ != other.streaming_ || output_.size() != other.output_.size()) return false;
    for (size_t i = 0; i < output_.size(); ++i) if (!output_[i]->fast_equals(*other.output_[i])) return false;
    return true;
}
size_t Range::parameter_hash() const {
    size_t hash = std::hash<int64_t>{}(start_);
    const auto add = [&](size_t value) { hash = hash * 31 + value; };
    add(std::hash<int64_t>{}(end_)); add(std::hash<int64_t>{}(step_)); add(slices_.has_value());
    if (slices_) add(std::hash<int32_t>{}(*slices_));
    add(streaming_); for (const auto &attribute : output_) add(attribute->hash_code());
    return hash;
}
} // namespace cspark::catalyst
