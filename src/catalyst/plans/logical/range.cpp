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
    auto access = CurrentAccess::get();
    return {NodeFactory<AttributeReference>::make(access, "id", duckdb::LogicalType::BIGINT, false)};
}
Range::GCArgs Range::prepare(PlanningOwnerAccess &access, int64_t start, int64_t end, int64_t step,
        std::optional<int32_t> slices, Attributes output, bool streaming) {
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
    auto count = catalyst::num_elements(start, end, step);
    for (const auto &attribute : output) if (!attribute) throw std::invalid_argument("Range output contains null Attribute");
    StoredOutput stored;
    stored.reserve(output.size());
    for (const auto &attribute : output) stored.push_back(access.member(attribute));
    return {std::move(origin), std::move(children), {start, end, step, slices, std::move(stored), streaming, qualify_native(std::move(count))}};
}
Range::Range(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
SortOrder::Ordering Range::output_ordering() const {
    auto access = CurrentAccess::get();
    SortOrder::Ordering result;
    const auto direction = step() > 0 ? SortDirection::ascending() : SortDirection::descending();
    for (const auto &attribute : this->output()) result.push_back(NodeFactory<SortOrder>::make(access, attribute, direction));
    return result;
}
LogicalPlan::Ptr Range::new_instance() const {
    auto access = CurrentAccess::get();
    Attributes output;
    for (const auto &attribute : this->output()) {
        auto fresh = access.cast<const Attribute>(attribute->new_instance());
        if (!fresh) throw std::logic_error("Range newInstance requires Attributes");
        output.push_back(std::move(fresh));
    }
    return NodeFactory<Range>::make(access, start(), end(), step(), num_slices(), output, is_streaming());
}
std::optional<int64_t> Range::max_rows() const {
    return valid_long(num_elements()) ? std::optional<int64_t>(num_elements().convert_to<int64_t>()) : std::nullopt;
}
std::optional<int64_t> Range::max_rows_per_partition() const {
    if (!num_slices()) return max_rows();
    if (*num_slices() == 0) throw std::domain_error("Range maxRowsPerPartition divides by zero numSlices");
    BigInt rows = num_elements() / *num_slices();
    if (num_elements() % *num_slices() != 0) ++rows;
    return valid_long(rows) ? std::optional<int64_t>(rows.convert_to<int64_t>()) : max_rows();
}
Statistics Range::compute_stats(const StatisticsOptions &options) const {
    if (num_elements() == 0) return Statistics(0, BigInt(0));
    if (options.histogram_enabled)
        throw std::logic_error("Range histogram statistics are not yet supported");
    ColumnStat column;
    column.distinct_count = num_elements(); column.null_count = BigInt(0);
    column.avg_len = 8; column.max_len = 8;
    if (valid_long(num_elements())) {
        const int64_t last = wrap_long(BigInt(start()) + (num_elements() - 1) * step());
        column.min = duckdb::Value::BIGINT(step() > 0 ? start() : last);
        column.max = duckdb::Value::BIGINT(step() > 0 ? last : start());
    }
    return Statistics(BigInt(8) * num_elements(), num_elements(), AttributeMap<ColumnStat>({{this->output().at(0), column}}));
}
std::string Range::arg_string(size_t) const {
    return std::to_string(start()) + ", " + std::to_string(end()) + ", step=" + std::to_string(step()) +
        (num_slices() ? ", splits=" + std::to_string(*num_slices()) : "");
}
Range::JsonFields Range::json_fields() const {
    return {{"start", std::to_string(start())}, {"end", std::to_string(end())}, {"step", std::to_string(step())},
        {"numSlices", num_slices() ? std::to_string(*num_slices()) : "null"}, {"isStreaming", is_streaming() ? "true" : "false"}};
}
LogicalPlan::Ptr Range::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    if (!children.empty()) throw std::invalid_argument("Range is a leaf");
    return NodeFactory<Range>::make(access, start(), end(), step(), num_slices(), this->output(), is_streaming());
}
LogicalPlan::Ptr Range::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    if (expressions.size() != this->output().size()) throw std::invalid_argument("Range output expression arity");
    Attributes output;
    for (const auto &expression : expressions) {
        auto attribute = access.cast<const Attribute>(expression);
        if (!attribute) throw std::invalid_argument("Range requires output Attributes");
        output.push_back(std::move(attribute));
    }
    return NodeFactory<Range>::make(access, start(), end(), step(), num_slices(), output, is_streaming());
}
bool Range::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const Range &>(plan);
    if (start() != other.start() || end() != other.end() || step() != other.step() || num_slices() != other.num_slices() ||
        is_streaming() != other.is_streaming() || this->output().size() != other.output().size()) return false;
    for (size_t i = 0; i < this->output().size(); ++i) if (!this->output()[i]->fast_equals(*other.output()[i])) return false;
    return true;
}
size_t Range::parameter_hash() const {
    size_t hash = std::hash<int64_t>{}(start());
    const auto add = [&](size_t value) { hash = hash * 31 + value; };
    add(std::hash<int64_t>{}(end())); add(std::hash<int64_t>{}(step())); add(num_slices().has_value());
    if (num_slices()) add(std::hash<int32_t>{}(*num_slices()));
    add(is_streaming()); for (const auto &attribute : this->output()) add(attribute->hash_code());
    return hash;
}
} // namespace cspark::catalyst
