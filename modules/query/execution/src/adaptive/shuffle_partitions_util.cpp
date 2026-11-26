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

#include "lemo/execution/adaptive/shuffle_partitions_util.hpp"
#include <algorithm>
#include <cmath>
#include <limits>
namespace lemo::execution::adaptive {
int64_t spark_long(uint64_t value) {
    if (value <= uint64_t(INT64_MAX)) return static_cast<int64_t>(value);
    return static_cast<int64_t>(value - (uint64_t(1) << 63)) + INT64_MIN;
}
int64_t spark_long_add(int64_t a, int64_t b) { return spark_long(uint64_t(a) + uint64_t(b)); }
int64_t spark_double_to_long(double value) {
    if (std::isnan(value)) return 0;
    if (value >= static_cast<double>(INT64_MAX)) return INT64_MAX;
    if (value <= static_cast<double>(INT64_MIN)) return INT64_MIN;
    return static_cast<int64_t>(value);
}
namespace {
using Statistics = ShufflePartitionsUtil::Statistics;
using Range = CoalescedPartitionSpec;
auto range(int32_t start, int32_t end, std::optional<int64_t> size = {}) {
    return std::make_shared<const Range>(start, end, size);
}
int64_t size_at(const std::shared_ptr<const MapOutputStatistics> &stats, int32_t index) {
    return spark_long(stats->bytes_by_partition_id().at(static_cast<size_t>(index)));
}
PartitionSpecs coalesce_range(int32_t start, int32_t end, const Statistics &stats,
        int64_t target, int64_t minimum, bool allow_empty = false) {
    PartitionSpecs specs;
    int64_t size = 0, latest_size = 0;
    int32_t i = start, latest_split = i;
    const auto create = [&](bool force = false) { if (size > 0 || force) specs.push_back(range(latest_split, i)); };
    while (i < end) {
        int64_t current = 0;
        for (const auto &s : stats) current = spark_long_add(current, size_at(s, i));
        if (i > latest_split && spark_long_add(size, current) > target) {
            if (size < minimum) {
                if (latest_size > 0 && latest_size < current) {
                    const auto &last = dynamic_cast<const Range &>(*specs.back());
                    specs.back() = range(last.start_reducer_index, i);
                    latest_split = i; latest_size = spark_long_add(latest_size, size); size = current;
                } else size = spark_long_add(size, current);
            } else {
                create(); latest_split = i; latest_size = size; size = current;
            }
        } else size = spark_long_add(size, current);
        ++i;
    }
    if (size < minimum && latest_size > 0) {
        const auto &last = dynamic_cast<const Range &>(*specs.back());
        specs.back() = range(last.start_reducer_index, end);
    } else create(!allow_empty && specs.empty());
    return specs;
}
std::vector<PartitionSpecs> attach_sizes(const Statistics &stats, const PartitionSpecs &specs) {
    std::vector<PartitionSpecs> result;
    for (const auto &s : stats) {
        PartitionSpecs out;
        for (const auto &spec : specs) {
            const auto &p = dynamic_cast<const Range &>(*spec);
            int64_t size = 0;
            if (s) for (int32_t i = p.start_reducer_index; i < p.end_reducer_index; ++i)
                size = spark_long_add(size, size_at(s, i));
            out.push_back(range(p.start_reducer_index, p.end_reducer_index, size));
        }
        result.push_back(std::move(out));
    }
    return result;
}
std::vector<PartitionSpecs> without_skew(const Statistics &stats, int64_t target, int64_t minimum) {
    Statistics valid;
    for (const auto &s : stats) if (s) valid.push_back(s);
    if (valid.empty()) return std::vector<PartitionSpecs>(stats.size(), PartitionSpecs{range(0, 0, 0)});
    const auto count = valid.front()->bytes_by_partition_id().size();
    for (const auto &s : valid) if (s->bytes_by_partition_id().size() != count) return {};
    if (count > size_t(INT32_MAX)) throw std::overflow_error("shuffle partition count exceeds Spark Int");
    const auto specs = coalesce_range(0, static_cast<int32_t>(count), valid, target, minimum);
    return specs.size() < count ? attach_sizes(stats, specs) : std::vector<PartitionSpecs>{};
}
std::vector<PartitionSpecs> with_skew(const Statistics &stats,
        const std::vector<std::optional<PartitionSpecs>> &input, int64_t target, int64_t minimum) {
    if (!std::all_of(stats.begin(), stats.end(), [](const auto &s) { return bool(s); }) ||
        !std::all_of(input.begin(), input.end(), [](const auto &s) { return bool(s); })) return {};
    const auto next_index = [](int32_t index) { return index == INT32_MAX ? INT32_MIN : index + 1; };
    std::vector<std::vector<int32_t>> indices;
    for (size_t j = 0; j < stats.size(); ++j) {
        std::vector<int32_t> ids;
        for (const auto &spec : *input[j]) {
            if (const auto *r = dynamic_cast<const Range *>(spec.get()); r && next_index(r->start_reducer_index) == r->end_reducer_index)
                ids.push_back(r->start_reducer_index);
            else if (const auto *p = dynamic_cast<const PartialReducerPartitionSpec *>(spec.get())) ids.push_back(p->reducer_index);
            else ids.push_back(-1);
        }
        indices.push_back(std::move(ids));
    }
    const auto &ids = indices.at(0);
    for (const auto &other : indices) if (other != ids) return {};
    if (std::any_of(ids.begin(), ids.end(), [](int32_t i) { return i < 0; })) return {};
    if (ids.at(0) != 0) throw std::logic_error("skew partition indices must start at zero");
    std::vector<PartitionSpecs> result(stats.size());
    const auto append = [&](const std::vector<PartitionSpecs> &values) {
        for (size_t j = 0; j < result.size(); ++j) result[j].insert(result[j].end(), values[j].begin(), values[j].end());
    };
    size_t i = 1, start = 0;
    while (i < ids.size()) {
        if (ids[i - 1] == ids[i]) {
            const auto repeat = ids[i];
            if (i - 1 > start) append(attach_sizes(stats, coalesce_range(ids[start], repeat, stats, target, minimum, true)));
            size_t repeat_index = i + 1;
            while (repeat_index < ids.size() && ids[repeat_index] == repeat) ++repeat_index;
            for (size_t j = 0; j < result.size(); ++j)
                result[j].insert(result[j].end(), input[j]->begin() + i - 1, input[j]->begin() + repeat_index);
            start = repeat_index; i = repeat_index;
        } else {
            if (next_index(ids[i - 1]) != ids[i]) throw std::logic_error("non-skew partition indices must be contiguous");
            ++i;
        }
    }
    if (ids.size() > start) append(attach_sizes(stats, coalesce_range(ids[start], next_index(ids.back()), stats, target, minimum, true)));
    return result.front().size() < ids.size() ? result : std::vector<PartitionSpecs>{};
}
}
std::vector<PartitionSpecs> ShufflePartitionsUtil::coalesce_partitions(const Statistics &stats,
        const std::vector<std::optional<PartitionSpecs>> &input, int64_t advisory, int32_t partitions, int64_t minimum) {
    if (stats.size() != input.size()) throw std::logic_error("map statistics and input specs lengths differ");
    if (stats.empty()) return {};
    int64_t total = 0;
    for (const auto &s : stats) if (s) for (auto value : s->bytes_by_partition_id()) total = spark_long_add(total, spark_long(value));
    const auto maximum = spark_double_to_long(std::ceil(static_cast<double>(total) / static_cast<double>(partitions)));
    const auto target = std::max(minimum, std::min(maximum, advisory));
    const bool no_skew = std::all_of(input.begin(), input.end(), [](const auto &p) { return !p; });
    return no_skew ? without_skew(stats, target, minimum) : with_skew(stats, input, target, minimum);
}
std::vector<int32_t> ShufflePartitionsUtil::split_size_list_by_target_size(
        const std::vector<int64_t> &sizes, int64_t target, double small_factor) {
    if (sizes.size() > size_t(INT32_MAX)) throw std::overflow_error("map size list exceeds Spark Int domain");
    std::vector<int32_t> starts{0};
    int64_t current = 0, last = -1;
    const auto merge = [&] {
        const bool should_merge = last > -1 &&
            (spark_long_add(current, last) < target * merged_partition_factor ||
             current < target * small_factor || last < target * small_factor);
        if (should_merge) { starts.pop_back(); last = spark_long_add(last, current); }
        else last = current;
    };
    for (size_t i = 0; i < sizes.size(); ++i) {
        if (i > 0 && spark_long_add(current, sizes[i]) > target) {
            merge(); starts.push_back(static_cast<int32_t>(i)); current = sizes[i];
        } else current = spark_long_add(current, sizes[i]);
    }
    merge();
    return starts;
}
std::optional<PartitionSpecs> ShufflePartitionsUtil::create_skew_partition_specs(
        int32_t shuffle, int32_t reducer, int64_t target, const MapSizesProvider &provider, double small_factor) {
    if (!provider) throw std::logic_error("skew partition splitting requires actual MapOutputTracker sizes");
    const auto sizes = provider(shuffle, reducer);
    if (std::any_of(sizes.begin(), sizes.end(), [](int64_t size) { return size < 0; })) return {};
    const auto starts = split_size_list_by_target_size(sizes, target, small_factor);
    if (starts.size() <= 1) return {};
    PartitionSpecs specs;
    for (size_t i = 0; i < starts.size(); ++i) {
        const auto end = i + 1 == starts.size() ? static_cast<int32_t>(sizes.size()) : starts[i + 1];
        int64_t bytes = 0;
        for (int32_t map = starts[i]; map < end; ++map) bytes = spark_long_add(bytes, sizes[map]);
        specs.push_back(std::make_shared<const PartialReducerPartitionSpec>(reducer, starts[i], end, bytes));
    }
    return specs;
}
} // namespace lemo::execution::adaptive
