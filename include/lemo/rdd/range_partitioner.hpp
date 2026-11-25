/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// core/src/main/scala/org/apache/spark/Partitioner.scala:176-398.
#pragma once
#include "lemo/rdd/partitioner.hpp"
#include <algorithm>
#include <cmath>
#include <functional>
#include <limits>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

namespace lemo::rdd {
// A construction-time action source. The concrete execution owner submits
// sketch/resample Jobs; no source, action, callback or RDD is retained by the
// resulting partitioner. This interface does not install an execution host.
template<class K> class RangePartitionerInput {
public:
    struct Sketch { int32_t partition; int64_t count; std::vector<K> sample; };
    virtual ~RangePartitionerInput() = default;
    virtual int32_t rdd_id() const = 0;
    virtual int32_t num_partitions() const = 0;
    virtual std::vector<Sketch> sketch(int32_t sample_size_per_partition) = 0;
    virtual std::vector<K> resample(const std::vector<int32_t> &partitions,
        double fraction, int64_t seed) = 0;
};

template<class K, class Less = std::less<K>, class Hash = std::hash<K>>
class RangePartitioner final : public Partitioner {
public:
    using Candidate = std::pair<K, float>;
    RangePartitioner(int32_t partitions, RangePartitionerInput<K> &input,
            bool ascending = true, int32_t sample_points_per_partition_hint = 20,
            Less less = {}, Hash hash = {})
        : ascending_(ascending), less_(std::move(less)), hash_(std::move(hash)) {
        if (partitions < 0) throw std::invalid_argument("RangePartitioner requires nonnegative partitions");
        if (sample_points_per_partition_hint <= 0)
            throw std::invalid_argument("RangePartitioner requires positive sample points per partition");
        if (partitions <= 1) return;
        const auto input_partitions = input.num_partitions();
        if (input_partitions < 0) throw std::invalid_argument("negative Range input partition count");
        const double sample_size = std::min(double(sample_points_per_partition_hint) * partitions, 1e6);
        // Scala's positive infinity.toInt is Int.MaxValue for a zero-domain
        // RDD. Still invoke the action source; it owns zero-Task Job handling.
        const auto per_partition = input_partitions ? int32_t(std::ceil(3.0 * sample_size / input_partitions)) :
            std::numeric_limits<int32_t>::max();
        auto sketches = input.sketch(per_partition);
        if (sketches.size() != size_t(input_partitions))
            throw std::invalid_argument("Range sketch must return each requested input partition once");
        std::vector<bool> seen(size_t(input_partitions), false);
        int64_t total = 0;
        for (const auto &sketch : sketches) {
            if (sketch.partition < 0 || sketch.partition >= input_partitions || seen[size_t(sketch.partition)] ||
                    sketch.count < 0 || sketch.sample.size() != size_t(std::min<int64_t>(sketch.count, per_partition)) ||
                    sketch.count > std::numeric_limits<int64_t>::max() - total)
                throw std::invalid_argument("invalid Range sketch partition/count/sample");
            seen[size_t(sketch.partition)] = true;
            total += sketch.count;
        }
        if (!total) return;
        const double fraction = std::min(sample_size / double(std::max<int64_t>(total, 1)), 1.0);
        std::vector<Candidate> candidates;
        std::vector<int32_t> imbalanced;
        for (auto &sketch : sketches) {
            if (fraction * sketch.count > per_partition) imbalanced.push_back(sketch.partition);
            else if (!sketch.sample.empty()) {
                const float weight = float(double(sketch.count) / sketch.sample.size());
                for (auto &key : sketch.sample) candidates.emplace_back(std::move(key), weight);
            }
        }
        if (!imbalanced.empty()) {
            // Scala byteswap32(-rdd.id - 1): preserve wrapping Int arithmetic.
            // scala.util.hashing.byteswap32 is multiply/reverse/multiply,
            // not Integer.reverseBytes alone (Scala 2.13.16 package.scala).
            const uint32_t raw = (~uint32_t(input.rdd_id())) * 0x9e3775cdU;
            const uint32_t swapped = ((raw & 0xffU) << 24) | ((raw & 0xff00U) << 8) |
                ((raw & 0xff0000U) >> 8) | ((raw >> 24) & 0xffU);
            const uint32_t mixed = swapped * 0x9e3775cdU;
            const int64_t seed = mixed <= uint32_t(INT32_MAX) ? int64_t(mixed) : int64_t(mixed) - (int64_t(1) << 32);
            auto sampled = input.resample(imbalanced, fraction, seed);
            const float weight = float(1.0 / fraction);
            for (auto &key : sampled) candidates.emplace_back(std::move(key), weight);
        }
        const auto count = int32_t(std::min<size_t>(size_t(partitions), candidates.size()));
        bounds_ = determine_bounds(std::move(candidates), count, less_);
    }
    int32_t num_partitions() const override { return int32_t(bounds_.size()) + 1; }
    const std::vector<K> &range_bounds() const { return bounds_; }
    bool ascending() const { return ascending_; }
    int32_t get_partition(const Key &key) const override {
        const auto &value = std::any_cast<const K &>(key);
        const auto partition = int32_t(std::lower_bound(bounds_.begin(), bounds_.end(), value, less_) - bounds_.begin());
        return ascending_ ? partition : int32_t(bounds_.size()) - partition;
    }
    bool equals(const Partitioner &other) const override {
        const auto *range = dynamic_cast<const RangePartitioner *>(&other);
        return range && bounds_ == range->bounds_ && ascending_ == range->ascending_;
    }
    int32_t hash_code() const override {
        uint32_t result = 1;
        for (const auto &bound : bounds_) result = 31U * result + uint32_t(hash_(bound));
        result = 31U * result + (ascending_ ? 1231U : 1237U);
        return result <= uint32_t(INT32_MAX) ? int32_t(result) : int32_t(int64_t(result) - (int64_t(1) << 32));
    }
    static std::vector<K> determine_bounds(std::vector<Candidate> candidates, int32_t partitions, Less less = {}) {
        std::stable_sort(candidates.begin(), candidates.end(), [&](const auto &a, const auto &b) { return less(a.first, b.first); });
        double sum = 0;
        for (const auto &candidate : candidates) sum += double(candidate.second);
        // Spark accepts an empty candidate set. It produces no boundaries,
        // including when the caller's effective partition count is zero.
        if (candidates.empty()) return {};
        if (partitions <= 0) throw std::invalid_argument("nonempty Range candidates require positive partitions");
        const double step = sum / partitions;
        double cumulative = 0, target = step;
        std::vector<K> result;
        std::optional<K> previous;
        for (const auto &candidate : candidates) {
            if (result.size() >= size_t(partitions - 1)) break;
            cumulative += double(candidate.second);
            if (cumulative >= target && (!previous || less(*previous, candidate.first))) {
                result.push_back(candidate.first);
                previous = candidate.first;
                target += step;
            }
        }
        return result;
    }
private:
    bool ascending_;
    Less less_;
    Hash hash_;
    std::vector<K> bounds_;
};
} // namespace lemo::rdd
