// Control metadata adaptation of Spark 4.0.1 ShuffledRowRDD.scala:82-111.
#pragma once
#include "cspark/rdd/partitioner.hpp"
#include <vector>
#include <stdexcept>
#include <mutex>
namespace cspark::rdd {
class CoalescedPartitioner final : public Partitioner {
public:
    CoalescedPartitioner(Ptr parent, std::vector<int32_t> starts)
        : parent_(std::move(parent)), starts_(std::move(starts)) {
    }
    int32_t num_partitions() const override { return int32_t(starts_.size()); }
    int32_t get_partition(const Key &key) const override {
        std::call_once(mapping_once_, [&] {
            if (!parent_) throw std::invalid_argument("coalesced partitioner requires its parent for routing");
            const auto n = parent_->num_partitions();
            if (n < 0) throw std::length_error("negative parent partition count");
            std::vector<int32_t> result(size_t(n),0);
            for (size_t i = 0; i < starts_.size(); ++i) {
                const auto end = i + 1 < starts_.size() ? starts_[i+1] : n;
                for (int64_t part = starts_[i]; part < int64_t(end); ++part) result.at(size_t(part)) = int32_t(i);
            }
            mapping_ = std::move(result);
        });
        return mapping_.at(size_t(parent_->get_partition(key)));
    }
    bool equals(const Partitioner &other) const override {
        const auto *value = dynamic_cast<const CoalescedPartitioner *>(&other);
        return value && (parent_ == value->parent_ || (parent_ && value->parent_ && parent_->equals(*value->parent_))) && starts_ == value->starts_;
    }
    int32_t hash_code() const override {
        uint32_t hash = 1;
        for (auto start : starts_) hash = 31 * hash + uint32_t(start);
        if (!parent_) throw std::invalid_argument("coalesced partitioner requires its parent for hashing");
        return int32_t(31 * uint32_t(parent_->hash_code()) + hash);
    }
    const Ptr &parent() const { return parent_; }
    const std::vector<int32_t> &partition_start_indices() const { return starts_; }
private:
    const Ptr parent_;
    const std::vector<int32_t> starts_;
    mutable std::once_flag mapping_once_;
    mutable std::vector<int32_t> mapping_;
};
} // namespace cspark::rdd
