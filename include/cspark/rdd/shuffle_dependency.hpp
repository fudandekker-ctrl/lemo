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
// C++ adaptation of Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "cspark/rdd/dependency.hpp"
#include "cspark/rdd/shuffle_services.hpp"
#include <typeinfo>
#include <type_traits>
#include <utility>
#include <unordered_set>
namespace cspark {
template<class K> class Ordering;
template<class K,class V,class C> class Aggregator;
class ScheduledFuture;
}
namespace cspark::rdd {
// Source ShuffleDependency[_,_,_] runtime view, separate from DependencyNode's
// typed RDD bridge. A backend may retain immutable native descriptions rather
// than a strong BaseShuffleHandle -> dependency back-link.
class ShuffleDependencyNode {
public:
    virtual ~ShuffleDependencyNode() = default;
    virtual std::shared_ptr<RDDNode> shuffle_rdd() const = 0;
    virtual int32_t shuffle_id() const = 0;
    virtual Partitioner::Ptr partitioner() const = 0;
    virtual std::shared_ptr<shuffle::ShuffleHandle> shuffle_handle() const = 0;
    virtual std::shared_ptr<cspark::serializer::Serializer> serializer() const = 0;
    virtual bool has_key_ordering() const = 0;
    virtual bool has_aggregator() const = 0;
    virtual bool map_side_combine() const = 0;
    using MergerLocations = std::vector<std::shared_ptr<const storage::BlockManagerId>>;
    virtual bool shuffle_merge_allowed() const = 0;
    virtual const MergerLocations &get_merger_locs() const = 0;
    virtual void set_merger_locs(MergerLocations) = 0;
    virtual bool shuffle_merge_finalized() const = 0;
    virtual std::shared_ptr<shuffle::ShuffleWriteProcessor> shuffle_writer_processor() const = 0;
};
// Carrier adapts the native batch handoff without changing logical key/value
// roles or duplicating registration/merge control. The source pair API remains
// the default; choosing another carrier supplies no serializer or IO capability.
template<class K,class V,class C=void,class Carrier=std::pair<K,V>>
class ShuffleDependency : public Dependency<Carrier>, public ShuffleDependencyNode {
public:
    ShuffleDependency(const ShuffleDependency &) = delete;
    ShuffleDependency(ShuffleDependency &&) = delete;
    ShuffleDependency &operator=(const ShuffleDependency &) = delete;
    ShuffleDependency &operator=(ShuffleDependency &&) = delete;
    using Pair = std::pair<K,V>; // Source Product2, not a wire/row codec.
    using CarrierType = Carrier;
    struct Options {
        // Absent means resolve the source default. An explicit null remains an
        // explicit null, as in Spark; a backend must qualify its actual format.
        std::optional<std::shared_ptr<cspark::serializer::Serializer>> serializer;
        std::shared_ptr<Ordering<K>> key_ordering;
        std::shared_ptr<Aggregator<K,V,C>> aggregator;
        bool map_side_combine = false;
        std::optional<std::shared_ptr<shuffle::ShuffleWriteProcessor>> shuffle_writer_processor;
    };
    static std::shared_ptr<ShuffleDependency> create(std::shared_ptr<RDD<Carrier>> parent,
        Partitioner::Ptr partitioner, Options options = {}) {
        if (!parent || !partitioner) throw std::invalid_argument("ShuffleDependency requires its parent RDD and partitioner");
        if (!options.serializer || !options.shuffle_writer_processor) {
            auto environment=parent->context()->env();
            if (!environment) throw std::logic_error("ShuffleDependency requires its default binding environment");
            if (!options.serializer) {
                auto serializer=environment->serializer();
                if (!serializer) throw std::logic_error("Native default shuffle serializer is not connected");
                options.serializer=std::move(serializer);
            }
            if (!options.shuffle_writer_processor) {
                auto processor=environment->new_shuffle_write_processor();
                if (!processor) throw std::logic_error("Native default shuffle writer processor is not connected");
                options.shuffle_writer_processor=std::move(processor);
            }
        }
        auto result=std::shared_ptr<ShuffleDependency>(new ShuffleDependency(std::move(parent),std::move(partitioner),std::move(options)));
        result->initialize(result);
        return result;
    }
    std::shared_ptr<RDD<Carrier>> rdd() const override { return parent_; }
    std::shared_ptr<RDDNode> shuffle_rdd() const override { return parent_; }
    int32_t shuffle_id() const override { return shuffle_id_; }
    Partitioner::Ptr partitioner() const override { return partitioner_; }
    std::shared_ptr<shuffle::ShuffleHandle> shuffle_handle() const override { return handle_; }
    std::shared_ptr<cspark::serializer::Serializer> serializer() const override { return *options_.serializer; }
    const std::shared_ptr<Ordering<K>> &key_ordering() const { return options_.key_ordering; }
    const std::shared_ptr<Aggregator<K,V,C>> &aggregator() const { return options_.aggregator; }
    bool has_key_ordering() const override { return bool(options_.key_ordering); }
    bool has_aggregator() const override { return bool(options_.aggregator); }
    bool map_side_combine() const override { return options_.map_side_combine; }
    std::shared_ptr<shuffle::ShuffleWriteProcessor> shuffle_writer_processor() const override { return *options_.shuffle_writer_processor; }
    std::string key_class_name() const { return typeid(K).name(); }
    std::string value_class_name() const { return typeid(V).name(); }
    std::optional<std::string> combiner_class_name() const {
        if constexpr (std::is_void<C>::value) return {};
        else return typeid(C).name();
    }
    // Source control state is independent from actual merger IO. The native
    // push backend remains explicitly unsupported at construction time.
    using MergerLocations = ShuffleDependencyNode::MergerLocations;
    bool shuffle_merge_allowed() const override { return merge_allowed_; }
    void set_shuffle_merge_allowed(bool allowed) { merge_allowed_=allowed; }
    bool shuffle_merge_enabled() const { return merge_allowed_ && !merger_locations_.empty(); }
    bool shuffle_merge_finalized() const override { return !shuffle_merge_enabled() || merge_finalized_; }
    void mark_shuffle_merge_finalized() { merge_finalized_=true; }
    bool is_shuffle_merge_finalized_marked() const { return merge_finalized_; }
    int32_t shuffle_merge_id() const { return merge_id_; }
    const MergerLocations &get_merger_locs() const override { return merger_locations_; }
    void set_merger_locs(MergerLocations locations) override {
        if (!merge_allowed_) throw std::logic_error("Shuffle merge locations require merge allowed");
        merger_locations_=std::move(locations);
    }
    int32_t inc_push_completed(int32_t map_index) {
        push_completed_.insert(map_index);
        return wrap_int(uint32_t(push_completed_.size()));
    }
    std::shared_ptr<ScheduledFuture> get_finalize_task() const { return finalize_task_; }
    void set_finalize_task(std::shared_ptr<ScheduledFuture> task) { finalize_task_=std::move(task); }
    void new_shuffle_merge_state() {
        merge_finalized_=false;merger_locations_.clear();merge_id_=wrap_int(uint32_t(merge_id_)+1);
        finalize_task_.reset();push_completed_.clear();
    }
private:
    static int32_t wrap_int(uint32_t value) {
        return value<=uint32_t(std::numeric_limits<int32_t>::max()) ? int32_t(value) :
            int32_t(int64_t(value)-(int64_t(1)<<32));
    }
    ShuffleDependency(std::shared_ptr<RDD<Carrier>> parent,Partitioner::Ptr partitioner,Options options)
        : parent_(std::move(parent)),partitioner_(std::move(partitioner)),options_(std::move(options)) {
        if (options_.map_side_combine && !options_.aggregator)
            throw std::invalid_argument("Map-side combine without Aggregator specified!");
    }
    void initialize(const std::shared_ptr<ShuffleDependency> &self) {
        const auto context=parent_->context();
        shuffle_id_=context->new_shuffle_id();
        auto manager=context->shuffle_registration();
        if (!manager) throw std::logic_error("ShuffleDependency requires its shuffle manager");
        handle_=manager->register_shuffle(shuffle_id_,self);
        if (!handle_ || handle_->shuffle_id()!=shuffle_id_)
            throw std::logic_error("Shuffle manager returned an invalid registration handle");
        // Preserve source order: manager registration precedes partitions and
        // merge qualification, then optional cleaner and driver registration.
        input_partitions_=parent_->get_num_partitions();
        if (context->push_based_shuffle_enabled())
            throw std::logic_error("Push-based ShuffleDependency is not supported by the native backend yet");
        if (auto cleaner=context->cleaner()) cleaner->register_shuffle_for_cleanup(self);
        auto driver=context->shuffle_driver_components();
        if (!driver) throw std::logic_error("ShuffleDependency requires its driver components");
        driver->register_shuffle(shuffle_id_);
    }
    const std::shared_ptr<RDD<Carrier>> parent_;
    const Partitioner::Ptr partitioner_;
    const Options options_;
    int32_t shuffle_id_ = 0;
    int32_t input_partitions_ = 0;
    std::shared_ptr<shuffle::ShuffleHandle> handle_;
    bool merge_allowed_ = false, merge_finalized_ = false;
    int32_t merge_id_ = 0;
    MergerLocations merger_locations_;
    std::unordered_set<int32_t> push_completed_;
    std::shared_ptr<ScheduledFuture> finalize_task_;
};
} // namespace cspark::rdd
