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
#include "cspark/rdd/rdd_base.hpp"
#include "cspark/rdd/partitioner.hpp"
#include "cspark/rdd/shuffle_handle.hpp"
#include "cspark/rdd/shuffle_metrics.hpp"
#include <limits>
#include <map>
namespace cspark {
namespace serializer { class Serializer; }
namespace storage { class BlockManagerId; }
namespace rdd { class ShuffleDependencyNode; }
namespace shuffle {
class ShuffleWriteProcessor;
class ShuffleWriter;
class ShuffleReader;
class ShuffleBlockResolver;
// Narrow registration role of the source ShuffleManager. Native planning may
// install real declaration registration without inventing Task IO providers.
// Handles do not authorize output selection, locations or a transport codec.
class ShuffleRegistration {
public:
    virtual ~ShuffleRegistration() = default;
    virtual std::shared_ptr<ShuffleHandle> register_shuffle(int32_t,
        const std::shared_ptr<const rdd::ShuffleDependencyNode> &) = 0;
};
// Source ShuffleManager retains its complete registration and IO contract.
class ShuffleManager : public ShuffleRegistration {
public:
    ~ShuffleManager() override = default;
    virtual std::shared_ptr<ShuffleWriter> get_writer(const std::shared_ptr<ShuffleHandle> &,
        int64_t map_id, TaskContext &, std::shared_ptr<ShuffleWriteMetricsReporter>) = 0;
    virtual std::shared_ptr<ShuffleReader> get_reader(const std::shared_ptr<ShuffleHandle> &,
        int32_t start_map, int32_t end_map, int32_t start_partition, int32_t end_partition,
        TaskContext &, std::shared_ptr<ShuffleReadMetricsReporter>) = 0;
    std::shared_ptr<ShuffleReader> get_reader(const std::shared_ptr<ShuffleHandle> &handle,
        int32_t start_partition, int32_t end_partition, TaskContext &context,
        std::shared_ptr<ShuffleReadMetricsReporter> metrics) {
        return get_reader(handle,0,std::numeric_limits<int32_t>::max(),start_partition,end_partition,context,metrics);
    }
    virtual bool unregister_shuffle(int32_t) = 0;
    virtual std::shared_ptr<ShuffleBlockResolver> shuffle_block_resolver() const = 0;
    virtual void stop() = 0;
};
namespace api {
class ShuffleDriverComponents {
public:
    virtual ~ShuffleDriverComponents() = default;
    virtual std::map<std::string,std::string> initialize_application() = 0;
    virtual void cleanup_application() = 0;
    // These optional hooks are also default no-ops in the pinned source SPI.
    virtual void register_shuffle(int32_t) {}
    virtual void remove_shuffle(int32_t,bool) {}
    virtual bool supports_reliable_storage() const { return false; }
};
} // namespace api
} // namespace shuffle
class SparkConf;
class SparkEnv {
public:
    virtual ~SparkEnv() = default;
    virtual const SparkConf &conf() const {
        throw std::logic_error("SparkEnv configuration is not connected");
    }
    // SparkEnv.scala:236-251: one volatile process environment reference.
    static std::shared_ptr<SparkEnv> get();
    static void set(std::shared_ptr<SparkEnv>);
    // Config role for spark.eventLog.longForm.enabled (source default false).
    // An installed environment must bind its actual configuration, not guess.
    virtual bool event_log_callsite_long_form() const {
        throw std::logic_error("SparkEnv event-log call-site configuration is not connected");
    }
    virtual std::shared_ptr<cspark::serializer::Serializer> serializer() const = 0;
    virtual std::shared_ptr<shuffle::ShuffleManager> shuffle_manager() const = 0;
    // Native counterpart of the source default new ShuffleWriteProcessor.
    // A provider must supply its real processor; core has no fake writer.
    virtual std::shared_ptr<shuffle::ShuffleWriteProcessor> new_shuffle_write_processor() const = 0;
};
namespace util { class AccumulatorV2Node; }
class ContextCleaner {
public:
    virtual ~ContextCleaner() = default;
    virtual void register_rdd_for_cleanup(const std::shared_ptr<rdd::RDDNode> &) {
        throw std::logic_error("ContextCleaner RDD cleanup registration is not connected");
    }
    virtual void register_accumulator_for_cleanup(const std::shared_ptr<util::AccumulatorV2Node> &) {
        throw std::logic_error("ContextCleaner accumulator cleanup registration is not connected");
    }
    virtual void register_shuffle_for_cleanup(const std::shared_ptr<const rdd::ShuffleDependencyNode> &) = 0;
};
} // namespace cspark
