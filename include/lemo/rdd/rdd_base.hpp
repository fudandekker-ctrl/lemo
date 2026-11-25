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
#pragma once
#include "lemo/rdd/partition.hpp"
#include "lemo/rdd/call_site.hpp"
#include "lemo/rdd/local_properties.hpp"
#include "lemo/rdd/operation_scope.hpp"
#include "lemo/rdd/storage_level.hpp"
#include "lemo/rdd/deterministic_level.hpp"
#include <memory>
#include <exception>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

namespace lemo {
namespace scheduler { class LiveListenerBus; }
namespace resource { class ResourceProfile; class ResourceProfileManager; }
class SparkConf;
class SparkEnv;
class ContextCleaner;
namespace rdd { class RDDNode; }
namespace shuffle { class ShuffleRegistration; }
namespace shuffle::api { class ShuffleDriverComponents; }
// Source SparkContext role contracts and property/call-site helpers. ID and
// thread-local providers remain owned by the installed application context.
class SparkContext : public std::enable_shared_from_this<SparkContext> {
public:
    virtual ~SparkContext() = default;
    virtual int32_t new_rdd_id() = 0;
    // SQL driver observation events use this Context's original listener bus.
    virtual std::shared_ptr<scheduler::LiveListenerBus> listener_bus() const {
        throw std::logic_error("SparkContext listener bus is not connected");
    }
    // SparkContext.scala:2278-2291. Native daemon keeps this same Context alive.
    virtual void stop_in_new_thread();
    // The full Context shutdown state machine is not installed. Its consumer
    // must provide the real stop path, never a successful no-op.
    virtual void stop() { throw std::logic_error("SparkContext stop lifecycle is not connected"); }
    static int32_t executor_memory_in_mb(const SparkConf &);
    using LocalProperties = lemo::LocalProperties;
    // SparkContext.scala:799-803. The installed host must supply its real
    // per-context thread-local binding; core does not invent a process map or
    // pretend arbitrary std::threads inherit JVM InheritableThreadLocal state.
    virtual std::shared_ptr<LocalProperties> get_local_properties() const {
        throw std::logic_error("SparkContext thread-local properties are not connected");
    }
    virtual void set_local_properties(std::shared_ptr<LocalProperties>) {
        throw std::logic_error("SparkContext thread-local properties are not connected");
    }
    std::optional<std::string> get_local_property(const std::string &) const;
    void set_local_property(const std::string &, std::optional<std::string>);
    void set_call_site(const std::string &);
    void set_call_site(const util::CallSite &);
    void clear_call_site();
    util::CallSite get_call_site() const;
    inline static constexpr const char *RDD_SCOPE_KEY = "spark.rdd.scope";
    virtual void persist_rdd(const std::shared_ptr<rdd::RDDNode> &) {
        throw std::logic_error("SparkContext RDD persistence registration is not connected");
    }
    virtual void unpersist_rdd(int32_t, bool) {
        throw std::logic_error("SparkContext RDD block removal and deregistration are not connected");
    }
    // Source registration-facing runtime roles. Metadata-only contexts cannot
    // silently provide IDs, defaults, cleanup or backend capabilities.
    virtual int32_t new_shuffle_id() { throw std::logic_error("SparkContext shuffle ID allocation is not connected"); }
    virtual std::shared_ptr<SparkEnv> env() const { throw std::logic_error("SparkContext environment is not connected"); }
    // Defaults to the original env/ShuffleManager path. A native host may bind
    // actual registration without claiming unavailable reader/writer services.
    virtual std::shared_ptr<shuffle::ShuffleRegistration> shuffle_registration() const;
    virtual std::shared_ptr<ContextCleaner> cleaner() const { throw std::logic_error("SparkContext cleaner is not connected"); }
    virtual std::shared_ptr<resource::ResourceProfileManager> resource_profile_manager() const {
        throw std::logic_error("SparkContext resource profile manager is not connected");
    }
    virtual std::shared_ptr<shuffle::api::ShuffleDriverComponents> shuffle_driver_components() const {
        throw std::logic_error("SparkContext shuffle driver components are not connected");
    }
    // Source optional driver registration hook, separable from full driver IO.
    virtual void register_shuffle_driver(int32_t shuffle_id) const;
    virtual bool push_based_shuffle_enabled() const {
        throw std::logic_error("SparkContext push-shuffle configuration is not connected");
    }
protected:
    // Native bridge for the source Logging.logError in stopInNewThread.
    virtual void log_stop_error(std::exception_ptr) const;
    // Native binding for Utils.getCallSite, only evaluated if an override is
    // absent. No empty/unknown synthetic source is substituted for a provider.
    virtual util::CallSite capture_call_site() const {
        throw std::logic_error("SparkContext native call-site capture is not connected");
    }
};
class TaskContext;
template<class T> class Iterator;
}
namespace lemo::rdd {
class RDDNode;
class Partitioner;
class CheckpointDataState;
// C++ erased views of source Dependency[_]/NarrowDependency[_]/RDD[_].
class DependencyNode {
public:
    virtual ~DependencyNode() = default;
    virtual std::shared_ptr<RDDNode> rdd_node() const = 0;
};
class NarrowDependencyNode {
public:
    virtual ~NarrowDependencyNode() = default;
    virtual std::vector<int32_t> get_parents(int32_t) const = 0;
};
class RDDNode : public std::enable_shared_from_this<RDDNode> {
public:
    using Ptr = std::shared_ptr<RDDNode>;
    using Partitions = std::vector<Partition::Ptr>;
    using Dependencies = std::vector<std::shared_ptr<DependencyNode>>;
    using PartitionSnapshot = std::shared_ptr<const Partitions>;
    using DependencySnapshot = std::shared_ptr<const Dependencies>;
    virtual ~RDDNode() = default;
    int32_t id() const { return id_; }
    const std::shared_ptr<SparkContext> &context() const { return context_; }
    // RDD.scala:139, optional partitioning descriptor; subclasses override it.
    virtual std::shared_ptr<const Partitioner> partitioner() const { return {}; }
    std::optional<std::string> name() const;
    RDDNode &set_name(std::optional<std::string>);
    RDDNode &with_resources(std::shared_ptr<resource::ResourceProfile>);
    virtual std::shared_ptr<resource::ResourceProfile> get_resource_profile() const;
    using Scope = std::optional<std::shared_ptr<const RDDOperationScope>>;
    const util::CallSite &creation_site() const { return creation_site_; }
    const Scope &scope() const { return scope_; }
    std::string get_creation_site() const { return creation_site_.short_form; }
    virtual storage::StorageLevel::Ptr get_storage_level() const {
        throw std::logic_error("RDD erased storage level is not connected");
    }
    // Native counterpart of JVM class-name introspection. Explicit names do
    // not need this binding; never expose mangled typeid strings as source names.
    virtual std::string formatted_class_name() const {
        throw std::logic_error("RDD native formatted class name is not connected");
    }
    virtual PartitionSnapshot partitions() const final;
    virtual int32_t get_num_partitions() const final;
    virtual DependencySnapshot dependencies() const final;
    DependencySnapshot internal_dependencies() const;
    virtual std::vector<std::string> preferred_locations(const Partition &) const final;
    std::vector<Ptr> get_narrow_ancestors() const;
    bool is_checkpointed_and_materialized() const;
    virtual bool is_barrier() const;
    virtual DeterministicLevel output_deterministic_level() const final;
    void mark_checkpointed() const;
protected:
    RDDNode(std::shared_ptr<SparkContext>, Dependencies);
    virtual std::shared_ptr<DependencyNode> checkpoint_dependency(Ptr) const = 0;
    virtual Partitions get_partitions() const = 0;
    virtual DependencySnapshot get_dependencies() const;
    virtual std::vector<std::string> get_preferred_locations(const Partition &) const { return {}; }
    virtual void clear_dependencies() const;
    virtual bool get_is_barrier() const;
    virtual DeterministicLevel get_output_deterministic_level() const;
    void install_checkpoint_data(std::shared_ptr<CheckpointDataState>) const;
    std::shared_ptr<CheckpointDataState> checkpoint_data() const;
private:
    friend class CheckpointDataState;
    Ptr checkpoint_rdd() const;
    const std::shared_ptr<SparkContext> context_;
    const int32_t id_;
    mutable std::recursive_mutex state_lock_;
    std::optional<std::string> name_;
    std::shared_ptr<resource::ResourceProfile> resource_profile_;
    mutable DependencySnapshot constructor_dependencies_, dependencies_;
    mutable std::weak_ptr<const Dependencies> legacy_dependencies_;
    mutable bool has_legacy_dependencies_ = false;
    mutable PartitionSnapshot partitions_;
    mutable std::shared_ptr<CheckpointDataState> checkpoint_data_;
    // Source lazy metadata is published only after successful evaluation.
    // Separate from state_lock_: checkpoint publication takes checkpoint_lock
    // then state_lock_, whereas lazy evaluation reads checkpoint metadata.
    mutable std::recursive_mutex properties_lock_;
    mutable std::optional<bool> barrier_;
    mutable std::optional<DeterministicLevel> output_deterministic_level_;
    const util::CallSite creation_site_;
    const Scope scope_;
};
} // namespace lemo::rdd
