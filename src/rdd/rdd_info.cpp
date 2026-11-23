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
// C++ adaptation of Apache Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// Source: Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e, core/src/main/scala/org/apache/spark/storage/RDDInfo.scala
#include "cspark/rdd/rdd_info.hpp"
#include "cspark/rdd/rdd_base.hpp"
#include "cspark/rdd/shuffle_services.hpp"
#include <limits>
#include <stdexcept>
namespace cspark::storage {
RDDInfo::RDDInfo(int32_t id,std::string name,int32_t num_partitions,StorageLevel::Ptr storage_level,
    bool is_barrier,std::vector<int32_t> parent_ids,std::string call_site,Scope scope,
    rdd::DeterministicLevel deterministic_level)
    : id(id),name(std::move(name)),num_partitions(num_partitions),storage_level(std::move(storage_level)),
      is_barrier(is_barrier),parent_ids(std::move(parent_ids)),call_site(std::move(call_site)),
      scope(std::move(scope)),output_deterministic_level(deterministic_level) {}
bool RDDInfo::is_cached() const {
    // Source Long addition wraps; signed C++ addition must not overflow.
    const auto sum=uint64_t(mem_size)+uint64_t(disk_size);
    return sum!=0 && sum<=uint64_t(std::numeric_limits<int64_t>::max()) && num_cached_partitions>0;
}
int32_t RDDInfo::compare(const RDDInfo &other) const {
    const auto difference=uint32_t(id)-uint32_t(other.id);
    return difference<=uint32_t(std::numeric_limits<int32_t>::max())?int32_t(difference):
        int32_t(int64_t(difference)-(int64_t(1)<<32));
}
std::string RDDInfo::to_string() const {
    throw std::logic_error("RDDInfo display requires the pinned Utils.bytesToString formatter");
}
RDDInfo::Ptr RDDInfo::from_rdd(const rdd::RDDNode &rdd) {
    const auto explicit_name = rdd.name();
    const auto name = explicit_name ? *explicit_name : rdd.formatted_class_name();
    std::vector<int32_t> parent_ids;
    const auto dependencies = rdd.dependencies(); // Own fresh checkpoint snapshots through traversal.
    for (const auto &dependency : *dependencies) {
        if (!dependency) throw std::invalid_argument("RDDInfo has null dependency");
        const auto parent = dependency->rdd_node();
        if (!parent) throw std::invalid_argument("RDDInfo dependency has null RDD");
        parent_ids.push_back(parent->id());
    }
    // Source reads the current global SparkEnv at factory time, not RDD.context.
    const auto environment = SparkEnv::get();
    const bool long_form = environment && environment->event_log_callsite_long_form();
    const auto call_site = long_form ? rdd.creation_site().long_form : rdd.creation_site().short_form;
    // Preserve Scala argument order: don't rely on C++ argument evaluation order.
    const auto num_partitions = rdd.get_num_partitions();
    const auto storage_level = rdd.get_storage_level();
    const auto barrier = rdd.is_barrier();
    const auto scope = rdd.scope();
    const auto deterministic = rdd.output_deterministic_level();
    return std::make_shared<RDDInfo>(rdd.id(), name, num_partitions, storage_level,
        barrier, std::move(parent_ids), call_site, scope, deterministic);
}
}
