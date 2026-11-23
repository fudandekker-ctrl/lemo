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
// Source: Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e, core/src/main/scala/org/apache/spark/scheduler/TaskLocation.scala
#include "cspark/scheduler/task_location.hpp"
#include <stdexcept>
#include <utility>
namespace cspark::scheduler {
ExecutorCacheTaskLocation::ExecutorCacheTaskLocation(std::string host,std::string executor_id)
    : host_(std::move(host)),executor_id_(std::move(executor_id)) {}
std::string ExecutorCacheTaskLocation::to_string() const { return executor_location_tag+host_+"_"+executor_id_; }
bool ExecutorCacheTaskLocation::equals(const TaskLocation &other) const {
    const auto *typed=dynamic_cast<const ExecutorCacheTaskLocation *>(&other);
    return typed && typed->host_==host_ && typed->executor_id_==executor_id_;
}
HostTaskLocation::HostTaskLocation(std::string host) : host_(std::move(host)) {}
bool HostTaskLocation::equals(const TaskLocation &other) const {
    const auto *typed=dynamic_cast<const HostTaskLocation *>(&other);return typed && typed->host_==host_;
}
HDFSCacheTaskLocation::HDFSCacheTaskLocation(std::string host) : host_(std::move(host)) {}
std::string HDFSCacheTaskLocation::to_string() const { return in_memory_location_tag+host_; }
bool HDFSCacheTaskLocation::equals(const TaskLocation &other) const {
    const auto *typed=dynamic_cast<const HDFSCacheTaskLocation *>(&other);return typed && typed->host_==host_;
}
TaskLocation::Ptr TaskLocation::create(std::string host,std::string executor_id) {
    return std::make_shared<ExecutorCacheTaskLocation>(std::move(host),std::move(executor_id));
}
TaskLocation::Ptr TaskLocation::create(const std::string &encoded) {
    const std::string memory_tag=in_memory_location_tag,executor_tag=executor_location_tag;
    if (encoded.compare(0,memory_tag.size(),memory_tag)==0)
        return std::make_shared<HDFSCacheTaskLocation>(encoded.substr(memory_tag.size()));
    if (encoded.compare(0,executor_tag.size(),executor_tag)==0) {
        const auto rest=encoded.substr(executor_tag.size());const auto split=rest.find('_');
        if (split==std::string::npos) throw std::invalid_argument("Illegal executor location format: "+encoded);
        return create(rest.substr(0,split),rest.substr(split+1));
    }
    return std::make_shared<HostTaskLocation>(encoded);
}
}
