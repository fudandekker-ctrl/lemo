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
#pragma once
#include <memory>
#include <string>
namespace cspark::scheduler {
class ExecutorCacheTaskLocation;
class HostTaskLocation;
class HDFSCacheTaskLocation;
class TaskLocation {
public:
    using Ptr=std::shared_ptr<const TaskLocation>;
    virtual ~TaskLocation() = default;
    virtual const std::string &host() const = 0;
    virtual std::string to_string() const = 0;
    virtual bool equals(const TaskLocation &) const = 0;
    bool operator==(const TaskLocation &other) const { return equals(other); }
    static Ptr create(std::string host,std::string executor_id);
    static Ptr create(const std::string &encoded);
    static constexpr const char *in_memory_location_tag="hdfs_cache_";
    static constexpr const char *executor_location_tag="executor_";
private:
    TaskLocation() = default;
    TaskLocation(const TaskLocation &) = default;
    TaskLocation &operator=(const TaskLocation &) = default;
    friend class ExecutorCacheTaskLocation;
    friend class HostTaskLocation;
    friend class HDFSCacheTaskLocation;
};
class ExecutorCacheTaskLocation final : public TaskLocation {
public:
    ExecutorCacheTaskLocation(std::string host,std::string executor_id);
    const std::string &host() const override { return host_; }
    const std::string &executor_id() const { return executor_id_; }
    std::string to_string() const override;
    bool equals(const TaskLocation &) const override;
private:
    const std::string host_,executor_id_;
};
class HostTaskLocation final : public TaskLocation {
public:
    explicit HostTaskLocation(std::string host);
    const std::string &host() const override { return host_; }
    std::string to_string() const override { return host_; }
    bool equals(const TaskLocation &) const override;
private:
    const std::string host_;
};
class HDFSCacheTaskLocation final : public TaskLocation {
public:
    explicit HDFSCacheTaskLocation(std::string host);
    const std::string &host() const override { return host_; }
    std::string to_string() const override;
    bool equals(const TaskLocation &) const override;
private:
    const std::string host_;
};
}
