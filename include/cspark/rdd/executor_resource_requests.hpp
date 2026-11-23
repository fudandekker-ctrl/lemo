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
// C++ adaptation of Spark 4.0.1 ExecutorResourceRequests.scala at 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "cspark/rdd/executor_resource_request.hpp"
#include <map>
#include <shared_mutex>
namespace cspark::resource {
class ExecutorResourceRequests {
public:
    using Requests = std::map<std::string, ExecutorResourceRequest::Ptr>;
    Requests requests() const;
    ExecutorResourceRequests &memory(const std::string &amount);
    ExecutorResourceRequests &off_heap_memory(const std::string &amount);
    ExecutorResourceRequests &memory_overhead(const std::string &amount);
    ExecutorResourceRequests &pyspark_memory(const std::string &amount);
    ExecutorResourceRequests &cores(int32_t amount);
    ExecutorResourceRequests &resource(std::string name, int64_t amount,
        std::string discovery_script = {}, std::string vendor = {});
private:
    mutable std::shared_mutex mutex_;
    Requests executor_resources_;
};
}
