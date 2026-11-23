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
// C++ adaptation of Spark 4.0.1 TaskResourceRequests.scala at 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "cspark/rdd/task_resource_request.hpp"
#include <cstdint>
#include <map>
#include <shared_mutex>
namespace cspark::resource {
class TaskResourceRequests {
public:
    using Requests = std::map<std::string, TaskResourceRequest::Ptr>;
    Requests requests() const;
    TaskResourceRequests &cpus(int32_t amount);
    TaskResourceRequests &resource(std::string name, double amount);
    TaskResourceRequests &add_request(TaskResourceRequest::Ptr request);
private:
    mutable std::shared_mutex mutex_;
    Requests task_resources_;
};
}
