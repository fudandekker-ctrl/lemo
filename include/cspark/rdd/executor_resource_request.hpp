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
// Source: core/src/main/scala/org/apache/spark/resource/ExecutorResourceRequest.scala.
#pragma once
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
namespace cspark::resource {
class ExecutorResourceRequest {
public:
    using Ptr = std::shared_ptr<const ExecutorResourceRequest>;
    ExecutorResourceRequest(std::string resource_name, int64_t amount,
        std::string discovery_script = {}, std::string vendor = {});
    virtual ~ExecutorResourceRequest() = default;
    const std::string resource_name;
    const int64_t amount;
    const std::string discovery_script, vendor;
    virtual bool equals(const ExecutorResourceRequest &) const;
    virtual size_t hash_code() const;
};
}
