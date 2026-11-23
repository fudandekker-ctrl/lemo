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
// Source: core/src/main/scala/org/apache/spark/scheduler/AccumulableInfo.scala
#pragma once
#include <any>
#include <cstdint>
#include <optional>
#include <string>
namespace cspark::scheduler {
// Source scheduler/AccumulableInfo.scala. These are observation values only,
// not a row representation or transport codec. Some(null) is distinct from None.
struct AccumulableInfo {
    int64_t id;
    std::optional<std::string> name;
    std::optional<std::any> update;
    std::optional<std::any> value;
    bool internal;
    bool count_failed_values;
    std::optional<std::string> metadata = {};
};
}
