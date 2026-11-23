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
// C++ adaptation of Apache Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "cspark/rdd/partitioner.hpp"
#include <cstddef>
#include <functional>
#include <limits>
namespace cspark::rdd {
int32_t Partitioner::hash_code() const {
    return static_cast<int32_t>(std::hash<const void *>{}(this) & uint32_t(std::numeric_limits<int32_t>::max()));
}
int32_t PartitionIdPassthrough::get_partition(const Key &key) const {
    // Spark's key.asInstanceOf[Int] uses Scala unboxing: null -> 0, wrong
    // boxed type -> ClassCastException. Do not add modulo, clamping or casts.
    if (!key.has_value() || key.type() == typeid(std::nullptr_t)) return 0;
    return std::any_cast<int32_t>(key);
}
} // namespace cspark::rdd
