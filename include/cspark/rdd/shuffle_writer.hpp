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
#include "cspark/rdd/iterator.hpp"
#include "cspark/rdd/map_status.hpp"
#include <cstdint>
#include <vector>
namespace cspark::shuffle {
// Native erased bridge of ShuffleWriter[Any,Any]. The backend checks its typed
// Iterator<T> before consumption; records may be native batches, never a codec.
class ShuffleWriter {
public:
    virtual ~ShuffleWriter() = default;
    virtual void write(IteratorNode &) = 0;
    // Null is source None; success with None is an error in the processor.
    virtual std::shared_ptr<scheduler::MapStatus> stop(bool success) = 0;
    virtual std::vector<int64_t> get_partition_lengths() const = 0;
};
} // namespace cspark::shuffle
