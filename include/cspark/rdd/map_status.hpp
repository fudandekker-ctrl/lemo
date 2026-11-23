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
#include <cstdint>
#include <memory>
namespace cspark::storage { class BlockManagerId; }
namespace cspark::scheduler {
// Fixed MapStatus trait only. Compression, native receipts and scheduler
// acceptance are separate owners; this interface selects no output attempt.
class ShuffleOutputStatus {
public:
    virtual ~ShuffleOutputStatus() = default;
};
class MapStatus : public ShuffleOutputStatus {
public:
    virtual ~MapStatus() = default;
    virtual std::shared_ptr<const storage::BlockManagerId> location() const = 0;
    virtual void update_location(std::shared_ptr<const storage::BlockManagerId>) = 0;
    // An actually nonempty block must not be reported as zero bytes.
    virtual int64_t get_size_for_block(int32_t reduce_id) const = 0;
    virtual int64_t map_id() const = 0;
};
} // namespace cspark::scheduler
