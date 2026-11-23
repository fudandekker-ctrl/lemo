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
// core/Partitioner.scala. See third_party/spark for the upstream license.
#pragma once
#include <any>
#include <cstdint>
#include <memory>
namespace cspark::rdd {
// Source Any at this control interface. This does not define a row/value
// representation or a production per-row routing loop. Native Shuffle routes
// batches using the partition IDs computed by the native engine.
class Partitioner {
public:
    using Ptr = std::shared_ptr<const Partitioner>;
    using Key = std::any;
    virtual ~Partitioner() = default;
    virtual int32_t num_partitions() const = 0;
    virtual int32_t get_partition(const Key &) const = 0;
    // These source classes do not override Object equality/hashCode. Concrete
    // partitioners may override both, as HashPartitioner does upstream.
    virtual bool equals(const Partitioner &other) const { return this == &other; }
    virtual int32_t hash_code() const;
};
class PartitionIdPassthrough : public Partitioner {
public:
    explicit PartitionIdPassthrough(int32_t num_partitions) : num_partitions_(num_partitions) {}
    int32_t num_partitions() const override { return num_partitions_; }
    int32_t get_partition(const Key &) const override;
private:
    const int32_t num_partitions_;
};
class ConstantPartitioner : public Partitioner {
public:
    int32_t num_partitions() const override { return 1; }
    int32_t get_partition(const Key &) const override { return 0; }
};
} // namespace cspark::rdd
