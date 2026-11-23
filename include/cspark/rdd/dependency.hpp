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
#pragma once
#include "cspark/rdd/rdd.hpp"
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>
#include <limits>
namespace cspark::rdd {
template<class T> class RDD;
template<class T> class Dependency : public DependencyNode {
public:
    virtual ~Dependency() = default;
    virtual std::shared_ptr<RDD<T>> rdd() const = 0;
    std::shared_ptr<RDDNode> rdd_node() const final { return rdd(); }
};
template<class T> class NarrowDependency : public Dependency<T>, public NarrowDependencyNode {
public:
    explicit NarrowDependency(std::shared_ptr<RDD<T>> parent) : parent_(std::move(parent)) {}
    std::shared_ptr<RDD<T>> rdd() const override { return parent_; }
    std::vector<int32_t> get_parents(int32_t partition_id) const override = 0;
private:
    const std::shared_ptr<RDD<T>> parent_;
};
template<class T> class OneToOneDependency : public NarrowDependency<T> {
public:
    explicit OneToOneDependency(std::shared_ptr<RDD<T>> parent) : NarrowDependency<T>(std::move(parent)) {}
    std::vector<int32_t> get_parents(int32_t partition_id) const override { return {partition_id}; }
};
template<class T> class RangeDependency : public NarrowDependency<T> {
public:
    RangeDependency(std::shared_ptr<RDD<T>> parent, int32_t in_start, int32_t out_start, int32_t length)
        : NarrowDependency<T>(std::move(parent)), in_start_(in_start), out_start_(out_start), length_(length) {}
    std::vector<int32_t> get_parents(int32_t partition_id) const override {
        // Spark's Int operations wrap; signed C++ arithmetic must not overflow.
        if (partition_id >= out_start_ && partition_id < wrap(uint32_t(out_start_) + uint32_t(length_)))
            return {wrap(uint32_t(partition_id) - uint32_t(out_start_) + uint32_t(in_start_))};
        return {};
    }
private:
    static int32_t wrap(uint32_t value) {
        return value <= uint32_t(std::numeric_limits<int32_t>::max()) ? static_cast<int32_t>(value) :
            static_cast<int32_t>(static_cast<int64_t>(value) - (int64_t(1) << 32));
    }
    const int32_t in_start_, out_start_, length_;
};
} // namespace cspark::rdd
