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
#include "cspark/rdd/storage_level.hpp"

#include <map>
#include <mutex>
#include <stdexcept>
#include <tuple>

namespace cspark::storage {

StorageLevel::StorageLevel(bool disk, bool memory, bool offheap, bool deserialized,
                           int32_t replication)
    : use_disk_(disk), use_memory_(memory), use_off_heap_(offheap),
      deserialized_(deserialized), replication_(replication) {
    // Scala assert is active independently of C++ NDEBUG. Invalid positive,
    // zero and negative levels remain representable below this source bound.
    if (replication >= 40) {
        throw std::invalid_argument(
            "Replication restricted to be less than 40 for calculating hash codes");
    }
}

StorageLevel::Ptr StorageLevel::create(bool disk, bool memory, bool offheap,
                                       bool deserialized, int32_t replication) {
    using Key = std::tuple<bool, bool, bool, bool, int32_t>;
    // Strong references intentionally retain identity just like the source's
    // ConcurrentHashMap; weak interning would change identity after release.
    static std::map<Key, Ptr> cache;
    static std::mutex cache_mutex;
    auto candidate = Ptr(new StorageLevel(disk, memory, offheap, deserialized, replication));
    const Key key(disk, memory, offheap, deserialized, replication);
    std::lock_guard<std::mutex> lock(cache_mutex);
    return cache.emplace(key, candidate).first->second;
}

StorageLevel::Ptr StorageLevel::create(bool disk, bool memory, bool deserialized,
                                       int32_t replication) {
    return create(disk, memory, false, deserialized, replication);
}

StorageLevel::Ptr StorageLevel::from_flags(int32_t flags, int32_t replication) {
    return create((flags & 8) != 0, (flags & 4) != 0, (flags & 2) != 0,
                  (flags & 1) != 0, replication);
}

memory::MemoryMode StorageLevel::memory_mode() const noexcept {
    return use_off_heap_ ? memory::MemoryMode::OFF_HEAP : memory::MemoryMode::ON_HEAP;
}

bool StorageLevel::is_valid() const noexcept {
    return (use_memory_ || use_disk_) && replication_ > 0;
}

int32_t StorageLevel::to_int() const noexcept {
    return (use_disk_ ? 8 : 0) | (use_memory_ ? 4 : 0) |
           (use_off_heap_ ? 2 : 0) | (deserialized_ ? 1 : 0);
}

int32_t StorageLevel::hash_code() const noexcept { return to_int() * 41 + replication_; }

bool StorageLevel::equals(const StorageLevel &other) const noexcept {
    return use_disk_ == other.use_disk_ && use_memory_ == other.use_memory_ &&
           use_off_heap_ == other.use_off_heap_ && deserialized_ == other.deserialized_ &&
           replication_ == other.replication_;
}

StorageLevel::Ptr StorageLevel::clone() const {
    return Ptr(new StorageLevel(use_disk_, use_memory_, use_off_heap_, deserialized_, replication_));
}

std::string StorageLevel::to_string() const {
    std::string result = "StorageLevel(";
    if (use_disk_) result += "disk, ";
    if (use_memory_) result += "memory, ";
    if (use_off_heap_) result += "offheap, ";
    if (deserialized_) result += "deserialized, ";
    return result + std::to_string(replication_) + " replicas)";
}

std::string StorageLevel::description() const {
    std::string result;
    if (use_disk_) result += "Disk ";
    if (use_memory_) result += use_off_heap_ ? "Memory (off heap) " : "Memory ";
    result += deserialized_ ? "Deserialized " : "Serialized ";
    return result + std::to_string(replication_) + "x Replicated";
}

// Constants, like the Scala vals, are allocated independently of factory cache.
// Function-local initialization also avoids cross-translation-unit init order.
#define CSPARK_STORAGE_LEVEL_CONSTANT(name, disk, memory, offheap, deserialized, replication) \
    StorageLevel::Ptr StorageLevel::name() { \
        static const Ptr value(new StorageLevel(disk, memory, offheap, deserialized, replication)); \
        return value; \
    }
CSPARK_STORAGE_LEVEL_CONSTANT(none, false, false, false, false, 1)
CSPARK_STORAGE_LEVEL_CONSTANT(disk_only, true, false, false, false, 1)
CSPARK_STORAGE_LEVEL_CONSTANT(disk_only_2, true, false, false, false, 2)
CSPARK_STORAGE_LEVEL_CONSTANT(disk_only_3, true, false, false, false, 3)
CSPARK_STORAGE_LEVEL_CONSTANT(memory_only, false, true, false, true, 1)
CSPARK_STORAGE_LEVEL_CONSTANT(memory_only_2, false, true, false, true, 2)
CSPARK_STORAGE_LEVEL_CONSTANT(memory_only_ser, false, true, false, false, 1)
CSPARK_STORAGE_LEVEL_CONSTANT(memory_only_ser_2, false, true, false, false, 2)
CSPARK_STORAGE_LEVEL_CONSTANT(memory_and_disk, true, true, false, true, 1)
CSPARK_STORAGE_LEVEL_CONSTANT(memory_and_disk_2, true, true, false, true, 2)
CSPARK_STORAGE_LEVEL_CONSTANT(memory_and_disk_ser, true, true, false, false, 1)
CSPARK_STORAGE_LEVEL_CONSTANT(memory_and_disk_ser_2, true, true, false, false, 2)
CSPARK_STORAGE_LEVEL_CONSTANT(off_heap, true, true, true, false, 1)
#undef CSPARK_STORAGE_LEVEL_CONSTANT

StorageLevel::Ptr StorageLevelMapper::from_string(const std::string &name) {
    using Factory = StorageLevel::Ptr (*)();
    static const std::map<std::string, Factory> entries = {
        {"NONE", StorageLevel::none}, {"DISK_ONLY", StorageLevel::disk_only},
        {"DISK_ONLY_2", StorageLevel::disk_only_2}, {"DISK_ONLY_3", StorageLevel::disk_only_3},
        {"MEMORY_ONLY", StorageLevel::memory_only}, {"MEMORY_ONLY_2", StorageLevel::memory_only_2},
        {"MEMORY_ONLY_SER", StorageLevel::memory_only_ser},
        {"MEMORY_ONLY_SER_2", StorageLevel::memory_only_ser_2},
        {"MEMORY_AND_DISK", StorageLevel::memory_and_disk},
        {"MEMORY_AND_DISK_2", StorageLevel::memory_and_disk_2},
        {"MEMORY_AND_DISK_SER", StorageLevel::memory_and_disk_ser},
        {"MEMORY_AND_DISK_SER_2", StorageLevel::memory_and_disk_ser_2},
        {"OFF_HEAP", StorageLevel::off_heap}
    };
    const auto entry = entries.find(name);
    if (entry == entries.end()) throw std::invalid_argument("Unknown StorageLevelMapper: " + name);
    return entry->second();
}

StorageLevel::Ptr StorageLevel::from_string(const std::string &name) {
    try {
        return StorageLevelMapper::from_string(name);
    } catch (const std::invalid_argument &) {
        throw std::invalid_argument("Invalid StorageLevel: " + name);
    }
}

// JVM Externalizable/ObjectInput/ObjectOutput/readResolve are deliberately not
// ported. from_flags reconstructs native metadata via the same interning path;
// it is not an on-wire representation, row codec or data-storage implementation.
} // namespace cspark::storage
