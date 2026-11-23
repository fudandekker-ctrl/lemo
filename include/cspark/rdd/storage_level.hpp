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

#include <cstdint>
#include <memory>
#include <string>

namespace cspark::memory {
// Spark common/utils/.../memory/MemoryMode.java: complete source enum.
enum class MemoryMode { ON_HEAP, OFF_HEAP };
}

namespace cspark::storage {

// Metadata only, ported from Spark 4.0.1 StorageLevel.scala. This does not
// implement block storage, serialization of data, or a memory manager.
class StorageLevel final {
public:
    using Ptr = std::shared_ptr<const StorageLevel>;

    static Ptr create(bool disk, bool memory, bool offheap, bool deserialized,
                      int32_t replication);
    static Ptr create(bool disk, bool memory, bool deserialized, int32_t replication = 1);
    // Native metadata reconstruction; JVM Externalizable/ObjectInput and
    // readResolve are deliberately not a wire-format contract in C++.
    static Ptr from_flags(int32_t flags, int32_t replication);
    static Ptr from_string(const std::string &name);

    bool use_disk() const noexcept { return use_disk_; }
    bool use_memory() const noexcept { return use_memory_; }
    bool use_off_heap() const noexcept { return use_off_heap_; }
    bool deserialized() const noexcept { return deserialized_; }
    int32_t replication() const noexcept { return replication_; }
    memory::MemoryMode memory_mode() const noexcept;
    bool is_valid() const noexcept;
    int32_t to_int() const noexcept;
    int32_t hash_code() const noexcept;
    bool equals(const StorageLevel &other) const noexcept;
    bool operator==(const StorageLevel &other) const noexcept { return equals(other); }
    bool operator!=(const StorageLevel &other) const noexcept { return !equals(other); }
    Ptr clone() const;
    std::string to_string() const;
    std::string description() const;

    static Ptr none();
    static Ptr disk_only();
    static Ptr disk_only_2();
    static Ptr disk_only_3();
    static Ptr memory_only();
    static Ptr memory_only_2();
    static Ptr memory_only_ser();
    static Ptr memory_only_ser_2();
    static Ptr memory_and_disk();
    static Ptr memory_and_disk_2();
    static Ptr memory_and_disk_ser();
    static Ptr memory_and_disk_ser_2();
    static Ptr off_heap();

    StorageLevel(const StorageLevel &) = delete;
    StorageLevel &operator=(const StorageLevel &) = delete;

private:
    StorageLevel(bool disk, bool memory, bool offheap, bool deserialized, int32_t replication);
    const bool use_disk_;
    const bool use_memory_;
    const bool use_off_heap_;
    const bool deserialized_;
    const int32_t replication_;
};

// The Java enum's entries carry no independent state beyond the named constants.
// Keep its exact, case-sensitive name lookup in a separate source-mapped type.
class StorageLevelMapper final {
public:
    static StorageLevel::Ptr from_string(const std::string &name);
};

} // namespace cspark::storage
