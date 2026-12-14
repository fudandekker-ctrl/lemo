#include "gtest_runner.hpp"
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
#include "lemo/rdd/storage_level.hpp"

#include <array>
#include <atomic>
#include <future>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <thread>
#include <vector>

// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// common/utils StorageLevel.scala, StorageLevelMapper.java, MemoryMode.java;
// core/src/test/scala/org/apache/spark/storage/BlockManagerSuite.scala:436-453
// supplies the factory identity oracle. JVM serialization there is replaced
// only by native metadata reconstruction here, not a Java stream implementation.
namespace {
using Level = lemo::storage::StorageLevel;
using Mode = lemo::memory::MemoryMode;

void check(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(message);
}

template <typename Function>
void rejects(Function function, const char *message) {
    try { function(); } catch (const std::invalid_argument &) { return; }
    throw std::runtime_error(message);
}

void constants() {
    struct Oracle {
        const char *name;
        Level::Ptr (*constant)();
        int32_t flags;
        int32_t replication;
        int32_t hash;
        const char *description;
    };
    // Literal oracles from the source's 13 declarations, bit assignments and
    // descriptions, rather than deriving expected values from implementation.
    const Oracle cases[] = {
        {"NONE", Level::none, 0, 1, 1, "Serialized 1x Replicated"},
        {"DISK_ONLY", Level::disk_only, 8, 1, 329, "Disk Serialized 1x Replicated"},
        {"DISK_ONLY_2", Level::disk_only_2, 8, 2, 330, "Disk Serialized 2x Replicated"},
        {"DISK_ONLY_3", Level::disk_only_3, 8, 3, 331, "Disk Serialized 3x Replicated"},
        {"MEMORY_ONLY", Level::memory_only, 5, 1, 206, "Memory Deserialized 1x Replicated"},
        {"MEMORY_ONLY_2", Level::memory_only_2, 5, 2, 207, "Memory Deserialized 2x Replicated"},
        {"MEMORY_ONLY_SER", Level::memory_only_ser, 4, 1, 165, "Memory Serialized 1x Replicated"},
        {"MEMORY_ONLY_SER_2", Level::memory_only_ser_2, 4, 2, 166, "Memory Serialized 2x Replicated"},
        {"MEMORY_AND_DISK", Level::memory_and_disk, 13, 1, 534, "Disk Memory Deserialized 1x Replicated"},
        {"MEMORY_AND_DISK_2", Level::memory_and_disk_2, 13, 2, 535, "Disk Memory Deserialized 2x Replicated"},
        {"MEMORY_AND_DISK_SER", Level::memory_and_disk_ser, 12, 1, 493, "Disk Memory Serialized 1x Replicated"},
        {"MEMORY_AND_DISK_SER_2", Level::memory_and_disk_ser_2, 12, 2, 494, "Disk Memory Serialized 2x Replicated"},
        {"OFF_HEAP", Level::off_heap, 14, 1, 575, "Disk Memory (off heap) Serialized 1x Replicated"}
    };
    auto verify = [](const Oracle &oracle) {
        auto level = oracle.constant();
        check(level == oracle.constant(), "named constants retain identity");
        check(Level::from_string(oracle.name) == level &&
              lemo::storage::StorageLevelMapper::from_string(oracle.name) == level,
              "Mapper preserves all source names and constant identity");
        check(level->to_int() == oracle.flags && level->replication() == oracle.replication &&
              level->hash_code() == oracle.hash && level->description() == oracle.description,
              "constant metadata matches pinned source literals");
        auto rebuilt = Level::from_flags(oracle.flags, oracle.replication);
        check(*rebuilt == *level && rebuilt == Level::from_flags(oracle.flags, oracle.replication),
              "native reconstruction preserves values and factory identity");
        auto copy = level->clone();
        check(copy != level && *copy == *level, "clone is a separate equal object");
    };
    for (const auto &oracle : cases) verify(oracle);
    for (const auto &name : {"", "none", "memory_only", " MEMORY_ONLY", "MEMORY_ONLY ", "UNKNOWN"}) {
        rejects([&] { Level::from_string(name); }, "lookup rejects non-source names");
    }
    try {
        Level::from_string("unknown");
        throw std::runtime_error("unknown storage level must be rejected");
    }
    catch (const std::invalid_argument &error) {
        check(std::string(error.what()) == "Invalid StorageLevel: unknown", "source error message");
    }
}

void metadata() {
    // BlockManagerSuite's exact factory cache test: false/false/false and 3 vs 2.
    auto first = Level::create(false, false, false, 3);
    check(first == Level::create(false, false, false, 3), "source same factory identity");
    check(*first != *Level::create(false, false, false, 2), "source unequal replication");
    check(first == Level::create(false, false, false, false, 3), "overloads share cache");
    auto retained_address = first.get();
    first.reset();
    check(retained_address == Level::create(false, false, false, 3).get(), "strong cache retains objects");
    check(Level::create(false, true, true)->deserialized(), "three boolean overload means deserialized");
    check(!Level::none()->is_valid() && Level::memory_only()->is_valid() && Level::disk_only()->is_valid(),
          "validity uses storage and positive replication");
    for (int32_t replication : {std::numeric_limits<int32_t>::min(), -1, 0, 1, 39}) {
        auto level = Level::create(true, true, true, true, replication);
        check(level->replication() == replication && level->is_valid() == (replication > 0),
              "constructor preserves nonpositive replication separately from validity");
    }
    rejects([] { Level::create(true, true, true, true, 40); }, "source replication upper bound");
    rejects([] { Level::from_flags(0, 40); }, "flag reconstruction has constructor bound");
    rejects([] { Level::create(false, true, false, std::numeric_limits<int32_t>::max()); },
            "replication bound does not overflow");
    check(Level::from_flags(31, 1) == Level::from_flags(15, 1) &&
          Level::from_flags(-1, 1) == Level::from_flags(15, 1), "flags ignore high bits");
    check(Level::from_flags(15, 1)->to_string() ==
          "StorageLevel(disk, memory, offheap, deserialized, 1 replicas)", "all toString fields");
    check(Level::none()->to_string() == "StorageLevel(1 replicas)", "empty field filtering");
    check(Level::from_flags(2, -1)->to_string() == "StorageLevel(offheap, -1 replicas)" &&
          Level::from_flags(2, -1)->description() == "Serialized -1x Replicated",
          "offheap alone does not imply memory in description");
    check(Level::from_flags(2, 1)->memory_mode() == Mode::OFF_HEAP &&
          !Level::from_flags(2, 1)->is_valid() &&
          Level::disk_only()->memory_mode() == Mode::ON_HEAP, "complete source MemoryMode mapping");
    check(Level::from_flags(8, 0)->hash_code() == 328 &&
          Level::from_flags(0, std::numeric_limits<int32_t>::min())->hash_code() ==
          std::numeric_limits<int32_t>::min(), "literal hash boundaries");
    for (int flags = 0; flags < 16; ++flags) {
        auto level = Level::from_flags(flags, 1);
        check(level->to_int() == flags &&
              level == Level::create(level->use_disk(), level->use_memory(), level->use_off_heap(),
                                     level->deserialized(), 1), "all flag combinations roundtrip");
    }
}

void concurrency() {
    constexpr size_t count = 16;
    std::array<Level::Ptr, count> results;
    std::atomic<size_t> ready{0};
    std::atomic<bool> start{false};
    std::vector<std::future<void>> threads;
    threads.reserve(count);
    struct ReleaseStart {
        std::atomic<bool> &start;
        ~ReleaseStart() { start.store(true); }
    } release{start};
    for (size_t i = 0; i < count; ++i) {
        threads.push_back(std::async(std::launch::async, [&, i] {
            ready.fetch_add(1);
            while (!start.load()) std::this_thread::yield();
            for (size_t repeat = 0; repeat < 100; ++repeat) {
                results[i] = Level::create(true, false, true, false, 37);
            }
        }));
    }
    while (ready.load() != count) std::this_thread::yield();
    start.store(true);
    for (auto &thread : threads) thread.get();
    for (const auto &result : results) check(result == results.front(), "concurrent cache identity");
}
}

TEST(StorageLevel, Constants) {
    constants();
}

TEST(StorageLevel, Metadata) {
    metadata();
}

TEST(StorageLevel, Concurrency) {
    concurrency();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
