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
// C++ adaptation of Spark 4.0.1 Utils resource helpers and dispatcher error exit.
#include "cspark/rdd/utils.hpp"
#include "cspark/rdd/rdd_base.hpp"
#include "cspark/rdd/thread_interruption.hpp"
#include "cspark/rdd/control_throwable.hpp"
#include <iostream>
#include "cspark/configuration/internal_config.hpp"
#include "cspark/configuration/java_utils.hpp"
namespace cspark::util {
void Utils::try_or_stop_spark_context(const std::shared_ptr<SparkContext> &context, const std::function<void()> &body) {
    try { body(); }
    catch (const control::ControlThrowable &) { throw; }
    catch (...) {
        const auto error=std::current_exception();
        if (context) {
            std::cerr<<"Uncaught dispatcher error; stopping SparkContext.\n";
            context->stop_in_new_thread();
        }
        try { std::rethrow_exception(error); }
        catch (const EventLoopInterrupted &) { throw; }
        catch (const std::bad_alloc &) { throw; }
        catch (const std::exception &) { }
        catch (...) { throw; }
    }
}

bool Utils::is_local_master(const ReadOnlySparkConf &conf) {
    const auto master = conf.get("spark.master", "");
    return master == "local" || master.compare(0, 6, "local[") == 0;
}
bool Utils::is_dynamic_allocation_enabled(const ReadOnlySparkConf &conf) {
    const auto &config = internal::config::Package::get();
    return conf.get(*config.dyn_allocation_enabled) && (!is_local_master(conf) || conf.get(*config.dyn_allocation_testing));
}
int32_t Utils::memory_string_to_mb(const std::string &value) {
    const auto mib = network::util::JavaUtils::byte_string_as_bytes(value) / 1024 / 1024;
    const auto bits = static_cast<uint32_t>(mib);
    return bits <= uint32_t(INT32_MAX) ? int32_t(bits) : -1 - int32_t(UINT32_MAX - bits);
}
int32_t Utils::executor_off_heap_memory_size_as_mb(const SparkConf &conf) {
    const auto &config = internal::config::Package::get();
    const auto size = memory_string_to_mb(std::to_string(conf.get(*config.memory_offheap_size)));
    return static_cast<int32_t>(check_off_heap_enabled(conf, size));
}
int64_t Utils::check_off_heap_enabled(const SparkConf &conf, int64_t size) {
    const auto &config = internal::config::Package::get();
    if (conf.get(*config.memory_offheap_enabled)) {
        if (size <= 0) throw std::invalid_argument(config.memory_offheap_size->key + " must be > 0 when " + config.memory_offheap_enabled->key + " == true");
        return size;
    }
    return 0;
}
}
