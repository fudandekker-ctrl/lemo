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
// Spark 4.0.1 Utils resource helpers and tryOrStopSparkContext:1277-1295.
#pragma once
#include "cspark/configuration/spark_conf.hpp"
#include <functional>
#include "cspark/configuration/spark_env_utils.hpp"
namespace cspark { class SparkContext; }
namespace cspark::util {
class Utils : public SparkEnvUtils {
public:
    static void try_or_stop_spark_context(const std::shared_ptr<SparkContext> &, const std::function<void()> &);
    static bool is_local_master(const ReadOnlySparkConf &);
    static bool is_dynamic_allocation_enabled(const ReadOnlySparkConf &);
    static int32_t memory_string_to_mb(const std::string &);
    static int32_t executor_off_heap_memory_size_as_mb(const SparkConf &);
    static int64_t check_off_heap_enabled(const SparkConf &, int64_t size);
};
}
