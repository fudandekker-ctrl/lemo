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
// Source: core/src/main/scala/org/apache/spark/SparkConf.scala.
#include "cspark/configuration/spark_conf.hpp"
#include <mutex>
#include <stdexcept>
namespace cspark {
namespace {
struct AlternateConfig {
    const char *key;
    bool requires_translation;
};
const std::unordered_map<std::string, std::vector<AlternateConfig>> &alternatives() {
    // SparkConf.scala:723-785. Preserve the order within each canonical key.
    // Two source value conversions are explicitly refused until their native
    // numeric parsing/conversion contracts are ported.
    static const std::unordered_map<std::string, std::vector<AlternateConfig>> values = {
        {"spark.executor.userClassPathFirst", {{"spark.files.userClassPathFirst", false}}},
        {"spark.history.fs.update.interval", {{"spark.history.fs.update.interval.seconds", false}, {"spark.history.fs.updateInterval", false}, {"spark.history.updateInterval", false}}},
        {"spark.history.fs.cleaner.interval", {{"spark.history.fs.cleaner.interval.seconds", false}}},
        {"spark.history.fs.cleaner.maxAge", {{"spark.history.fs.cleaner.maxAge.seconds", false}}},
        {"spark.yarn.am.waitTime", {{"spark.yarn.applicationMaster.waitTries", true}}},
        {"spark.reducer.maxSizeInFlight", {{"spark.reducer.maxMbInFlight", false}}},
        {"spark.kryoserializer.buffer", {{"spark.kryoserializer.buffer.mb", true}}},
        {"spark.kryoserializer.buffer.max", {{"spark.kryoserializer.buffer.max.mb", false}}},
        {"spark.shuffle.file.buffer", {{"spark.shuffle.file.buffer.kb", false}}},
        {"spark.executor.logs.rolling.maxSize", {{"spark.executor.logs.rolling.size.maxBytes", false}}},
        {"spark.io.compression.snappy.blockSize", {{"spark.io.compression.snappy.block.size", false}}},
        {"spark.io.compression.lz4.blockSize", {{"spark.io.compression.lz4.block.size", false}}},
        {"spark.streaming.fileStream.minRememberDuration", {{"spark.streaming.minRememberDuration", false}}},
        {"spark.yarn.max.executor.failures", {{"spark.yarn.max.worker.failures", false}}},
        {"spark.memory.offHeap.enabled", {{"spark.unsafe.offHeap", false}}},
        {"spark.yarn.jars", {{"spark.yarn.jar", false}}},
        {"spark.network.maxRemoteBlockSizeFetchToMem", {{"spark.reducer.maxReqSizeShuffleToMem", false}, {"spark.maxRemoteBlockSizeFetchToMem", false}}},
        {"spark.scheduler.listenerbus.eventqueue.capacity", {{"spark.scheduler.listenerbus.eventqueue.size", false}}},
        {"spark.driver.memoryOverhead", {{"spark.yarn.driver.memoryOverhead", false}}},
        {"spark.executor.memoryOverhead", {{"spark.yarn.executor.memoryOverhead", false}}},
        {"spark.kerberos.keytab", {{"spark.yarn.keytab", false}}},
        {"spark.kerberos.principal", {{"spark.yarn.principal", false}}},
        {"spark.kerberos.relogin.period", {{"spark.yarn.kerberos.relogin.period", false}}},
        {"spark.kerberos.access.hadoopFileSystems", {{"spark.yarn.access.namenodes", false}, {"spark.yarn.access.hadoopFileSystems", false}}},
        {"spark.kafka.consumer.cache.capacity", {{"spark.sql.kafkaConsumerCache.capacity", false}}},
        {"spark.executor.maxNumFailures", {{"spark.yarn.max.executor.failures", false}}},
        {"spark.executor.failuresValidityInterval", {{"spark.yarn.executor.failuresValidityInterval", false}}},
    };
    return values;
}
}
std::string ReadOnlySparkConf::get(const std::string &key) const {
    auto value = get_option(key);
    if (!value) throw std::out_of_range(key);
    return *value;
}
std::string ReadOnlySparkConf::get(const std::string &key, const std::string &default_value) const {
    auto value = get_option(key);
    return value ? *value : default_value;
}
SparkConf::SparkConf(bool load_defaults) {
    if (load_defaults) load_from_system_properties(false);
}
SparkConf &SparkConf::load_from_system_properties(bool silent) {
    (void)silent;
    throw std::logic_error("SparkConf native system-property source is not connected");
}
SparkConf &SparkConf::set(const std::string &key, const std::string &value, bool silent) {
    (void)silent; // Source deprecation diagnostics remain a documented adapter gap.
    std::unique_lock<std::shared_mutex> lock(settings_lock_);
    settings_.insert_or_assign(key, value);
    return *this;
}
SparkConf &SparkConf::set_all(const Entries &entries) {
    for (const auto &[key, value] : entries) set(key, value);
    return *this;
}
SparkConf &SparkConf::set_if_missing(const std::string &key, const std::string &value) {
    std::unique_lock<std::shared_mutex> lock(settings_lock_);
    settings_.try_emplace(key, value); // Raw putIfAbsent, not alias-aware contains().
    return *this;
}
SparkConf &SparkConf::remove(const std::string &key) {
    std::unique_lock<std::shared_mutex> lock(settings_lock_);
    settings_.erase(key);
    return *this;
}
std::optional<std::string> SparkConf::raw_get_option(const std::string &key) const {
    std::shared_lock<std::shared_mutex> lock(settings_lock_);
    auto found = settings_.find(key);
    return found == settings_.end() ? std::nullopt : std::optional<std::string>(found->second);
}
std::optional<std::string> SparkConf::get_deprecated_config(const std::string &key,
    const internal::config::ConfigProvider::Lookup &raw_lookup) {
    auto entry = alternatives().find(key);
    if (entry != alternatives().end()) {
        for (const auto &alternate : entry->second) {
            auto value = raw_lookup(alternate.key);
            if (!value) continue;
            if (alternate.requires_translation)
                throw std::logic_error("SparkConf deprecated value translation is not connected: " + std::string(alternate.key));
            return value;
        }
    }
    return std::nullopt;
}
std::optional<std::string> SparkConf::get_option(const std::string &key) const {
    auto value = raw_get_option(key);
    if (value) return value;
    return get_deprecated_config(key, [this](const std::string &old) { return raw_get_option(old); });
}
ReadOnlySparkConf::Entries SparkConf::get_all() const {
    std::shared_lock<std::shared_mutex> lock(settings_lock_);
    return Entries(settings_.begin(), settings_.end());
}
ReadOnlySparkConf::Entries SparkConf::get_all_with_prefix(const std::string &prefix) const {
    Entries result;
    for (const auto &[key, value] : get_all()) {
        if (key.compare(0, prefix.size(), prefix) == 0) result.emplace_back(key.substr(prefix.size()), value);
    }
    return result;
}
bool SparkConf::contains_locked(const std::string &key) const {
    if (settings_.find(key) != settings_.end()) return true;
    auto entry = alternatives().find(key);
    if (entry != alternatives().end()) {
        for (const auto &alternate : entry->second) if (contains_locked(alternate.key)) return true;
    }
    return false;
}
bool SparkConf::contains(const std::string &key) const {
    std::shared_lock<std::shared_mutex> lock(settings_lock_);
    return contains_locked(key);
}
std::unique_ptr<SparkConf> SparkConf::clone() const {
    auto result = std::make_unique<SparkConf>(false);
    for (const auto &[key, value] : get_all()) result->set(key, value, true);
    return result;
}
SparkConf::~SparkConf() = default;
const internal::config::ConfigReader &SparkConf::config_reader() const {
    std::call_once(reader_once_, [this] {
        auto value = std::make_unique<internal::config::ConfigReader>(
            std::make_shared<internal::config::SparkConfigProvider>(
                [this](const std::string &key) { return raw_get_option(key); }));
        value->bind_env(std::make_shared<internal::config::FunctionProvider>(
            [this](const std::string &key) { return get_env(key); }));
        reader_ = std::move(value);
    });
    return *reader_;
}
std::optional<std::string> SparkConf::get_env(const std::string &key) const {
    return internal::config::EnvProvider().get(key);
}
SparkConf &SparkConf::set_converted(const std::string &key, std::optional<std::string> value, bool if_missing) {
    if (!value) throw std::invalid_argument("null value for " + key);
    return if_missing ? set_if_missing(key, *value) : set(key, *value);
}
std::optional<std::string> SparkConf::get_with_substitution(const std::string &key) const {
    auto value = get_option(key);
    return value ? std::optional<std::string>(config_reader().substitute(*value)) : std::nullopt;
}
}
