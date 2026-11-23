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
#pragma once
#include "cspark/configuration/config_entry.hpp"
#include <mutex>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
namespace cspark {
class ReadOnlySparkConf {
public:
    using Entries = std::vector<std::pair<std::string, std::string>>;
    virtual ~ReadOnlySparkConf() = default;
    std::string get(const std::string &key) const;
    std::string get(const std::string &key, const std::string &default_value) const;
    virtual std::optional<std::string> get_option(const std::string &key) const = 0;
    virtual Entries get_all() const = 0;
    virtual bool contains(const std::string &key) const = 0;
    template<class T> T get(const internal::config::ConfigEntry<T> &entry) const {
        return entry.read_from(config_reader());
    }
protected:
    // Native bridge for the source trait's polymorphic generic get[T].
    virtual const internal::config::ConfigReader &config_reader() const = 0;
};
class SparkConf : public ReadOnlySparkConf {
public:
    explicit SparkConf(bool load_defaults = true);
    ~SparkConf() override;
    SparkConf(const SparkConf &) = delete;
    SparkConf &operator=(const SparkConf &) = delete;
    SparkConf &set(const std::string &key, const std::string &value, bool silent = false);
    template<class T> SparkConf &set(const internal::config::ConfigEntry<T> &entry, const typename internal::config::ConfigEntry<T>::ValueType &value) {
        return set_converted(entry.key, entry.string_converter(value), false);
    }
    template<class T> SparkConf &set(const internal::config::OptionalConfigEntry<T> &entry, const typename internal::config::ConfigEntry<T>::ValueType &value) {
        return set_converted(entry.key, entry.raw_string_converter(value), false);
    }
    template<class T> SparkConf &set_if_missing(const internal::config::ConfigEntry<T> &entry, const typename internal::config::ConfigEntry<T>::ValueType &value) {
        return set_converted(entry.key, entry.string_converter(value), true);
    }
    template<class T> SparkConf &set_if_missing(const internal::config::OptionalConfigEntry<T> &entry, const typename internal::config::ConfigEntry<T>::ValueType &value) {
        return set_converted(entry.key, entry.raw_string_converter(value), true);
    }
    SparkConf &set_all(const Entries &entries);
    SparkConf &set_if_missing(const std::string &key, const std::string &value);
    SparkConf &remove(const std::string &key);
    SparkConf &set_master(const std::string &value) { return set("spark.master", value); }
    SparkConf &set_app_name(const std::string &value) { return set("spark.app.name", value); }
    SparkConf &set_executor_env(const std::string &name, const std::string &value) {
        return set("spark.executorEnv." + name, value);
    }
    std::optional<std::string> get_option(const std::string &key) const override;
    Entries get_all() const override;
    Entries get_all_with_prefix(const std::string &prefix) const;
    Entries get_executor_env() const { return get_all_with_prefix("spark.executorEnv."); }
    bool contains(const std::string &key) const override;
    std::unique_ptr<SparkConf> clone() const;
    SparkConf &load_from_system_properties(bool silent);
    std::optional<std::string> get_with_substitution(const std::string &key) const;
    static std::optional<std::string> get_deprecated_config(const std::string &,
        const internal::config::ConfigProvider::Lookup &raw_lookup);
protected:
    virtual std::optional<std::string> get_env(const std::string &) const;
private:
    const internal::config::ConfigReader &config_reader() const override;
    std::optional<std::string> raw_get_option(const std::string &) const;
    SparkConf &set_converted(const std::string &, std::optional<std::string>, bool if_missing);
    bool contains_locked(const std::string &key) const;
    // C++ native synchronization of source ConcurrentHashMap. This owns only
    // configuration; the reader borrows it only within this owning object.
    mutable std::shared_mutex settings_lock_;
    std::unordered_map<std::string, std::string> settings_;
    mutable std::once_flag reader_once_;
    mutable std::unique_ptr<internal::config::ConfigReader> reader_;
};
}
