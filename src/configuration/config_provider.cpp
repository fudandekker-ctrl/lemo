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
// Sources: ConfigProvider.scala and core/.../internal/config/SparkConfigProvider.scala.
#include "cspark/configuration/config_provider.hpp"
#include "cspark/configuration/spark_conf.hpp"
#include <cstdlib>
#include <stdexcept>
namespace cspark::internal::config {
FunctionProvider::FunctionProvider(Lookup lookup) : lookup_(std::move(lookup)) {
    if (!lookup_) throw std::invalid_argument("ConfigProvider requires a native lookup");
}
MapProvider::MapProvider(std::shared_ptr<const Values> values) : values_(std::move(values)) {
    if (!values_) throw std::invalid_argument("MapProvider requires its original map");
}
std::optional<std::string> MapProvider::get(const std::string &key) const {
    auto found = values_->find(key);
    return found == values_->end() ? std::nullopt : std::optional<std::string>(found->second);
}
std::optional<std::string> EnvProvider::get(const std::string &key) const {
    if (key.find('\0') != std::string::npos) return std::nullopt;
    auto value = std::getenv(key.c_str());
    return value ? std::optional<std::string>(value) : std::nullopt;
}
SystemProvider::SystemProvider(Lookup lookup) : lookup_(std::move(lookup)) {}
std::optional<std::string> SystemProvider::get(const std::string &key) const {
    if (!lookup_) throw std::logic_error("Native JVM-system-property equivalent is not connected");
    return lookup_(key);
}
SparkConfigProvider::SparkConfigProvider(Lookup lookup) : raw_lookup_(std::move(lookup)) {
    if (!raw_lookup_) throw std::invalid_argument("SparkConfigProvider requires original settings lookup");
}
std::optional<std::string> SparkConfigProvider::get(const std::string &key) const {
    if (key.compare(0, 6, "spark.") != 0) return std::nullopt;
    auto value = raw_lookup_(key);
    return value ? value : SparkConf::get_deprecated_config(key, raw_lookup_);
}
}
