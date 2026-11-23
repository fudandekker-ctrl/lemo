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
// Source: common/utils/src/main/scala/org/apache/spark/internal/config/ConfigReader.scala.
#pragma once
#include "cspark/configuration/config_provider.hpp"
#include <map>
#include <unordered_set>
namespace cspark::internal::config {
class ConfigReader {
public:
    explicit ConfigReader(ConfigProvider::Ptr);
    explicit ConfigReader(std::shared_ptr<const MapProvider::Values>);
    // As in Spark, binding must finish before concurrent reads begin.
    ConfigReader &bind(std::optional<std::string> prefix, ConfigProvider::Ptr);
    ConfigReader &bind(std::optional<std::string> prefix, std::shared_ptr<const MapProvider::Values>);
    ConfigReader &bind_env(ConfigProvider::Ptr provider) { return bind(std::string("env"), std::move(provider)); }
    ConfigReader &bind_system(ConfigProvider::Ptr provider) { return bind(std::string("system"), std::move(provider)); }
    std::optional<std::string> get(const std::string &) const;
    std::string substitute(const std::string &) const;
    std::optional<std::string> substitute(std::nullopt_t) const { return std::nullopt; }
private:
    using UsedRefs = std::unordered_set<std::string>;
    std::string substitute(const std::string &, const UsedRefs &) const;
    std::optional<std::string> get_or_default(const ConfigProvider &, const std::string &) const;
    const ConfigProvider::Ptr conf_;
    std::map<std::optional<std::string>, ConfigProvider::Ptr> bindings_;
};
}
