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
// Source: common/utils/.../internal/config/ConfigProvider.scala; native SAM bridge.
#pragma once
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
namespace cspark::internal::config {
class ConfigProvider {
public:
    using Ptr = std::shared_ptr<const ConfigProvider>;
    using Lookup = std::function<std::optional<std::string>(const std::string &)>;
    virtual ~ConfigProvider() = default;
    virtual std::optional<std::string> get(const std::string &) const = 0;
};
class FunctionProvider final : public ConfigProvider {
public:
    explicit FunctionProvider(Lookup lookup);
    std::optional<std::string> get(const std::string &key) const override { return lookup_(key); }
private:
    const Lookup lookup_;
};
class MapProvider : public ConfigProvider {
public:
    using Values = std::unordered_map<std::string, std::string>;
    explicit MapProvider(std::shared_ptr<const Values> values);
    std::optional<std::string> get(const std::string &) const override;
private:
    const std::shared_ptr<const Values> values_;
};
class EnvProvider : public ConfigProvider {
public:
    std::optional<std::string> get(const std::string &) const override;
};
class SystemProvider : public ConfigProvider {
public:
    // JVM system properties require the native host's actual property source.
    explicit SystemProvider(Lookup lookup = {});
    std::optional<std::string> get(const std::string &) const override;
private:
    const Lookup lookup_;
};
class SparkConfigProvider : public ConfigProvider {
public:
    explicit SparkConfigProvider(Lookup raw_lookup);
    std::optional<std::string> get(const std::string &) const override;
private:
    const Lookup raw_lookup_;
};
}
