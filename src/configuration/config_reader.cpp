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
#include "cspark/configuration/config_reader.hpp"
#include "cspark/configuration/config_entry.hpp"
#include <locale>
#include <regex>
#include <stdexcept>
namespace cspark::internal::config {
namespace {
const std::regex &reference_pattern() {
    static const std::regex pattern = [] {
        std::regex value;
        value.imbue(std::locale::classic());
        value.assign(R"(\$\{(?:(\w+?):)?(\S+?)\})", std::regex::ECMAScript);
        return value;
    }();
    return pattern;
}
}
ConfigReader::ConfigReader(ConfigProvider::Ptr conf) : conf_(std::move(conf)) {
    if (!conf_) throw std::invalid_argument("ConfigReader requires a default provider");
    bind(std::nullopt, conf_);
    bind_env(std::make_shared<EnvProvider>());
    bind_system(std::make_shared<SystemProvider>());
}
ConfigReader::ConfigReader(std::shared_ptr<const MapProvider::Values> values)
    : ConfigReader(std::make_shared<MapProvider>(std::move(values))) {}
ConfigReader &ConfigReader::bind(std::optional<std::string> prefix, ConfigProvider::Ptr provider) {
    if (!provider) throw std::invalid_argument("ConfigReader requires a bound provider");
    bindings_.insert_or_assign(std::move(prefix), std::move(provider));
    return *this;
}
ConfigReader &ConfigReader::bind(std::optional<std::string> prefix, std::shared_ptr<const MapProvider::Values> values) {
    return bind(std::move(prefix), std::make_shared<MapProvider>(std::move(values)));
}
std::optional<std::string> ConfigReader::get(const std::string &key) const {
    auto value = conf_->get(key); // Rebinding the default namespace does not change this source.
    return value ? std::optional<std::string>(substitute(*value)) : std::nullopt;
}
std::string ConfigReader::substitute(const std::string &input) const { return substitute(input, UsedRefs{}); }
std::string ConfigReader::substitute(const std::string &input, const UsedRefs &used) const {
    if (input.find("${") == std::string::npos) return input;
    std::string result;
    size_t copied = 0;
    for (std::sregex_iterator it(input.begin(), input.end(), reference_pattern()), end; it != end; ++it) {
        const auto &match = *it;
        const auto prefix = match[1].matched ? std::optional<std::string>(match[1].str()) : std::nullopt;
        const auto name = match[2].str();
        const auto ref = prefix ? *prefix + ":" + name : name;
        if (used.count(ref)) throw std::invalid_argument("Circular reference in " + input + ": " + ref);
        const auto position = size_t(match.position());
        result.append(input, copied, position - copied);
        auto binding = bindings_.find(prefix);
        auto replacement = binding == bindings_.end() ? std::nullopt : get_or_default(*binding->second, name);
        if (replacement) {
            auto next_used = used;
            next_used.insert(ref);
            result += substitute(*replacement, next_used);
        } else {
            result += match.str();
        }
        copied = position + size_t(match.length());
    }
    result.append(input, copied, std::string::npos);
    return result; // Literal append is the counterpart of Regex.quoteReplacement.
}
std::optional<std::string> ConfigReader::get_or_default(const ConfigProvider &provider, const std::string &key) const {
    auto value = provider.get(key);
    if (value) return value;
    auto entry = ConfigEntryNode::find_entry(key);
    if (!entry) return std::nullopt;
    if (auto fallback = entry->fallback_entry()) return get_or_default(provider, fallback->key);
    return entry->substitution_default();
}
}
