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
// Source: common/utils/src/main/scala/org/apache/spark/internal/config/ConfigEntry.scala.
#include "cspark/configuration/config_entry.hpp"
#include <mutex>
#include <unordered_map>
namespace cspark::internal::config {
namespace {
struct Registry {
    std::mutex lock;
    std::unordered_map<std::string, ConfigEntryNode::Ptr> entries;
};
Registry &registry() {
    static Registry value;
    return value;
}
}
ConfigEntryNode::ConfigEntryNode(std::string key_value, std::optional<std::string> prepended,
    std::string separator, std::vector<std::string> alternate_keys,
    std::string documentation, bool public_value, std::string released_version)
    : key(std::move(key_value)), prepended_key(std::move(prepended)), prepend_separator(std::move(separator)),
      alternatives(std::move(alternate_keys)), doc(std::move(documentation)), is_public(public_value), version(std::move(released_version)) {}
void ConfigEntryNode::register_entry(Ptr entry) {
    auto &state = registry();
    std::lock_guard<std::mutex> lock(state.lock);
    auto [it, inserted] = state.entries.emplace(entry->key, entry);
    if (!inserted) throw std::invalid_argument("Config entry " + entry->key + " already registered!");
}
ConfigEntryNode::Ptr ConfigEntryNode::find_entry(const std::string &key) {
    auto &state = registry();
    std::lock_guard<std::mutex> lock(state.lock);
    auto found = state.entries.find(key);
    return found == state.entries.end() ? Ptr{} : found->second;
}
std::optional<std::string> ConfigEntryNode::read_string(const ConfigReader &reader) const {
    auto prepended = prepended_key ? reader.get(*prepended_key) : std::nullopt;
    auto value = reader.get(key);
    for (const auto &alternate : alternatives) if (!value) value = reader.get(alternate);
    if (prepended && value) return *prepended + prepend_separator + *value;
    return value ? value : prepended;
}
}
