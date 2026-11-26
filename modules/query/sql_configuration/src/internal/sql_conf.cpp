#include <exception>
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
// C++ adaptation of Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/sql/internal/sql_conf_module.hpp"
#include <atomic>
#include <iostream>
namespace lemo::sql::internal {
namespace {
using Registry = std::map<std::string, config::ConfigEntryNode::Ptr>;
using StaticKeys = std::set<std::string>;
struct SQLRegistries {
    std::mutex entries_lock, static_lock;
    std::shared_ptr<const Registry> entries = std::make_shared<const Registry>();
    std::shared_ptr<const StaticKeys> static_keys = std::make_shared<const StaticKeys>();
};
SQLRegistries &registries() { static SQLRegistries value; return value; }
struct DeprecatedConfig { const char *key, *version, *comment; };
struct RemovedConfig { const char *key, *version, *default_value, *comment; };
#include "sql_conf_metadata.inc"
}
SQLConf::SQLConf(Warning warning)
    : settings_(std::make_shared<Settings>()),
      reader_(std::make_shared<config::FunctionProvider>([state = settings_](const std::string &key) -> std::optional<std::string> {
          std::lock_guard<std::recursive_mutex> lock(state->mutex);
          const auto it = state->values.find(key);
          return it == state->values.end() ? std::nullopt : std::optional<std::string>(it->second);
      })), warning_(std::move(warning)) { (void)SQLConfModule::get(); }
thread_local SQLConf::WarningScope *SQLConf::WarningScope::current_ = nullptr;
SQLConf::WarningScope::WarningScope(WarningObserver &observer)
    : observer_(&observer), previous_(current_) { current_ = this; }
SQLConf::WarningScope::~WarningScope() noexcept {
    if (thread_ != std::this_thread::get_id() || current_ != this) std::terminate();
    current_ = previous_;
}
bool SQLConf::WarningScope::dispatch(const SQLConf &conf, const std::string &message) {
    for (auto *scope = current_; scope; scope = scope->previous_)
        if (scope->observer_->on_warning(conf, message)) return true;
    return false;
}
SQLConf::Ptr SQLConf::create_native_safe() {
    auto result = std::make_shared<SQLConf>();
    result->native_factory_identity_ = result;
    return result;
}
bool SQLConf::is_native_safe(const Ptr &candidate) {
    if (!candidate) return false;
    const auto canonical = candidate->native_factory_identity_.lock();
    return canonical && canonical.get() == candidate.get() &&
        !canonical.owner_before(candidate) && !candidate.owner_before(canonical);
}
void SQLConf::register_entry(config::ConfigEntryNode::Ptr entry) {
    if (!entry) throw std::invalid_argument("SQLConf cannot register null entry");
    auto &state = registries();
    std::lock_guard<std::mutex> lock(state.entries_lock);
    const auto old = std::atomic_load(&state.entries);
    if (old->count(entry->key)) throw std::invalid_argument("Duplicate SQLConfigEntry. " + entry->key + " has been registered");
    auto updated = std::make_shared<Registry>(*old);
    const auto key = entry->key;
    updated->emplace(key, std::move(entry));
    std::atomic_store(&state.entries, std::shared_ptr<const Registry>(std::move(updated)));
}
config::ConfigBuilder::Ptr SQLConf::build_conf(std::string key) {
    (void)SQLConfModule::get();
    return build_conf_raw(std::move(key));
}
config::ConfigBuilder::Ptr SQLConf::build_conf_raw(std::string key) {
    auto builder = config::ConfigBuilder::create(std::move(key));
    builder->on_create([](config::ConfigEntryNode::Ptr entry) { register_entry(std::move(entry)); });
    return builder;
}
config::ConfigBuilder::Ptr SQLConf::build_static_conf(std::string key) {
    (void)SQLConfModule::get();
    return build_static_conf_raw(std::move(key));
}
config::ConfigBuilder::Ptr SQLConf::build_static_conf_raw(std::string key) {
    // Module-owned static entries are registered during module construction;
    // they cannot re-enter SQLConfModule::get through the public entry point.
    auto builder = config::ConfigBuilder::create(std::move(key));
    builder->on_create([](config::ConfigEntryNode::Ptr entry) {
        register_static_config_key_raw(entry->key);
        register_entry(std::move(entry));
    });
    return builder;
}
config::ConfigEntryNode::Ptr SQLConf::get_config_entry(const std::string &key) {
    (void)SQLConfModule::get();
    const auto values = std::atomic_load(&registries().entries);
    const auto it = values->find(key);
    return it == values->end() ? nullptr : it->second;
}
std::vector<config::ConfigEntryNode::Ptr> SQLConf::get_config_entries() {
    (void)SQLConfModule::get();
    const auto values = std::atomic_load(&registries().entries);
    std::vector<config::ConfigEntryNode::Ptr> result;
    for (const auto &entry : *values) result.push_back(entry.second);
    return result;
}
bool SQLConf::contains_config_entry(const config::ConfigEntryNode &entry) { return get_config_entry(entry.key).get() == &entry; }
bool SQLConf::contains_config_key(const std::string &key) { return bool(get_config_entry(key)); }
void SQLConf::unregister(const config::ConfigEntryNode &entry) {
    (void)SQLConfModule::get();
    auto &state = registries();
    std::lock_guard<std::mutex> lock(state.entries_lock);
    auto updated = std::make_shared<Registry>(*std::atomic_load(&state.entries));
    updated->erase(entry.key);
    std::atomic_store(&state.entries, std::shared_ptr<const Registry>(std::move(updated)));
}
void SQLConf::register_static_config_key(const std::string &key) {
    (void)SQLConfModule::get();
    register_static_config_key_raw(key);
}
void SQLConf::register_static_config_key_raw(const std::string &key) {
    auto &state = registries();
    std::lock_guard<std::mutex> lock(state.static_lock);
    auto updated = std::make_shared<StaticKeys>(*std::atomic_load(&state.static_keys));
    updated->insert(key);
    std::atomic_store(&state.static_keys, std::shared_ptr<const StaticKeys>(std::move(updated)));
}
bool SQLConf::is_static_config_key(const std::string &key) { (void)SQLConfModule::get(); return std::atomic_load(&registries().static_keys)->count(key) != 0; }
void SQLConf::require_registered(const config::ConfigEntryNode &entry) {
    if (!contains_config_entry(entry)) throw std::invalid_argument(entry.key + " is not registered in SQLConf");
}
void SQLConf::merge_non_static_sql_configs(SQLConf &conf, const Entries &entries) {
    for (const auto &entry : entries) if (!is_static_config_key(entry.first)) conf.set_conf_string(entry.first, entry.second);
}
void SQLConf::merge_spark_conf(SQLConf &conf, const lemo::ReadOnlySparkConf &source) {
    for (const auto &entry : source.get_all()) conf.set_conf_string(entry.first, entry.second);
}
void SQLConf::set_conf_string(const std::string &key, const std::string &value) {
    if (const auto entry = get_config_entry(key)) entry->validate_value(value);
    set_conf_with_check(key, value);
}
void SQLConf::with_settings_lock(const std::function<void()> &action) const {
    std::lock_guard<std::recursive_mutex> lock(settings_->mutex);
    action();
}
void SQLConf::set_conf(const Entries &values) {
    with_settings_lock([&] {
        for (const auto &entry : values) set_conf_string(entry.first, entry.second);
    });
}
std::optional<std::string> SQLConf::raw_get(const std::string &key) const {
    std::lock_guard<std::recursive_mutex> lock(settings_->mutex);
    const auto it = settings_->values.find(key);
    return it == settings_->values.end() ? std::nullopt : std::optional<std::string>(it->second);
}
SQLConf::Entries SQLConf::raw_snapshot() const {
    std::lock_guard<std::recursive_mutex> lock(settings_->mutex);
    return settings_->values;
}
const config::ConfigReader &SQLConf::config_reader() const { return reader_; }
std::optional<std::string> SQLConf::get_conf_string(const std::string &key) const {
    if (const auto value = raw_get(key)) return *value;
    if (const auto entry = get_config_entry(key)) {
        return entry->read_as_string(config_reader());
    }
    throw std::out_of_range("SQL_CONF_NOT_FOUND: " + key);
}
std::optional<std::string> SQLConf::get_conf_string(const std::string &key, std::optional<std::string> default_value) const {
    if (const auto value = raw_get(key)) return value;
    if (const auto entry = get_config_entry(key)) {
        if (const auto fallback = entry->fallback_entry()) return get_conf_string(fallback->key, std::move(default_value));
        if (default_value && *default_value != config::ConfigEntryNode::UNDEFINED) entry->validate_value(*default_value);
    }
    return default_value;
}
bool SQLConf::contains(const std::string &key) const { return bool(raw_get(key)); }
SQLConf::Entries SQLConf::get_all_confs() const { return raw_snapshot(); }
void SQLConf::log_deprecation_warning(const std::string &key) const {
    for (const auto &entry : deprecated_configs) if (key == entry.key) {
        const auto message = "The SQL config '" + key + "' has been deprecated in Spark v" + entry.version +
            " and may be removed in the future. " + entry.comment;
        if (warning_) warning_(message);
        else if (!WarningScope::dispatch(*this, message)) std::clog << message << '\n';
        return;
    }
}
void SQLConf::set_conf_with_check(const std::string &key, const std::string &value) {
    log_deprecation_warning(key);
    for (const auto &entry : removed_configs) if (key == entry.key && value != entry.default_value)
        throw std::invalid_argument("Removed SQL config " + key + " in Spark " + entry.version + ": " + entry.comment);
    std::lock_guard<std::recursive_mutex> lock(settings_->mutex);
    settings_->values.insert_or_assign(key, value);
}
void SQLConf::unset_conf(const std::string &key) {
    log_deprecation_warning(key);
    std::lock_guard<std::recursive_mutex> lock(settings_->mutex);
    settings_->values.erase(key);
}
void SQLConf::clear() {
    std::lock_guard<std::recursive_mutex> lock(settings_->mutex);
    settings_->values.clear();
}
SQLConf::Ptr SQLConf::clone() const {
    auto result = create_native_safe();
    for (const auto &entry : get_all_confs()) result->set_conf_string(entry.first, entry.second);
    return result;
}
SQLConf::Ptr SQLConf::copy(const Overrides &entries) const {
    auto result = clone();
    for (const auto &entry : entries) result->set_conf_string(entry.first, entry.second);
    return result;
}
bool SQLConf::is_modifiable(const std::string &key) const { return contains_config_key(key) && !is_static_config_key(key); }
} // namespace lemo::sql::internal
