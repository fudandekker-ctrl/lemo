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
// Source: common/utils/src/main/scala/org/apache/spark/internal/config/ConfigBuilder.scala.
#pragma once
#include "cspark/configuration/config_entry.hpp"
#include "cspark/configuration/config_helpers.hpp"
#include <map>
#include <set>
namespace cspark::internal::config {
template<class T> class TypedConfigBuilder;
class ConfigBuilder : public std::enable_shared_from_this<ConfigBuilder> {
public:
    using Ptr = std::shared_ptr<ConfigBuilder>;
    using OnCreate = std::function<void(ConfigEntryNode::Ptr)>;
    static Ptr create(std::string key) { return Ptr(new ConfigBuilder(std::move(key))); }
    ConfigBuilder(const ConfigBuilder &) = delete;
    ConfigBuilder &operator=(const ConfigBuilder &) = delete;
    const std::string key;
    ConfigBuilder &internal() { public_ = false; return *this; }
    ConfigBuilder &doc(std::string value) { doc_ = std::move(value); return *this; }
    ConfigBuilder &version(std::string value) { version_ = std::move(value); return *this; }
    ConfigBuilder &on_create(OnCreate callback) { on_create_ = std::move(callback); return *this; }
    ConfigBuilder &with_prepended(std::optional<std::string> key, std::string separator = " ") {
        prepended_key_ = std::move(key); prepend_separator_ = std::move(separator); return *this;
    }
    ConfigBuilder &with_alternative(std::string value) { alternatives_.push_back(std::move(value)); return *this; }
    TypedConfigBuilder<int32_t> int_conf();
    TypedConfigBuilder<int64_t> long_conf();
    TypedConfigBuilder<bool> boolean_conf();
    TypedConfigBuilder<std::string> string_conf();
    TypedConfigBuilder<double> double_conf();
    TypedConfigBuilder<int64_t> time_conf(util::TimeUnit unit);
    TypedConfigBuilder<int64_t> bytes_conf(cspark::network::util::ByteUnit unit);
    template<class EntryType> auto fallback_conf(std::shared_ptr<EntryType> fallback)
        -> std::shared_ptr<ConfigEntry<typename EntryType::ValueType>> {
        using T = typename EntryType::ValueType;
        static_assert(std::is_base_of_v<ConfigEntry<T>, std::remove_const_t<EntryType>>, "fallback must be a typed ConfigEntry");
        auto entry = ConfigEntryNode::create<FallbackConfigEntry<T>>(key, prepended_key_, prepend_separator_,
            alternatives_, doc_, public_, version_, std::move(fallback));
        notify_created(entry);
        return entry;
    }
private:
    template<class T> friend class TypedConfigBuilder;
    explicit ConfigBuilder(std::string value) : key(std::move(value)) {}
    void check_prepend_config() const;
    void notify_created(ConfigEntryNode::Ptr entry) const {
        // Snapshot the source Option/callback: reentrant onCreate replacement
        // must not destroy the currently executing native function object.
        auto callback = on_create_;
        if (callback) callback(std::move(entry));
    }
    std::optional<std::string> prepended_key_;
    std::string prepend_separator_, doc_, version_;
    bool public_ = true;
    OnCreate on_create_;
    std::vector<std::string> alternatives_;
};
template<class T> class TypedConfigBuilder {
public:
    using ValueConverter = typename ConfigEntry<T>::ValueConverter;
    using StringConverter = typename ConfigEntry<T>::StringConverter;
    const ConfigBuilder::Ptr parent;
    const ValueConverter converter;
    const StringConverter string_converter;
    TypedConfigBuilder(ConfigBuilder::Ptr parent, ValueConverter converter, StringConverter stringify)
        : parent(std::move(parent)), converter(std::move(converter)), string_converter(std::move(stringify)) {
        if (!this->parent || !this->converter || !string_converter)
            throw std::invalid_argument("TypedConfigBuilder requires its original parent and converters");
    }
    TypedConfigBuilder(ConfigBuilder::Ptr parent, ValueConverter converter)
        : TypedConfigBuilder(std::move(parent), std::move(converter),
            [](const T &value) -> std::optional<std::string> { return ConfigHelpers::value_to_string(value); }) {}
    TypedConfigBuilder transform(std::function<T(T)> fn) const {
        if (!fn) throw std::invalid_argument("TypedConfigBuilder requires a transformation");
        return TypedConfigBuilder(parent, [previous = *this, fn = std::move(fn)](const std::string &s) {
            return fn(previous.converter(s));
        }, string_converter);
    }
    TypedConfigBuilder check_value(std::function<bool(const T &)> validator, std::string error) const {
        if (!validator) throw std::invalid_argument("TypedConfigBuilder requires a validator");
        return transform([owner = parent, validator = std::move(validator), error = std::move(error)](T value) {
            if (!validator(value)) throw std::invalid_argument("'" + ConfigHelpers::value_to_string(value) + "' in " + owner->key + " is invalid. " + error);
            return value;
        });
    }
    TypedConfigBuilder check_value(std::function<bool(const T &)>, const std::string &,
        std::function<std::map<std::string, std::string>(const T &)>) const {
        throw std::logic_error("Structured INVALID_CONF_VALUE error-class/parameter mapping is not connected");
    }
    TypedConfigBuilder check_values(std::set<T> values) const {
        return transform([owner = parent, values = std::move(values)](T value) {
            if (values.find(value) == values.end()) {
                std::string allowed;
                bool first = true;
                for (const auto &item : values) {
                    if (!first) allowed += ", ";
                    first = false;
                    allowed += ConfigHelpers::value_to_string(item);
                }
                throw std::invalid_argument("The value of " + owner->key + " should be one of " + allowed + ", but was " + ConfigHelpers::value_to_string(value));
            }
            return value;
        });
    }
    TypedConfigBuilder<std::vector<T>> to_sequence() const {
        return TypedConfigBuilder<std::vector<T>>(parent, [previous = *this](const std::string &s) {
            std::vector<T> result;
            for (const auto &part : ConfigHelpers::string_to_seq(s)) result.push_back(previous.converter(part));
            return result;
        }, [previous = *this](const std::vector<T> &values) -> std::optional<std::string> {
            return ConfigHelpers::seq_to_string<T>(values, previous.string_converter);
        });
    }
    std::shared_ptr<OptionalConfigEntry<T>> create_optional() const {
        auto entry = ConfigEntryNode::create<OptionalConfigEntry<T>>(parent->key, parent->prepended_key_,
            parent->prepend_separator_, parent->alternatives_, converter, string_converter,
            parent->doc_, parent->public_, parent->version_);
        parent->notify_created(entry);
        return entry;
    }
    std::shared_ptr<ConfigEntry<T>> create_with_default(const T &value) const {
        if constexpr (std::is_same_v<T, std::string>) return create_with_default_string(value);
        else {
            auto encoded = string_converter(value);
            if (!encoded) throw std::invalid_argument("Use create_optional for a null default");
            auto transformed = converter(*encoded); // Before registration and onCreate.
            auto entry = ConfigEntryNode::create<ConfigEntryWithDefault<T>>(parent->key, parent->prepended_key_,
                parent->prepend_separator_, parent->alternatives_, std::move(transformed), converter,
                string_converter, parent->doc_, parent->public_, parent->version_);
            parent->notify_created(entry);
            return entry;
        }
    }
    std::shared_ptr<ConfigEntry<T>> create_with_default_function(std::function<T()> fn) const {
        auto entry = ConfigEntryNode::create<ConfigEntryWithDefaultFunction<T>>(parent->key, parent->prepended_key_,
            parent->prepend_separator_, parent->alternatives_, std::move(fn), converter,
            string_converter, parent->doc_, parent->public_, parent->version_);
        parent->notify_created(entry);
        return entry;
    }
    std::shared_ptr<ConfigEntry<T>> create_with_default_string(std::string value) const {
        auto entry = ConfigEntryNode::create<ConfigEntryWithDefaultString<T>>(parent->key, parent->prepended_key_,
            parent->prepend_separator_, parent->alternatives_, std::move(value), converter,
            string_converter, parent->doc_, parent->public_, parent->version_);
        parent->notify_created(entry);
        return entry;
    }
};
}
