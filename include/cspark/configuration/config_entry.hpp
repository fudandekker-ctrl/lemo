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
#pragma once
#include "cspark/configuration/config_reader.hpp"
#include <stdexcept>
#include <vector>
namespace cspark::internal::config {
// Native erasure of ConfigEntry[_]; one strong global registry, never a second
// default-value registry. Factories publish only fully constructed C++ objects.
class ConfigEntryNode {
public:
    using Ptr = std::shared_ptr<const ConfigEntryNode>;
    virtual ~ConfigEntryNode() = default;
    template<class Entry, class... Args> static std::shared_ptr<Entry> create(Args &&...args) {
        auto entry = std::shared_ptr<Entry>(new Entry(std::forward<Args>(args)...));
        register_entry(entry);
        return entry;
    }
    static Ptr find_entry(const std::string &);
    const std::string key;
    const std::optional<std::string> prepended_key;
    const std::string prepend_separator;
    const std::vector<std::string> alternatives;
    const std::string doc;
    const bool is_public;
    const std::string version;
    inline static constexpr const char *UNDEFINED = "<undefined>";
    virtual std::optional<std::string> default_value_string() const = 0;
    virtual std::optional<std::string> substitution_default() const { return std::nullopt; }
    virtual Ptr fallback_entry() const { return {}; }
    // Native erasure of Spark ConfigEntry[_] converter/readFrom/stringConverter.
    virtual void validate_value(const std::string &) const = 0;
    virtual std::optional<std::string> read_as_string(const ConfigReader &) const = 0;
    ConfigEntryNode(const ConfigEntryNode &) = delete;
    ConfigEntryNode &operator=(const ConfigEntryNode &) = delete;
protected:
    ConfigEntryNode(std::string key, std::optional<std::string> prepended_key,
        std::string separator, std::vector<std::string> alternatives,
        std::string doc, bool is_public, std::string version);
    std::optional<std::string> read_string(const ConfigReader &) const;
private:
    static void register_entry(Ptr);
};
template<class T> class ConfigEntry : public ConfigEntryNode {
public:
    using ValueType = T;
    using ValueConverter = std::function<T(const std::string &)>;
    using StringConverter = std::function<std::optional<std::string>(const T &)>;
    const ValueConverter value_converter;
    const StringConverter string_converter;
    virtual T read_from(const ConfigReader &) const = 0;
    void validate_value(const std::string &value) const final { (void)value_converter(value); }
    std::optional<std::string> read_as_string(const ConfigReader &reader) const final {
        return string_converter(read_from(reader));
    }
    virtual std::optional<T> default_value() const { return std::nullopt; }
protected:
    ConfigEntry(std::string key, std::optional<std::string> prepended, std::string separator,
        std::vector<std::string> alternatives, ValueConverter value_converter,
        StringConverter string_converter, std::string doc, bool is_public, std::string version)
        : ConfigEntryNode(std::move(key), std::move(prepended), std::move(separator), std::move(alternatives),
            std::move(doc), is_public, std::move(version)),
          value_converter(std::move(value_converter)), string_converter(std::move(string_converter)) {
        if (!this->value_converter || !this->string_converter)
            throw std::invalid_argument("ConfigEntry requires native converters");
    }
};
template<class T> class ConfigEntryWithDefault : public ConfigEntry<T> {
public:
    std::optional<T> default_value() const override { return std::optional<T>(std::in_place, default_); }
    std::optional<std::string> default_value_string() const override { return this->string_converter(default_); }
    std::optional<std::string> substitution_default() const override { return default_value_string(); }
    T read_from(const ConfigReader &reader) const override {
        auto value = this->read_string(reader);
        return value ? this->value_converter(*value) : default_;
    }
private:
    friend class ConfigEntryNode;
    ConfigEntryWithDefault(std::string key, std::optional<std::string> prepended, std::string separator,
        std::vector<std::string> alternatives, T default_value,
        typename ConfigEntry<T>::ValueConverter convert, typename ConfigEntry<T>::StringConverter stringify,
        std::string doc, bool is_public, std::string version)
        : ConfigEntry<T>(std::move(key), std::move(prepended), std::move(separator), std::move(alternatives),
            std::move(convert), std::move(stringify), std::move(doc), is_public, std::move(version)), default_(std::move(default_value)) {}
    const T default_;
};
template<class T> class ConfigEntryWithDefaultFunction : public ConfigEntry<T> {
public:
    std::optional<T> default_value() const override { return std::optional<T>(std::in_place, default_function_()); }
    std::optional<std::string> default_value_string() const override { return this->string_converter(default_function_()); }
    std::optional<std::string> substitution_default() const override { return default_value_string(); }
    T read_from(const ConfigReader &reader) const override {
        auto value = this->read_string(reader);
        return value ? this->value_converter(*value) : default_function_();
    }
private:
    friend class ConfigEntryNode;
    ConfigEntryWithDefaultFunction(std::string key, std::optional<std::string> prepended, std::string separator,
        std::vector<std::string> alternatives, std::function<T()> default_function,
        typename ConfigEntry<T>::ValueConverter convert, typename ConfigEntry<T>::StringConverter stringify,
        std::string doc, bool is_public, std::string version)
        : ConfigEntry<T>(std::move(key), std::move(prepended), std::move(separator), std::move(alternatives),
            std::move(convert), std::move(stringify), std::move(doc), is_public, std::move(version)),
          default_function_(std::move(default_function)) {
        if (!default_function_) throw std::invalid_argument("ConfigEntry requires a default function");
    }
    const std::function<T()> default_function_;
};
template<class T> class ConfigEntryWithDefaultString : public ConfigEntry<T> {
public:
    std::optional<T> default_value() const override { return std::optional<T>(std::in_place, this->value_converter(default_)); }
    std::optional<std::string> default_value_string() const override { return default_; }
    std::optional<std::string> substitution_default() const override { return default_; }
    T read_from(const ConfigReader &reader) const override {
        auto value = this->read_string(reader);
        return this->value_converter(value ? *value : reader.substitute(default_));
    }
private:
    friend class ConfigEntryNode;
    ConfigEntryWithDefaultString(std::string key, std::optional<std::string> prepended, std::string separator,
        std::vector<std::string> alternatives, std::string default_value,
        typename ConfigEntry<T>::ValueConverter convert, typename ConfigEntry<T>::StringConverter stringify,
        std::string doc, bool is_public, std::string version)
        : ConfigEntry<T>(std::move(key), std::move(prepended), std::move(separator), std::move(alternatives),
            std::move(convert), std::move(stringify), std::move(doc), is_public, std::move(version)), default_(std::move(default_value)) {}
    const std::string default_;
};
template<class T> class OptionalConfigEntry : public ConfigEntry<std::optional<T>> {
public:
    const typename ConfigEntry<T>::ValueConverter raw_value_converter;
    const typename ConfigEntry<T>::StringConverter raw_string_converter;
    std::optional<std::string> default_value_string() const override { return std::string(ConfigEntryNode::UNDEFINED); }
    std::optional<T> read_from(const ConfigReader &reader) const override {
        auto value = this->read_string(reader);
        return value ? std::optional<T>(std::in_place, raw_value_converter(*value)) : std::nullopt;
    }
private:
    friend class ConfigEntryNode;
    OptionalConfigEntry(std::string key, std::optional<std::string> prepended, std::string separator,
        std::vector<std::string> alternatives, typename ConfigEntry<T>::ValueConverter convert,
        typename ConfigEntry<T>::StringConverter stringify, std::string doc, bool is_public, std::string version)
        : ConfigEntry<std::optional<T>>(std::move(key), std::move(prepended), std::move(separator), std::move(alternatives),
            [convert](const std::string &s) { return std::optional<T>(std::in_place, convert(s)); },
            [stringify](const std::optional<T> &value) { return value ? stringify(*value) : std::nullopt; },
            std::move(doc), is_public, std::move(version)), raw_value_converter(std::move(convert)), raw_string_converter(std::move(stringify)) {
        if (!raw_value_converter || !raw_string_converter) throw std::invalid_argument("OptionalConfigEntry requires native converters");
    }
};
template<class T> class FallbackConfigEntry : public ConfigEntry<T> {
public:
    const std::shared_ptr<const ConfigEntry<T>> fallback;
    std::optional<std::string> default_value_string() const override { return "<value of " + fallback->key + ">"; }
    ConfigEntryNode::Ptr fallback_entry() const override { return fallback; }
    T read_from(const ConfigReader &reader) const override {
        auto value = this->read_string(reader);
        return value ? this->value_converter(*value) : fallback->read_from(reader);
    }
private:
    friend class ConfigEntryNode;
    static const ConfigEntry<T> &require_fallback(const std::shared_ptr<const ConfigEntry<T>> &value) {
        if (!value) throw std::invalid_argument("FallbackConfigEntry has no fallback");
        return *value;
    }
    FallbackConfigEntry(std::string key, std::optional<std::string> prepended, std::string separator,
        std::vector<std::string> alternatives, std::string doc, bool is_public, std::string version,
        std::shared_ptr<const ConfigEntry<T>> fallback)
        : ConfigEntry<T>(std::move(key), std::move(prepended), std::move(separator), std::move(alternatives),
            require_fallback(fallback).value_converter, require_fallback(fallback).string_converter,
            std::move(doc), is_public, std::move(version)), fallback(std::move(fallback)) {}
};
}
