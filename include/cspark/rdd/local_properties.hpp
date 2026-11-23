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
// Native string-property projection of java.util.Properties used by Spark.
// Clone evidence: Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// core/src/main/scala/org/apache/spark/util/Utils.scala:2996-3003.
#pragma once
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
namespace cspark {
class LocalProperties {
public:
    // Java Properties/SQLConf.settings.synchronized share one reentrant monitor.
    template<class F> decltype(auto) with_lock(F &&action) const {
        std::lock_guard<std::recursive_mutex> guard(lock_);
        return std::forward<F>(action)();
    }
    std::optional<std::string> get_property(const std::string &key) const {
        std::lock_guard<std::recursive_mutex> guard(lock_);
        const auto it = values_.find(key);
        return it == values_.end() ? std::nullopt : std::optional<std::string>(it->second);
    }
    void set_property(std::string key, std::string value) {
        std::lock_guard<std::recursive_mutex> guard(lock_);
        values_[std::move(key)] = std::move(value);
    }
    void remove(const std::string &key) {
        std::lock_guard<std::recursive_mutex> guard(lock_);
        values_.erase(key);
    }
    // Owned string-domain observation for Java Properties.asScala consumers.
    std::map<std::string, std::string> snapshot() const {
        std::lock_guard<std::recursive_mutex> guard(lock_);
        return values_;
    }
    std::shared_ptr<LocalProperties> clone() const {
        auto result = std::make_shared<LocalProperties>();
        std::lock_guard<std::recursive_mutex> guard(lock_);
        result->values_ = values_;
        return result;
    }
private:
    mutable std::recursive_mutex lock_;
    std::map<std::string, std::string> values_;
};
namespace util {
inline std::shared_ptr<LocalProperties> clone_properties(const std::shared_ptr<LocalProperties> &properties) {
    return properties ? properties->clone() : nullptr;
}
} // namespace util
} // namespace cspark
