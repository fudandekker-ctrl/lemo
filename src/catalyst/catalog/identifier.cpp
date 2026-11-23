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
#include "cspark/catalyst/catalog/identifier.hpp"
#include "cspark/catalyst/analysis/name_resolution_error.hpp"
#include <functional>
namespace cspark::catalyst {
std::shared_ptr<const Identifier> Identifier::of(std::vector<std::string> parts, std::string name) {
    return std::make_shared<IdentifierImpl>(std::move(parts), std::move(name));
}
std::string IdentifierImpl::to_string() const {
    auto parts = namespace_; parts.push_back(name_);
    std::string result;
    for (const auto &part : parts) {
        bool valid = !part.empty();
        for (size_t i = 0; i < part.size(); ++i) {
            const char c = part[i];
            const bool letter = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_';
            valid &= letter || (i > 0 && c >= '0' && c <= '9');
        }
        if (!result.empty()) result += '.';
        result += valid ? part : quote_resolution_name({part});
    }
    return result;
}
bool IdentifierImpl::equals(const Identifier &other) const {
    const auto *identifier = dynamic_cast<const IdentifierImpl *>(&other);
    return identifier && namespace_ == identifier->namespace_ && name_ == identifier->name_;
}
size_t IdentifierImpl::hash_code() const {
    size_t hash = std::hash<std::string>{}(name_);
    for (const auto &part : namespace_) hash ^= std::hash<std::string>{}(part) + size_t{0x9e3779b9} + (hash << 6) + (hash >> 2);
    return hash;
}
} // namespace cspark::catalyst
