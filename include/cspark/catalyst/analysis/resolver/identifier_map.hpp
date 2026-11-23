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
#pragma once
#include "cspark/catalyst/analysis/resolver/key_transforming_map.hpp"
#include "cspark/catalyst/util/case_insensitive_string_map.hpp"
namespace cspark::catalyst {
template<class V> class IdentifierMap final : public KeyTransformingMap<std::string,V> {
public:
    std::string map_key(const std::string &key) const override {
        auto mapped=key;
        for (auto &c:mapped) {
            if (static_cast<unsigned char>(c)>127) throw UnsupportedMetadataOperation("Locale.ROOT non-ASCII resolver identifier folding");
            if (c>='A' && c<='Z') c=static_cast<char>(c-'A'+'a');
        }
        return mapped;
    }
};
} // namespace cspark::catalyst
