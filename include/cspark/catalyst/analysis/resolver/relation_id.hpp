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
#include <functional>
#include "cspark/catalyst/plans/logical/planning_native_relations.hpp"
#include "cspark/catalyst/util/case_insensitive_string_map.hpp"
namespace cspark::catalyst {
struct RelationId {
    std::vector<std::string> multipart_identifier;
    CaseInsensitiveStringMap options;
    bool is_streaming = false;
    bool operator==(const RelationId &other) const {
        return multipart_identifier == other.multipart_identifier && options == other.options && is_streaming == other.is_streaming;
    }
    size_t hash_code() const {
        size_t result = options.hash_code();
        for (const auto &part : multipart_identifier)
            result ^= std::hash<std::string>{}(part) + size_t{0x9e3779b9} + (result << 6) + (result >> 2);
        return result ^ std::hash<bool>{}(is_streaming);
    }
};
struct RelationIdHash { size_t operator()(const RelationId &id) const { return id.hash_code(); } };
template<>struct NativeQualification<RelationId>{
    static RelationId prepare(RelationId value) {
        return {std::move(value.multipart_identifier),
            NativeQualification<CaseInsensitiveStringMap>::prepare(std::move(value.options)),
            value.is_streaming};
    }
    static void validate(const RelationId &value){NativeQualification<CaseInsensitiveStringMap>::validate(value.options);}
};
struct StoredRelationIdHash{size_t operator()(const QualifiedNative<RelationId> &id)const{return id.get().hash_code();}};
struct StoredRelationIdEquals{bool operator()(const QualifiedNative<RelationId> &a,const QualifiedNative<RelationId> &b)const{return a.get()==b.get();}};
template<>struct PlanningNativePolicy<StoredRelationIdHash>:std::true_type{};
template<>struct PlanningNativePolicy<StoredRelationIdEquals>:std::true_type{};
} // namespace cspark::catalyst
