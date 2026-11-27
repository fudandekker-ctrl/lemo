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
#include "lemo/catalyst/expressions/planning_native_values.hpp"
#include "lemo/catalyst/expressions/struct_field.hpp"
#include <optional>
namespace lemo::catalyst {
// Owned immutable read-side descriptor. No graph references or provider
// callbacks cross the existing shared_ptr metadata-column boundary.
class MetadataColumn final {
public:
    MetadataColumn(std::string name, AnnotatedType type, bool nullable = true,
            std::optional<std::string> comment = {}, std::optional<std::string> metadata_json = {})
        : name_(std::move(name)), type_(NativeQualification<AnnotatedType>::prepare(std::move(type))),
          nullable_(nullable), comment_(std::move(comment)), metadata_json_(std::move(metadata_json)) {}
    const std::string &name() const { return name_; }
    const AnnotatedType &data_type() const { return type_; }
    bool nullable() const { return nullable_; }
    const std::optional<std::string> &comment() const { return comment_; }
    const std::optional<std::string> &metadata_in_json() const { return metadata_json_; }
private:
    const std::string name_;
    const AnnotatedType type_;
    const bool nullable_;
    const std::optional<std::string> comment_, metadata_json_;
};
} // namespace lemo::catalyst
