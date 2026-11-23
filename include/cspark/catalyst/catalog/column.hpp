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
#include "cspark/catalyst/expressions/struct_field.hpp"
#include <optional>
namespace cspark::catalyst {
class ColumnDefaultValue;
class IdentityColumnSpec;
class Column {
public:
    using Ptr = std::shared_ptr<const Column>;
    virtual ~Column() = default;
    static Ptr create(std::string name, AnnotatedType type, bool nullable = true);
    static Ptr create(std::string name, AnnotatedType type, bool nullable,
                      std::optional<std::string> comment, std::optional<std::string> metadata_json);
    static Ptr create(std::string name, AnnotatedType type, bool nullable,
                      std::optional<std::string> comment, std::shared_ptr<const ColumnDefaultValue> value,
                      std::optional<std::string> metadata_json);
    static Ptr create(std::string name, AnnotatedType type, bool nullable,
                      std::optional<std::string> comment, std::string generation_expression,
                      std::optional<std::string> metadata_json);
    static Ptr create(std::string name, AnnotatedType type, bool nullable,
                      std::optional<std::string> comment, std::shared_ptr<const IdentityColumnSpec> identity,
                      std::optional<std::string> metadata_json);
    virtual std::string name() const = 0;
    virtual AnnotatedType data_type() const = 0;
    virtual bool nullable() const = 0;
    virtual std::optional<std::string> comment() const = 0;
    virtual std::shared_ptr<const ColumnDefaultValue> default_value() const = 0;
    virtual std::optional<std::string> generation_expression() const = 0;
    virtual std::shared_ptr<const IdentityColumnSpec> identity_column_spec() const = 0;
    virtual std::optional<std::string> metadata_in_json() const = 0;
};
// Spark internal.connector.ColumnImpl: storage only, not an expression binder.
class ColumnImpl final : public Column {
public:
    ColumnImpl(std::string name, AnnotatedType type, bool nullable,
               std::optional<std::string> comment, std::shared_ptr<const ColumnDefaultValue> value,
               std::optional<std::string> generation, std::shared_ptr<const IdentityColumnSpec> identity,
               std::optional<std::string> metadata_json)
        : name_(std::move(name)), type_(std::move(type)), nullable_(nullable), comment_(std::move(comment)),
          value_(std::move(value)), generation_(std::move(generation)), identity_(std::move(identity)),
          metadata_json_(std::move(metadata_json)) {}
    std::string name() const override { return name_; }
    AnnotatedType data_type() const override { return type_; }
    bool nullable() const override { return nullable_; }
    std::optional<std::string> comment() const override { return comment_; }
    std::shared_ptr<const ColumnDefaultValue> default_value() const override { return value_; }
    std::optional<std::string> generation_expression() const override { return generation_; }
    std::shared_ptr<const IdentityColumnSpec> identity_column_spec() const override { return identity_; }
    std::optional<std::string> metadata_in_json() const override { return metadata_json_; }
private:
    const std::string name_;
    const AnnotatedType type_;
    const bool nullable_;
    const std::optional<std::string> comment_;
    const std::shared_ptr<const ColumnDefaultValue> value_;
    const std::optional<std::string> generation_;
    const std::shared_ptr<const IdentityColumnSpec> identity_;
    const std::optional<std::string> metadata_json_;
};
} // namespace cspark::catalyst
