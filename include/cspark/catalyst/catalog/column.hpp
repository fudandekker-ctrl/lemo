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
#include "cspark/catalyst/expressions/planning_native_values.hpp"
#include "cspark/catalyst/util/case_insensitive_string_map.hpp"
namespace cspark::catalyst {
class ColumnDefaultValue;
class IdentityColumnSpec;
class Column : public execution::PlanningHeapObject {
protected:
    explicit Column(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    using Ptr = PlanningBorrow<const Column>;
    virtual ~Column() = default;
    static Ptr create(PlanningOwnerAccess &, std::string name, AnnotatedType type, bool nullable = true);
    static Ptr create(PlanningOwnerAccess &, std::string name, AnnotatedType type, bool nullable,
                      std::optional<std::string> comment, std::optional<std::string> metadata_json);
    static Ptr create(PlanningOwnerAccess &, std::string name, AnnotatedType type, bool nullable,
                      std::optional<std::string> comment, std::shared_ptr<const ColumnDefaultValue> value,
                      std::optional<std::string> metadata_json);
    static Ptr create(PlanningOwnerAccess &, std::string name, AnnotatedType type, bool nullable,
                      std::optional<std::string> comment, std::string generation_expression,
                      std::optional<std::string> metadata_json);
    static Ptr create(PlanningOwnerAccess &, std::string name, AnnotatedType type, bool nullable,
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
// These declarations have no implemented metadata protocol in this port. Empty
// values retain absence; nonempty unknown attachments cannot enter the graph.
template<> struct NativeQualification<std::shared_ptr<const ColumnDefaultValue>> {
    static std::shared_ptr<const ColumnDefaultValue> prepare(std::shared_ptr<const ColumnDefaultValue> value) {
        if (value) throw UnsupportedMetadataOperation("planning ColumnDefaultValue implementation");
        return {};
    }
    static void validate(const std::shared_ptr<const ColumnDefaultValue> &value) {
        if (value) throw UnsupportedMetadataOperation("planning ColumnDefaultValue implementation");
    }
};
template<> struct NativeQualification<std::shared_ptr<const IdentityColumnSpec>> {
    static std::shared_ptr<const IdentityColumnSpec> prepare(std::shared_ptr<const IdentityColumnSpec> value) {
        if (value) throw UnsupportedMetadataOperation("planning IdentityColumnSpec implementation");
        return {};
    }
    static void validate(const std::shared_ptr<const IdentityColumnSpec> &value) {
        if (value) throw UnsupportedMetadataOperation("planning IdentityColumnSpec implementation");
    }
};
// Spark internal.connector.ColumnImpl: metadata storage, not a binder.
class ColumnImpl final : public Column {
    using Default = QualifiedNative<std::shared_ptr<const ColumnDefaultValue>>;
    using Identity = QualifiedNative<std::shared_ptr<const IdentityColumnSpec>>;
    using Values = std::tuple<std::string, QualifiedNative<AnnotatedType>, bool, std::optional<std::string>,
        Default, std::optional<std::string>, Identity, std::optional<std::string>>;
    struct GCArgs { Values fields; };
    friend struct NodeFactory<ColumnImpl>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string name, AnnotatedType type, bool nullable,
            std::optional<std::string> comment, std::shared_ptr<const ColumnDefaultValue> value,
            std::optional<std::string> generation, std::shared_ptr<const IdentityColumnSpec> identity,
            std::optional<std::string> metadata_json) {
        auto native_type = qualify_native(std::move(type));
        auto native_default = qualify_native(std::move(value));
        auto native_identity = qualify_native(std::move(identity));
        return {{std::move(name), std::move(native_type), nullable, std::move(comment), std::move(native_default),
            std::move(generation), std::move(native_identity), std::move(metadata_json)}};
    }
public:
    ColumnImpl(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Column(access), fields_(std::move(args.fields)) {}
    std::string name() const override { return fields_.get<0>(); }
    AnnotatedType data_type() const override { return fields_.get<1>().get(); }
    bool nullable() const override { return fields_.get<2>(); }
    std::optional<std::string> comment() const override { return fields_.get<3>(); }
    std::shared_ptr<const ColumnDefaultValue> default_value() const override { return fields_.get<4>().get(); }
    std::optional<std::string> generation_expression() const override { return fields_.get<5>(); }
    std::shared_ptr<const IdentityColumnSpec> identity_column_spec() const override { return fields_.get<6>().get(); }
    std::optional<std::string> metadata_in_json() const override { return fields_.get<7>(); }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
private:
    PlanningFields<std::string, QualifiedNative<AnnotatedType>, bool, std::optional<std::string>,
        Default, std::optional<std::string>, Identity, std::optional<std::string>> fields_;
};
} // namespace cspark::catalyst
