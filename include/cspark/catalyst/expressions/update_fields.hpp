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
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/expressions/unevaluable.hpp"

namespace cspark::catalyst {
class StructFieldsOperation : public Unevaluable {
public:
    using FieldExprs = std::vector<std::pair<StructField, Expression::Ptr>>;

    bool case_sensitive() const { return fields_.get<0>(); }
    std::string normalized_name(const std::string &) const;
    duckdb::LogicalType data_type() const final { throw std::logic_error("StructFieldsOperation.dataType should not be called"); }
    bool nullable() const final { throw std::logic_error("StructFieldsOperation.nullable should not be called"); }
    virtual FieldExprs apply(const FieldExprs &) const = 0;
protected:
    StructFieldsOperation(PlanningOwnerAccess &access, PreparedOrigin &&origin, bool case_sensitive) noexcept
        : Unevaluable(access, std::move(origin)), fields_(std::make_tuple(case_sensitive)) {}
    bool name_equal(const std::string &, const std::string &) const;
private:
    const PlanningFields<bool> fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Unevaluable::Trace(v); fields_.Trace(v); }
};
class WithField final : public UnaryLike<StructFieldsOperation> {
    using Fields = PlanningFields<std::string>;
    using Shape = UnaryLike<StructFieldsOperation>;
    struct GCArgs { PreparedOrigin origin; Shape::PreparedChildren children; bool case_sensitive; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<WithField>;
    static Prepared prepare(PlanningOwnerAccess &access, std::string name, Ptr value, bool case_sensitive = false) {
        auto origin = capture_origin();
        auto children = Shape::prepare_children(access, Children{std::move(value)});
        return {{std::move(origin), std::move(children), case_sensitive, Fields(std::make_tuple(std::move(name)))}};
    }
public:
    WithField(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.children), std::move(args.origin), args.case_sensitive), fields_(std::move(args.fields)) {}
    const std::string &name() const { return fields_.get<0>(); }
    Ptr val_expr() const { return child(); }
    FieldExprs apply(const FieldExprs &) const override;
    std::string node_name() const override { return "WithField"; }
    std::string pretty_name() const override { return "WithField"; }
    std::string arg_string(size_t) const override { return fields_.get<0>(); }
    std::string code_arguments() const override { return quote_json(name()) + ',' + child()->as_code() + (case_sensitive() ? ",true" : ",false"); }
    JsonFields json_fields() const override { return {{"name", quote_json(name())}, {"caseSensitive", case_sensitive() ? "true" : "false"}}; }
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Shape::Trace(v); fields_.Trace(v); }
};
class DropField final : public LeafLike<StructFieldsOperation> {
    using Fields = PlanningFields<std::string>;
    using Shape = LeafLike<StructFieldsOperation>;
    struct GCArgs { PreparedOrigin origin; Shape::PreparedChildren children; bool case_sensitive; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<DropField>;
    static Prepared prepare(PlanningOwnerAccess &access, std::string name, bool case_sensitive = false) {
        auto origin = capture_origin();
        auto children = Shape::prepare_children(access, Children{});
        return {{std::move(origin), std::move(children), case_sensitive, Fields(std::make_tuple(std::move(name)))}};
    }
public:
    DropField(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.children), std::move(args.origin), args.case_sensitive), fields_(std::move(args.fields)) {}
    const std::string &name() const { return fields_.get<0>(); }
    FieldExprs apply(const FieldExprs &) const override;
    std::string node_name() const override { return "DropField"; }
    std::string arg_string(size_t) const override { return fields_.get<0>(); }
    std::string code_arguments() const override { return quote_json(name()) + (case_sensitive() ? ",true" : ",false"); }
    JsonFields json_fields() const override { return {{"name", quote_json(name())}, {"caseSensitive", case_sensitive() ? "true" : "false"}}; }
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Shape::Trace(v); fields_.Trace(v); }
};
struct NativeUpdateFieldsBinding {
    std::vector<std::string> names;
    std::vector<duckdb::LogicalType> types;
    duckdb::LogicalType result_type;
    bool operator==(const NativeUpdateFieldsBinding &) const;
    size_t hash_code() const;
};
template<> struct NativeQualification<NativeUpdateFieldsBinding> {
    static NativeUpdateFieldsBinding prepare(NativeUpdateFieldsBinding value) {
        for (auto &type : value.types) type = NativeQualification<duckdb::LogicalType>::prepare(std::move(type));
        value.result_type = NativeQualification<duckdb::LogicalType>::prepare(std::move(value.result_type));
        return value;
    }
    static void validate(const NativeUpdateFieldsBinding &value) {
        for (const auto &type : value.types) NativeQualification<duckdb::LogicalType>::validate(type);
        NativeQualification<duckdb::LogicalType>::validate(value.result_type);
    }
};
class UpdateFields final : public Unevaluable {
public:
    using Operations = std::vector<execution::PlanningBorrow<const StructFieldsOperation>>;
private:
    using StoredField = std::pair<QualifiedNative<StructField>, cppgc::Member<const Expression>>;
    using Fields = PlanningFields<cppgc::Member<const Expression>, std::vector<cppgc::Member<const StructFieldsOperation>>,
        std::vector<cppgc::Member<const Expression>>, std::optional<QualifiedNative<NativeUpdateFieldsBinding>>,
        std::vector<StoredField>, cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<UpdateFields>;
    static Prepared prepare(PlanningOwnerAccess &, Ptr, Operations, std::optional<NativeUpdateFieldsBinding> = {});
public:
    UpdateFields(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Unevaluable(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    Ptr struct_expr() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    Operations field_ops() const { auto access = execution::CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const StructFieldsOperation>>>::read(access, fields_.get<1>()); }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<2>()); }
    StructFieldsOperation::FieldExprs new_field_exprs() const;
    std::vector<StructField> new_fields() const;
    Children new_exprs() const;
    Ptr eval_expr() const;
    // The frontend owns identifier parsing; each segment is already decoded.
    static execution::PlanningBorrow<const UpdateFields> with_field(Ptr input, const std::vector<std::string> &path,
        Ptr value, bool case_sensitive = false);
    static execution::PlanningBorrow<const UpdateFields> drop_field(Ptr input, const std::vector<std::string> &path,
        bool case_sensitive = false);
    bool nullable() const override { return struct_expr()->nullable(); }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    TypeCheckResult check_input_data_types() const override;
    bool binding_matches_input() const;
    std::optional<NativeUpdateFieldsBinding> native_binding() const { const auto &value = fields_.get<3>(); return value ? std::optional<NativeUpdateFieldsBinding>(value->get()) : std::nullopt; }
    execution::PlanningBorrow<const UpdateFields> with_native_binding(NativeUpdateFieldsBinding) const;
    std::string node_name() const override { return "UpdateFields"; }
    std::string pretty_name() const override { return "update_fields"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override;
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UPDATE_FIELDS}; }
private:
    mutable std::once_flag fields_once_, eval_once_;
    mutable Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Unevaluable::Trace(v); fields_.Trace(v); }

};
} // namespace cspark::catalyst
