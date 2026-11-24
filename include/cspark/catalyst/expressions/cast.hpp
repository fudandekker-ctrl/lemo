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
#include "cspark/catalyst/expressions/planning_native_values.hpp"
#include "cspark/catalyst/expressions/support_query_context.hpp"
#include <variant>
#include "cspark/catalyst/expressions/unevaluable.hpp"

namespace cspark::catalyst {
// The only abstract target accepted by source UpCast is the decimal family.
// Other abstract targets are unrepresentable rather than accepted unchecked.
enum class DecimalUpCastTarget { AnyPrecisionAndScale };
template<> struct NativeQualification<std::variant<duckdb::LogicalType, DecimalUpCastTarget>> {
    static std::variant<duckdb::LogicalType, DecimalUpCastTarget> prepare(std::variant<duckdb::LogicalType, DecimalUpCastTarget> value) {
        validate(value);
        if (auto *type = std::get_if<duckdb::LogicalType>(&value))
            *type = NativeQualification<duckdb::LogicalType>::prepare(std::move(*type));
        return value;
    }
    static void validate(const std::variant<duckdb::LogicalType, DecimalUpCastTarget> &value) {
        if (const auto *type = std::get_if<duckdb::LogicalType>(&value))
            NativeQualification<duckdb::LogicalType>::validate(*type);
    }
};
class UpCast final : public UnevaluableExpression<UnaryExpression> {
public:
    using Target = std::variant<duckdb::LogicalType, DecimalUpCastTarget>;
private:
    using Fields = PlanningFields<QualifiedNative<Target>, std::vector<std::string>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<UpCast>;
    static Prepared prepare(execution::PlanningOwnerAccess &, Ptr, Target, std::vector<std::string> = {});
public:
    UpCast(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnevaluableExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const Target &target() const { return fields_.get<0>().get(); }
    bool general_decimal_target() const { return std::holds_alternative<DecimalUpCastTarget>(target()); }
    const auto &walked_type_path() const { return fields_.get<1>(); }
    bool resolved() const override { return false; }
    duckdb::LogicalType data_type() const override;
    std::string node_name() const override { return "UpCast"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::UP_CAST}; }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { UnevaluableExpression::Trace(v); fields_.Trace(v); }
};
// Conversion behavior belongs to DuckDB. Spark's LEGACY/ANSI value-conversion
// implementations and per-node JVM time zone are not a second semantic domain.
enum class CastMode { Native, Try };
// Immutable facts supplied by native type-only binding. No function pointer,
// bind data, connection or executor state is retained in the planning tree.
struct NativeCastBinding {
    duckdb::LogicalType source_type, target_type;
    CastMode mode = CastMode::Native;
    bool consistent = false;
    bool volatile_expression = true;
    bool can_throw = true;
    bool null_intolerant = false;
    bool identity = false;
    bool safe_numeric_widening = false;
    bool operator==(const NativeCastBinding &) const;
    size_t hash_code() const;
};
template<> struct NativeQualification<NativeCastBinding> {
    static NativeCastBinding prepare(NativeCastBinding value) {
        validate(value);
        value.source_type = NativeQualification<duckdb::LogicalType>::prepare(std::move(value.source_type));
        value.target_type = NativeQualification<duckdb::LogicalType>::prepare(std::move(value.target_type));
        return value;
    }
    static void validate(const NativeCastBinding &value) {
        NativeQualification<duckdb::LogicalType>::validate(value.source_type);
        NativeQualification<duckdb::LogicalType>::validate(value.target_type);
    }
};
class Cast final : public SupportQueryContextExpression<UnaryExpression> {
public:
    inline static const TreeNodeTag<std::monostate> user_specified_cast{"user_specified_cast"};
private:
    using Fields = PlanningFields<QualifiedNative<duckdb::LogicalType>, QualifiedNative<TypeAnnotationsPtr>, CastMode,
        std::optional<QualifiedNative<NativeCastBinding>>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<Expression>::PreparedChildren children;
        PreparedQueryContext context;
        Fields fields;
    };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<Cast>;
    static Prepared prepare(execution::PlanningOwnerAccess &, Ptr, duckdb::LogicalType, CastMode = CastMode::Native,
                            std::optional<NativeCastBinding> = {}, TypeAnnotationsPtr = {});
public:
    Cast(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SupportQueryContextExpression(access, std::move(args.origin), std::move(args.children), std::move(args.context)),
          fields_(std::move(args.fields)) {}
    duckdb::LogicalType data_type() const override { return fields_.get<0>().get(); }
    TypeAnnotationsPtr type_annotations() const override { return fields_.get<1>().get(); }
    CastMode mode() const { return fields_.get<2>(); }
    bool is_try_cast() const { return mode() == CastMode::Try; }
    std::optional<NativeCastBinding> native_binding() const { const auto &b = fields_.get<3>(); return b ? std::optional<NativeCastBinding>(b->get()) : std::nullopt; }
    bool binding_matches_input() const;
    TypeCheckResult check_input_data_types() const override;
    bool foldable() const override;
    bool deterministic() const override;
    bool throwable() const override;
    bool null_intolerant() const override;
    // Native binding does not yet provide a non-NULL result proof. TRY_CAST
    // and custom casts can produce NULL from a non-NULL input.
    bool nullable() const override { return true; }
    std::shared_ptr<const QueryContext> init_query_context() const override {
        return !is_try_cast() ? origin().context() : nullptr;
    }
    execution::PlanningBorrow<const Cast> with_native_binding(NativeCastBinding) const;
    execution::PlanningBorrow<const Cast> with_target_annotations(TypeAnnotationsPtr) const;
    std::string node_name() const override { return "Cast"; }
    std::string sql() const override;
    std::string arg_string(size_t fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::CAST}; }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { SupportQueryContextExpression::Trace(v); fields_.Trace(v); }
};
} // namespace cspark::catalyst
