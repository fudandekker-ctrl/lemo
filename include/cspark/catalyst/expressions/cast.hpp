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
#include "cspark/catalyst/expressions/support_query_context.hpp"
#include <variant>
#include "cspark/catalyst/expressions/unevaluable.hpp"

namespace cspark::catalyst {
// The only abstract target accepted by source UpCast is the decimal family.
// Other abstract targets are unrepresentable rather than accepted unchecked.
enum class DecimalUpCastTarget { AnyPrecisionAndScale };
class UpCast final : public UnevaluableExpression<UnaryExpression> {
public:
    using Target = std::variant<duckdb::LogicalType, DecimalUpCastTarget>;
    UpCast(Ptr child, Target target, std::vector<std::string> walked_type_path = {});
    const Target &target() const { return target_; }
    bool general_decimal_target() const { return std::holds_alternative<DecimalUpCastTarget>(target_); }
    const auto &walked_type_path() const { return walked_type_path_; }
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
    const Target target_;
    const std::vector<std::string> walked_type_path_;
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
class Cast final : public SupportQueryContextExpression<UnaryExpression> {
public:
    inline static const TreeNodeTag<std::monostate> user_specified_cast{"user_specified_cast"};
    Cast(Ptr child, duckdb::LogicalType target, CastMode mode = CastMode::Native,
        std::optional<NativeCastBinding> binding = {}, TypeAnnotationsPtr target_annotations = {});
    duckdb::LogicalType data_type() const override { return target_; }
    TypeAnnotationsPtr type_annotations() const override { return target_annotations_; }
    CastMode mode() const { return mode_; }
    bool is_try_cast() const { return mode_ == CastMode::Try; }
    const std::optional<NativeCastBinding> &native_binding() const { return binding_; }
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
    std::shared_ptr<const Cast> with_native_binding(NativeCastBinding) const;
    std::shared_ptr<const Cast> with_target_annotations(TypeAnnotationsPtr) const;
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
    const duckdb::LogicalType target_;
    const TypeAnnotationsPtr target_annotations_;
    const CastMode mode_;
    const std::optional<NativeCastBinding> binding_;
};
} // namespace cspark::catalyst
