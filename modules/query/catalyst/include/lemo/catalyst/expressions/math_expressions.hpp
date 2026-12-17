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
#include "lemo/catalyst/expressions/expects_input_types.hpp"
#include "lemo/catalyst/expressions/native_callable.hpp"
#include "lemo/catalyst/expressions/default_string_producing_expression.hpp"
#include "lemo/catalyst/expressions/support_query_context.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
namespace lemo::catalyst {
enum class BitShiftKind { Left, Right, RightUnsigned };
template<BitShiftKind Kind> class BitShiftExpression;
class BitShiftOperation : public ImplicitCastInputTypesExpression<BinaryExpression> {
    using Shape = ImplicitCastInputTypesExpression<BinaryExpression>;
    template<BitShiftKind> friend class BitShiftExpression;
    BitShiftOperation(PlanningOwnerAccess &access, PreparedOrigin &&origin, PreparedChildren &&children) noexcept
        : Shape(access, std::move(origin), std::move(children)) {}
public:
    virtual BitShiftKind kind() const = 0;
    virtual std::string symbol() const = 0;
    InputTypes input_types() const override {
        return {NativeInputType::one_of({NativeInputType::exact(duckdb::LogicalType::INTEGER),
            NativeInputType::exact(duckdb::LogicalType::BIGINT)}), NativeInputType::exact(duckdb::LogicalType::INTEGER)};
    }
    duckdb::LogicalType data_type() const override { return left()->data_type(); }
    bool nullable() const override { return true; }
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string sql() const override {
        const auto alias = get_tag_value(TreeNodeTag<std::string>{"functionAliasName"});
        if (alias && *alias == symbol()) return "(" + left()->sql() + " " + symbol() + " " + right()->sql() + ")";
        return Expression::sql();
    }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + "," + right()->as_code(); }
    JsonFields json_fields() const override { return {{"left", left()->to_json()}, {"right", right()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
template<BitShiftKind Kind> class BitShiftExpression final : public BitShiftOperation {
    static_assert(Kind == BitShiftKind::Left || Kind == BitShiftKind::Right || Kind == BitShiftKind::RightUnsigned,
        "closed bit shift kind");
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; };
    friend struct NodeFactory<BitShiftExpression>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr left, Ptr right) {
        auto origin = capture_origin();
        auto children = BinaryLike<Expression>::prepare_children(access, Children{std::move(left), std::move(right)});
        return {std::move(origin), std::move(children)};
    }
public:
    BitShiftExpression(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BitShiftOperation(access, std::move(args.origin), std::move(args.children)) {}
    BitShiftKind kind() const override { return Kind; }
    std::string symbol() const override { return Kind == BitShiftKind::Left ? "<<" : Kind == BitShiftKind::Right ? ">>" : ">>>"; }
    std::string node_name() const override { return Kind == BitShiftKind::Left ? "ShiftLeft" : Kind == BitShiftKind::Right ? "ShiftRight" : "ShiftRightUnsigned"; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 2) throw std::invalid_argument("bit shift child arity");
        auto access = execution::CurrentAccess::get();
        return NodeFactory<BitShiftExpression>::make(access, children[0], children[1]);
    }
};
using ShiftLeft = BitShiftExpression<BitShiftKind::Left>;
using ShiftRight = BitShiftExpression<BitShiftKind::Right>;
using ShiftRightUnsigned = BitShiftExpression<BitShiftKind::RightUnsigned>;
enum class UnaryMathKind { Acos, Asin, Atan, Cbrt, Ceil, Cos, Sec, Cosh, Acosh, Exp, Expm1, Floor, Log, Log2, Log10, Log1p, Rint, Signum, Sin, Csc, Sinh, Asinh, Sqrt, Tan, Cot, Tanh, Atanh, ToDegrees, ToRadians };
const char *unary_math_source_name(UnaryMathKind);
class NativeUnaryMathDefinition : public NativeScalarFunction {
protected:
    explicit NativeUnaryMathDefinition(PlanningOwnerAccess &access) noexcept : NativeScalarFunction(access) {}
public:
    virtual UnaryMathKind kind() const = 0;
    virtual bool null_intolerant() const = 0;
};
class UnaryMathExpression : public ImplicitCastInputTypesExpression<UnaryExpression> {
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = execution::PlanningBorrow<const NativeUnaryMathDefinition>;
    inline static const TreeNodeTag<std::string> FUNC_ALIAS{"functionAliasName"};
    virtual UnaryMathKind kind() const = 0;
    Definition function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    bool binding_matches_input() const;
    execution::PlanningBorrow<const UnaryMathExpression> with_native_definition(Definition) const;
    InputTypes input_types() const override { return {NativeInputType::numeric()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const final { return true; }
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string pretty_name() const override;
    virtual std::string func_name() const;
    std::string arg_string(int32_t fields) const override { return pretty_name() + '(' + child()->simple_string(fields) + ')'; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    using Fields = PlanningFields<cppgc::Member<const NativeUnaryMathDefinition>>;
    struct PreparedBase { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    static PreparedBase prepare_base(PlanningOwnerAccess &access, Children children, Definition definition) {
        auto origin = capture_origin();
        auto prepared_children = UnaryLike<Expression>::prepare_children(access, std::move(children));
        return {std::move(origin), std::move(prepared_children), Fields(std::make_tuple(access.member(definition)))};
    }
    UnaryMathExpression(PlanningOwnerAccess &access, PreparedBase &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    virtual execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr, Definition) const = 0;
    Ptr copy_with_children(Children children) const final { return rebuild(children.at(0), function()); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v); fields_.Trace(v); }
};
class UnaryLogExpression : public UnaryMathExpression {
public:
    virtual double y_asymptote() const { return 0.0; }
protected:
    using UnaryMathExpression::UnaryMathExpression;
};
class Acos final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Acos>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Acos(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Acos; }
    std::string node_name() const override { return "Acos"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Acos>::make(access, std::move(child), std::move(definition));
    }
};
class Asin final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Asin>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Asin(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Asin; }
    std::string node_name() const override { return "Asin"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Asin>::make(access, std::move(child), std::move(definition));
    }
};
class Atan final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Atan>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Atan(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Atan; }
    std::string node_name() const override { return "Atan"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Atan>::make(access, std::move(child), std::move(definition));
    }
};
class Cbrt final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Cbrt>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Cbrt(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Cbrt; }
    std::string node_name() const override { return "Cbrt"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Cbrt>::make(access, std::move(child), std::move(definition));
    }
};
class Ceil final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Ceil>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Ceil(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Ceil; }
    std::string node_name() const override { return "Ceil"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Ceil>::make(access, std::move(child), std::move(definition));
    }
};
class Cos final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Cos>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Cos(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Cos; }
    std::string node_name() const override { return "Cos"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Cos>::make(access, std::move(child), std::move(definition));
    }
};
class Sec final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Sec>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Sec(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Sec; }
    std::string node_name() const override { return "Sec"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Sec>::make(access, std::move(child), std::move(definition));
    }
};
class Cosh final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Cosh>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Cosh(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Cosh; }
    std::string node_name() const override { return "Cosh"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Cosh>::make(access, std::move(child), std::move(definition));
    }
};
class Acosh final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Acosh>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Acosh(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Acosh; }
    std::string node_name() const override { return "Acosh"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Acosh>::make(access, std::move(child), std::move(definition));
    }
};
class Exp final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Exp>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Exp(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Exp; }
    std::string node_name() const override { return "Exp"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Exp>::make(access, std::move(child), std::move(definition));
    }
};
class Expm1 final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Expm1>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Expm1(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Expm1; }
    std::string node_name() const override { return "Expm1"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Expm1>::make(access, std::move(child), std::move(definition));
    }
};
class Floor final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Floor>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Floor(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Floor; }
    std::string node_name() const override { return "Floor"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Floor>::make(access, std::move(child), std::move(definition));
    }
};
class Log final : public UnaryLogExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Log>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Log(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryLogExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Log; }
    std::string node_name() const override { return "Log"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Log>::make(access, std::move(child), std::move(definition));
    }
};
class Log2 final : public UnaryLogExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Log2>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Log2(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryLogExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Log2; }
    std::string node_name() const override { return "Log2"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Log2>::make(access, std::move(child), std::move(definition));
    }
};
class Log10 final : public UnaryLogExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Log10>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Log10(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryLogExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Log10; }
    std::string node_name() const override { return "Log10"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Log10>::make(access, std::move(child), std::move(definition));
    }
};
class Log1p final : public UnaryLogExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Log1p>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Log1p(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryLogExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Log1p; }
    std::string node_name() const override { return "Log1p"; }
    double y_asymptote() const override { return -1.0; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Log1p>::make(access, std::move(child), std::move(definition));
    }
};
class Rint final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Rint>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Rint(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Rint; }
    std::string node_name() const override { return "Rint"; }
    std::string func_name() const override { return "rint"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Rint>::make(access, std::move(child), std::move(definition));
    }
};
class Signum final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Signum>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Signum(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Signum; }
    std::string node_name() const override { return "Signum"; }
    InputTypes input_types() const override { return {NativeInputType::numeric_or_interval()}; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Signum>::make(access, std::move(child), std::move(definition));
    }
};
class Sin final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Sin>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Sin(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Sin; }
    std::string node_name() const override { return "Sin"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Sin>::make(access, std::move(child), std::move(definition));
    }
};
class Csc final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Csc>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Csc(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Csc; }
    std::string node_name() const override { return "Csc"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Csc>::make(access, std::move(child), std::move(definition));
    }
};
class Sinh final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Sinh>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Sinh(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Sinh; }
    std::string node_name() const override { return "Sinh"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Sinh>::make(access, std::move(child), std::move(definition));
    }
};
class Asinh final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Asinh>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Asinh(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Asinh; }
    std::string node_name() const override { return "Asinh"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Asinh>::make(access, std::move(child), std::move(definition));
    }
};
class Sqrt final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Sqrt>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Sqrt(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Sqrt; }
    std::string node_name() const override { return "Sqrt"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Sqrt>::make(access, std::move(child), std::move(definition));
    }
};
class Tan final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Tan>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Tan(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Tan; }
    std::string node_name() const override { return "Tan"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Tan>::make(access, std::move(child), std::move(definition));
    }
};
class Cot final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Cot>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Cot(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Cot; }
    std::string node_name() const override { return "Cot"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Cot>::make(access, std::move(child), std::move(definition));
    }
};
class Tanh final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Tanh>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Tanh(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Tanh; }
    std::string node_name() const override { return "Tanh"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Tanh>::make(access, std::move(child), std::move(definition));
    }
};
class Atanh final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Atanh>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    Atanh(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Atanh; }
    std::string node_name() const override { return "Atanh"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Atanh>::make(access, std::move(child), std::move(definition));
    }
};
class ToDegrees final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<ToDegrees>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    ToDegrees(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::ToDegrees; }
    std::string node_name() const override { return "ToDegrees"; }
    std::string func_name() const override { return "toDegrees"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<ToDegrees>::make(access, std::move(child), std::move(definition));
    }
};
class ToRadians final : public UnaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<ToRadians>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child)}, std::move(definition))};
    }
public:
    ToRadians(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryMathExpression(access, std::move(args.base)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::ToRadians; }
    std::string node_name() const override { return "ToRadians"; }
    std::string func_name() const override { return "toRadians"; }
protected:
    execution::PlanningBorrow<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<ToRadians>::make(access, std::move(child), std::move(definition));
    }
};
enum class BinHexKind { Bin, Hex };
class NativeBinHexDefinition : public NativeScalarFunction {
protected:
    explicit NativeBinHexDefinition(PlanningOwnerAccess &access) noexcept : NativeScalarFunction(access) {}
public:
    virtual BinHexKind kind() const = 0;
    virtual bool null_intolerant() const = 0;
};
class Bin final : public ImplicitCastInputTypesExpression<UnaryExpression>, public DefaultStringProducingExpression {
    using Fields = PlanningFields<cppgc::Member<const NativeBinHexDefinition>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<Bin>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, execution::PlanningBorrow<const NativeBinHexDefinition> function = {}) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {std::move(origin), std::move(children), Fields(std::make_tuple(access.member(function)))};
    }
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = execution::PlanningBorrow<const NativeBinHexDefinition>;
    Bin(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Definition function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    bool binding_matches_input() const;
    execution::PlanningBorrow<const Bin> with_native_definition(Definition) const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string node_name() const override { return "Bin"; }
    std::string pretty_name() const override { return "bin"; }
    std::string arg_string(int32_t fields) const override { return pretty_name() + '(' + child()->simple_string(fields) + ')'; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Bin>::make(access, children.at(0),function());
    }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v); fields_.Trace(v); }
};
class Hex final : public ImplicitCastInputTypesExpression<UnaryExpression>, public DefaultStringProducingExpression {
    using Fields = PlanningFields<cppgc::Member<const NativeBinHexDefinition>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<Hex>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, execution::PlanningBorrow<const NativeBinHexDefinition> function = {}) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {std::move(origin), std::move(children), Fields(std::make_tuple(access.member(function)))};
    }
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = execution::PlanningBorrow<const NativeBinHexDefinition>;
    Hex(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Definition function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    bool binding_matches_input() const;
    execution::PlanningBorrow<const Hex> with_native_definition(Definition) const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string node_name() const override { return "Hex"; }
    std::string pretty_name() const override { return "hex"; }
    std::string arg_string(int32_t fields) const override { return pretty_name() + '(' + child()->simple_string(fields) + ')'; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Hex>::make(access, children.at(0),function());
    }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v); fields_.Trace(v); }
};
// Factorial is a separate Spark UnaryExpression, not a UnaryMathExpression.
class Factorial final : public ImplicitCastInputTypesExpression<UnaryExpression> {
    using Fields = PlanningFields<cppgc::Member<const NativeScalarFunction>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<Factorial>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, execution::PlanningBorrow<const NativeScalarFunction> function = {}) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {std::move(origin), std::move(children), Fields(std::make_tuple(access.member(function)))};
    }
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = execution::PlanningBorrow<const NativeScalarFunction>;
    Factorial(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Definition function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    bool binding_matches_input() const;
    execution::PlanningBorrow<const Factorial> with_native_definition(Definition) const;
    InputTypes input_types() const override { return {NativeInputType::integral()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const final { return true; }
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string node_name() const override { return "Factorial"; }
    std::string pretty_name() const override { return "factorial"; }
    std::string arg_string(int32_t fields) const override { return "factorial(" + child()->simple_string(fields) + ')'; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Factorial>::make(access, children.at(0),function());
    }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v); fields_.Trace(v); }
};
enum class LeafMathKind { EulerNumber, Pi };
enum class BinaryMathKind { Atan2, Pow, Hypot, Logarithm };
class NativeLeafMathDefinition : public NativeScalarFunction {
protected:
    explicit NativeLeafMathDefinition(PlanningOwnerAccess &access) noexcept : NativeScalarFunction(access) {}
public:
    virtual LeafMathKind kind() const = 0;
};
class LeafMathExpression : public LeafExpression {
public:
    using Definition = execution::PlanningBorrow<const NativeLeafMathDefinition>;
    virtual LeafMathKind kind() const = 0;
    Definition function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    bool binding_matches_input() const;
    execution::PlanningBorrow<const LeafMathExpression> with_native_definition(Definition) const;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const final { return false; }
    bool deterministic() const override;
    bool foldable() const override { return deterministic(); }
    bool throwable() const override;
    std::string pretty_name() const override { return kind() == LeafMathKind::EulerNumber ? "E" : "PI"; }
    std::string arg_string(int32_t) const override { return pretty_name() + "()"; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {{"nativeBound", binding_matches_input() ? "true" : "false"}}; }
protected:
    using Fields = PlanningFields<cppgc::Member<const NativeLeafMathDefinition>>;
    struct PreparedBase { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; Fields fields; };
    static PreparedBase prepare_base(PlanningOwnerAccess &access, Children children, Definition definition) {
        auto origin = capture_origin();
        auto prepared_children = LeafLike<Expression>::prepare_children(access, std::move(children));
        return {std::move(origin), std::move(prepared_children), Fields(std::make_tuple(access.member(definition)))};
    }
    LeafMathExpression(PlanningOwnerAccess &access, PreparedBase &&args) noexcept
        : LeafExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    virtual execution::PlanningBorrow<const LeafMathExpression> rebuild(Definition) const = 0;
    Ptr copy_with_children(Children children) const final;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { LeafExpression::Trace(v); fields_.Trace(v); }
};
class EulerNumber final : public LeafMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<EulerNumber>;
    static GCArgs prepare(PlanningOwnerAccess &access, Definition definition = {}) {
        return {prepare_base(access, Children{}, std::move(definition))};
    }
public:
    EulerNumber(PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafMathExpression(access, std::move(args.base)) {}
    LeafMathKind kind() const override { return LeafMathKind::EulerNumber; }
    std::string node_name() const override { return "EulerNumber"; }
protected:
    execution::PlanningBorrow<const LeafMathExpression> rebuild(Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<EulerNumber>::make(access, std::move(definition));
    }
};
class Pi final : public LeafMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Pi>;
    static GCArgs prepare(PlanningOwnerAccess &access, Definition definition = {}) {
        return {prepare_base(access, Children{}, std::move(definition))};
    }
public:
    Pi(PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafMathExpression(access, std::move(args.base)) {}
    LeafMathKind kind() const override { return LeafMathKind::Pi; }
    std::string node_name() const override { return "Pi"; }
protected:
    execution::PlanningBorrow<const LeafMathExpression> rebuild(Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Pi>::make(access, std::move(definition));
    }
};
class NativeBinaryMathDefinition : public NativeScalarFunction {
protected:
    explicit NativeBinaryMathDefinition(PlanningOwnerAccess &access) noexcept : NativeScalarFunction(access) {}
public:
    virtual BinaryMathKind kind() const = 0;
    virtual bool natural_log() const = 0;
    virtual bool null_intolerant() const = 0;
};
const char *binary_math_source_name(BinaryMathKind);
class BinaryMathExpression : public ImplicitCastInputTypesExpression<BinaryExpression> {
public:
    using Base = ImplicitCastInputTypesExpression<BinaryExpression>;
    using Definition = execution::PlanningBorrow<const NativeBinaryMathDefinition>;
    inline static const TreeNodeTag<std::string> FUNC_ALIAS{"functionAliasName"};
    virtual BinaryMathKind kind() const = 0;
    Definition function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    bool natural_log() const;
    bool binding_matches_input() const;
    execution::PlanningBorrow<const BinaryMathExpression> with_native_definition(Definition) const;
    InputTypes input_types() const override { return {NativeInputType::numeric(), NativeInputType::numeric()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string pretty_name() const override { return get_tag_value(FUNC_ALIAS).value_or(binary_math_source_name(kind())); }
    std::string arg_string(int32_t fields) const override { return pretty_name() + '(' + left()->simple_string(fields) + ", " + right()->simple_string(fields) + ')'; }
    std::string code_arguments() const override { return left()->as_code() + ", " + right()->as_code(); }
    JsonFields json_fields() const override { return {{"left",left()->to_json()},{"right",right()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    using Fields = PlanningFields<cppgc::Member<const NativeBinaryMathDefinition>>;
    struct PreparedBase { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; Fields fields; };
    static PreparedBase prepare_base(PlanningOwnerAccess &access, Children children, Definition definition) {
        auto origin = capture_origin();
        auto prepared_children = BinaryLike<Expression>::prepare_children(access, std::move(children));
        return {std::move(origin), std::move(prepared_children), Fields(std::make_tuple(access.member(definition)))};
    }
    BinaryMathExpression(PlanningOwnerAccess &access, PreparedBase &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    virtual execution::PlanningBorrow<const BinaryMathExpression> rebuild(Ptr, Ptr, Definition) const = 0;
    Ptr copy_with_children(Children children) const final { return rebuild(children.at(0), children.at(1), function()); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v); fields_.Trace(v); }
};
class Atan2 final : public BinaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Atan2>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(left), std::move(right)}, std::move(definition))};
    }
public:
    Atan2(PlanningOwnerAccess &access, GCArgs &&args) noexcept : BinaryMathExpression(access, std::move(args.base)) {}
    BinaryMathKind kind() const override { return BinaryMathKind::Atan2; }
    std::string node_name() const override { return "Atan2"; }
protected:
    execution::PlanningBorrow<const BinaryMathExpression> rebuild(Ptr left, Ptr right, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Atan2>::make(access, std::move(left), std::move(right), std::move(definition));
    }
};
class Pow final : public BinaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Pow>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(left), std::move(right)}, std::move(definition))};
    }
public:
    Pow(PlanningOwnerAccess &access, GCArgs &&args) noexcept : BinaryMathExpression(access, std::move(args.base)) {}
    BinaryMathKind kind() const override { return BinaryMathKind::Pow; }
    std::string node_name() const override { return "Pow"; }
protected:
    execution::PlanningBorrow<const BinaryMathExpression> rebuild(Ptr left, Ptr right, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Pow>::make(access, std::move(left), std::move(right), std::move(definition));
    }
};
class Hypot final : public BinaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Hypot>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(left), std::move(right)}, std::move(definition))};
    }
public:
    Hypot(PlanningOwnerAccess &access, GCArgs &&args) noexcept : BinaryMathExpression(access, std::move(args.base)) {}
    BinaryMathKind kind() const override { return BinaryMathKind::Hypot; }
    std::string node_name() const override { return "Hypot"; }
protected:
    execution::PlanningBorrow<const BinaryMathExpression> rebuild(Ptr left, Ptr right, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Hypot>::make(access, std::move(left), std::move(right), std::move(definition));
    }
};
class Logarithm final : public BinaryMathExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Logarithm>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(left), std::move(right)}, std::move(definition))};
    }
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child) {
        return prepare(access, NodeFactory<EulerNumber>::make(access), std::move(child));
    }
public:
    Logarithm(PlanningOwnerAccess &access, GCArgs &&args) noexcept : BinaryMathExpression(access, std::move(args.base)) {}
    bool nullable() const override { return true; }
    BinaryMathKind kind() const override { return BinaryMathKind::Logarithm; }
    std::string node_name() const override { return "Logarithm"; }
protected:
    execution::PlanningBorrow<const BinaryMathExpression> rebuild(Ptr left, Ptr right, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Logarithm>::make(access, std::move(left), std::move(right), std::move(definition));
    }
};
enum class RoundKind { Round, BRound };
class NativeRoundDefinition : public NativeScalarFunction {
protected:
    explicit NativeRoundDefinition(PlanningOwnerAccess &access) noexcept : NativeScalarFunction(access) {}
public:
    virtual RoundKind kind() const = 0;
    virtual bool ansi_enabled() const = 0;
    virtual bool accepts_scale(const Expression &) const = 0;
};
class RoundBase : public SupportQueryContextExpression<ImplicitCastInputTypesExpression<BinaryExpression>> {
public:
    using Base=SupportQueryContextExpression<ImplicitCastInputTypesExpression<BinaryExpression>>;
    using Definition=execution::PlanningBorrow<const NativeRoundDefinition>;
    virtual RoundKind kind() const = 0;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::ROUND_BASE}; }
    bool ansi_enabled() const { return fields_.get<0>(); }
    Ptr child() const { return left(); }
    Ptr scale() const { return right(); }
    Definition function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<1>()); }
    bool binding_matches_input() const;
    execution::PlanningBorrow<const RoundBase> with_native_definition(Definition) const;
    InputTypes input_types() const override { return {NativeInputType::numeric(),NativeInputType::exact(duckdb::LogicalType::INTEGER)}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const final { return true; }
    bool foldable() const override { return child()->foldable(); }
    bool deterministic() const override;
    bool throwable() const override;
    std::shared_ptr<const QueryContext> init_query_context() const override { return ansi_enabled()?origin().context():nullptr; }
    std::string mode_string() const { return kind()==RoundKind::Round?"ROUND_HALF_UP":"ROUND_HALF_EVEN"; }
    std::string pretty_name() const override { return kind()==RoundKind::Round?"round":"bround"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields)+", "+scale()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code()+", "+scale()->as_code()+", "+(ansi_enabled()?"true":"false"); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"scale",scale()->to_json()},{"ansiEnabled",ansi_enabled()?"true":"false"},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    using Fields = PlanningFields<bool, cppgc::Member<const NativeRoundDefinition>>;
    struct PreparedBase { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; PreparedQueryContext context; Fields fields; };
    static PreparedBase prepare_base(PlanningOwnerAccess &access, Children children, bool ansi, Definition definition) {
        auto origin = capture_origin();
        auto prepared_children = BinaryLike<Expression>::prepare_children(access, std::move(children));
        auto context = prepare_query_context(ansi);
        return {std::move(origin), std::move(prepared_children), std::move(context), Fields(std::make_tuple(ansi, access.member(definition)))};
    }
    RoundBase(PlanningOwnerAccess &access, PreparedBase &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children), std::move(args.context)), fields_(std::move(args.fields)) {}
    virtual execution::PlanningBorrow<const RoundBase> rebuild(Ptr,Ptr,Definition) const = 0;
    Ptr copy_with_children(Children children) const final { return rebuild(children.at(0),children.at(1),function()); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v); fields_.Trace(v); }
};
class Round final : public RoundBase {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<Round>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Ptr scale, bool ansi = true, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child), std::move(scale)}, ansi, std::move(definition))};
    }
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, bool ansi = true) {
        return prepare(access, std::move(child), NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(0)), ansi);
    }
public:
    Round(PlanningOwnerAccess &access, GCArgs &&args) noexcept : RoundBase(access, std::move(args.base)) {}
    RoundKind kind() const override { return RoundKind::Round; }
    std::string node_name() const override { return "Round"; }
protected:
    execution::PlanningBorrow<const RoundBase> rebuild(Ptr child,Ptr scale,Definition definition) const override {
        auto access = execution::CurrentAccess::get(); return NodeFactory<Round>::make(access, std::move(child),std::move(scale),ansi_enabled(),std::move(definition)); }
};
class BRound final : public RoundBase {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<BRound>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, Ptr scale, bool ansi = true, Definition definition = {}) {
        return {prepare_base(access, Children{std::move(child), std::move(scale)}, ansi, std::move(definition))};
    }
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, bool ansi = true) {
        return prepare(access, std::move(child), NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(0)), ansi);
    }
public:
    BRound(PlanningOwnerAccess &access, GCArgs &&args) noexcept : RoundBase(access, std::move(args.base)) {}
    RoundKind kind() const override { return RoundKind::BRound; }
    std::string node_name() const override { return "BRound"; }
protected:
    execution::PlanningBorrow<const RoundBase> rebuild(Ptr child,Ptr scale,Definition definition) const override {
        auto access = execution::CurrentAccess::get(); return NodeFactory<BRound>::make(access, std::move(child),std::move(scale),ansi_enabled(),std::move(definition)); }
};
} // namespace lemo::catalyst
