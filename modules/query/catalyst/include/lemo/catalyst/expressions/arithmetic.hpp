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
#include "lemo/catalyst/expressions/runtime_replaceable.hpp"
#include "lemo/catalyst/expressions/binary_operator.hpp"
#include "lemo/catalyst/expressions/support_query_context.hpp"
#include "lemo/catalyst/expressions/commutative_expression.hpp"
namespace lemo::catalyst {
// TryEval.scala: catch execution errors from the complete child expression.
// This is distinct from an arithmetic operator's EvalMode::Try, which does
// not catch failures while evaluating that operator's children.
class TryEval final : public UnaryExpression {
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<TryEval>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {std::move(origin), std::move(children)};
    }
public:
    TryEval(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryExpression(access, std::move(args.origin), std::move(args.children)) {}
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool nullable() const override { return true; }
    bool null_intolerant() const override { return true; }
    std::string node_name() const override { return "TryEval"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        if(children.size()!=1)throw std::invalid_argument("TryEval arity");
        return NodeFactory<TryEval>::make(access, children[0]);
    }
};
enum class UnaryArithmeticKind { Minus, Abs };
class NativeUnaryArithmeticDefinition : public NativeScalarFunction {
protected:
    explicit NativeUnaryArithmeticDefinition(PlanningOwnerAccess &access) noexcept : NativeScalarFunction(access) {}
public:
    virtual UnaryArithmeticKind kind() const = 0;
    virtual bool fail_on_error() const = 0;
    virtual bool null_intolerant() const = 0;
};
class UnaryArithmeticExpression : public ImplicitCastInputTypesExpression<UnaryExpression> {
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = PlanningBorrow<const NativeUnaryArithmeticDefinition>;
    virtual UnaryArithmeticKind kind() const = 0;
    bool fail_on_error() const { return fields_.get<0>(); }
    Definition function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<1>()); }
    bool binding_matches_input() const;
    PlanningBorrow<const UnaryArithmeticExpression> with_native_definition(Definition) const;
    InputTypes input_types() const override { return {NativeInputType::numeric_or_interval()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    bool null_intolerant() const override;
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    using Fields = PlanningFields<bool, cppgc::Member<const NativeUnaryArithmeticDefinition>>;
    struct PreparedBase { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    static PreparedBase prepare_base(PlanningOwnerAccess &access, Ptr child, bool fail, Definition definition) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {std::move(origin), std::move(children), Fields(std::make_tuple(fail,
            definition ? access.member(definition) : cppgc::Member<const NativeUnaryArithmeticDefinition>{}))};
    }
    UnaryArithmeticExpression(PlanningOwnerAccess &access, PreparedBase &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    virtual PlanningBorrow<const UnaryArithmeticExpression> rebuild(Ptr, Definition) const = 0;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children children) const final { return rebuild(children.at(0), function()); }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v); fields_.Trace(v); }
};
class UnaryMinus final : public UnaryArithmeticExpression {
public:
    inline static const TreeNodeTag<std::string> FUNC_ALIAS{"functionAliasName"};
private:
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<UnaryMinus>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, bool fail = true, Definition definition = {}) { return {{prepare_base(access, std::move(child), fail, std::move(definition))}}; }
public:
    UnaryMinus(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryArithmeticExpression(access, std::move(args.base)) {}
    UnaryArithmeticKind kind() const override { return UnaryArithmeticKind::Minus; }
    std::string node_name() const override { return "UnaryMinus"; }
    std::string sql() const override;
protected:
    PlanningBorrow<const UnaryArithmeticExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<UnaryMinus>::make(access, std::move(child), fail_on_error(), std::move(definition));
    }
};
class Abs final : public UnaryArithmeticExpression {
private:
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Abs>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, bool fail = true, Definition definition = {}) { return {{prepare_base(access, std::move(child), fail, std::move(definition))}}; }
public:
    Abs(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryArithmeticExpression(access, std::move(args.base)) {}
    UnaryArithmeticKind kind() const override { return UnaryArithmeticKind::Abs; }
    std::string node_name() const override { return "Abs"; }
    std::string pretty_name() const override { return "abs"; }
protected:
    PlanningBorrow<const UnaryArithmeticExpression> rebuild(Ptr child, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Abs>::make(access, std::move(child), fail_on_error(), std::move(definition));
    }
};
class UnaryPositive final : public ImplicitCastInputTypesExpression<UnaryLike<RuntimeReplaceable>> {
public:
    using Base = ImplicitCastInputTypesExpression<UnaryLike<RuntimeReplaceable>>;
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<RuntimeReplaceable>::PreparedChildren children; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<UnaryPositive>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child) { auto origin = capture_origin(); auto children = UnaryLike<RuntimeReplaceable>::prepare_children(access, Children{std::move(child)}); return {{std::move(origin), std::move(children)}}; }
public:
    UnaryPositive(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin), std::move(args.children)) {}
    Ptr replacement() const override { return child(); }
    bool foldable() const override { return child()->foldable(); }
    InputTypes input_types() const override { return {NativeInputType::numeric_or_interval()}; }
    std::string node_name() const override { return "UnaryPositive"; }
    std::string pretty_name() const override { return "positive"; }
    std::string sql() const override { return "(+ " + child()->sql() + ')'; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<UnaryPositive>::make(access, children.at(0)); }
};
enum class BinaryArithmeticKind { Add, Subtract, Multiply, IntegralDivide, Divide, BitwiseAnd, BitwiseOr, BitwiseXor, Remainder };
inline bool is_bitwise_arithmetic(BinaryArithmeticKind kind) {
    return kind == BinaryArithmeticKind::BitwiseAnd || kind == BinaryArithmeticKind::BitwiseOr ||
        kind == BinaryArithmeticKind::BitwiseXor;
}
class NativeBinaryArithmeticDefinition : public NativeScalarFunction {
protected:
    explicit NativeBinaryArithmeticDefinition(PlanningOwnerAccess &access) noexcept : NativeScalarFunction(access) {}
public:
    virtual BinaryArithmeticKind kind() const = 0;
    virtual EvalMode eval_mode() const = 0;
    virtual bool accepts_inputs(const Expression::Children &) const = 0;
    virtual bool null_intolerant() const = 0;
    virtual bool can_commute() const = 0;
    virtual bool can_reassociate() const = 0;
};
class BinaryArithmetic : public SupportQueryContextExpression<BinaryOperator> {
public:
    using Definition = PlanningBorrow<const NativeBinaryArithmeticDefinition>;
    virtual BinaryArithmeticKind kind() const = 0;
    EvalMode eval_mode() const { return fields_.get<0>(); }
    virtual bool fail_on_error() const { return eval_mode() != EvalMode::Legacy; }
    Definition function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<1>()); }
    CommutativeOptions commutative_options() const { return {fields_.get<2>()}; }
    virtual bool binding_matches_input() const;
    bool can_commute() const;
    PlanningBorrow<const BinaryArithmetic> with_native_definition(Definition) const;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    bool null_intolerant() const override;
    std::shared_ptr<const QueryContext> init_query_context() const override { return fail_on_error() ? origin().context() : nullptr; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ' ' + symbol() + ' ' + right()->simple_string(fields); }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    using Fields = PlanningFields<EvalMode, cppgc::Member<const NativeBinaryArithmeticDefinition>, int32_t,
        std::optional<QualifiedNative<duckdb::LogicalType>>>;
    struct PreparedBase { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; PreparedQueryContext context; Fields fields; };
    static PreparedBase prepare_base(PlanningOwnerAccess &access, Ptr left, Ptr right, EvalMode mode,
                                    Definition definition, CommutativeOptions options, bool fail) {
        auto origin = capture_origin();
        auto children = BinaryLike<Expression>::prepare_children(access, Children{std::move(left), std::move(right)});
        auto context = prepare_query_context(fail);
        return {std::move(origin), std::move(children), std::move(context), Fields(std::make_tuple(mode,
            definition ? access.member(definition) : cppgc::Member<const NativeBinaryArithmeticDefinition>{},
            options.multi_commutative_op_threshold, std::optional<QualifiedNative<duckdb::LogicalType>>{}))};
    }
    BinaryArithmetic(PlanningOwnerAccess &access, PreparedBase &&args) noexcept
        : SupportQueryContextExpression(access, std::move(args.origin), std::move(args.children), std::move(args.context)), fields_(std::move(args.fields)) {}
    virtual PlanningBorrow<const BinaryArithmetic> rebuild(Ptr, Ptr, Definition) const = 0;
    Ptr copy_with_children(Children children) const final { return rebuild(children.at(0), children.at(1), function()); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::BINARY_ARITHMETIC}; }
private:
    mutable Fields fields_;
    mutable std::once_flag analysis_type_once_;
    // A rebuilt node starts unchecked, even when it retains the same native binding.
    mutable uint64_t binding_verified_in_ = 0;
public:
    void Trace(cppgc::Visitor *v) const override { SupportQueryContextExpression::Trace(v); fields_.Trace(v); }
};
// Spark arithmetic.scala DivModLike. Runtime arithmetic and evaluation are
// supplied by the native engine, never by a C++ row evaluator.
class DivModLike : public BinaryArithmetic {
public:
    bool nullable() const override { return true; }
    virtual bool check_divide_overflow() const { return false; }
protected:
    using BinaryArithmetic::BinaryArithmetic;
};
class Divide final : public DivModLike {
private:
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Divide>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, EvalMode mode = EvalMode::Ansi, Definition definition = {}) {
        return {{prepare_base(access, std::move(left), std::move(right), mode, std::move(definition), CommutativeOptions{}, mode == EvalMode::Ansi)}};
    }
public:
    Divide(PlanningOwnerAccess &access, GCArgs &&args) noexcept : DivModLike(access, std::move(args.base)) {}
    BinaryArithmeticKind kind() const override { return BinaryArithmeticKind::Divide; }
    bool fail_on_error() const override { return eval_mode() == EvalMode::Ansi; }
    NativeInputType input_type() const override {
        return NativeInputType::one_of({NativeInputType::exact(duckdb::LogicalType::FLOAT), NativeInputType::exact(duckdb::LogicalType::DOUBLE), NativeInputType::decimal()});
    }
    bool binding_matches_input() const override {
        return BinaryArithmetic::binding_matches_input() && (function()->result_type().native_type == duckdb::LogicalType::DOUBLE ||
            (function()->result_type().native_type == duckdb::LogicalType::FLOAT &&
             children()[0]->data_type() == duckdb::LogicalType::FLOAT && children()[1]->data_type() == duckdb::LogicalType::FLOAT)) &&
            !function()->result_type().annotations;
    }
    std::string symbol() const override { return "/"; }
    std::string node_name() const override { return "Divide"; }
protected:
    PlanningBorrow<const BinaryArithmetic> rebuild(Ptr left, Ptr right, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Divide>::make(access, std::move(left), std::move(right), eval_mode(), std::move(definition));
    }
};
class Remainder final : public DivModLike {
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Remainder>;
    static Prepared prepare(PlanningOwnerAccess &access,Ptr left,Ptr right,EvalMode mode=EvalMode::Ansi,Definition definition={}) {
        return {{prepare_base(access,std::move(left),std::move(right),mode,std::move(definition),CommutativeOptions{},mode==EvalMode::Ansi)}};
    }
public:
    inline static const TreeNodeTag<std::string> FUNC_ALIAS{"functionAliasName"};
    Remainder(PlanningOwnerAccess &access,GCArgs &&args) noexcept : DivModLike(access,std::move(args.base)) {}
    BinaryArithmeticKind kind() const override { return BinaryArithmeticKind::Remainder; }
    NativeInputType input_type() const override { return NativeInputType::numeric(); }
    bool fail_on_error() const override { return eval_mode()==EvalMode::Ansi; }
    std::string symbol() const override { return "%"; }
    std::string node_name() const override { return "Remainder"; }
    std::string pretty_name() const override { return get_tag_value(FUNC_ALIAS).value_or("remainder"); }
    std::string sql() const override {
        const auto alias=get_tag_value(FUNC_ALIAS).value_or(sql_operator());
        return alias==sql_operator()?BinaryOperator::sql():alias+"("+left()->sql()+", "+right()->sql()+")";
    }
protected:
    PlanningBorrow<const BinaryArithmetic> rebuild(Ptr left,Ptr right,Definition definition) const override {
        auto access=execution::CurrentAccess::get();return NodeFactory<Remainder>::make(access,std::move(left),std::move(right),eval_mode(),std::move(definition));
    }
};
class IntegralDivide final : public DivModLike {
private:
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<IntegralDivide>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, EvalMode mode = EvalMode::Ansi, Definition definition = {}) {
        return {{prepare_base(access, std::move(left), std::move(right), mode, std::move(definition), CommutativeOptions{}, mode != EvalMode::Legacy)}};
    }
public:
    IntegralDivide(PlanningOwnerAccess &access, GCArgs &&args) noexcept : DivModLike(access, std::move(args.base)) {}
    BinaryArithmeticKind kind() const override { return BinaryArithmeticKind::IntegralDivide; }
    NativeInputType input_type() const override {
        return NativeInputType::one_of({NativeInputType::exact(duckdb::LogicalType::BIGINT),
            NativeInputType::decimal(), NativeInputType::exact(duckdb::LogicalType::INTERVAL)});
    }
    // Source exposes Long even before input coercion. This is a fixed native
    // result contract, not a duplicate decimal precision/scale calculation.
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BIGINT; }
    bool binding_matches_input() const override {
        return BinaryArithmetic::binding_matches_input() && function()->result_type().native_type == duckdb::LogicalType::BIGINT &&
            !function()->result_type().annotations;
    }
    bool check_divide_overflow() const override {
        return left()->data_type() == duckdb::LogicalType::BIGINT && fail_on_error();
    }
    std::string symbol() const override { return "/"; }
    std::string sql_operator() const override { return "div"; }
    std::string node_name() const override { return "IntegralDivide"; }
protected:
    PlanningBorrow<const BinaryArithmetic> rebuild(Ptr left, Ptr right, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<IntegralDivide>::make(access, std::move(left), std::move(right), eval_mode(), std::move(definition));
    }
};
class Add final : public BinaryArithmetic, public CommutativeExpression {
private:
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Add>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, EvalMode mode = EvalMode::Ansi, Definition definition = {}, CommutativeOptions options = {}) {
        return {{prepare_base(access, std::move(left), std::move(right), mode, std::move(definition), options, mode != EvalMode::Legacy)}};
    }
public:
    Add(PlanningOwnerAccess &access, GCArgs &&args) noexcept : BinaryArithmetic(access, std::move(args.base)) {}
    BinaryArithmeticKind kind() const override { return BinaryArithmeticKind::Add; }
    NativeInputType input_type() const override { return NativeInputType::numeric_or_interval(); }
    std::string symbol() const override { return "+"; }
    std::string node_name() const override { return "Add"; }
protected:
    PlanningBorrow<const BinaryArithmetic> rebuild(Ptr left, Ptr right, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Add>::make(access, std::move(left), std::move(right), eval_mode(), std::move(definition), commutative_options());
    }
    Ptr compute_canonicalized() const override;
};
class Subtract final : public BinaryArithmetic {
private:
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Subtract>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, EvalMode mode = EvalMode::Ansi, Definition definition = {}, CommutativeOptions options = {}) {
        return {{prepare_base(access, std::move(left), std::move(right), mode, std::move(definition), options, mode != EvalMode::Legacy)}};
    }
public:
    Subtract(PlanningOwnerAccess &access, GCArgs &&args) noexcept : BinaryArithmetic(access, std::move(args.base)) {}
    BinaryArithmeticKind kind() const override { return BinaryArithmeticKind::Subtract; }
    NativeInputType input_type() const override { return NativeInputType::numeric_or_interval(); }
    std::string symbol() const override { return "-"; }
    std::string node_name() const override { return "Subtract"; }
protected:
    PlanningBorrow<const BinaryArithmetic> rebuild(Ptr left, Ptr right, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Subtract>::make(access, std::move(left), std::move(right), eval_mode(), std::move(definition), commutative_options());
    }
};
class Multiply final : public BinaryArithmetic, public CommutativeExpression {
private:
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Multiply>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, EvalMode mode = EvalMode::Ansi, Definition definition = {}, CommutativeOptions options = {}) {
        return {{prepare_base(access, std::move(left), std::move(right), mode, std::move(definition), options, mode != EvalMode::Legacy)}};
    }
public:
    Multiply(PlanningOwnerAccess &access, GCArgs &&args) noexcept : BinaryArithmetic(access, std::move(args.base)) {}
    BinaryArithmeticKind kind() const override { return BinaryArithmeticKind::Multiply; }
    NativeInputType input_type() const override { return NativeInputType::numeric(); }
    std::string symbol() const override { return "*"; }
    std::string node_name() const override { return "Multiply"; }
protected:
    PlanningBorrow<const BinaryArithmetic> rebuild(Ptr left, Ptr right, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Multiply>::make(access, std::move(left), std::move(right), eval_mode(), std::move(definition), commutative_options());
    }
    Ptr compute_canonicalized() const override;
};
// TryEval.scala's three arithmetic wrappers share a replacement child, while
// their original left/right parameters remain available for SQL and copying.
// Native binding belongs to the replacement, not these display parameters.
class TryArithmeticExpression : public InheritAnalysisRules {
public:
    Ptr left() const { auto access=execution::CurrentAccess::get();return access.local(fields_.get<0>()); }
    Ptr right() const { auto access=execution::CurrentAccess::get();return access.local(fields_.get<1>()); }
    Children parameters() const override { return {left(),right()}; }
    std::string code_arguments() const override { return left()->as_code()+","+right()->as_code()+","+replacement()->as_code(); }
    JsonFields json_fields() const override { return {{"left",left()->to_json()},{"right",right()->to_json()},{"replacement",replacement()->to_json()}}; }
    void Trace(cppgc::Visitor *v) const override { InheritAnalysisRules::Trace(v);fields_.Trace(v); }
protected:
    using Fields=PlanningFields<cppgc::Member<const Expression>,cppgc::Member<const Expression>>;
    struct PreparedBase { PreparedOrigin origin; PreparedChildren children; Fields fields; };
    static PreparedBase prepare_base(PlanningOwnerAccess &,BinaryArithmeticKind,Ptr left,Ptr right,Ptr replacement);
    TryArithmeticExpression(PlanningOwnerAccess &access,PreparedBase &&args) noexcept
        : InheritAnalysisRules(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    bool same_parameters(const Expression &other) const override {
        const auto &value=static_cast<const TryArithmeticExpression &>(other);
        return left()->fast_equals(*value.left()) && right()->fast_equals(*value.right());
    }
    size_t parameter_hash() const override { return left()->hash_code()^(right()->hash_code()<<1); }
    virtual Ptr rebuild(Ptr replacement) const=0;
    Ptr copy_with_children(Children children) const final {
        if(children.size()!=1)throw std::invalid_argument("TRY arithmetic wrapper replacement arity");
        return rebuild(children[0]);
    }
private:
    const Fields fields_;
};
class TryAdd final : public TryArithmeticExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<TryAdd>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr left,Ptr right,Ptr replacement={}) {
        return {prepare_base(access,BinaryArithmeticKind::Add,std::move(left),std::move(right),std::move(replacement))};
    }
public:
    TryAdd(PlanningOwnerAccess &access,GCArgs &&args) noexcept : TryArithmeticExpression(access,std::move(args.base)) {}
    std::string node_name() const override { return "TryAdd"; }
    std::string pretty_name() const override { return "try_add"; }
protected:
    Ptr rebuild(Ptr replacement) const override {
        auto access=execution::CurrentAccess::get();return NodeFactory<TryAdd>::make(access,left(),right(),std::move(replacement));
    }
};
class TrySubtract final : public TryArithmeticExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<TrySubtract>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr left,Ptr right,Ptr replacement={}) {
        return {prepare_base(access,BinaryArithmeticKind::Subtract,std::move(left),std::move(right),std::move(replacement))};
    }
public:
    TrySubtract(PlanningOwnerAccess &access,GCArgs &&args) noexcept : TryArithmeticExpression(access,std::move(args.base)) {}
    std::string node_name() const override { return "TrySubtract"; }
    std::string pretty_name() const override { return "try_subtract"; }
protected:
    Ptr rebuild(Ptr replacement) const override {
        auto access=execution::CurrentAccess::get();return NodeFactory<TrySubtract>::make(access,left(),right(),std::move(replacement));
    }
};
class TryMultiply final : public TryArithmeticExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<TryMultiply>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr left,Ptr right,Ptr replacement={}) {
        return {prepare_base(access,BinaryArithmeticKind::Multiply,std::move(left),std::move(right),std::move(replacement))};
    }
public:
    TryMultiply(PlanningOwnerAccess &access,GCArgs &&args) noexcept : TryArithmeticExpression(access,std::move(args.base)) {}
    std::string node_name() const override { return "TryMultiply"; }
    std::string pretty_name() const override { return "try_multiply"; }
protected:
    Ptr rebuild(Ptr replacement) const override {
        auto access=execution::CurrentAccess::get();return NodeFactory<TryMultiply>::make(access,left(),right(),std::move(replacement));
    }
};
// Actual bound ANSI BIGINT attribute +/- BIGINT literal shape. No algebraic rewrite.
bool is_bound_bigint_column_offset(const Expression &);
} // namespace lemo::catalyst
