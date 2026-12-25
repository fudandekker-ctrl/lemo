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
#include "lemo/catalyst/expressions/predicates.hpp"
#include "lemo/catalyst/expressions/default_string_producing_expression.hpp"
#include "lemo/catalyst/expressions/runtime_replaceable.hpp"

namespace lemo::catalyst {
// Native counterpart of Base64's fixed StaticInvoke(Base64.encode). This is
// one intrinsic, not a JVM invocation or an arbitrary user callable.
class Base64Encode final : public InputTypesExpression<UnaryExpression>, public DefaultStringProducingExpression {
    using Shape = InputTypesExpression<UnaryExpression>;
    using Fields = PlanningFields<bool>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<Base64Encode>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, bool chunk) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {std::move(origin), std::move(children), Fields(std::make_tuple(chunk))};
    }
public:
    Base64Encode(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    bool chunk_base64() const { return fields_.get<0>(); }
    InputTypes input_types() const override { return {NativeInputType::exact(duckdb::LogicalType::BLOB)}; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::VARCHAR; }
    bool null_intolerant() const override { return true; }
    std::string node_name() const override { return "Base64Encode"; }
    std::string pretty_name() const override { return "base64"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code() + (chunk_base64() ? ",true" : ",false"); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()}, {"chunkBase64",chunk_base64()?"true":"false"}}; }
    void Trace(cppgc::Visitor *v) const override { Shape::Trace(v); fields_.Trace(v); }
protected:
    bool same_parameters(const Expression &other) const override { return chunk_base64()==static_cast<const Base64Encode &>(other).chunk_base64(); }
    size_t parameter_hash() const override { return std::hash<bool>{}(chunk_base64()); }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        if(children.size()!=1)throw std::invalid_argument("Base64Encode arity");
        return NodeFactory<Base64Encode>::make(access, children[0], chunk_base64());
    }
private:
    const Fields fields_;
};
class Base64 final : public ImplicitCastInputTypesExpression<UnaryLike<RuntimeReplaceable>>, public DefaultStringProducingExpression {
    using Shape = ImplicitCastInputTypesExpression<UnaryLike<RuntimeReplaceable>>;
    using Fields = PlanningFields<cppgc::Member<const Base64Encode>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<RuntimeReplaceable>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<Base64>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr child, std::optional<bool> chunk = {});
public:
    Base64(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr replacement() const override { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    bool chunk_base64() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>())->chunk_base64(); }
    InputTypes input_types() const override { return {NativeInputType::exact(duckdb::LogicalType::BLOB)}; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::VARCHAR; }
    bool foldable() const override { return child()->foldable(); }
    std::string node_name() const override { return "Base64"; }
    std::string pretty_name() const override { return "base64"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code() + (chunk_base64() ? ",true" : ",false"); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()}, {"chunkBase64",chunk_base64()?"true":"false"}}; }
    void Trace(cppgc::Visitor *v) const override { Shape::Trace(v); fields_.Trace(v); }
protected:
    bool same_parameters(const Expression &other) const override { return chunk_base64()==static_cast<const Base64 &>(other).chunk_base64(); }
    size_t parameter_hash() const override { return std::hash<bool>{}(chunk_base64()); }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        if(children.size()!=1)throw std::invalid_argument("Base64 arity");
        return NodeFactory<Base64>::make(access, children[0], chunk_base64());
    }
private:
    const Fields fields_;
};
class FindInSet final : public ImplicitCastInputTypesExpression<BinaryExpression> {
    using Shape = ImplicitCastInputTypesExpression<BinaryExpression>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<FindInSet>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr word, Ptr set) {
        auto origin = capture_origin();
        auto children = BinaryLike<Expression>::prepare_children(access, Children{std::move(word), std::move(set)});
        return {std::move(origin), std::move(children)};
    }
public:
    FindInSet(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override { return {NativeInputType::string(), NativeInputType::string()}; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    bool null_intolerant() const override { return true; }
    std::string node_name() const override { return "FindInSet"; }
    std::string pretty_name() const override { return "find_in_set"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + "," + right()->as_code(); }
    JsonFields json_fields() const override { return {{"left",left()->to_json()}, {"right",right()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        if(children.size()!=2)throw std::invalid_argument("FindInSet arity");
        return NodeFactory<FindInSet>::make(access, children[0], children[1]);
    }
};
// Planning part of String2StringExpression. convert/eval/codegen are supplied
// by the native backend, never by a C++ SQL value implementation.
template<class ExpressionBase> class String2StringExpression : public ImplicitCastInputTypesExpression<ExpressionBase> {
public:
    duckdb::LogicalType data_type() const override { return this->child()->data_type(); }
    ExpectsInputTypes::InputTypes input_types() const override { return {NativeInputType::string()}; }
protected:
    String2StringExpression(PlanningOwnerAccess &access, typename ExpressionBase::PreparedOrigin &&origin,
        typename ExpressionBase::PreparedChildren &&children) noexcept
        : ImplicitCastInputTypesExpression<ExpressionBase>(access, std::move(origin), std::move(children)) {}
};
class Empty2Null final : public String2StringExpression<UnaryExpression> {
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Empty2Null>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {{std::move(origin), std::move(children)}};
    }
public:
    Empty2Null(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : String2StringExpression<UnaryExpression>(access, std::move(args.origin), std::move(args.children)) {}
    bool nullable() const override { return true; }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    std::string node_name() const override { return "Empty2Null"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        if (children.size() != 1) throw std::invalid_argument("Empty2Null arity");
        return NodeFactory<Empty2Null>::make(access, children[0]);
    }
};
// Spark Substring keeps three children. Native ingress supplies BIGINT counts
// and DuckDB's omitted-length value; local computation stays in the backend.
class Substring final : public ImplicitCastInputTypesExpression<TernaryExpression> {
    using Base = ImplicitCastInputTypesExpression<TernaryExpression>;
    using Fields = PlanningFields<cppgc::Member<const NativeScalarFunction>>;
    struct GCArgs { PreparedOrigin origin; TernaryLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<Substring>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr str, Ptr pos, Ptr len,
            PlanningBorrow<const NativeScalarFunction> function = {}) {
        auto origin=capture_origin();
        auto children=TernaryLike<Expression>::prepare_children(access,{str,pos,len});
        return {std::move(origin),std::move(children),Fields(std::make_tuple(access.member(function)))};
    }
public:
    Substring(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    PlanningBorrow<const NativeScalarFunction> function() const { auto access=execution::CurrentAccess::get();return access.local(fields_.get<0>()); }
    bool binding_matches_input() const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override { return first()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return first()->type_annotations(); }
    bool null_intolerant() const override {
        return binding_matches_input() && function()->propagates_null_arguments();
    }
    bool deterministic() const override { return binding_matches_input() && function()->deterministic() && Expression::deterministic(); }
    bool foldable() const override {
        return deterministic() && function()->allows_constant_folding() &&
            TernaryExpression::foldable();
    }
    bool throwable() const override { return !binding_matches_input() || function()->throwable() || Expression::throwable(); }
    std::string node_name() const override { return "Substring"; }
    std::string pretty_name() const override { return "substring"; }
    std::string arg_string(int32_t fields) const override { return first()->simple_string(fields)+", "+second()->simple_string(fields)+", "+third()->simple_string(fields); }
    std::string code_arguments() const override { return first()->as_code()+","+second()->as_code()+","+third()->as_code(); }
    JsonFields json_fields() const override { return {{"str",first()->to_json()},{"pos",second()->to_json()},{"len",third()->to_json()}}; }
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v);fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children children) const override {
        if(children.size()!=3)throw std::invalid_argument("Substring arity");
        auto access=execution::CurrentAccess::get();return NodeFactory<Substring>::make(access,children[0],children[1],children[2],function());
    }
    bool same_parameters(const Expression &other) const override {
        const auto &node=static_cast<const Substring &>(other);
        return bool(function())==bool(node.function()) && (!function() || function()->equals(*node.function()));
    }
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
private:
    const Fields fields_;
};
// Spark StringRepeat shape; the qualified native provider owns BIGINT counts,
// capacity errors and NULL handling. No string computation lives in this node.
class StringRepeat final : public ImplicitCastInputTypesExpression<BinaryExpression> {
    using Base = ImplicitCastInputTypesExpression<BinaryExpression>;
    using Fields = PlanningFields<cppgc::Member<const NativeScalarFunction>>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<StringRepeat>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr str, Ptr times,
            PlanningBorrow<const NativeScalarFunction> function = {}) {
        auto origin=capture_origin();
        auto children=BinaryLike<Expression>::prepare_children(access,{str,times});
        return {std::move(origin),std::move(children),Fields(std::make_tuple(access.member(function)))};
    }
public:
    StringRepeat(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    PlanningBorrow<const NativeScalarFunction> function() const { auto access=execution::CurrentAccess::get();return access.local(fields_.get<0>()); }
    bool binding_matches_input() const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override { return left()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return left()->type_annotations(); }
    bool null_intolerant() const override {
        return binding_matches_input() && function()->propagates_null_arguments();
    }
    bool deterministic() const override { return binding_matches_input() && function()->deterministic() && Expression::deterministic(); }
    bool foldable() const override {
        return deterministic() && function()->allows_constant_folding() &&
            BinaryExpression::foldable();
    }
    bool throwable() const override { return !binding_matches_input() || function()->throwable() || Expression::throwable(); }
    std::string node_name() const override { return "StringRepeat"; }
    std::string pretty_name() const override { return "repeat"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields)+", "+right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code()+","+right()->as_code(); }
    JsonFields json_fields() const override { return {{"str",left()->to_json()},{"times",right()->to_json()}}; }
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v);fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children children) const override {
        if(children.size()!=2)throw std::invalid_argument("StringRepeat arity");
        auto access=execution::CurrentAccess::get();return NodeFactory<StringRepeat>::make(access,children[0],children[1],function());
    }
    bool same_parameters(const Expression &other) const override {
        const auto &node=static_cast<const StringRepeat &>(other);
        return bool(function())==bool(node.function()) && (!function() || function()->equals(*node.function()));
    }
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
private:
    const Fields fields_;
};
// Spark StringInstr shape; the native definition retains its BIGINT result.
// PG strpos has a separate, explicitly bound INTEGER alias boundary.
class StringInstr final : public ImplicitCastInputTypesExpression<BinaryExpression> {
    using Base = ImplicitCastInputTypesExpression<BinaryExpression>;
    using Fields = PlanningFields<cppgc::Member<const NativeScalarFunction>>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<StringInstr>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr str, Ptr substr,
            PlanningBorrow<const NativeScalarFunction> function = {}) {
        auto origin=capture_origin();
        auto children=BinaryLike<Expression>::prepare_children(access,{str,substr});
        return {std::move(origin),std::move(children),Fields(std::make_tuple(access.member(function)))};
    }
public:
    StringInstr(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    PlanningBorrow<const NativeScalarFunction> function() const { auto access=execution::CurrentAccess::get();return access.local(fields_.get<0>()); }
    bool binding_matches_input() const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override { return function()?function()->result_type().native_type:duckdb::LogicalType::INTEGER; }
    TypeAnnotationsPtr type_annotations() const override { return function()?function()->result_type().annotations:TypeAnnotationsPtr{}; }
    bool null_intolerant() const override {
        return binding_matches_input() && function()->propagates_null_arguments();
    }
    bool deterministic() const override { return binding_matches_input() && function()->deterministic() && Expression::deterministic(); }
    bool foldable() const override {
        return deterministic() && function()->allows_constant_folding() &&
            BinaryExpression::foldable();
    }
    bool throwable() const override { return !binding_matches_input() || function()->throwable() || Expression::throwable(); }
    std::string node_name() const override { return "StringInstr"; }
    std::string pretty_name() const override { return "instr"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields)+", "+right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code()+","+right()->as_code(); }
    JsonFields json_fields() const override { return {{"str",left()->to_json()},{"substr",right()->to_json()}}; }
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v);fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children children) const override {
        if(children.size()!=2)throw std::invalid_argument("StringInstr arity");
        auto access=execution::CurrentAccess::get();return NodeFactory<StringInstr>::make(access,children[0],children[1],function());
    }
    bool same_parameters(const Expression &other) const override {
        const auto &node=static_cast<const StringInstr &>(other);
        return bool(function())==bool(node.function()) && (!function() || function()->equals(*node.function()));
    }
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
private:
    const Fields fields_;
};
// Spark StringReplace keeps all three arguments; native computation and NULL
// pruning remain in the authenticated DuckDB text replacement provider.
class StringReplace final : public ImplicitCastInputTypesExpression<TernaryExpression> {
    using Base = ImplicitCastInputTypesExpression<TernaryExpression>;
    using Fields = PlanningFields<cppgc::Member<const NativeScalarFunction>>;
    struct GCArgs { PreparedOrigin origin; TernaryLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<StringReplace>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr src, Ptr search);
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr src, Ptr search, Ptr replacement,
            PlanningBorrow<const NativeScalarFunction> function = {}) {
        auto origin=capture_origin();
        auto children=TernaryLike<Expression>::prepare_children(access,{src,search,replacement});
        return {std::move(origin),std::move(children),Fields(std::make_tuple(access.member(function)))};
    }
public:
    StringReplace(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    PlanningBorrow<const NativeScalarFunction> function() const { auto access=execution::CurrentAccess::get();return access.local(fields_.get<0>()); }
    bool binding_matches_input() const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override { return first()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return first()->type_annotations(); }
    bool null_intolerant() const override {
        return binding_matches_input() && function()->propagates_null_arguments();
    }
    bool deterministic() const override { return binding_matches_input() && function()->deterministic() && Expression::deterministic(); }
    bool foldable() const override {
        return deterministic() && function()->allows_constant_folding() &&
            TernaryExpression::foldable();
    }
    bool throwable() const override { return !binding_matches_input() || function()->throwable() || Expression::throwable(); }
    std::string node_name() const override { return "StringReplace"; }
    std::string pretty_name() const override { return "replace"; }
    std::string arg_string(int32_t fields) const override { return first()->simple_string(fields)+", "+second()->simple_string(fields)+", "+third()->simple_string(fields); }
    std::string code_arguments() const override { return first()->as_code()+","+second()->as_code()+","+third()->as_code(); }
    JsonFields json_fields() const override { return {{"srcExpr",first()->to_json()},{"searchExpr",second()->to_json()},{"replaceExpr",third()->to_json()}}; }
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v);fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children children) const override {
        if(children.size()!=3)throw std::invalid_argument("StringReplace arity");
        auto access=execution::CurrentAccess::get();return NodeFactory<StringReplace>::make(access,children[0],children[1],children[2],function());
    }
    bool same_parameters(const Expression &other) const override {
        const auto &node=static_cast<const StringReplace &>(other);
        return bool(function())==bool(node.function()) && (!function() || function()->equals(*node.function()));
    }
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
private:
    const Fields fields_;
};
// Spark StringTrim retains the source followed by an optional trim expression.
// The qualified native overload distinguishes omitted characters from NULL.
class StringTrim final : public ImplicitCastInputTypesExpression<Expression> {
    using Base = ImplicitCastInputTypesExpression<Expression>;
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>,cppgc::Member<const NativeScalarFunction>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<StringTrim>;
    static GCArgs prepare(PlanningOwnerAccess &, Children, PlanningBorrow<const NativeScalarFunction> = {});
public:
    StringTrim(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access,std::move(args.origin)),fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    Ptr src_str() const { return children()[0]; }
    std::optional<Ptr> trim_str() const { return children().size()==2?std::optional<Ptr>(children()[1]):std::nullopt; }
    std::string direction() const { return "BOTH"; }
    PlanningBorrow<const NativeScalarFunction> function() const { auto access=execution::CurrentAccess::get();return access.local(fields_.get<1>()); }
    bool binding_matches_input() const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override { return src_str()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return src_str()->type_annotations(); }
    bool nullable() const override { return std::any_of(children().begin(),children().end(),[](const auto &child){return child->nullable();}); }
    bool null_intolerant() const override {
        return binding_matches_input() && function()->propagates_null_arguments();
    }
    bool deterministic() const override { return binding_matches_input() && function()->deterministic() && Expression::deterministic(); }
    bool foldable() const override {
        return deterministic() && function()->allows_constant_folding() &&
            std::all_of(children().begin(), children().end(), [](const auto &child) { return child->foldable(); });
    }
    bool throwable() const override { return !binding_matches_input() || function()->throwable() || Expression::throwable(); }
    std::string node_name() const override { return "StringTrim"; }
    std::string pretty_name() const override { return "trim"; }
    std::string sql() const override { const auto trim=trim_str();return trim?"TRIM(BOTH "+(*trim)->sql()+" FROM "+src_str()->sql()+")":Expression::sql(); }
    std::string arg_string(int32_t fields) const override { const auto trim=trim_str();return src_str()->simple_string(fields)+(trim?", "+(*trim)->simple_string(fields):""); }
    std::string code_arguments() const override { const auto trim=trim_str();return src_str()->as_code()+(trim?","+(*trim)->as_code():""); }
    JsonFields json_fields() const override { const auto trim=trim_str();return {{"srcStr",src_str()->to_json()},{"trimStr",trim?(*trim)->to_json():"null"}}; }
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v);fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children children) const override {
        if(children.size()!=this->children().size())throw std::invalid_argument("StringTrim child arity");
        auto access=execution::CurrentAccess::get();return NodeFactory<StringTrim>::make(access,std::move(children),function());
    }
    bool same_parameters(const Expression &other) const override {
        const auto &node=static_cast<const StringTrim &>(other);
        return bool(function())==bool(node.function()) && (!function() || function()->equals(*node.function()));
    }
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
private:
    const Fields fields_;
};
// Spark StringTrimLeft retains optional characters and the LEADING direction.
class StringTrimLeft final : public ImplicitCastInputTypesExpression<Expression> {
    using Base = ImplicitCastInputTypesExpression<Expression>;
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>,cppgc::Member<const NativeScalarFunction>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<StringTrimLeft>;
    static GCArgs prepare(PlanningOwnerAccess &, Children, PlanningBorrow<const NativeScalarFunction> = {});
public:
    StringTrimLeft(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access,std::move(args.origin)),fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    Ptr src_str() const { return children()[0]; }
    std::optional<Ptr> trim_str() const { return children().size()==2?std::optional<Ptr>(children()[1]):std::nullopt; }
    std::string direction() const { return "LEADING"; }
    PlanningBorrow<const NativeScalarFunction> function() const { auto access=execution::CurrentAccess::get();return access.local(fields_.get<1>()); }
    bool binding_matches_input() const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override { return src_str()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return src_str()->type_annotations(); }
    bool nullable() const override { return std::any_of(children().begin(),children().end(),[](const auto &child){return child->nullable();}); }
    bool null_intolerant() const override {
        return binding_matches_input() && function()->propagates_null_arguments();
    }
    bool deterministic() const override { return binding_matches_input() && function()->deterministic() && Expression::deterministic(); }
    bool foldable() const override {
        return deterministic() && function()->allows_constant_folding() &&
            std::all_of(children().begin(), children().end(), [](const auto &child) { return child->foldable(); });
    }
    bool throwable() const override { return !binding_matches_input() || function()->throwable() || Expression::throwable(); }
    std::string node_name() const override { return "StringTrimLeft"; }
    std::string pretty_name() const override { return "ltrim"; }
    std::string sql() const override { const auto trim=trim_str();return trim?"TRIM(LEADING "+(*trim)->sql()+" FROM "+src_str()->sql()+")":Expression::sql(); }
    std::string arg_string(int32_t fields) const override { const auto trim=trim_str();return src_str()->simple_string(fields)+(trim?", "+(*trim)->simple_string(fields):""); }
    std::string code_arguments() const override { const auto trim=trim_str();return src_str()->as_code()+(trim?","+(*trim)->as_code():""); }
    JsonFields json_fields() const override { const auto trim=trim_str();return {{"srcStr",src_str()->to_json()},{"trimStr",trim?(*trim)->to_json():"null"}}; }
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v);fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children children) const override {
        if(children.size()!=this->children().size())throw std::invalid_argument("StringTrimLeft child arity");
        auto access=execution::CurrentAccess::get();return NodeFactory<StringTrimLeft>::make(access,std::move(children),function());
    }
    bool same_parameters(const Expression &other) const override {
        const auto &node=static_cast<const StringTrimLeft &>(other);
        return bool(function())==bool(node.function()) && (!function() || function()->equals(*node.function()));
    }
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
private:
    const Fields fields_;
};
// Spark StringTrimRight retains optional characters and the TRAILING direction.
class StringTrimRight final : public ImplicitCastInputTypesExpression<Expression> {
    using Base = ImplicitCastInputTypesExpression<Expression>;
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>,cppgc::Member<const NativeScalarFunction>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<StringTrimRight>;
    static GCArgs prepare(PlanningOwnerAccess &, Children, PlanningBorrow<const NativeScalarFunction> = {});
public:
    StringTrimRight(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access,std::move(args.origin)),fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    Ptr src_str() const { return children()[0]; }
    std::optional<Ptr> trim_str() const { return children().size()==2?std::optional<Ptr>(children()[1]):std::nullopt; }
    std::string direction() const { return "TRAILING"; }
    PlanningBorrow<const NativeScalarFunction> function() const { auto access=execution::CurrentAccess::get();return access.local(fields_.get<1>()); }
    bool binding_matches_input() const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override { return src_str()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return src_str()->type_annotations(); }
    bool nullable() const override { return std::any_of(children().begin(),children().end(),[](const auto &child){return child->nullable();}); }
    bool null_intolerant() const override {
        return binding_matches_input() && function()->propagates_null_arguments();
    }
    bool deterministic() const override { return binding_matches_input() && function()->deterministic() && Expression::deterministic(); }
    bool foldable() const override {
        return deterministic() && function()->allows_constant_folding() &&
            std::all_of(children().begin(), children().end(), [](const auto &child) { return child->foldable(); });
    }
    bool throwable() const override { return !binding_matches_input() || function()->throwable() || Expression::throwable(); }
    std::string node_name() const override { return "StringTrimRight"; }
    std::string pretty_name() const override { return "rtrim"; }
    std::string sql() const override { const auto trim=trim_str();return trim?"TRIM(TRAILING "+(*trim)->sql()+" FROM "+src_str()->sql()+")":Expression::sql(); }
    std::string arg_string(int32_t fields) const override { const auto trim=trim_str();return src_str()->simple_string(fields)+(trim?", "+(*trim)->simple_string(fields):""); }
    std::string code_arguments() const override { const auto trim=trim_str();return src_str()->as_code()+(trim?","+(*trim)->as_code():""); }
    JsonFields json_fields() const override { const auto trim=trim_str();return {{"srcStr",src_str()->to_json()},{"trimStr",trim?(*trim)->to_json():"null"}}; }
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v);fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children children) const override {
        if(children.size()!=this->children().size())throw std::invalid_argument("StringTrimRight child arity");
        auto access=execution::CurrentAccess::get();return NodeFactory<StringTrimRight>::make(access,std::move(children),function());
    }
    bool same_parameters(const Expression &other) const override {
        const auto &node=static_cast<const StringTrimRight &>(other);
        return bool(function())==bool(node.function()) && (!function() || function()->equals(*node.function()));
    }
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
private:
    const Fields fields_;
};
// Spark StringLPad keeps explicit string, INTEGER length and padding children.
class StringLPad final : public ImplicitCastInputTypesExpression<TernaryExpression> {
    using Base = ImplicitCastInputTypesExpression<TernaryExpression>;
    using Fields = PlanningFields<cppgc::Member<const NativeScalarFunction>>;
    struct GCArgs { PreparedOrigin origin; TernaryLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<StringLPad>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr str, Ptr len, Ptr pad,
            PlanningBorrow<const NativeScalarFunction> function = {}) {
        auto origin=capture_origin();
        auto children=TernaryLike<Expression>::prepare_children(access,{str,len,pad});
        return {std::move(origin),std::move(children),Fields(std::make_tuple(access.member(function)))};
    }
public:
    StringLPad(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    PlanningBorrow<const NativeScalarFunction> function() const { auto access=execution::CurrentAccess::get();return access.local(fields_.get<0>()); }
    bool binding_matches_input() const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override { return first()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return first()->type_annotations(); }
    bool null_intolerant() const override {
        return binding_matches_input() && function()->propagates_null_arguments();
    }
    bool deterministic() const override { return binding_matches_input() && function()->deterministic() && Expression::deterministic(); }
    bool foldable() const override {
        return deterministic() && function()->allows_constant_folding() &&
            TernaryExpression::foldable();
    }
    bool throwable() const override { return !binding_matches_input() || function()->throwable() || Expression::throwable(); }
    std::string node_name() const override { return "StringLPad"; }
    std::string pretty_name() const override { return "lpad"; }
    std::string arg_string(int32_t fields) const override { return first()->simple_string(fields)+", "+second()->simple_string(fields)+", "+third()->simple_string(fields); }
    std::string code_arguments() const override { return first()->as_code()+","+second()->as_code()+","+third()->as_code(); }
    JsonFields json_fields() const override { return {{"str",first()->to_json()},{"len",second()->to_json()},{"pad",third()->to_json()}}; }
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v);fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children children) const override {
        if(children.size()!=3)throw std::invalid_argument("StringLPad arity");
        auto access=execution::CurrentAccess::get();return NodeFactory<StringLPad>::make(access,children[0],children[1],children[2],function());
    }
    bool same_parameters(const Expression &other) const override {
        const auto &node=static_cast<const StringLPad &>(other);
        return bool(function())==bool(node.function()) && (!function() || function()->equals(*node.function()));
    }
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
private:
    const Fields fields_;
};
// Spark StringRPad also permits omitted padding, represented by a space child.
class StringRPad final : public ImplicitCastInputTypesExpression<TernaryExpression> {
    using Base = ImplicitCastInputTypesExpression<TernaryExpression>;
    using Fields = PlanningFields<cppgc::Member<const NativeScalarFunction>>;
    struct GCArgs { PreparedOrigin origin; TernaryLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<StringRPad>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr str, Ptr len);
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr str, Ptr len, Ptr pad,
            PlanningBorrow<const NativeScalarFunction> function = {}) {
        auto origin=capture_origin();
        auto children=TernaryLike<Expression>::prepare_children(access,{str,len,pad});
        return {std::move(origin),std::move(children),Fields(std::make_tuple(access.member(function)))};
    }
public:
    StringRPad(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    PlanningBorrow<const NativeScalarFunction> function() const { auto access=execution::CurrentAccess::get();return access.local(fields_.get<0>()); }
    bool binding_matches_input() const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override { return first()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return first()->type_annotations(); }
    bool null_intolerant() const override {
        return binding_matches_input() && function()->propagates_null_arguments();
    }
    bool deterministic() const override { return binding_matches_input() && function()->deterministic() && Expression::deterministic(); }
    bool foldable() const override {
        return deterministic() && function()->allows_constant_folding() &&
            TernaryExpression::foldable();
    }
    bool throwable() const override { return !binding_matches_input() || function()->throwable() || Expression::throwable(); }
    std::string node_name() const override { return "StringRPad"; }
    std::string pretty_name() const override { return "rpad"; }
    std::string arg_string(int32_t fields) const override { return first()->simple_string(fields)+", "+second()->simple_string(fields)+", "+third()->simple_string(fields); }
    std::string code_arguments() const override { return first()->as_code()+","+second()->as_code()+","+third()->as_code(); }
    JsonFields json_fields() const override { return {{"str",first()->to_json()},{"len",second()->to_json()},{"pad",third()->to_json()}}; }
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v);fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children children) const override {
        if(children.size()!=3)throw std::invalid_argument("StringRPad arity");
        auto access=execution::CurrentAccess::get();return NodeFactory<StringRPad>::make(access,children[0],children[1],children[2],function());
    }
    bool same_parameters(const Expression &other) const override {
        const auto &node=static_cast<const StringRPad &>(other);
        return bool(function())==bool(node.function()) && (!function() || function()->equals(*node.function()));
    }
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
private:
    const Fields fields_;
};
// Spark ConcatWs keeps separator first and all value expressions in call order.
class ConcatWs final : public ImplicitCastInputTypesExpression<Expression> {
    using Base = ImplicitCastInputTypesExpression<Expression>;
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>,cppgc::Member<const NativeScalarFunction>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<ConcatWs>;
    static GCArgs prepare(PlanningOwnerAccess &, Children, PlanningBorrow<const NativeScalarFunction> = {});
public:
    ConcatWs(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access,std::move(args.origin)),fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    PlanningBorrow<const NativeScalarFunction> function() const { auto access=execution::CurrentAccess::get();return access.local(fields_.get<1>()); }
    bool binding_matches_input() const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override { return children()[0]->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return children()[0]->type_annotations(); }
    bool nullable() const override { return children()[0]->nullable(); }
    bool null_intolerant() const override {
        return binding_matches_input() && function()->propagates_null_arguments();
    }
    bool deterministic() const override { return binding_matches_input() && function()->deterministic() && Expression::deterministic(); }
    bool foldable() const override {
        return deterministic() && function()->allows_constant_folding() &&
            std::all_of(children().begin(), children().end(), [](const auto &child) { return child->foldable(); });
    }
    bool throwable() const override { return !binding_matches_input() || function()->throwable() || Expression::throwable(); }
    std::string node_name() const override { return "ConcatWs"; }
    std::string pretty_name() const override { return "concat_ws"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v);fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children children) const override { auto access=execution::CurrentAccess::get();return NodeFactory<ConcatWs>::make(access,std::move(children),function()); }
    bool same_parameters(const Expression &other) const override {
        const auto &node=static_cast<const ConcatWs &>(other);
        return bool(function())==bool(node.function()) && (!function() || function()->equals(*node.function()));
    }
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
private:
    const Fields fields_;
};
enum class NativeStringSliceKind { Left, Right };
// Typed provenance is checked before a RuntimeReplaceable wrapper is removed.
// Execution also authenticates the private backend definition, not this tag alone.
class NativeStringSliceDefinition : public NativeScalarFunction {
protected:
    explicit NativeStringSliceDefinition(PlanningOwnerAccess &access) noexcept : NativeScalarFunction(access) {}
public:
    virtual std::optional<NativeStringSliceKind> slice_kind() const = 0;
};
// Spark Left retains the two original parameters and RuntimeReplaceable shape.
// Bound native replacement preserves DuckDB's negative-length semantics.
class Left final : public ImplicitCastInputTypesExpression<BinaryLike<RuntimeReplaceable>> {
    using Base = ImplicitCastInputTypesExpression<BinaryLike<RuntimeReplaceable>>;
    using Fields = PlanningFields<cppgc::Member<const Expression>,cppgc::Member<const NativeScalarFunction>>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<RuntimeReplaceable>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<Left>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr str, Ptr len, PlanningBorrow<const NativeScalarFunction> = {});
public:
    Left(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    Ptr replacement() const override {
        if(function()) {
            const auto *definition=dynamic_cast<const NativeStringSliceDefinition *>(&*function());
            if(!definition || definition->slice_kind()!=NativeStringSliceKind::Left)
                throw std::invalid_argument("Left requires its qualified native definition");
        }
        auto access=execution::CurrentAccess::get();return access.local(fields_.get<0>());
    }
    PlanningBorrow<const NativeScalarFunction> function() const { auto access=execution::CurrentAccess::get();return access.local(fields_.get<1>()); }
    bool binding_matches_input() const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    bool null_intolerant() const override {
        return binding_matches_input() && function()->propagates_null_arguments();
    }
    bool deterministic() const override { return binding_matches_input() && function()->deterministic() && Expression::deterministic(); }
    bool foldable() const override {
        return deterministic() && function()->allows_constant_folding() &&
            left()->foldable() && right()->foldable();
    }
    bool throwable() const override { return !binding_matches_input() || function()->throwable() || Expression::throwable(); }
    std::string node_name() const override { return "Left"; }
    std::string pretty_name() const override { return "left"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields)+", "+right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code()+","+right()->as_code(); }
    JsonFields json_fields() const override { return {{"str",left()->to_json()},{"len",right()->to_json()}}; }
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v);fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children children) const override {
        if(children.size()!=2)throw std::invalid_argument("Left arity");
        auto access=execution::CurrentAccess::get();return NodeFactory<Left>::make(access,children[0],children[1],function());
    }
    bool same_parameters(const Expression &other) const override {
        const auto &node=static_cast<const Left &>(other);
        return bool(function())==bool(node.function()) && (!function() || function()->equals(*node.function()));
    }
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
private:
    const Fields fields_;
};
// Spark Right keeps its source If/Substring fallback until native binding.
class Right final : public ImplicitCastInputTypesExpression<BinaryLike<RuntimeReplaceable>> {
    using Base = ImplicitCastInputTypesExpression<BinaryLike<RuntimeReplaceable>>;
    using Fields = PlanningFields<cppgc::Member<const Expression>,cppgc::Member<const NativeScalarFunction>>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<RuntimeReplaceable>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<Right>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr str, Ptr len, PlanningBorrow<const NativeScalarFunction> = {});
    static Ptr default_replacement(PlanningOwnerAccess &, Ptr str, Ptr len);
public:
    Right(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    Ptr replacement() const override;
    PlanningBorrow<const NativeScalarFunction> function() const { auto access=execution::CurrentAccess::get();return access.local(fields_.get<1>()); }
    bool binding_matches_input() const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    bool null_intolerant() const override {
        return binding_matches_input() && function()->propagates_null_arguments();
    }
    bool deterministic() const override { return binding_matches_input() && function()->deterministic() && Expression::deterministic(); }
    bool foldable() const override {
        return deterministic() && function()->allows_constant_folding() &&
            left()->foldable() && right()->foldable();
    }
    bool throwable() const override { return !binding_matches_input() || function()->throwable() || Expression::throwable(); }
    std::string node_name() const override { return "Right"; }
    std::string pretty_name() const override { return "right"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields)+", "+right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code()+","+right()->as_code(); }
    JsonFields json_fields() const override { return {{"str",left()->to_json()},{"len",right()->to_json()}}; }
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v);fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children children) const override {
        if(children.size()!=2)throw std::invalid_argument("Right arity");
        auto access=execution::CurrentAccess::get();return NodeFactory<Right>::make(access,children[0],children[1],function());
    }
    bool same_parameters(const Expression &other) const override {
        const auto &node=static_cast<const Right &>(other);
        return bool(function())==bool(node.function()) && (!function() || function()->equals(*node.function()));
    }
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
private:
    const Fields fields_;
};
enum class CaseConversionKind { Upper, Lower };
class NativeCaseConversionDefinition : public NativeScalarFunction {
protected:
    explicit NativeCaseConversionDefinition(PlanningOwnerAccess &access) noexcept : NativeScalarFunction(access) {}
public:
    virtual CaseConversionKind kind() const = 0;
    virtual bool null_intolerant() const = 0;
    virtual bool preserves_non_null() const = 0;
};
// Shared C++ binding support; Upper/Lower remain the concrete source nodes.
class CaseConversionExpression : public String2StringExpression<UnaryExpression> {
public:
    using Definition = execution::PlanningBorrow<const NativeCaseConversionDefinition>;
    Definition function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    virtual CaseConversionKind kind() const = 0;
    bool binding_matches_input() const;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    TypeCheckResult check_input_data_types() const override;
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    using Fields = PlanningFields<cppgc::Member<const NativeCaseConversionDefinition>>;
    struct PreparedBase { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    static PreparedBase prepare_base(PlanningOwnerAccess &access, Children children, Definition function) {
        auto origin = capture_origin();
        auto prepared_children = UnaryLike<Expression>::prepare_children(access, std::move(children));
        return {std::move(origin), std::move(prepared_children), Fields(std::make_tuple(access.member(function)))};
    }
    CaseConversionExpression(PlanningOwnerAccess &access, PreparedBase &&args) noexcept
        : String2StringExpression<UnaryExpression>(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::UPPER_OR_LOWER}; }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { String2StringExpression<UnaryExpression>::Trace(v); fields_.Trace(v); }
};
class Upper final : public CaseConversionExpression {
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Upper>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, Definition function = {}) {
        return {{prepare_base(access, Children{std::move(child)}, std::move(function))}};
    }
public:
    Upper(PlanningOwnerAccess &access, GCArgs &&args) noexcept : CaseConversionExpression(access, std::move(args.base)) {}
    CaseConversionKind kind() const override { return CaseConversionKind::Upper; }
    std::string node_name() const override { return "Upper"; }
protected:
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        if(children.size()!=1)throw std::invalid_argument("Upper arity");
        return NodeFactory<Upper>::make(access, children[0],function());
    }
};
class Lower final : public CaseConversionExpression {
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Lower>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, Definition function = {}) {
        return {{prepare_base(access, Children{std::move(child)}, std::move(function))}};
    }
public:
    inline static const TreeNodeTag<std::string> FUNC_ALIAS{"functionAliasName"};
    Lower(PlanningOwnerAccess &access, GCArgs &&args) noexcept : CaseConversionExpression(access, std::move(args.base)) {}
    CaseConversionKind kind() const override { return CaseConversionKind::Lower; }
    std::string node_name() const override { return "Lower"; }
    std::string pretty_name() const override { return get_tag_value(FUNC_ALIAS).value_or("lower"); }
protected:
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        if(children.size()!=1)throw std::invalid_argument("Lower arity");
        return NodeFactory<Lower>::make(access, children[0],function());
    }
};
enum class StringPredicateKind { Contains, StartsWith, EndsWith };
class NativeStringPredicateDefinition : public NativeScalarFunction {
protected:
    explicit NativeStringPredicateDefinition(PlanningOwnerAccess &access) noexcept : NativeScalarFunction(access) {}
public:
    virtual StringPredicateKind kind() const = 0;
    virtual bool null_intolerant() const = 0;
};
class StringPredicate : public ImplicitCastInputTypesExpression<Predicate<BinaryExpression>> {
public:
    using Base=ImplicitCastInputTypesExpression<Predicate<BinaryExpression>>;
    using Definition=execution::PlanningBorrow<const NativeStringPredicateDefinition>;
    virtual StringPredicateKind kind() const = 0;
    Definition function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    bool binding_matches_input() const;
    execution::PlanningBorrow<const StringPredicate> with_native_definition(Definition) const;
    InputTypes input_types() const override { return {NativeInputType::string(),NativeInputType::string()}; }
    TypeCheckResult check_input_data_types() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields)+", "+right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code()+", "+right()->as_code(); }
    JsonFields json_fields() const override { return {{"left",left()->to_json()},{"right",right()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    using Fields = PlanningFields<cppgc::Member<const NativeStringPredicateDefinition>>;
    struct PreparedBase { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; Fields fields; };
    static PreparedBase prepare_base(PlanningOwnerAccess &access, Children children, Definition function) {
        auto origin = capture_origin();
        auto prepared_children = BinaryLike<Expression>::prepare_children(access, std::move(children));
        return {std::move(origin), std::move(prepared_children), Fields(std::make_tuple(access.member(function)))};
    }
    StringPredicate(PlanningOwnerAccess &access, PreparedBase &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    virtual execution::PlanningBorrow<const StringPredicate> rebuild(Ptr,Ptr,Definition) const = 0;
    Ptr copy_with_children(Children children) const final { return rebuild(children.at(0),children.at(1),function()); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v); fields_.Trace(v); }
};
class Contains final : public StringPredicate {
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Contains>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, Definition function = {}) {
        return {{prepare_base(access, Children{std::move(left), std::move(right)}, std::move(function))}};
    }
public:
    Contains(PlanningOwnerAccess &access, GCArgs &&args) noexcept : StringPredicate(access, std::move(args.base)) {}
    StringPredicateKind kind() const override { return StringPredicateKind::Contains; }
    std::string node_name() const override { return "Contains"; }
protected:
    execution::PlanningBorrow<const StringPredicate> rebuild(Ptr left,Ptr right,Definition function) const override {
        auto access = execution::CurrentAccess::get(); return NodeFactory<Contains>::make(access, std::move(left),std::move(right),std::move(function)); }
};
class StartsWith final : public StringPredicate {
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<StartsWith>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, Definition function = {}) {
        return {{prepare_base(access, Children{std::move(left), std::move(right)}, std::move(function))}};
    }
public:
    StartsWith(PlanningOwnerAccess &access, GCArgs &&args) noexcept : StringPredicate(access, std::move(args.base)) {}
    StringPredicateKind kind() const override { return StringPredicateKind::StartsWith; }
    std::string node_name() const override { return "StartsWith"; }
    InputTypes input_types() const override { return {NativeInputType::string(),NativeInputType::string(),NativeInputType::string()}; }
protected:
    execution::PlanningBorrow<const StringPredicate> rebuild(Ptr left,Ptr right,Definition function) const override {
        auto access = execution::CurrentAccess::get(); return NodeFactory<StartsWith>::make(access, std::move(left),std::move(right),std::move(function)); }
};
class EndsWith final : public StringPredicate {
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<EndsWith>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, Definition function = {}) {
        return {{prepare_base(access, Children{std::move(left), std::move(right)}, std::move(function))}};
    }
public:
    EndsWith(PlanningOwnerAccess &access, GCArgs &&args) noexcept : StringPredicate(access, std::move(args.base)) {}
    StringPredicateKind kind() const override { return StringPredicateKind::EndsWith; }
    std::string node_name() const override { return "EndsWith"; }
    InputTypes input_types() const override { return {NativeInputType::string(),NativeInputType::string(),NativeInputType::string()}; }
protected:
    execution::PlanningBorrow<const StringPredicate> rebuild(Ptr left,Ptr right,Definition function) const override {
        auto access = execution::CurrentAccess::get(); return NodeFactory<EndsWith>::make(access, std::move(left),std::move(right),std::move(function)); }
};
// Shared native binding facts, not a Spark expression family.
enum class StringUnaryKind { Length, BitLength, OctetLength, Ascii, Chr };
class NativeStringUnaryDefinition : public NativeScalarFunction {
protected:
    explicit NativeStringUnaryDefinition(PlanningOwnerAccess &access) noexcept : NativeScalarFunction(access) {}
public:
    virtual StringUnaryKind kind() const = 0;
    virtual bool null_intolerant() const = 0;
};
class Length final : public ImplicitCastInputTypesExpression<UnaryExpression> {
    using Fields = PlanningFields<cppgc::Member<const NativeStringUnaryDefinition>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Length>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, execution::PlanningBorrow<const NativeStringUnaryDefinition> function = {}) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {{std::move(origin), std::move(children), Fields(std::make_tuple(access.member(function)))}};
    }
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = execution::PlanningBorrow<const NativeStringUnaryDefinition>;
    Length(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Definition function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    StringUnaryKind kind() const { return StringUnaryKind::Length; }
    bool binding_matches_input() const;
    execution::PlanningBorrow<const Length> with_native_definition(Definition) const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string node_name() const override { return "Length"; }
    std::string pretty_name() const override { return "length"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        if (children.size()!=1) throw std::invalid_argument("Length arity");
        return NodeFactory<Length>::make(access, children[0],function());
    }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v); fields_.Trace(v); }
};
class BitLength final : public ImplicitCastInputTypesExpression<UnaryExpression> {
    using Fields = PlanningFields<cppgc::Member<const NativeStringUnaryDefinition>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<BitLength>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, execution::PlanningBorrow<const NativeStringUnaryDefinition> function = {}) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {{std::move(origin), std::move(children), Fields(std::make_tuple(access.member(function)))}};
    }
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = execution::PlanningBorrow<const NativeStringUnaryDefinition>;
    BitLength(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Definition function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    StringUnaryKind kind() const { return StringUnaryKind::BitLength; }
    bool binding_matches_input() const;
    execution::PlanningBorrow<const BitLength> with_native_definition(Definition) const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string node_name() const override { return "BitLength"; }
    std::string pretty_name() const override { return "bit_length"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        if (children.size()!=1) throw std::invalid_argument("BitLength arity");
        return NodeFactory<BitLength>::make(access, children[0],function());
    }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v); fields_.Trace(v); }
};
class OctetLength final : public ImplicitCastInputTypesExpression<UnaryExpression> {
    using Fields = PlanningFields<cppgc::Member<const NativeStringUnaryDefinition>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<OctetLength>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, execution::PlanningBorrow<const NativeStringUnaryDefinition> function = {}) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {{std::move(origin), std::move(children), Fields(std::make_tuple(access.member(function)))}};
    }
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = execution::PlanningBorrow<const NativeStringUnaryDefinition>;
    OctetLength(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Definition function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    StringUnaryKind kind() const { return StringUnaryKind::OctetLength; }
    bool binding_matches_input() const;
    execution::PlanningBorrow<const OctetLength> with_native_definition(Definition) const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string node_name() const override { return "OctetLength"; }
    std::string pretty_name() const override { return "octet_length"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        if (children.size()!=1) throw std::invalid_argument("OctetLength arity");
        return NodeFactory<OctetLength>::make(access, children[0],function());
    }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v); fields_.Trace(v); }
};
class Ascii final : public ImplicitCastInputTypesExpression<UnaryExpression> {
    using Fields = PlanningFields<cppgc::Member<const NativeStringUnaryDefinition>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Ascii>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, execution::PlanningBorrow<const NativeStringUnaryDefinition> function = {}) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {{std::move(origin), std::move(children), Fields(std::make_tuple(access.member(function)))}};
    }
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = execution::PlanningBorrow<const NativeStringUnaryDefinition>;
    Ascii(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Definition function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    StringUnaryKind kind() const { return StringUnaryKind::Ascii; }
    bool binding_matches_input() const;
    execution::PlanningBorrow<const Ascii> with_native_definition(Definition) const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string node_name() const override { return "Ascii"; }
    std::string pretty_name() const override { return "ascii"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        if (children.size()!=1) throw std::invalid_argument("Ascii arity");
        return NodeFactory<Ascii>::make(access, children[0],function());
    }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v); fields_.Trace(v); }
};
class Chr final : public ImplicitCastInputTypesExpression<UnaryExpression>, public DefaultStringProducingExpression {
    using Fields = PlanningFields<cppgc::Member<const NativeStringUnaryDefinition>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Chr>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, execution::PlanningBorrow<const NativeStringUnaryDefinition> function = {}) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {{std::move(origin), std::move(children), Fields(std::make_tuple(access.member(function)))}};
    }
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = execution::PlanningBorrow<const NativeStringUnaryDefinition>;
    Chr(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Definition function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    StringUnaryKind kind() const { return StringUnaryKind::Chr; }
    bool binding_matches_input() const;
    execution::PlanningBorrow<const Chr> with_native_definition(Definition) const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string node_name() const override { return "Chr"; }
    std::string pretty_name() const override { return "chr"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        if (children.size()!=1) throw std::invalid_argument("Chr arity");
        return NodeFactory<Chr>::make(access, children[0],function());
    }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v); fields_.Trace(v); }
};
} // namespace lemo::catalyst
