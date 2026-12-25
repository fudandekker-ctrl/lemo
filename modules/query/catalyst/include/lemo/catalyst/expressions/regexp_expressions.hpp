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
#include "lemo/catalyst/expressions/predicates.hpp"
#include "lemo/catalyst/expressions/native_callable.hpp"

namespace lemo::catalyst {
// Planning shape of the source base. Regex compilation, matching and its
// cache belong to the native Task engine, not to expression tree objects.
class StringRegexExpression : public ImplicitCastInputTypesExpression<Predicate<BinaryExpression>> {
public:
    using Base = ImplicitCastInputTypesExpression<Predicate<BinaryExpression>>;
    InputTypes input_types() const override { return {NativeInputType::string(), NativeInputType::string()}; }
    bool null_intolerant() const override { return true; }
    // Base shape has no native matcher; concrete bound nodes qualify their provider.
    bool throwable() const override { return true; }
protected:
    StringRegexExpression(PlanningOwnerAccess &access, PreparedOrigin &&origin, BinaryLike<Expression>::PreparedChildren &&children) noexcept
        : Base(access, std::move(origin), std::move(children)) {}
};

class NativeLikeDefinition : public NativeScalarFunction {
protected:
    explicit NativeLikeDefinition(PlanningOwnerAccess &access) noexcept : NativeScalarFunction(access) {}
public:
    virtual char16_t escape_char() const = 0;
};
class NativeMultiLikeDefinition : public NativeScalarFunction {
protected:
    explicit NativeMultiLikeDefinition(PlanningOwnerAccess &access) noexcept : NativeScalarFunction(access) {}
public:
    using Patterns = std::vector<std::optional<std::string>>;
    virtual const Patterns &patterns() const = 0;
    virtual bool matches_all() const = 0;
    virtual bool is_not_specified() const = 0;
};
class Like final : public StringRegexExpression {
    using Fields = PlanningFields<char16_t, cppgc::Member<const NativeLikeDefinition>>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Like>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, char16_t escape_char = u'\\',
            execution::PlanningBorrow<const NativeLikeDefinition> function = {}) {
        auto origin = capture_origin();
        auto children = BinaryLike<Expression>::prepare_children(access, Children{std::move(left), std::move(right)});
        return {{std::move(origin), std::move(children), Fields(std::make_tuple(escape_char, access.member(function)))}};
    }
public:
    using Definition = execution::PlanningBorrow<const NativeLikeDefinition>;
    Like(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : StringRegexExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Definition function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<1>()); }
    bool binding_matches_input() const;
    execution::PlanningBorrow<const Like> with_native_definition(Definition) const;
    bool null_intolerant() const override {
        return !function() || (binding_matches_input() && function()->propagates_null_arguments());
    }
    bool nullable() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    char16_t escape_char() const { return fields_.get<0>(); }
    std::string node_name() const override { return "Like"; }
    std::string simple_string(int32_t fields = 25) const override;
    std::string arg_string(int32_t fields) const override;
    std::string sql() const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::LIKE_FAMLIY}; }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { StringRegexExpression::Trace(v); fields_.Trace(v); }
};

class MultiLikeBase : public ImplicitCastInputTypesExpression<Predicate<UnaryExpression>> {
public:
    using Base = ImplicitCastInputTypesExpression<Predicate<UnaryExpression>>;
    // These are constructor literals, not expression children or row data.
    using Patterns = NativeMultiLikeDefinition::Patterns;
    using Definition = execution::PlanningBorrow<const NativeMultiLikeDefinition>;
    Definition function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<1>()); }
    bool binding_matches_input() const;
    execution::PlanningBorrow<const MultiLikeBase> with_native_definition(Definition) const;
    bool deterministic() const override;
    bool foldable() const override;
    const Patterns &patterns() const { return fields_.get<0>(); }
    virtual bool is_not_specified() const = 0;
    bool nullable() const override { return true; }
    bool null_intolerant() const override { return true; }
    bool throwable() const override;
    InputTypes input_types() const override { return {NativeInputType::string()}; }
    execution::PlanningBorrow<const MultiLikeBase> with_new_patterns(Patterns patterns) const;
    std::string arg_string(int32_t fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    using Fields = PlanningFields<Patterns, cppgc::Member<const NativeMultiLikeDefinition>>;
    struct PreparedBase { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    static PreparedBase prepare_base(PlanningOwnerAccess &access, Ptr child, Patterns patterns, Definition function) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {std::move(origin), std::move(children), Fields(std::make_tuple(std::move(patterns), access.member(function)))};
    }
    MultiLikeBase(PlanningOwnerAccess &access, PreparedBase &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    virtual execution::PlanningBorrow<const MultiLikeBase> rebuild(Ptr child, Patterns patterns, Definition function) const = 0;
    Ptr copy_with_children(Children children) const final;
    bool same_parameters(const Expression &) const final;
    size_t parameter_hash() const final;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::LIKE_FAMLIY}; }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v); fields_.Trace(v); }
};

class LikeAllBase : public MultiLikeBase {
protected:
    LikeAllBase(PlanningOwnerAccess &access, PreparedBase &&args) noexcept : MultiLikeBase(access, std::move(args)) {}
};
class LikeAnyBase : public MultiLikeBase {
protected:
    LikeAnyBase(PlanningOwnerAccess &access, PreparedBase &&args) noexcept : MultiLikeBase(access, std::move(args)) {}
};

class LikeAll final : public LikeAllBase {
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<LikeAll>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, Patterns patterns, Definition function = {}) {
        return {{prepare_base(access, std::move(child), std::move(patterns), std::move(function))}};
    }
public:
    LikeAll(PlanningOwnerAccess &access, GCArgs &&args) noexcept : LikeAllBase(access, std::move(args.base)) {}
    bool is_not_specified() const override { return false; }
    std::string node_name() const override { return "LikeAll"; }
protected:
    execution::PlanningBorrow<const MultiLikeBase> rebuild(Ptr child, Patterns patterns, Definition function) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<LikeAll>::make(access, std::move(child), std::move(patterns), std::move(function));
    }
};
class NotLikeAll final : public LikeAllBase {
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<NotLikeAll>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, Patterns patterns, Definition function = {}) {
        return {{prepare_base(access, std::move(child), std::move(patterns), std::move(function))}};
    }
public:
    NotLikeAll(PlanningOwnerAccess &access, GCArgs &&args) noexcept : LikeAllBase(access, std::move(args.base)) {}
    bool is_not_specified() const override { return true; }
    std::string node_name() const override { return "NotLikeAll"; }
protected:
    execution::PlanningBorrow<const MultiLikeBase> rebuild(Ptr child, Patterns patterns, Definition function) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<NotLikeAll>::make(access, std::move(child), std::move(patterns), std::move(function));
    }
};
class LikeAny final : public LikeAnyBase {
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<LikeAny>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, Patterns patterns, Definition function = {}) {
        return {{prepare_base(access, std::move(child), std::move(patterns), std::move(function))}};
    }
public:
    LikeAny(PlanningOwnerAccess &access, GCArgs &&args) noexcept : LikeAnyBase(access, std::move(args.base)) {}
    bool is_not_specified() const override { return false; }
    std::string node_name() const override { return "LikeAny"; }
protected:
    execution::PlanningBorrow<const MultiLikeBase> rebuild(Ptr child, Patterns patterns, Definition function) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<LikeAny>::make(access, std::move(child), std::move(patterns), std::move(function));
    }
};
class NotLikeAny final : public LikeAnyBase {
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<NotLikeAny>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, Patterns patterns, Definition function = {}) {
        return {{prepare_base(access, std::move(child), std::move(patterns), std::move(function))}};
    }
public:
    NotLikeAny(PlanningOwnerAccess &access, GCArgs &&args) noexcept : LikeAnyBase(access, std::move(args.base)) {}
    bool is_not_specified() const override { return true; }
    std::string node_name() const override { return "NotLikeAny"; }
protected:
    execution::PlanningBorrow<const MultiLikeBase> rebuild(Ptr child, Patterns patterns, Definition function) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<NotLikeAny>::make(access, std::move(child), std::move(patterns), std::move(function));
    }
};
} // namespace lemo::catalyst
