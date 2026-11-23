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
#include "cspark/catalyst/expressions/expects_input_types.hpp"
#include "cspark/catalyst/expressions/predicates.hpp"
#include "cspark/catalyst/expressions/native_callable.hpp"

namespace cspark::catalyst {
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
    StringRegexExpression(Ptr left, Ptr right) : Base(std::move(left), std::move(right)) {}
};

class NativeLikeDefinition : public NativeScalarFunction {
public:
    virtual char16_t escape_char() const = 0;
};
class NativeMultiLikeDefinition : public NativeScalarFunction {
public:
    using Patterns = std::vector<std::optional<std::string>>;
    virtual const Patterns &patterns() const = 0;
    virtual bool matches_all() const = 0;
    virtual bool is_not_specified() const = 0;
};
class Like final : public StringRegexExpression {
public:
    using Definition = std::shared_ptr<const NativeLikeDefinition>;
    Like(Ptr left, Ptr right, char16_t escape_char = u'\\', Definition function = {})
        : StringRegexExpression(std::move(left), std::move(right)), escape_char_(escape_char), function_(std::move(function)) {}
    const Definition &function() const { return function_; }
    bool binding_matches_input() const;
    std::shared_ptr<const Like> with_native_definition(Definition) const;
    bool nullable() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    char16_t escape_char() const { return escape_char_; }
    std::string node_name() const override { return "Like"; }
    std::string simple_string(size_t fields = 25) const override;
    std::string arg_string(size_t fields) const override;
    std::string sql() const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::LIKE_FAMLIY}; }
private:
    const char16_t escape_char_;
    const Definition function_;
};

class MultiLikeBase : public ImplicitCastInputTypesExpression<Predicate<UnaryExpression>> {
public:
    using Base = ImplicitCastInputTypesExpression<Predicate<UnaryExpression>>;
    // These are constructor literals, not expression children or row data.
    using Patterns = NativeMultiLikeDefinition::Patterns;
    using Definition = std::shared_ptr<const NativeMultiLikeDefinition>;
    const Definition &function() const { return function_; }
    bool binding_matches_input() const;
    std::shared_ptr<const MultiLikeBase> with_native_definition(Definition) const;
    bool deterministic() const override;
    bool foldable() const override;
    const Patterns &patterns() const { return patterns_; }
    virtual bool is_not_specified() const = 0;
    bool nullable() const override { return true; }
    bool null_intolerant() const override { return true; }
    bool throwable() const override;
    InputTypes input_types() const override { return {NativeInputType::string()}; }
    std::shared_ptr<const MultiLikeBase> with_new_patterns(Patterns patterns) const;
    std::string arg_string(size_t fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    MultiLikeBase(Ptr child, Patterns patterns, Definition function) : Base(std::move(child)), patterns_(std::move(patterns)), function_(std::move(function)) {}
    virtual std::shared_ptr<const MultiLikeBase> rebuild(Ptr child, Patterns patterns, Definition function) const = 0;
    Ptr copy_with_children(Children children) const final;
    bool same_parameters(const Expression &) const final;
    size_t parameter_hash() const final;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::LIKE_FAMLIY}; }
private:
    const Patterns patterns_;
    const Definition function_;
};

class LikeAllBase : public MultiLikeBase {
protected:
    LikeAllBase(Ptr child, Patterns patterns, Definition function) : MultiLikeBase(std::move(child), std::move(patterns), std::move(function)) {}
};
class LikeAnyBase : public MultiLikeBase {
protected:
    LikeAnyBase(Ptr child, Patterns patterns, Definition function) : MultiLikeBase(std::move(child), std::move(patterns), std::move(function)) {}
};

class LikeAll final : public LikeAllBase {
public:
    LikeAll(Ptr child, Patterns patterns, Definition function = {}) : LikeAllBase(std::move(child), std::move(patterns), std::move(function)) {}
    bool is_not_specified() const override { return false; }
    std::string node_name() const override { return "LikeAll"; }
protected:
    std::shared_ptr<const MultiLikeBase> rebuild(Ptr child, Patterns patterns, Definition function) const override {
        return std::make_shared<LikeAll>(std::move(child), std::move(patterns), std::move(function));
    }
};
class NotLikeAll final : public LikeAllBase {
public:
    NotLikeAll(Ptr child, Patterns patterns, Definition function = {}) : LikeAllBase(std::move(child), std::move(patterns), std::move(function)) {}
    bool is_not_specified() const override { return true; }
    std::string node_name() const override { return "NotLikeAll"; }
protected:
    std::shared_ptr<const MultiLikeBase> rebuild(Ptr child, Patterns patterns, Definition function) const override {
        return std::make_shared<NotLikeAll>(std::move(child), std::move(patterns), std::move(function));
    }
};
class LikeAny final : public LikeAnyBase {
public:
    LikeAny(Ptr child, Patterns patterns, Definition function = {}) : LikeAnyBase(std::move(child), std::move(patterns), std::move(function)) {}
    bool is_not_specified() const override { return false; }
    std::string node_name() const override { return "LikeAny"; }
protected:
    std::shared_ptr<const MultiLikeBase> rebuild(Ptr child, Patterns patterns, Definition function) const override {
        return std::make_shared<LikeAny>(std::move(child), std::move(patterns), std::move(function));
    }
};
class NotLikeAny final : public LikeAnyBase {
public:
    NotLikeAny(Ptr child, Patterns patterns, Definition function = {}) : LikeAnyBase(std::move(child), std::move(patterns), std::move(function)) {}
    bool is_not_specified() const override { return true; }
    std::string node_name() const override { return "NotLikeAny"; }
protected:
    std::shared_ptr<const MultiLikeBase> rebuild(Ptr child, Patterns patterns, Definition function) const override {
        return std::make_shared<NotLikeAny>(std::move(child), std::move(patterns), std::move(function));
    }
};
} // namespace cspark::catalyst
