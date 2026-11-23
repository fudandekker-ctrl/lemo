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
#include "cspark/catalyst/expressions/function_alias.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
#include "cspark/catalyst/expressions/expression_info.hpp"
#include "cspark/catalyst/function_identifier.hpp"
#include <functional>
#include <iostream>
#include <map>
#include <mutex>
namespace cspark::catalyst {
template<class T> class FunctionRegistryBase {
public:
    // A stable shared closure identity replaces Scala Function1 object identity.
    // class_name is supplied by the native builder adapter, never JVM reflection.
    struct Builder {
        const std::string class_name;
        const std::function<T(const Expression::Children &)> build;
        Builder(std::string name, std::function<T(const Expression::Children &)> function)
            : class_name(std::move(name)), build(std::move(function)) {
            if (!build) throw std::invalid_argument("missing function builder");
        }
    };
    using FunctionBuilder = std::shared_ptr<const Builder>;
    using Info = std::shared_ptr<const ExpressionInfo>;
    virtual ~FunctionRegistryBase() = default;
    void register_function(const FunctionIdentifier &name, FunctionBuilder builder, std::string source) {
        if (!builder) throw std::invalid_argument("missing function builder");
        auto info = std::make_shared<ExpressionInfo>(builder->class_name, name.database, name.func_name,
            std::nullopt, "", "", "", "", "", "", std::move(source));
        register_function(name, std::move(info), std::move(builder));
    }
    virtual void register_function(const FunctionIdentifier &, Info, FunctionBuilder) = 0;
    void create_or_replace_temp_function(const std::string &name, FunctionBuilder builder, std::string source) {
        register_function(FunctionIdentifier(name), std::move(builder), std::move(source));
    }
    virtual T lookup_function(const FunctionIdentifier &, const Expression::Children &) const = 0;
    virtual std::vector<FunctionIdentifier> list_function() const = 0;
    virtual Info lookup_function(const FunctionIdentifier &) const = 0;
    virtual FunctionBuilder lookup_function_builder(const FunctionIdentifier &) const = 0;
    virtual bool drop_function(const FunctionIdentifier &) = 0;
    virtual bool function_exists(const FunctionIdentifier &name) const { return bool(lookup_function(name)); }
    virtual void clear() = 0;
};
template<class T> class SimpleFunctionRegistryBase : public virtual FunctionRegistryBase<T> {
public:
    using Base = FunctionRegistryBase<T>;
    using typename Base::Info;
    using typename Base::FunctionBuilder;
    using WarningSink = std::function<void(const FunctionIdentifier &)>;
    using Base::register_function;
    explicit SimpleFunctionRegistryBase(WarningSink warning = {}) : warning_(std::move(warning)) {}
    void register_function(const FunctionIdentifier &name, Info info, FunctionBuilder builder) override {
        internal_register_function(normalize_func_name(name), std::move(info), std::move(builder));
    }
    void internal_register_function(const FunctionIdentifier &name, Info info, FunctionBuilder builder) {
        if (!info || !builder) throw std::invalid_argument("function entry requires info and builder");
        std::lock_guard<std::recursive_mutex> lock(mutex_);
        const auto found = function_builders_.find(name);
        const bool replaced = found != function_builders_.end() && (found->second.first != info || found->second.second != builder);
        function_builders_.insert_or_assign(name, std::make_pair(std::move(info), std::move(builder)));
        if (replaced) {
            if (warning_) warning_(name);
            else std::clog << "The function " << name.to_string() << " replaced a previously registered function.\n";
        }
    }
    T lookup_function(const FunctionIdentifier &name, const Expression::Children &children) const override {
        FunctionBuilder builder;
        {
            std::lock_guard<std::recursive_mutex> lock(mutex_);
            const auto found = function_builders_.find(normalize_func_name(name));
            if (found == function_builders_.end()) throw QueryCompilationErrors::unresolved_routine_error(name, {"system.builtin"});
            builder = found->second.second;
        }
        return builder->build(children);
    }
    std::vector<FunctionIdentifier> list_function() const override {
        std::lock_guard<std::recursive_mutex> lock(mutex_);
        std::vector<FunctionIdentifier> result;
        for (const auto &entry : function_builders_) result.push_back(entry.first);
        return result;
    }
    Info lookup_function(const FunctionIdentifier &name) const override {
        std::lock_guard<std::recursive_mutex> lock(mutex_);
        const auto found = function_builders_.find(normalize_func_name(name));
        return found == function_builders_.end() ? Info{} : found->second.first;
    }
    FunctionBuilder lookup_function_builder(const FunctionIdentifier &name) const override {
        std::lock_guard<std::recursive_mutex> lock(mutex_);
        const auto found = function_builders_.find(normalize_func_name(name));
        return found == function_builders_.end() ? FunctionBuilder{} : found->second.second;
    }
    bool drop_function(const FunctionIdentifier &name) override {
        std::lock_guard<std::recursive_mutex> lock(mutex_);
        return function_builders_.erase(normalize_func_name(name)) != 0;
    }
    void clear() override { std::lock_guard<std::recursive_mutex> lock(mutex_); function_builders_.clear(); }
protected:
    static FunctionIdentifier normalize_func_name(const FunctionIdentifier &name) {
        auto lowered = name.func_name;
        for (auto &c : lowered) {
            if (static_cast<unsigned char>(c) >= 128) throw UnsupportedAnalysisPath("function registry Unicode ROOT case mapping");
            if (c >= 'A' && c <= 'Z') c = static_cast<char>(c - 'A' + 'a');
        }
        // Source V1 registry retains database spelling and drops catalog.
        return FunctionIdentifier(std::move(lowered), name.database);
    }
    mutable std::recursive_mutex mutex_;
    std::map<FunctionIdentifier, std::pair<Info, FunctionBuilder>> function_builders_;
    const WarningSink warning_;
};
template<class T> class EmptyFunctionRegistryBase : public virtual FunctionRegistryBase<T> {
public:
    using Base = FunctionRegistryBase<T>;
    using typename Base::Info;
    using typename Base::FunctionBuilder;
    using Base::register_function;
    void register_function(const FunctionIdentifier &, Info, FunctionBuilder) override { unsupported(); }
    T lookup_function(const FunctionIdentifier &, const Expression::Children &) const override { unsupported(); }
    std::vector<FunctionIdentifier> list_function() const override { unsupported(); }
    Info lookup_function(const FunctionIdentifier &) const override { unsupported(); }
    FunctionBuilder lookup_function_builder(const FunctionIdentifier &) const override { unsupported(); }
    bool drop_function(const FunctionIdentifier &) override { unsupported(); }
    void clear() override { unsupported(); }
private:
    [[noreturn]] static void unsupported() { throw UnsupportedAnalysisPath("EmptyFunctionRegistry"); }
};
class FunctionRegistry : public virtual FunctionRegistryBase<Expression::Ptr> {
public:
    inline static const auto &func_alias = function_alias_tag;
    static const std::map<std::string, Info> &builtin_operators();
    virtual std::shared_ptr<FunctionRegistry> clone() const { throw std::logic_error("FunctionRegistry clone not supported"); }
};
class SimpleFunctionRegistry : public SimpleFunctionRegistryBase<Expression::Ptr>, public FunctionRegistry {
public:
    using SimpleFunctionRegistryBase::SimpleFunctionRegistryBase;
    std::shared_ptr<FunctionRegistry> clone() const override {
        std::lock_guard<std::recursive_mutex> lock(mutex_);
        auto result = std::make_shared<SimpleFunctionRegistry>(warning_);
        for (const auto &entry : function_builders_) result->internal_register_function(entry.first, entry.second.first, entry.second.second);
        return result;
    }
};
class EmptyFunctionRegistry final : public EmptyFunctionRegistryBase<Expression::Ptr>, public FunctionRegistry {
public:
    static const std::shared_ptr<EmptyFunctionRegistry> &instance() {
        static const std::shared_ptr<EmptyFunctionRegistry> singleton(new EmptyFunctionRegistry()); return singleton;
    }
    std::shared_ptr<FunctionRegistry> clone() const override { return instance(); }
private:
    EmptyFunctionRegistry() = default;
};
} // namespace cspark::catalyst
