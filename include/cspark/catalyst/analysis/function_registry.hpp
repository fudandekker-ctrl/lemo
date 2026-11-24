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
#include "cspark/catalyst/trees/planning_callable.hpp"
#include <iostream>
#include <map>
namespace cspark::catalyst {
using FunctionRegistryStoredKey=std::tuple<std::string,std::optional<std::string>,std::optional<std::string>>;
struct FunctionRegistryKeyLess {
    bool operator()(const FunctionRegistryStoredKey &a,const FunctionRegistryStoredKey &b) const { return a<b; }
};
template<> struct PlanningNativePolicy<FunctionRegistryKeyLess> : std::true_type {};
template<class T> class FunctionRegistryBase : public cppgc::GarbageCollectedMixin {
public:
    class Builder final : public execution::PlanningHeapObject {
        using Closure=PlanningClosure<T(const Expression::Children &)>;
        using Stored=typename FieldCodec<Closure>::Stored;
        struct GCArgs { std::tuple<std::string,Stored> fields; };
        friend struct NodeFactory<Builder>;
        static GCArgs prepare(PlanningOwnerAccess &access,std::string name,Closure function) {
            if (!function) throw std::invalid_argument("missing function builder");
            return {{std::move(name),FieldCodec<Closure>::store(access,function)}};
        }
    public:
        Builder(PlanningOwnerAccess &access,GCArgs &&args) noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)) {}
        const std::string &class_name() const { return fields_.template get<0>(); }
        T build(const Expression::Children &children) const { auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.template get<1>())(children); }
        void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor);fields_.Trace(visitor); }
    private:
        PlanningFields<std::string,Stored> fields_;
    };
    using FunctionBuilder=PlanningBorrow<const Builder>;
    using Info=PlanningBorrow<const ExpressionInfo>;
    virtual ~FunctionRegistryBase()=default;
    void Trace(cppgc::Visitor *) const override {}
    void register_function(const FunctionIdentifier &name,FunctionBuilder builder,std::string source) const {
        if (!builder) throw std::invalid_argument("missing function builder");
        auto access=CurrentAccess::get();
        auto info=NodeFactory<ExpressionInfo>::make(access,builder->class_name(),name.database,name.func_name,
            std::nullopt,"","","","","","",std::move(source));
        register_function(name,std::move(info),std::move(builder));
    }
    virtual void register_function(const FunctionIdentifier &,Info,FunctionBuilder) const=0;
    void create_or_replace_temp_function(const std::string &name,FunctionBuilder builder,std::string source) const { register_function(FunctionIdentifier(name),std::move(builder),std::move(source)); }
    virtual T lookup_function(const FunctionIdentifier &,const Expression::Children &) const=0;
    virtual std::vector<FunctionIdentifier> list_function() const=0;
    virtual Info lookup_function(const FunctionIdentifier &) const=0;
    virtual FunctionBuilder lookup_function_builder(const FunctionIdentifier &) const=0;
    virtual bool drop_function(const FunctionIdentifier &) const=0;
    virtual bool function_exists(const FunctionIdentifier &name) const { return bool(lookup_function(name)); }
    virtual void clear() const=0;
};
template<class T> class SimpleFunctionRegistryBase : public virtual FunctionRegistryBase<T> {
public:
    using Base=FunctionRegistryBase<T>;
    using typename Base::Info;
    using typename Base::FunctionBuilder;
    using WarningSink=PlanningClosure<void(const FunctionIdentifier &)>;
    using Base::register_function;
    void register_function(const FunctionIdentifier &name,Info info,FunctionBuilder builder) const override { internal_register_function(normalize_func_name(name),std::move(info),std::move(builder)); }
    void internal_register_function(const FunctionIdentifier &name,Info info,FunctionBuilder builder) const {
        if (!info || !builder) throw std::invalid_argument("function entry requires info and builder");
        auto access=CurrentAccess::get();auto &entries=fields_.template get<0>();const auto key=stored_key(name);
        const auto found=entries.find(key);
        const bool replaced=found!=entries.end() && (!access.same_identity(access.local(found->second.first),info) || !access.same_identity(access.local(found->second.second),builder));
        entries.insert_or_assign(key,std::make_pair(access.member(info),access.member(builder)));
        if (replaced) { auto warning=warning_sink();if (warning) warning(name);else std::clog<<"The function "<<name.to_string()<<" replaced a previously registered function.\n"; }
    }
    T lookup_function(const FunctionIdentifier &name,const Expression::Children &children) const override {
        auto access=CurrentAccess::get();const auto &entries=fields_.template get<0>();
        const auto found=entries.find(stored_key(normalize_func_name(name)));
        if (found==entries.end()) throw QueryCompilationErrors::unresolved_routine_error(name,{"system.builtin"});
        const auto builder=access.local(found->second.second);
        return builder->build(children);
    }
    std::vector<FunctionIdentifier> list_function() const override { std::vector<FunctionIdentifier> result;for (const auto &entry:fields_.template get<0>()) result.push_back(local_key(entry.first));return result; }
    Info lookup_function(const FunctionIdentifier &name) const override {
        auto access=CurrentAccess::get();const auto &entries=fields_.template get<0>();const auto found=entries.find(stored_key(normalize_func_name(name)));
        return found==entries.end()?Info{}:access.local(found->second.first);
    }
    FunctionBuilder lookup_function_builder(const FunctionIdentifier &name) const override {
        auto access=CurrentAccess::get();const auto &entries=fields_.template get<0>();const auto found=entries.find(stored_key(normalize_func_name(name)));
        return found==entries.end()?FunctionBuilder{}:access.local(found->second.second);
    }
    bool drop_function(const FunctionIdentifier &name) const override { return fields_.template get<0>().erase(stored_key(normalize_func_name(name)))!=0; }
    void clear() const override { fields_.template get<0>().clear(); }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
protected:
    // FunctionIdentifier::operator< compares these exact three fields in order.
    using Key=FunctionRegistryStoredKey;
    using Entries=std::map<Key,std::pair<cppgc::Member<const ExpressionInfo>,cppgc::Member<const typename Base::Builder>>,FunctionRegistryKeyLess>;
    using StoredWarning=typename FieldCodec<WarningSink>::Stored;
    struct RegistryGCArgs { std::tuple<Entries,StoredWarning> fields; };
    static RegistryGCArgs prepare_base(PlanningOwnerAccess &access,WarningSink warning={}) { return {{Entries{},FieldCodec<WarningSink>::store(access,warning)}}; }
    SimpleFunctionRegistryBase(RegistryGCArgs &&args) noexcept:fields_(std::move(args.fields)) {}
    WarningSink warning_sink() const { auto access=CurrentAccess::get();return FieldRead<StoredWarning>::read(access,fields_.template get<1>()); }
    static Key stored_key(const FunctionIdentifier &name) { return {name.func_name,name.database,name.catalog}; }
    static FunctionIdentifier local_key(const Key &key) { return FunctionIdentifier(std::get<0>(key),std::get<1>(key),std::get<2>(key)); }
    static FunctionIdentifier normalize_func_name(const FunctionIdentifier &name) {
        auto lowered=name.func_name;
        for (auto &c:lowered) { if (static_cast<unsigned char>(c)>=128) throw UnsupportedAnalysisPath("function registry Unicode ROOT case mapping");if (c>='A' && c<='Z') c=static_cast<char>(c-'A'+'a'); }
        return FunctionIdentifier(std::move(lowered),name.database);
    }
    mutable PlanningFields<Entries,StoredWarning> fields_;
};
template<class T> class EmptyFunctionRegistryBase : public virtual FunctionRegistryBase<T> {
public:
    using Base=FunctionRegistryBase<T>;
    using typename Base::Info;
    using typename Base::FunctionBuilder;
    using Base::register_function;
    void register_function(const FunctionIdentifier &,Info,FunctionBuilder) const override { unsupported(); }
    T lookup_function(const FunctionIdentifier &,const Expression::Children &) const override { unsupported(); }
    std::vector<FunctionIdentifier> list_function() const override { unsupported(); }
    Info lookup_function(const FunctionIdentifier &) const override { unsupported(); }
    FunctionBuilder lookup_function_builder(const FunctionIdentifier &) const override { unsupported(); }
    bool drop_function(const FunctionIdentifier &) const override { unsupported(); }
    void clear() const override { unsupported(); }
private:
    [[noreturn]] static void unsupported() { throw UnsupportedAnalysisPath("EmptyFunctionRegistry"); }
};
class FunctionRegistry : public execution::PlanningHeapObject, public virtual FunctionRegistryBase<Expression::Ptr> {
public:
    inline static const auto &func_alias=function_alias_tag;
    static std::map<std::string,Info> builtin_operators();
    virtual PlanningBorrow<const FunctionRegistry> clone() const { throw std::logic_error("FunctionRegistry clone not supported"); }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor);FunctionRegistryBase<Expression::Ptr>::Trace(visitor); }
protected:
    explicit FunctionRegistry(PlanningOwnerAccess &access) noexcept:PlanningHeapObject(access) {}
};
class SimpleFunctionRegistry : public FunctionRegistry,public SimpleFunctionRegistryBase<Expression::Ptr> {
    struct GCArgs { RegistryGCArgs base; };
    friend struct NodeFactory<SimpleFunctionRegistry>;
    static GCArgs prepare(PlanningOwnerAccess &access,WarningSink warning={}) { return {prepare_base(access,std::move(warning))}; }
public:
    SimpleFunctionRegistry(PlanningOwnerAccess &access,GCArgs &&args) noexcept:SimpleFunctionRegistry(access,std::move(args.base)) {}
    void Trace(cppgc::Visitor *visitor) const override { FunctionRegistry::Trace(visitor);SimpleFunctionRegistryBase<Expression::Ptr>::Trace(visitor); }
    PlanningBorrow<const FunctionRegistry> clone() const override {
        auto access=CurrentAccess::get();auto result=NodeFactory<SimpleFunctionRegistry>::make(access,warning_sink());
        for (const auto &entry:fields_.get<0>()) result->internal_register_function(local_key(entry.first),access.local(entry.second.first),access.local(entry.second.second));
        return result;
    }
protected:
    SimpleFunctionRegistry(PlanningOwnerAccess &access,RegistryGCArgs &&base) noexcept:FunctionRegistry(access),SimpleFunctionRegistryBase(std::move(base)) {}
};
class EmptyFunctionRegistry final : public FunctionRegistry,public EmptyFunctionRegistryBase<Expression::Ptr> {
    struct GCArgs {};
    friend struct NodeFactory<EmptyFunctionRegistry>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    EmptyFunctionRegistry(PlanningOwnerAccess &access,GCArgs &&) noexcept:FunctionRegistry(access) {}
    void Trace(cppgc::Visitor *visitor) const override { FunctionRegistry::Trace(visitor); }
    static PlanningBorrow<const EmptyFunctionRegistry> instance() { auto access=CurrentAccess::get();return access.host_service<EmptyFunctionRegistry>("analysis.empty_function_registry",[](PlanningOwnerAccess &a){return NodeFactory<EmptyFunctionRegistry>::make(a);}); }
    PlanningBorrow<const FunctionRegistry> clone() const override { return instance(); }
};
} // namespace cspark::catalyst
