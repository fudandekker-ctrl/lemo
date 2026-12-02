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
#include "lemo/catalyst/plans/logical/sql_scripting_descriptions.hpp"
#include "lemo/catalyst/plans/logical/command.hpp"
#include "lemo/catalyst/errors/data_type_errors_base.hpp"
#include "lemo/catalyst/util/case_insensitive_string_map.hpp"
#include <set>
namespace lemo::catalyst {
class SqlScriptingException;
template<> struct NativeQualification<SqlScriptingException> {
    static SqlScriptingException prepare(SqlScriptingException);
    static void validate(const SqlScriptingException &);
};
// Native throwable for the two declaration errors used by this LP metadata
// layer. No arbitrary Throwable/cause or caller-owned control block is retained.
class SqlScriptingException final : public std::runtime_error, public PlanningNativeError<SqlScriptingException> {
public:
    const std::string condition, sql_state;
    const std::map<std::string, std::string> parameters;
    const Origin origin;
    static SqlScriptingException duplicate_condition(std::string value) {
        return SqlScriptingException("DUPLICATE_CONDITION_IN_HANDLER_DECLARATION", "condition", std::move(value), CurrentOrigin::get());
    }
    static SqlScriptingException duplicate_sql_state(std::string value) {
        return SqlScriptingException("DUPLICATE_SQLSTATE_IN_HANDLER_DECLARATION", "sqlState", std::move(value), CurrentOrigin::get());
    }
private:
    SqlScriptingException(std::string suffix, std::string key, std::string value, const Origin &where)
        : std::runtime_error((where.line ? "{LINE:" + std::to_string(*where.line) + "} " : "") + "Invalid handler declaration: " + key + " " + value + " is duplicated"),
          condition("INVALID_HANDLER_DECLARATION." + suffix), sql_state("42K0Q"), parameters{{std::move(key), std::move(value)}}, origin(prepare_origin(where)) {}
};
inline SqlScriptingException NativeQualification<SqlScriptingException>::prepare(SqlScriptingException value) { return value; }
inline void NativeQualification<SqlScriptingException>::validate(const SqlScriptingException &) {}
class ScriptingConditions final : public execution::PlanningHeapObject {
public:
    using Values = std::map<std::string, std::string>;
private:
    struct GCArgs { std::tuple<Values> fields; };
    friend struct NodeFactory<ScriptingConditions>;
    static GCArgs prepare(PlanningOwnerAccess &, Values values = {}) { return {{std::move(values)}}; }
public:
    ScriptingConditions(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    const Values &values() const { return fields_.get<0>(); }
    void put(std::string key, std::string value) const { fields_.get<0>().insert_or_assign(std::move(key), std::move(value)); }
    bool erase(const std::string &key) const { return fields_.get<0>().erase(key) != 0; }
private:
    mutable PlanningFields<Values> fields_;
};
enum class ExceptionHandlerType { EXIT, CONTINUE };
// Exact standard string set in an owning metadata value. This avoids
// instantiating the global set trait before analysis_context.hpp's older
// exact specialization and does not broaden arbitrary comparator policies.
struct ScriptingNameSetValues final { std::set<std::string> values; };
template<> struct PlanningFieldTraits<ScriptingNameSetValues> {
    static constexpr bool allowed = true;
    static constexpr bool graph_free = true;
    static void trace(cppgc::Visitor *, const ScriptingNameSetValues &) noexcept {}
    static void pin_into(PlanningOwnerAccess &, const ScriptingNameSetValues &) noexcept {}
};
class ScriptingNameSet final : public execution::PlanningHeapObject {
    struct GCArgs { std::tuple<ScriptingNameSetValues> fields; };
    friend struct NodeFactory<ScriptingNameSet>;
    static GCArgs prepare(PlanningOwnerAccess &, std::set<std::string> values = {}) { return {{ScriptingNameSetValues{std::move(values)}}}; }
public:
    ScriptingNameSet(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    const std::set<std::string> &values() const { return fields_.get<0>().values; }
    bool contains(const std::string &value) const { return values().count(value) != 0; }
    bool insert(std::string value) const { return fields_.get<0>().values.insert(std::move(value)).second; }
    bool erase(const std::string &value) const { return fields_.get<0>().values.erase(value) != 0; }
private:
    mutable PlanningFields<ScriptingNameSetValues> fields_;
};
class ExceptionHandlerTriggers final : public execution::PlanningHeapObject {
    using NameSetRef = PlanningBorrow<const ScriptingNameSet>;
    struct GCArgs { std::tuple<cppgc::Member<const ScriptingNameSet>, cppgc::Member<const ScriptingNameSet>, bool, bool> fields; };
    friend struct NodeFactory<ExceptionHandlerTriggers>;
    static GCArgs prepare(PlanningOwnerAccess &access, NameSetRef sql_states = {}, NameSetRef conditions = {}, bool sql_exception = false, bool not_found = false) {
        if (!sql_states) sql_states = NodeFactory<ScriptingNameSet>::make(access);
        if (!conditions) conditions = NodeFactory<ScriptingNameSet>::make(access);
        return {{access.member(sql_states), access.member(conditions), sql_exception, not_found}};
    }
    static std::string uppercase(const std::string &value) {
        struct Formatter final : lemo::sql::errors::DataTypeErrorsBase {};
        return Formatter{}.to_sql_stmt(value);
    }
public:
    ExceptionHandlerTriggers(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    NameSetRef sql_states() const { return CurrentAccess::get().local(fields_.get<0>()); }
    NameSetRef conditions() const { return CurrentAccess::get().local(fields_.get<1>()); }
    bool sql_exception() const { return fields_.get<2>(); }
    bool not_found() const { return fields_.get<3>(); }
    void set_sql_exception(bool value) const { fields_.get<2>() = value; }
    void set_not_found(bool value) const { fields_.get<3>() = value; }
    void add_unique_sql_exception() const { if (sql_exception()) throw SqlScriptingException::duplicate_condition("SQLEXCEPTION"); set_sql_exception(true); }
    void add_unique_not_found() const { if (not_found()) throw SqlScriptingException::duplicate_condition("NOT FOUND"); set_not_found(true); }
    void add_unique_condition(const std::string &value) const {
        const auto normalized = uppercase(value);
        if (conditions()->contains(normalized)) throw SqlScriptingException::duplicate_condition(normalized);
        conditions()->insert(normalized);
    }
    void add_unique_sql_state(const std::string &value) const {
        const auto normalized = uppercase(value);
        if (sql_states()->contains(normalized)) throw SqlScriptingException::duplicate_sql_state(normalized);
        sql_states()->insert(normalized);
    }
private:
    mutable PlanningFields<cppgc::Member<const ScriptingNameSet>, cppgc::Member<const ScriptingNameSet>, bool, bool> fields_;
};
class CompoundBody;
class ExceptionHandler;
namespace scripting_detail {
using StoredPlans = std::vector<cppgc::Member<const LogicalPlan>>;
inline StoredPlans store(PlanningOwnerAccess &access, const LogicalPlan::Children &plans) {
    StoredPlans result;
    for (const auto &plan : plans) { if (!plan) throw std::invalid_argument("scripting requires nonnull plan entries"); result.push_back(access.member(plan)); }
    return result;
}
inline std::string text(const std::optional<std::string> &value) { return value ? AnyTreeNode::quote_json(*value) : "null"; }
template<class Sequence> inline std::string nodes(const Sequence &plans, bool code) {
    std::string result = "["; for (const auto &plan : plans) { if (result.size() > 1) result += ','; result += code ? plan->as_code() : plan->to_json(); } return result + ']';
}
inline std::string properties(const ScriptingConditions::Values &values) {
    std::string result = "{"; for (const auto &entry : values) { if (result.size() > 1) result += ','; result += AnyTreeNode::quote_json(entry.first) + ':' + AnyTreeNode::quote_json(entry.second); } return result + '}';
}
inline size_t properties_hash(const ScriptingConditions::Values &values) { size_t hash = 0; for (const auto &entry : values) { hash = hash * 31 + std::hash<std::string>{}(entry.first); hash = hash * 31 + std::hash<std::string>{}(entry.second); } return hash; }
inline size_t text_hash(const std::optional<std::string> &value) { return value ? std::hash<std::string>{}(*value) * 31 + 1 : 0; }
inline bool contains(const LogicalPlan::Children &children, LogicalPlan::Ptr value) { for (const auto &child : children) if (child->fast_equals(*value)) return true; return false; }
inline LogicalPlan::Ptr clone_hidden(LogicalPlan::Ptr value, const LogicalPlan::Children &children) { return value && contains(children, value) ? value->clone() : value; }
}
class CompoundBody final : public Command, public CompoundPlanStatement {
public:
    using HandlerRefs = std::vector<PlanningBorrow<const ExceptionHandler>>;
private:
    using Fields = PlanningFields<scripting_detail::StoredPlans, std::optional<std::string>, bool, scripting_detail::StoredPlans, cppgc::Member<const ScriptingConditions>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<CompoundBody>;
    static GCArgs prepare(PlanningOwnerAccess &, Children, std::optional<std::string>, bool, HandlerRefs = {}, PlanningBorrow<const ScriptingConditions> = {});
public:
    CompoundBody(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Command(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    Children collection() const { auto access = CurrentAccess::get(); return FieldRead<scripting_detail::StoredPlans>::read(access, fields_.get<0>()); }
    const std::optional<std::string> &label() const { return fields_.get<1>(); }
    bool is_scope() const { return fields_.get<2>(); }
    HandlerRefs handlers() const;
    PlanningBorrow<const ScriptingConditions> conditions() const { return CurrentAccess::get().local(fields_.get<4>()); }
    PlanningChildrenView<const LogicalPlan> children() const override { return this->member_view(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { Command::Trace(visitor); fields_.Trace(visitor); }
    Ptr clone() const override;
    std::string node_name() const override { return "CompoundBody"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        // Source explicitly reconstructs only collection/label/isScope here;
        // handlers/conditions are constructor defaults, not copied Product.
        auto access = CurrentAccess::get(); return NodeFactory<CompoundBody>::make(access, std::move(children), label(), is_scope());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("CompoundBody has no Product expressions");
        auto access = CurrentAccess::get(); return NodeFactory<CompoundBody>::make(access, collection(), label(), is_scope(), handlers(), conditions());
    }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    Fields fields_;
};
class ExceptionHandler final : public UnaryLike<CompoundPlanNode> {
    using Base = UnaryLike<CompoundPlanNode>;
    struct GCArgs { PreparedOrigin origin; Base::PreparedChildren children; std::tuple<cppgc::Member<const ExceptionHandlerTriggers>, ExceptionHandlerType> fields; };
    friend struct NodeFactory<ExceptionHandler>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const ExceptionHandlerTriggers> triggers, PlanningBorrow<const CompoundBody> body, ExceptionHandlerType type) {
        if (!triggers) throw std::invalid_argument("ExceptionHandler requires triggers");
        return {capture_origin(), Base::prepare_children(access, {body}), {access.member(triggers), type}};
    }
public:
    ExceptionHandler(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const ExceptionHandlerTriggers> exception_handler_triggers() const { return CurrentAccess::get().local(fields_.get<0>()); }
    PlanningBorrow<const CompoundBody> body() const { return CurrentAccess::get().cast<const CompoundBody>(child()); }
    ExceptionHandlerType handler_type() const { return fields_.get<1>(); }
    Attributes output() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ExceptionHandler"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return triggers_text() + ',' + body()->as_code() + ',' + quote_json(handler_type() == ExceptionHandlerType::EXIT ? "EXIT" : "CONTINUE"); }
    JsonFields json_fields() const override { return {{"exceptionHandlerTriggers", triggers_text()}, {"body", body()->to_json()}, {"handlerType", quote_json(handler_type() == ExceptionHandlerType::EXIT ? "EXIT" : "CONTINUE")}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("ExceptionHandler requires one body");
        auto access = CurrentAccess::get(); const auto body = access.cast<const CompoundBody>(children[0]);
        if (!body) throw std::invalid_argument("ExceptionHandler requires CompoundBody");
        return NodeFactory<ExceptionHandler>::make(access, exception_handler_triggers(), body, handler_type());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("ExceptionHandler has no Product expressions");
        return copy_with_children({body()});
    }
    bool same_parameters(const LogicalPlan &plan) const override { const auto &other = static_cast<const ExceptionHandler &>(plan); return exception_handler_triggers() == other.exception_handler_triggers() && handler_type() == other.handler_type(); }
    size_t parameter_hash() const override { return CurrentAccess::get().identity_hash(exception_handler_triggers()) * 31 + static_cast<size_t>(handler_type()); }
private:
    std::string triggers_text() const { return quote_json("ExceptionHandlerTriggers@" + std::to_string(CurrentAccess::get().identity_hash(exception_handler_triggers()))); }
    PlanningFields<cppgc::Member<const ExceptionHandlerTriggers>, ExceptionHandlerType> fields_;
};
inline CompoundBody::GCArgs CompoundBody::prepare(PlanningOwnerAccess &access, Children collection, std::optional<std::string> label,
        bool is_scope, HandlerRefs handlers, PlanningBorrow<const ScriptingConditions> conditions) {
    for (const auto &statement : collection) if (!statement || !dynamic_cast<const CompoundPlanStatement *>(&*statement))
        throw std::invalid_argument("CompoundBody collection requires CompoundPlanStatement");
    scripting_detail::StoredPlans stored_handlers;
    for (const auto &handler : handlers) { if (!handler) throw std::invalid_argument("CompoundBody requires nonnull ExceptionHandler"); stored_handlers.push_back(access.member(LogicalPlan::Ptr(handler))); }
    if (!conditions) conditions = NodeFactory<ScriptingConditions>::make(access);
    return {capture_origin(), Fields(std::make_tuple(scripting_detail::store(access, collection), std::move(label), is_scope, std::move(stored_handlers), access.member(conditions)))};
}
inline CompoundBody::HandlerRefs CompoundBody::handlers() const {
    auto access = CurrentAccess::get(); HandlerRefs result;
    for (const auto &handler : fields_.get<3>()) result.push_back(access.cast<const ExceptionHandler>(access.local(handler)));
    return result;
}
inline LogicalPlan::Ptr CompoundBody::clone() const {
    return CurrentOrigin::with_origin(origin(), [&]() -> Ptr {
        auto access = CurrentAccess::get(); const auto original = collection(); Children copied;
        for (const auto &child : original) copied.push_back(child->clone());
        HandlerRefs copied_handlers;
        for (const auto &handler : handlers()) copied_handlers.push_back(access.cast<const ExceptionHandler>(scripting_detail::clone_hidden(handler, original)));
        // Native Product reconstruction preserves map content in its expected
        // managed container rather than using JVM reflective Map coercion.
        const auto copied_conditions = NodeFactory<ScriptingConditions>::make(access, conditions()->values());
        const auto result = NodeFactory<CompoundBody>::make(access, std::move(copied), label(), is_scope(), std::move(copied_handlers), copied_conditions);
        result->copy_tags_from(*this); return result;
    });
}
inline bool CompoundBody::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const CompoundBody &>(plan); const auto a = handlers(), b = other.handlers();
    if (label() != other.label() || is_scope() != other.is_scope() || conditions()->values() != other.conditions()->values() || a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
    return true;
}
inline size_t CompoundBody::parameter_hash() const {
    size_t hash = scripting_detail::text_hash(label()) * 31 + is_scope();
    hash = hash * 31 + scripting_detail::properties_hash(conditions()->values());
    for (const auto &handler : handlers()) hash = hash * 31 + handler->hash_code();
    return hash;
}
inline std::string CompoundBody::code_arguments() const {
    return scripting_detail::nodes(collection(), true) + ',' + scripting_detail::text(label()) + ',' + (is_scope() ? "true" : "false") + ',' + scripting_detail::nodes(handlers(), true) + ',' + scripting_detail::properties(conditions()->values());
}
inline CompoundBody::JsonFields CompoundBody::json_fields() const {
    return {{"collection", scripting_detail::nodes(collection(), false)}, {"label", scripting_detail::text(label())}, {"isScope", is_scope() ? "true" : "false"},
        {"handlers", scripting_detail::nodes(handlers(), false)}, {"conditions", scripting_detail::properties(conditions()->values())}};
}

class WhileStatement final : public BinaryLike<CompoundPlanNode> {
    using Base = BinaryLike<CompoundPlanNode>;
    struct GCArgs { PreparedOrigin origin; Base::PreparedChildren children; std::tuple<std::optional<std::string>> fields; };
    friend struct NodeFactory<WhileStatement>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const SingleStatement> condition, PlanningBorrow<const CompoundBody> body, std::optional<std::string> label) {
        return {capture_origin(), Base::prepare_children(access, {condition, body}), {std::move(label)}};
    }
public:
    WhileStatement(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const SingleStatement> condition() const { return CurrentAccess::get().cast<const SingleStatement>(left()); }
    PlanningBorrow<const CompoundBody> body() const { return CurrentAccess::get().cast<const CompoundBody>(right()); }
    const std::optional<std::string> &label() const { return fields_.get<0>(); }
    Attributes output() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "WhileStatement"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return condition()->as_code() + ',' + body()->as_code() + ',' + scripting_detail::text(label()); }
    JsonFields json_fields() const override { return {{"condition", condition()->to_json()}, {"body", body()->to_json()}, {"label", scripting_detail::text(label())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 2) throw std::invalid_argument("WhileStatement requires condition/query and body");
        auto access = CurrentAccess::get(); const auto first = access.cast<const SingleStatement>(children[0]); const auto body = access.cast<const CompoundBody>(children[1]);
        if (!first || !body) throw std::invalid_argument("WhileStatement requires SingleStatement and CompoundBody");
        return NodeFactory<WhileStatement>::make(access, first, body, label());
    }
    Ptr copy_with_expressions(Expressions expressions) const override { if (!expressions.empty()) throw std::invalid_argument("WhileStatement has no Product expressions"); return copy_with_children({condition(), body()}); }
    bool same_parameters(const LogicalPlan &plan) const override { const auto &other = static_cast<const WhileStatement &>(plan); return label() == other.label(); }
    size_t parameter_hash() const override { return scripting_detail::text_hash(label()); }
private:
    PlanningFields<std::optional<std::string>> fields_;
};

class RepeatStatement final : public BinaryLike<CompoundPlanNode> {
    using Base = BinaryLike<CompoundPlanNode>;
    struct GCArgs { PreparedOrigin origin; Base::PreparedChildren children; std::tuple<std::optional<std::string>> fields; };
    friend struct NodeFactory<RepeatStatement>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const SingleStatement> condition, PlanningBorrow<const CompoundBody> body, std::optional<std::string> label) {
        return {capture_origin(), Base::prepare_children(access, {condition, body}), {std::move(label)}};
    }
public:
    RepeatStatement(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const SingleStatement> condition() const { return CurrentAccess::get().cast<const SingleStatement>(left()); }
    PlanningBorrow<const CompoundBody> body() const { return CurrentAccess::get().cast<const CompoundBody>(right()); }
    const std::optional<std::string> &label() const { return fields_.get<0>(); }
    Attributes output() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "RepeatStatement"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return condition()->as_code() + ',' + body()->as_code() + ',' + scripting_detail::text(label()); }
    JsonFields json_fields() const override { return {{"condition", condition()->to_json()}, {"body", body()->to_json()}, {"label", scripting_detail::text(label())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 2) throw std::invalid_argument("RepeatStatement requires condition/query and body");
        auto access = CurrentAccess::get(); const auto first = access.cast<const SingleStatement>(children[0]); const auto body = access.cast<const CompoundBody>(children[1]);
        if (!first || !body) throw std::invalid_argument("RepeatStatement requires SingleStatement and CompoundBody");
        return NodeFactory<RepeatStatement>::make(access, first, body, label());
    }
    Ptr copy_with_expressions(Expressions expressions) const override { if (!expressions.empty()) throw std::invalid_argument("RepeatStatement has no Product expressions"); return copy_with_children({condition(), body()}); }
    bool same_parameters(const LogicalPlan &plan) const override { const auto &other = static_cast<const RepeatStatement &>(plan); return label() == other.label(); }
    size_t parameter_hash() const override { return scripting_detail::text_hash(label()); }
private:
    PlanningFields<std::optional<std::string>> fields_;
};

class ForStatement final : public BinaryLike<CompoundPlanNode> {
    using Base = BinaryLike<CompoundPlanNode>;
    struct GCArgs { PreparedOrigin origin; Base::PreparedChildren children; std::tuple<std::optional<std::string>, std::optional<std::string>> fields; };
    friend struct NodeFactory<ForStatement>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const SingleStatement> query, std::optional<std::string> variable_name, PlanningBorrow<const CompoundBody> body, std::optional<std::string> label) {
        return {capture_origin(), Base::prepare_children(access, {query, body}), {std::move(variable_name), std::move(label)}};
    }
public:
    ForStatement(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const SingleStatement> query() const { return CurrentAccess::get().cast<const SingleStatement>(left()); }
    PlanningBorrow<const CompoundBody> body() const { return CurrentAccess::get().cast<const CompoundBody>(right()); }
    const std::optional<std::string> &variable_name() const { return fields_.get<0>(); }
    const std::optional<std::string> &label() const { return fields_.get<1>(); }
    Attributes output() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ForStatement"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return query()->as_code() + ',' + scripting_detail::text(variable_name()) + ',' + body()->as_code() + ',' + scripting_detail::text(label()); }
    JsonFields json_fields() const override { return {{"query", query()->to_json()}, { "variableName", scripting_detail::text(variable_name()) }, {"body", body()->to_json()}, {"label", scripting_detail::text(label())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 2) throw std::invalid_argument("ForStatement requires condition/query and body");
        auto access = CurrentAccess::get(); const auto first = access.cast<const SingleStatement>(children[0]); const auto body = access.cast<const CompoundBody>(children[1]);
        if (!first || !body) throw std::invalid_argument("ForStatement requires SingleStatement and CompoundBody");
        return NodeFactory<ForStatement>::make(access, first, variable_name(), body, label());
    }
    Ptr copy_with_expressions(Expressions expressions) const override { if (!expressions.empty()) throw std::invalid_argument("ForStatement has no Product expressions"); return copy_with_children({query(), body()}); }
    bool same_parameters(const LogicalPlan &plan) const override { const auto &other = static_cast<const ForStatement &>(plan); return variable_name() == other.variable_name() && label() == other.label(); }
    size_t parameter_hash() const override { return scripting_detail::text_hash(variable_name()) * 31 + scripting_detail::text_hash(label()); }
private:
    PlanningFields<std::optional<std::string>, std::optional<std::string>> fields_;
};

class LoopStatement final : public UnaryLike<CompoundPlanNode> {
    using Base = UnaryLike<CompoundPlanNode>;
    struct GCArgs { PreparedOrigin origin; Base::PreparedChildren children; std::tuple<std::optional<std::string>> fields; };
    friend struct NodeFactory<LoopStatement>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const CompoundBody> body, std::optional<std::string> label) {
        return {capture_origin(), Base::prepare_children(access, {body}), {std::move(label)}};
    }
public:
    LoopStatement(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const CompoundBody> body() const { return CurrentAccess::get().cast<const CompoundBody>(child()); }
    const std::optional<std::string> &label() const { return fields_.get<0>(); }
    Attributes output() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "LoopStatement"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return body()->as_code() + ',' + scripting_detail::text(label()); }
    JsonFields json_fields() const override { return {{"body", body()->to_json()}, {"label", scripting_detail::text(label())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("LoopStatement requires one body");
        auto access = CurrentAccess::get(); const auto body = access.cast<const CompoundBody>(children[0]);
        if (!body) throw std::invalid_argument("LoopStatement requires CompoundBody");
        return NodeFactory<LoopStatement>::make(access, body, label());
    }
    Ptr copy_with_expressions(Expressions expressions) const override { if (!expressions.empty()) throw std::invalid_argument("LoopStatement has no Product expressions"); return copy_with_children({body()}); }
    bool same_parameters(const LogicalPlan &plan) const override { return label() == static_cast<const LoopStatement &>(plan).label(); }
    size_t parameter_hash() const override { return scripting_detail::text_hash(label()); }
private:
    PlanningFields<std::optional<std::string>> fields_;
};

class IfElseStatement final : public CompoundPlanNode {
public:
    using Conditions = std::vector<PlanningBorrow<const SingleStatement>>;
    using Bodies = std::vector<PlanningBorrow<const CompoundBody>>;
private:
    using Fields = PlanningFields<scripting_detail::StoredPlans, size_t, bool>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<IfElseStatement>;
    static GCArgs prepare(PlanningOwnerAccess &access, Conditions conditions, Bodies bodies, PlanningBorrow<const CompoundBody> else_body) {
        if (conditions.size() != bodies.size()) throw std::invalid_argument("IfElseStatement conditions/bodies length mismatch");
        Children children;
        for (const auto &condition : conditions) children.push_back(condition);
        for (const auto &body : bodies) children.push_back(body);
        if (else_body) children.push_back(else_body);
        return {capture_origin(), Fields(std::make_tuple(scripting_detail::store(access, children), conditions.size(), bool(else_body)))};
    }
public:
    IfElseStatement(PlanningOwnerAccess &access, GCArgs &&args) noexcept : CompoundPlanNode(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    Conditions conditions() const { auto access = CurrentAccess::get(); Conditions result; for (size_t i = 0; i < fields_.get<1>(); ++i) result.push_back(access.cast<const SingleStatement>(children()[i])); return result; }
    Bodies conditional_bodies() const { auto access = CurrentAccess::get(); Bodies result; for (size_t i = 0; i < fields_.get<1>(); ++i) result.push_back(access.cast<const CompoundBody>(children()[i + fields_.get<1>()])); return result; }
    PlanningBorrow<const CompoundBody> else_body() const { return fields_.get<2>() ? CurrentAccess::get().cast<const CompoundBody>(children().back()) : PlanningBorrow<const CompoundBody>{}; }
    PlanningChildrenView<const LogicalPlan> children() const override { return this->member_view(fields_.get<0>()); }
    Attributes output() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { CompoundPlanNode::Trace(visitor); fields_.Trace(visitor); }
    Ptr clone() const override {
        return CurrentOrigin::with_origin(origin(), [&]() -> Ptr {
            auto access = CurrentAccess::get(); Conditions condition_copies; Bodies body_copies;
            for (const auto &condition : conditions()) condition_copies.push_back(access.cast<const SingleStatement>(condition->clone()));
            for (const auto &body : conditional_bodies()) body_copies.push_back(access.cast<const CompoundBody>(body->clone()));
            const auto copied_else = else_body() ? access.cast<const CompoundBody>(else_body()->clone()) : PlanningBorrow<const CompoundBody>{};
            const auto result = NodeFactory<IfElseStatement>::make(access, std::move(condition_copies), std::move(body_copies), copied_else);
            result->copy_tags_from(*this); return result;
        });
    }
    std::string node_name() const override { return "IfElseStatement"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return scripting_detail::nodes(conditions(), true) + ',' + scripting_detail::nodes(conditional_bodies(), true) + ',' + (else_body() ? else_body()->as_code() : "null"); }
    JsonFields json_fields() const override { return {{"conditions", scripting_detail::nodes(conditions(), false)}, {"conditionalBodies", scripting_detail::nodes(conditional_bodies(), false)}, {"elseBody", else_body() ? else_body()->to_json() : "null"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get(); Conditions conditions; Bodies bodies; PlanningBorrow<const CompoundBody> else_body;
        for (const auto &child : children) {
            if (const auto condition = access.cast<const SingleStatement>(child)) conditions.push_back(condition);
            if (const auto body = access.cast<const CompoundBody>(child)) bodies.push_back(body);
        }
        if (conditions.size() != bodies.size() && conditions.size() + 1 != bodies.size()) throw std::invalid_argument("IfElseStatement rewritten conditions/bodies length mismatch");
        if (conditions.size() < bodies.size()) {
            // Preserve Spark 4.0.1's actual dropRight followed by last order;
            // do not silently repair the source branch selection here.
            bodies.pop_back();
            if (bodies.empty()) throw std::out_of_range("IfElseStatement last of empty conditionalBodies");
            else_body = bodies.back();
        }
        return NodeFactory<IfElseStatement>::make(access, std::move(conditions), std::move(bodies), else_body);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("IfElseStatement has no Product expressions");
        auto access = CurrentAccess::get(); return NodeFactory<IfElseStatement>::make(access, conditions(), conditional_bodies(), else_body());
    }
    bool same_parameters(const LogicalPlan &plan) const override { const auto &other = static_cast<const IfElseStatement &>(plan); return fields_.get<1>() == other.fields_.get<1>() && fields_.get<2>() == other.fields_.get<2>(); }
    size_t parameter_hash() const override { return fields_.get<1>() * 31 + fields_.get<2>(); }
private:
    Fields fields_;
};

class SearchedCaseStatement final : public CompoundPlanNode {
public:
    using Conditions = std::vector<PlanningBorrow<const SingleStatement>>;
    using Bodies = std::vector<PlanningBorrow<const CompoundBody>>;
private:
    using Fields = PlanningFields<scripting_detail::StoredPlans, size_t, bool>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<SearchedCaseStatement>;
    static GCArgs prepare(PlanningOwnerAccess &access, Conditions conditions, Bodies bodies, PlanningBorrow<const CompoundBody> else_body) {
        if (conditions.size() != bodies.size()) throw std::invalid_argument("SearchedCaseStatement conditions/bodies length mismatch");
        Children children;
        for (const auto &condition : conditions) children.push_back(condition);
        for (const auto &body : bodies) children.push_back(body);
        if (else_body) children.push_back(else_body);
        return {capture_origin(), Fields(std::make_tuple(scripting_detail::store(access, children), conditions.size(), bool(else_body)))};
    }
public:
    SearchedCaseStatement(PlanningOwnerAccess &access, GCArgs &&args) noexcept : CompoundPlanNode(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    Conditions conditions() const { auto access = CurrentAccess::get(); Conditions result; for (size_t i = 0; i < fields_.get<1>(); ++i) result.push_back(access.cast<const SingleStatement>(children()[i])); return result; }
    Bodies conditional_bodies() const { auto access = CurrentAccess::get(); Bodies result; for (size_t i = 0; i < fields_.get<1>(); ++i) result.push_back(access.cast<const CompoundBody>(children()[i + fields_.get<1>()])); return result; }
    PlanningBorrow<const CompoundBody> else_body() const { return fields_.get<2>() ? CurrentAccess::get().cast<const CompoundBody>(children().back()) : PlanningBorrow<const CompoundBody>{}; }
    PlanningChildrenView<const LogicalPlan> children() const override { return this->member_view(fields_.get<0>()); }
    Attributes output() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { CompoundPlanNode::Trace(visitor); fields_.Trace(visitor); }
    Ptr clone() const override {
        return CurrentOrigin::with_origin(origin(), [&]() -> Ptr {
            auto access = CurrentAccess::get(); Conditions condition_copies; Bodies body_copies;
            for (const auto &condition : conditions()) condition_copies.push_back(access.cast<const SingleStatement>(condition->clone()));
            for (const auto &body : conditional_bodies()) body_copies.push_back(access.cast<const CompoundBody>(body->clone()));
            const auto copied_else = else_body() ? access.cast<const CompoundBody>(else_body()->clone()) : PlanningBorrow<const CompoundBody>{};
            const auto result = NodeFactory<SearchedCaseStatement>::make(access, std::move(condition_copies), std::move(body_copies), copied_else);
            result->copy_tags_from(*this); return result;
        });
    }
    std::string node_name() const override { return "SearchedCaseStatement"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return scripting_detail::nodes(conditions(), true) + ',' + scripting_detail::nodes(conditional_bodies(), true) + ',' + (else_body() ? else_body()->as_code() : "null"); }
    JsonFields json_fields() const override { return {{"conditions", scripting_detail::nodes(conditions(), false)}, {"conditionalBodies", scripting_detail::nodes(conditional_bodies(), false)}, {"elseBody", else_body() ? else_body()->to_json() : "null"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get(); Conditions conditions; Bodies bodies; PlanningBorrow<const CompoundBody> else_body;
        for (const auto &child : children) {
            if (const auto condition = access.cast<const SingleStatement>(child)) conditions.push_back(condition);
            if (const auto body = access.cast<const CompoundBody>(child)) bodies.push_back(body);
        }
        if (conditions.size() != bodies.size() && conditions.size() + 1 != bodies.size()) throw std::invalid_argument("SearchedCaseStatement rewritten conditions/bodies length mismatch");
        if (conditions.size() < bodies.size()) {
            // Preserve Spark 4.0.1's actual dropRight followed by last order;
            // do not silently repair the source branch selection here.
            bodies.pop_back();
            if (bodies.empty()) throw std::out_of_range("SearchedCaseStatement last of empty conditionalBodies");
            else_body = bodies.back();
        }
        return NodeFactory<SearchedCaseStatement>::make(access, std::move(conditions), std::move(bodies), else_body);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("SearchedCaseStatement has no Product expressions");
        auto access = CurrentAccess::get(); return NodeFactory<SearchedCaseStatement>::make(access, conditions(), conditional_bodies(), else_body());
    }
    bool same_parameters(const LogicalPlan &plan) const override { const auto &other = static_cast<const SearchedCaseStatement &>(plan); return fields_.get<1>() == other.fields_.get<1>() && fields_.get<2>() == other.fields_.get<2>(); }
    size_t parameter_hash() const override { return fields_.get<1>() * 31 + fields_.get<2>(); }
private:
    Fields fields_;
};

class SimpleCaseStatement final : public CompoundPlanNode {
public:
    using Bodies = std::vector<PlanningBorrow<const CompoundBody>>;
private:
    using StoredExpressions = std::vector<cppgc::Member<const Expression>>;
    using Fields = PlanningFields<StoredExpressions, scripting_detail::StoredPlans, cppgc::Member<const CompoundBody>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<SimpleCaseStatement>;
    static GCArgs prepare(PlanningOwnerAccess &access, Expression::Ptr case_variable, Expressions conditions, Bodies bodies, PlanningBorrow<const CompoundBody> else_body) {
        if (!case_variable || conditions.empty() || conditions.size() != bodies.size()) throw std::invalid_argument("SimpleCaseStatement requires nonempty conditions matching bodies");
        StoredExpressions stored{access.member(case_variable)};
        for (const auto &condition : conditions) { if (!condition) throw std::invalid_argument("SimpleCaseStatement requires nonnull conditions"); stored.push_back(access.member(condition)); }
        Children children; for (const auto &body : bodies) children.push_back(body);
        return {capture_origin(), Fields(std::make_tuple(std::move(stored), scripting_detail::store(access, children), access.member(else_body)))};
    }
public:
    SimpleCaseStatement(PlanningOwnerAccess &access, GCArgs &&args) noexcept : CompoundPlanNode(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    Expression::Ptr case_variable_expression() const { return CurrentAccess::get().local(fields_.get<0>()[0]); }
    Expressions condition_expressions() const { auto access = CurrentAccess::get(); Expressions result; for (size_t i = 1; i < fields_.get<0>().size(); ++i) result.push_back(access.local(fields_.get<0>()[i])); return result; }
    Bodies conditional_bodies() const { auto access = CurrentAccess::get(); Bodies result; for (const auto &child : children()) result.push_back(access.cast<const CompoundBody>(child)); return result; }
    PlanningBorrow<const CompoundBody> else_body() const { return CurrentAccess::get().local(fields_.get<2>()); }
    PlanningChildrenView<const LogicalPlan> children() const override { return this->member_view(fields_.get<1>()); }
    Attributes output() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { CompoundPlanNode::Trace(visitor); fields_.Trace(visitor); }
    Ptr clone() const override {
        return CurrentOrigin::with_origin(origin(), [&]() -> Ptr {
            auto access = CurrentAccess::get(); Bodies copied; const auto original = conditional_bodies();
            Children old_children(original.begin(), original.end());
            for (const auto &body : original) copied.push_back(access.cast<const CompoundBody>(body->clone()));
            const auto copied_else = else_body() ? access.cast<const CompoundBody>(scripting_detail::clone_hidden(else_body(), old_children)) : PlanningBorrow<const CompoundBody>{};
            const auto result = NodeFactory<SimpleCaseStatement>::make(access, case_variable_expression(), condition_expressions(), std::move(copied), copied_else);
            result->copy_tags_from(*this); return result;
        });
    }
    std::string node_name() const override { return "SimpleCaseStatement"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return case_variable_expression()->as_code() + ',' + scripting_detail::nodes(condition_expressions(), true) + ',' + scripting_detail::nodes(conditional_bodies(), true) + ',' + (else_body() ? else_body()->as_code() : "null"); }
    JsonFields json_fields() const override { return {{"caseVariableExpression", case_variable_expression()->to_json()}, {"conditionExpressions", scripting_detail::nodes(condition_expressions(), false)},
        {"conditionalBodies", scripting_detail::nodes(conditional_bodies(), false)}, {"elseBody", else_body() ? else_body()->to_json() : "null"}}; }
protected:
    Expressions expression_arguments() const override { auto result = condition_expressions(); result.insert(result.begin(), case_variable_expression()); return result; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get(); Bodies bodies;
        for (const auto &child : children) { const auto body = access.cast<const CompoundBody>(child); if (!body) throw std::invalid_argument("SimpleCaseStatement requires CompoundBody children"); bodies.push_back(body); }
        return NodeFactory<SimpleCaseStatement>::make(access, case_variable_expression(), condition_expressions(), std::move(bodies), else_body());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != fields_.get<0>().size()) throw std::invalid_argument("SimpleCaseStatement expression arity");
        auto access = CurrentAccess::get(); Expressions conditions(expressions.begin() + 1, expressions.end());
        return NodeFactory<SimpleCaseStatement>::make(access, expressions[0], std::move(conditions), conditional_bodies(), else_body());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const SimpleCaseStatement &>(plan); const auto a = expression_arguments(), b = other.expression_arguments();
        if (a.size() != b.size() || bool(else_body()) != bool(other.else_body())) return false;
        for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
        return !else_body() || else_body()->fast_equals(*other.else_body());
    }
    size_t parameter_hash() const override { size_t hash = else_body() ? else_body()->hash_code() * 31 + 1 : 0; for (const auto &expression : expression_arguments()) hash = hash * 31 + expression->hash_code(); return hash; }
private:
    Fields fields_;
};
} // namespace lemo::catalyst
