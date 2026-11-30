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
#include "lemo/catalyst/expressions/default_string_producing_expression.hpp"
#include "lemo/catalyst/expressions/runtime_replaceable.hpp"
#include "lemo/catalyst/expressions/function_alias.hpp"
namespace lemo::catalyst {
// Spark Extract's primary constructor accepts an analyzed replacement.
// DatePart/Extract field binding is owned by the adapter, not this descriptor.
class Extract final : public InheritAnalysisRules {
    using Fields=PlanningFields<cppgc::Member<const Expression>,cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; Fields fields; };
    friend struct NodeFactory<Extract>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr field,Ptr source,Ptr replacement) {
        if(!field || !source || !replacement)throw std::invalid_argument("Extract requires field, source and analyzed replacement");
        auto origin=capture_origin();auto children=UnaryLike<RuntimeReplaceable>::prepare_children(access,{replacement});
        return {std::move(origin),std::move(children),Fields(std::make_tuple(access.member(field),access.member(source)))};
    }
public:
    Extract(PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : InheritAnalysisRules(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    Ptr field() const { auto access=execution::CurrentAccess::get();return access.local(fields_.get<0>()); }
    Ptr source() const { auto access=execution::CurrentAccess::get();return access.local(fields_.get<1>()); }
    Children parameters() const override { return {field(),source()}; }
    std::string node_name() const override { return "Extract"; }
    std::string pretty_name() const override { return get_tag_value(function_alias_tag).value_or("extract"); }
    std::string make_sql_string(const std::vector<std::string> &parameters_sql) const override {
        const auto separator=get_tag_value(function_alias_tag)==std::optional<std::string>{"date_part"}?", ":" FROM ";
        return pretty_name()+"("+parameters_sql.at(0)+separator+parameters_sql.at(1)+")";
    }
    std::string code_arguments() const override { return field()->as_code()+","+source()->as_code()+","+replacement()->as_code(); }
    JsonFields json_fields() const override { return {{"field",field()->to_json()},{"source",source()->to_json()},{"replacement",replacement()->to_json()}}; }
    void Trace(cppgc::Visitor *v) const override { InheritAnalysisRules::Trace(v);fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children children) const override {
        if(children.size()!=1)throw std::invalid_argument("Extract replacement arity");
        auto access=execution::CurrentAccess::get();return NodeFactory<Extract>::make(access,field(),source(),children[0]);
    }
    bool same_parameters(const Expression &other) const override {
        const auto &node=static_cast<const Extract &>(other);return field()->fast_equals(*node.field()) && source()->fast_equals(*node.source());
    }
    size_t parameter_hash() const override { return field()->hash_code()^(source()->hash_code()<<1); }
private:
    const Fields fields_;
};
enum class DateFieldKind { Year, YearOfWeek, Quarter, Month, DayOfMonth, DayOfYear,
    DayOfWeek, WeekDay, WeekOfYear, MonthName, DayName };
const char *date_field_node_name(DateFieldKind);
template<DateFieldKind Field> class DateFieldExpression;
class GetDateField : public ImplicitCastInputTypesExpression<UnaryExpression> {
    using Shape=ImplicitCastInputTypesExpression<UnaryExpression>;
    template<DateFieldKind> friend class DateFieldExpression;
    GetDateField(PlanningOwnerAccess &access,PreparedOrigin &&origin,PreparedChildren &&children) noexcept
        : Shape(access,std::move(origin),std::move(children)) {}
public:
    virtual DateFieldKind kind() const=0;
    InputTypes input_types() const override { return {NativeInputType::exact(duckdb::LogicalType::DATE)}; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    // Native date extraction returns NULL for infinity, even on a NOT NULL
    // input. Retain native range/errors rather than copying a JVM calendar.
    bool nullable() const override { return true; }
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
template<DateFieldKind> struct DateFieldMarker {};
template<> struct DateFieldMarker<DateFieldKind::MonthName> : DefaultStringProducingExpression {};
template<> struct DateFieldMarker<DateFieldKind::DayName> : DefaultStringProducingExpression {};
// Each fixed field has a distinct immutable node type. The two name fields
// retain the source DefaultStringProducingExpression marker; numeric fields do
// not acquire it merely because they share the C++ shape implementation.
template<DateFieldKind Field> class DateFieldExpression final : public GetDateField, public DateFieldMarker<Field> {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; };
    friend struct NodeFactory<DateFieldExpression>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr child) {
        auto origin=capture_origin();
        auto children=UnaryLike<Expression>::prepare_children(access,Children{std::move(child)});
        return {std::move(origin),std::move(children)};
    }
public:
    DateFieldExpression(PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : GetDateField(access,std::move(args.origin),std::move(args.children)) {}
    DateFieldKind kind() const override { return Field; }
    duckdb::LogicalType data_type() const override {
        return Field==DateFieldKind::MonthName || Field==DateFieldKind::DayName?
            duckdb::LogicalType::VARCHAR:duckdb::LogicalType::INTEGER;
    }
    std::string node_name() const override { return date_field_node_name(Field); }
protected:
    Ptr copy_with_children(Children children) const override {
        auto access=execution::CurrentAccess::get();
        if(children.size()!=1)throw std::invalid_argument("date field child arity");
        return NodeFactory<DateFieldExpression>::make(access,children[0]);
    }
};
using Year=DateFieldExpression<DateFieldKind::Year>;
using YearOfWeek=DateFieldExpression<DateFieldKind::YearOfWeek>;
using Quarter=DateFieldExpression<DateFieldKind::Quarter>;
using Month=DateFieldExpression<DateFieldKind::Month>;
using DayOfMonth=DateFieldExpression<DateFieldKind::DayOfMonth>;
using DayOfYear=DateFieldExpression<DateFieldKind::DayOfYear>;
using DayOfWeek=DateFieldExpression<DateFieldKind::DayOfWeek>;
using WeekDay=DateFieldExpression<DateFieldKind::WeekDay>;
using WeekOfYear=DateFieldExpression<DateFieldKind::WeekOfYear>;
using MonthName=DateFieldExpression<DateFieldKind::MonthName>;
using DayName=DateFieldExpression<DateFieldKind::DayName>;
class LastDay final : public ImplicitCastInputTypesExpression<UnaryExpression> {
    using Shape = ImplicitCastInputTypesExpression<UnaryExpression>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; };
    friend struct NodeFactory<LastDay>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr start_date) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(start_date)});
        return {std::move(origin), std::move(children)};
    }
public:
    LastDay(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    Ptr start_date() const { return child(); }
    InputTypes input_types() const override { return {NativeInputType::exact(duckdb::LogicalType::DATE)}; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::DATE; }
    // Native last_day returns NULL for infinity and can fail at the DATE edge.
    bool nullable() const override { return true; }
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "LastDay"; }
    std::string pretty_name() const override { return "last_day"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"startDate", child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("LastDay child arity");
        auto access = execution::CurrentAccess::get();
        return NodeFactory<LastDay>::make(access, children[0]);
    }
};
class DateDiff final : public ImplicitCastInputTypesExpression<BinaryExpression> {
    using Shape = ImplicitCastInputTypesExpression<BinaryExpression>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; };
    friend struct NodeFactory<DateDiff>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr end_date, Ptr start_date) {
        auto origin = capture_origin();
        auto children = BinaryLike<Expression>::prepare_children(access, Children{std::move(end_date), std::move(start_date)});
        return {std::move(origin), std::move(children)};
    }
public:
    DateDiff(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    Ptr end_date() const { return left(); }
    Ptr start_date() const { return right(); }
    InputTypes input_types() const override {
        return {NativeInputType::exact(duckdb::LogicalType::DATE), NativeInputType::exact(duckdb::LogicalType::DATE)};
    }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    bool nullable() const override { return true; }
    bool null_intolerant() const override { return true; }
    // Native DATE subtraction produces BIGINT; public INTEGER conversion is
    // checked by DuckDB rather than reproducing JVM Int overflow.
    bool throwable() const override { return true; }
    std::string node_name() const override { return "DateDiff"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + "," + right()->as_code(); }
    JsonFields json_fields() const override { return {{"endDate", left()->to_json()}, {"startDate", right()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 2) throw std::invalid_argument("DateDiff child arity");
        auto access = execution::CurrentAccess::get();
        return NodeFactory<DateDiff>::make(access, children[0], children[1]);
    }
};
class DateAdd final : public InputTypesExpression<BinaryExpression> {
    using Shape = InputTypesExpression<BinaryExpression>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<DateAdd>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr start_date, Ptr days) {
        Children input{std::move(start_date), std::move(days)};
        auto origin = capture_origin(); auto children = BinaryLike<Expression>::prepare_children(access, std::move(input));
        return {std::move(origin), std::move(children)};
    }
public:
    DateAdd(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.origin), std::move(args.children)) {}
    Ptr start_date() const { return left(); }
    Ptr days() const { return right(); }
    InputTypes input_types() const override;
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + "," + right()->as_code(); }
    JsonFields json_fields() const override { return {{"startDate", left()->to_json()}, {"days", right()->to_json()}}; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::DATE; }
    bool null_intolerant() const override { return true; }
    // DuckDB owns checked native date arithmetic; never erase its errors.
    bool throwable() const override { return true; }
    std::string node_name() const override { return "DateAdd"; }
    std::string pretty_name() const override { return "date_add"; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get(); return NodeFactory<DateAdd>::make(access, children[0], children[1]);
    }
};
class DateSub final : public InputTypesExpression<BinaryExpression> {
    using Shape = InputTypesExpression<BinaryExpression>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<DateSub>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr start_date, Ptr days) {
        Children input{std::move(start_date), std::move(days)};
        auto origin = capture_origin(); auto children = BinaryLike<Expression>::prepare_children(access, std::move(input));
        return {std::move(origin), std::move(children)};
    }
public:
    DateSub(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.origin), std::move(args.children)) {}
    Ptr start_date() const { return left(); }
    Ptr days() const { return right(); }
    InputTypes input_types() const override;
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + "," + right()->as_code(); }
    JsonFields json_fields() const override { return {{"startDate", left()->to_json()}, {"days", right()->to_json()}}; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::DATE; }
    bool null_intolerant() const override { return true; }
    // DuckDB owns checked native date arithmetic; never erase its errors.
    bool throwable() const override { return true; }
    std::string node_name() const override { return "DateSub"; }
    std::string pretty_name() const override { return "date_sub"; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get(); return NodeFactory<DateSub>::make(access, children[0], children[1]);
    }
};
} // namespace lemo::catalyst
