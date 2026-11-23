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
#include "cspark/catalyst/analysis/resolve_functions.hpp"
#include "cspark/catalyst/analysis/analysis_context.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/higher_order_functions.hpp"
#include "cspark/catalyst/expressions/aggregate/supports_ordering_within_group.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/nondeterministic.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/native_planning/catalyst_case_conversion.hpp"
#include "cspark/catalyst/expressions/window_functions.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class Session final : public SessionCatalog {
public:
    using SessionCatalog::SessionCatalog;
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) override {}
    void set_current_database_with_name_check(const std::string &name, const std::function<void(const std::string &)> &f) override { f(name); }
};
class Plugin final : public CatalogPlugin {
public:
    void initialize(std::string, CaseInsensitiveStringMap) override {}
    std::string name() const override { return "spark_catalog"; }
};
// Metadata only. There is no C++ RNG, UDF evaluator or partition state.
class RandomFixture final : public NondeterministicExpression<LeafExpression> {
public:
    explicit RandomFixture(int64_t seed) : seed_(seed) {}
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::DOUBLE; }
    std::string node_name() const override { return "MetadataRandomFixture"; }
    std::string arg_string(size_t) const override { return std::to_string(seed_); }
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &e) const override { return seed_ == static_cast<const RandomFixture &>(e).seed_; }
    size_t parameter_hash() const override { return std::hash<int64_t>{}(seed_); }
    Ptr copy_with_children(Children) const override { return std::make_shared<RandomFixture>(seed_); }
private:
    int64_t seed_;
};

// No state or computation is implemented; these functions only test analysis metadata.
class MetaAggregate final : public AggregateFunction, public SupportsOrderingWithinGroup {
public:
    MetaAggregate(Children arguments, bool mandatory=false, bool distinct=true, SortOrder::Ordering order={})
        : children_(std::move(arguments)), mandatory_(mandatory), distinct_(distinct), order_(std::move(order)) {}
    const Children &children() const override { return children_; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BOOLEAN; }
    bool nullable() const override { return true; }
    duckdb::LogicalType agg_buffer_schema() const override { throw std::logic_error("analysis requested native aggregate state"); }
    BufferAttributes agg_buffer_attributes() const override { throw std::logic_error("analysis requested state"); }
    BufferAttributes input_agg_buffer_attributes() const override { throw std::logic_error("analysis requested state"); }
    std::shared_ptr<const AggregateFunction> with_ordering_within_group(const SortOrder::Ordering &order) const override {
        return std::make_shared<MetaAggregate>(children_,mandatory_,distinct_,order);
    }
    bool ordering_filled() const override { return !order_.empty(); }
    bool is_ordering_mandatory() const override { return mandatory_; }
    bool is_distinct_supported() const override { return distinct_; }
    std::string node_name() const override { return "MetadataAggregate"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &e) const override {
        const auto &other=static_cast<const MetaAggregate &>(e);
        return mandatory_==other.mandatory_ && distinct_==other.distinct_ && order_==other.order_;
    }
    size_t parameter_hash() const override { return mandatory_+2*distinct_+4*order_.size(); }
    Ptr copy_with_children(Children children) const override { return std::make_shared<MetaAggregate>(std::move(children),mandatory_,distinct_,order_); }
private:
    Children children_; bool mandatory_,distinct_; SortOrder::Ordering order_;
};
// Window classification fixture only; native state is deliberately inaccessible.
class MetaWindowAggregate final : public AggregateFunction, public AggregateWindowFunction {
public:
    explicit MetaWindowAggregate(Children children) : children_(std::move(children)) {}
    const Children &children() const override { return children_; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BIGINT; }
    bool nullable() const override { return true; }
    duckdb::LogicalType agg_buffer_schema() const override { throw std::logic_error("window fixture has no state"); }
    BufferAttributes agg_buffer_attributes() const override { throw std::logic_error("window fixture has no state"); }
    BufferAttributes input_agg_buffer_attributes() const override { throw std::logic_error("window fixture has no state"); }
    std::string node_name() const override { return "WindowAggregateDescriptionFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<MetaWindowAggregate>(std::move(children)); }
private: const Children children_;
};
auto text() { return std::make_shared<Literal>(duckdb::Value("AbC")); }
auto yes() { return std::make_shared<Literal>(duckdb::Value::BOOLEAN(true)); }
auto integer() { return std::make_shared<Literal>(duckdb::Value::INTEGER(1)); }
auto call(std::string name, Expression::Children args={}, bool distinct=false, std::optional<Expression::Ptr> filter={},
          bool ignore=false, SortOrder::Ordering order={}, bool internal=false) {
    return std::make_shared<UnresolvedFunction>(std::vector<std::string>{std::move(name)},std::move(args),distinct,std::move(filter),ignore,std::move(order),internal);
}
auto project(Expression::Ptr expression) {
    return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::move(expression),"result")},std::make_shared<OneRowRelation>());
}
Expression::Ptr projected(const LogicalPlan::Ptr &plan) {
    const auto p=std::dynamic_pointer_cast<const Project>(plan); check(bool(p),"expected project");
    return std::dynamic_pointer_cast<const Alias>(p->project_list()[0])->child();
}
struct Fixture {
    duckdb::DuckDB database{nullptr}; duckdb::Connection connection{database};
    cspark::CatalystExpressionCompiler compiler{connection,AttributeSeq({})};
    std::shared_ptr<SimpleFunctionRegistry> builtins=std::make_shared<SimpleFunctionRegistry>(), registry=std::make_shared<SimpleFunctionRegistry>(), internal=std::make_shared<SimpleFunctionRegistry>();
    std::shared_ptr<Session> session=std::make_shared<Session>(registry,builtins);
    std::shared_ptr<CatalogManager> manager=std::make_shared<CatalogManager>(std::make_shared<Plugin>(),session);
    std::shared_ptr<RelationResolution> relations=std::make_shared<RelationResolution>(manager,[](const std::string &a,const std::string &b){return a==b;});
    std::shared_ptr<FunctionResolution> functions=std::make_shared<FunctionResolution>(manager,relations,internal);
    ResolveFunctions rule{functions};
    int builds=0;
    void add(const std::string &name, std::function<Expression::Ptr(const Expression::Children &)> build, bool builtin=false) {
        const auto info=std::make_shared<ExpressionInfo>("NativeExpressionBuilder",name);
        const auto builder=std::make_shared<FunctionRegistry::Builder>("NativeExpressionBuilder",std::move(build));
        registry->register_function(FunctionIdentifier(name),info,builder);
        if (builtin) builtins->register_function(FunctionIdentifier(name),info,builder);
    }
    void scalar(const std::string &name,CaseConversionKind kind) {
        add(name,[&,kind](const Expression::Children &args)->Expression::Ptr {
            ++builds;
            if(args.size()!=1) throw std::invalid_argument("native case fixture arity");
            return cspark::bind_native_case_conversion(connection,kind,args[0]);
        },true);
    }
};
template<class F> void error(F action,const std::string &condition,const std::string &state) {
    try { action(); } catch(const AnalysisException &e) {check(e.condition==condition && e.sql_state==state,"structured error identity");return;}
    throw std::runtime_error("expected analysis failure");
}
void binding_and_scope() {
    AnalysisContext::with_new_analysis_context([] {
        Fixture f;f.scalar("upper",CaseConversionKind::Upper);f.scalar("lower",CaseConversionKind::Lower);
        auto input=project(call("lower",{call("UPPER",{text()})}));
        auto result=f.rule.apply(input);
        check(projected(result)->resolved() && f.builds==2 && !result->analyzed(),"bottom-up native function binding without analysis acceptance");
        check(f.compiler.evaluate_constant(projected(result))==duckdb::Value("abc"),"resolved permanent expressions execute through DuckDB");
        check(f.rule.apply(result)->fast_equals(*result) && f.builds==2,"resolved tree is stable and builders are not repeated");
        check(AnalysisContext::get()->values().referred_temp_function_names->empty(),"builtin binding does not capture temp references");
        auto unresolved=project(call("upper",{std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"missing"})}));
        check(f.rule.apply(unresolved)->fast_equals(*unresolved) && f.builds==2,"unresolved arguments defer builder invocation");
        auto marked=project(call("upper",{text()}));marked->set_analyzed();
        check(f.rule.apply(marked)==marked && f.builds==2,"source analyzed subtree protection");
        f.add("Tmp",[&](const Expression::Children &)->Expression::Ptr {++f.builds;return yes();});
        check(f.functions->resolve_function(call("Tmp"))->resolved() && f.builds==3,"temp builder returns a real expression");
        check(AnalysisContext::get()->values().referred_temp_function_names->count("Tmp"),"temp capture preserves raw name spelling");
        AnalysisContext::ViewMetadata view;view.catalog_and_namespace={"spark_catalog","default"};view.referred_temp_function_names={"Tmp"};
        AnalysisContext::with_analysis_context(view,4,[&] {
            const int before=f.builds;
            check(!f.functions->resolve_builtin_or_temp_function({"tmp"},{},call("tmp")) && f.builds==before,"view temp gate precedes builder and uses captured spelling");
            check(f.functions->resolve_builtin_or_temp_function({"Tmp"},{},call("Tmp")) && f.builds==before+1,"captured temp name remains visible");
            check(f.functions->resolve_function(call("upper",{text()}))->resolved(),"builtin remains visible in captured view");
        });
        f.add("broken",[](const Expression::Children &)->Expression::Ptr {throw std::runtime_error("builder failed");});
        bool propagated=false;try{f.functions->resolve_function(call("broken"));}catch(const std::runtime_error &e){propagated=std::string(e.what())=="builder failed";}
        check(propagated && !AnalysisContext::get()->values().referred_temp_function_names->count("broken"),"builder error propagates without fallback or successful capture");
        error([&]{f.functions->resolve_function(call("upper",{text()},false,{},false,{},true));},"UNRESOLVED_ROUTINE","42883");
        bool qualified_rejected=false;
        try{f.functions->resolve_function(std::make_shared<UnresolvedFunction>(std::vector<std::string>{"default","upper"},Expression::Children{text()},false));}
        catch(const UnsupportedAnalysisPath &){qualified_rejected=true;}
        check(qualified_rejected,"qualified name does not fall back to a builtin");
        f.add("transform",[](const Expression::Children &args)->Expression::Ptr {return std::make_shared<ArrayTransform>(args.at(0),args.at(1));},true);
        auto variable=std::make_shared<UnresolvedNamedLambdaVariable>(std::vector<std::string>{"x"});
        auto lambda=std::make_shared<LambdaFunction>(variable,LambdaFunction::Arguments{variable});
        auto values=std::make_shared<Literal>(duckdb::Value::LIST(duckdb::LogicalType::INTEGER,{duckdb::Value::INTEGER(1)}));
        check(dynamic_cast<const HigherOrderFunction *>(projected(f.rule.apply(project(call("transform",{values,lambda})))).get()),
              "lambda classification occurs before general children-resolved guard");
        error([&]{f.rule.apply(project(call("not_found",{values,lambda})));},"UNRESOLVED_ROUTINE","42883");
        f.add("not_higher_order",[](const Expression::Children &)->Expression::Ptr {return yes();});
        error([&]{f.rule.apply(project(call("not_higher_order",{values,lambda})));},"INVALID_LAMBDA_FUNCTION_CALL.NON_HIGHER_ORDER_FUNCTION","42K0D");

    });
}
void clauses() {
    Fixture f;
    f.add("window_agg", [](const Expression::Children &args) -> Expression::Ptr { return std::make_shared<MetaWindowAggregate>(args); });
    const auto window_function = f.functions->resolve_function(call("window_agg"));
    check(std::dynamic_pointer_cast<const MetaWindowAggregate>(window_function) &&
        !std::dynamic_pointer_cast<const AggregateExpression>(window_function), "window aggregate classification precedes ordinary AggregateExpression wrapping");
    error([&] { f.functions->resolve_function(call("window_agg", {}, true)); }, "INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX", "42000");
    error([&] {
        try { f.functions->resolve_function(call("window_agg", {}, false, yes())); }
        catch (const AnalysisException &e) {
            check(e.parameters.at("syntax") == "FILTER clause", "window FILTER error retains source syntax parameter");
            throw;
        }
    }, "INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX", "42000");
    error([&] { f.functions->resolve_function(call("window_agg", {}, false, {}, true)); }, "INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX", "42000");
f.scalar("upper",CaseConversionKind::Upper);
    for (int clause=0;clause<3;++clause) error([&]{f.functions->resolve_function(call("upper",{text()},clause==0,clause==1?std::optional<Expression::Ptr>{yes()}:std::nullopt,clause==2));},
        "INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX","42000");
    f.add("agg",[](const Expression::Children &args)->Expression::Ptr{return std::make_shared<MetaAggregate>(args);});
    auto aggregate=std::dynamic_pointer_cast<const AggregateExpression>(f.functions->resolve_function(call("agg",{yes()},true,yes())));
    check(aggregate && aggregate->is_distinct() && aggregate->filter() && aggregate->mode()==AggregateMode::Complete,"aggregate wrapper retains distinct/filter/Complete mode");
    error([&]{f.functions->resolve_function(call("agg",{},false,integer()));},"INVALID_AGGREGATE_FILTER.NOT_BOOLEAN","42903");
    error([&]{f.functions->resolve_function(call("agg",{},false,std::make_shared<RandomFixture>(4)));},"INVALID_AGGREGATE_FILTER.NON_DETERMINISTIC","42903");

    error([&]{f.functions->resolve_function(call("agg",{},false,aggregate));},"INVALID_AGGREGATE_FILTER.CONTAINS_AGGREGATE","42903");
    auto order=std::make_shared<SortOrder>(integer(),SortDirection::ascending());
    error([&]{f.functions->resolve_function(call("upper",{text()},false,{},false,{order}));},"INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX","42000");
    f.add("ordered",[](const Expression::Children &args)->Expression::Ptr{return std::make_shared<MetaAggregate>(args,true,false);});
    error([&]{f.functions->resolve_function(call("ordered"));},"INVALID_WITHIN_GROUP_EXPRESSION.WITHIN_GROUP_MISSING","42K0K");
    // Spark Analyzer.scala:2120 visits child operators before their parents.
    // Both calls fail, so the observed error identifies the operator traversal order.
    auto child_failure=project(call("ordered"));
    auto parent_failure=std::make_shared<Project>(Project::ProjectList{
        std::make_shared<Alias>(call("upper",{text()},true),"parent")},child_failure);
    const int before_parent=f.builds;
    error([&]{f.rule.apply(parent_failure);},"INVALID_WITHIN_GROUP_EXPRESSION.WITHIN_GROUP_MISSING","42K0K");
    check(f.builds==before_parent,"child failure prevents parent native builder execution");

    error([&]{f.functions->resolve_function(call("ordered",{},true));},"INVALID_WITHIN_GROUP_EXPRESSION.DISTINCT_UNSUPPORTED","42K0K");
    auto ordered=std::dynamic_pointer_cast<const AggregateExpression>(f.functions->resolve_function(call("ordered",{},false,{},false,{order})));
    check(ordered && dynamic_cast<const SupportsOrderingWithinGroup *>(ordered->aggregate_function().get())->ordering_filled(),"WITHIN GROUP installed before AggregateExpression wrapping");
    Origin origin;origin.line=17;
    auto located=CurrentOrigin::with_origin(origin,[&]{return call("upper",{text()},true);});
    try{f.functions->resolve_function(located);throw std::runtime_error("missing error");}catch(const AnalysisException &e){check(e.origin.line==17,"validation errors keep unresolved-call position");}
}
}
int main(){try{binding_and_scope();clauses();std::cout<<"Function resolution contracts passed\n";}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
