#include "gtest_runner.hpp"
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
#include "lemo/catalyst/analysis/resolve_functions.hpp"
#include "lemo/catalyst/analysis/unresolved_generator.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/higher_order_functions.hpp"
#include "lemo/catalyst/expressions/aggregate/supports_ordering_within_group.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/nondeterministic.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/native_planning/catalyst_case_conversion.hpp"
#include "lemo/catalyst/expressions/window_functions.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <iostream>
#include <utility>
#include "lemo/native_planning/planning_connection.hpp"
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
void unresolved_generator_contract() {
    auto generator = make_node<UnresolvedGenerator>(FunctionIdentifier("explode"), Expression::Children{});
    check(!generator->resolved(), "unresolved generator must remain unresolved");
    try { (void)generator->foldable(); }
    catch (const std::logic_error &error) {
        check(std::string(error.what()).find("unresolved generator: foldable") != std::string::npos,
            "source unresolved foldability rejection");
        return;
    }
    throw std::runtime_error("unresolved generator foldability was treated as a resolved property");
}

class Session final:public SessionCatalog {
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<Session>;static GCArgs prepare(lemo::execution::PlanningOwnerAccess &access,lemo::execution::PlanningBorrow<const FunctionRegistry> registry={},lemo::execution::PlanningBorrow<const FunctionRegistry> builtin={}){return {prepare_base(access,registry,builtin)};}
public:
    Session(lemo::execution::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)){}
    std::string get_current_database()const override{return "default";}
    void set_current_database(const std::string &)const override{}
    void set_current_database_with_name_check(const std::string &name,const std::function<void(const std::string &)> &f)const override{f(name);}
};
class Plugin final:public CatalogPlugin {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Plugin>;static GCArgs prepare(lemo::execution::PlanningOwnerAccess &){return {};}
public:Plugin(lemo::execution::PlanningOwnerAccess &access,GCArgs &&)noexcept:CatalogPlugin(access){}void initialize(std::string,CaseInsensitiveStringMap)const override{}std::string name()const override{return "spark_catalog";}
};
// Metadata only. There is no C++ RNG, UDF evaluator or partition state.
class RandomFixture final : public NondeterministicExpression<LeafExpression> {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<int64_t> fields;};friend struct lemo::catalyst::NodeFactory<RandomFixture>;static GCArgs prepare(PlanningOwnerAccess &access,int64_t seed){auto origin=capture_origin();return {std::move(origin),prepare_children(access,Children{}),{seed}};}
public:
    RandomFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:NondeterministicExpression<LeafExpression>(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{NondeterministicExpression<LeafExpression>::Trace(v);fields_.Trace(v);}
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::DOUBLE; }
    std::string node_name() const override { return "MetadataRandomFixture"; }
    std::string arg_string(int32_t) const override { return std::to_string(fields_.get<0>()); }
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &e) const override { return fields_.get<0>() == static_cast<const RandomFixture &>(e).fields_.get<0>(); }
    size_t parameter_hash() const override { return std::hash<int64_t>{}(fields_.get<0>()); }
    Ptr copy_with_children(Children) const override { return make_node<RandomFixture>(fields_.get<0>()); }
private:
    PlanningFields<int64_t> fields_;
};
// No state or computation is implemented; these functions only test analysis metadata.
class MetaAggregate final : public AggregateFunction, public SupportsOrderingWithinGroup {
    struct GCArgs{PreparedOrigin origin;std::tuple<std::vector<cppgc::Member<const Expression>>,bool,bool,std::vector<cppgc::Member<const SortOrder>>> fields;};friend struct lemo::catalyst::NodeFactory<MetaAggregate>;static GCArgs prepare(PlanningOwnerAccess &access,Children arguments,bool mandatory=false,bool distinct=true,SortOrder::Ordering order={}){auto origin=capture_origin();return {std::move(origin),{FieldCodec<Children>::store(access,std::move(arguments)),mandatory,distinct,FieldCodec<SortOrder::Ordering>::store(access,std::move(order))}};}
public:MetaAggregate(PlanningOwnerAccess &access,GCArgs &&args)noexcept:AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{AggregateFunction::Trace(v);SupportsOrderingWithinGroup::Trace(v);fields_.Trace(v);}PlanningChildrenView<const Expression> children()const override{return member_view(fields_.get<0>());}Children arguments()const{auto access=CurrentAccess::get();return FieldRead<std::vector<cppgc::Member<const Expression>>>::read(access,fields_.get<0>());}SortOrder::Ordering order()const{auto access=CurrentAccess::get();return FieldRead<std::vector<cppgc::Member<const SortOrder>>>::read(access,fields_.get<3>());}
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BOOLEAN; }
    bool nullable() const override { return true; }
    duckdb::LogicalType agg_buffer_schema() const override { throw std::logic_error("analysis requested native aggregate state"); }
    BufferAttributes agg_buffer_attributes() const override { throw std::logic_error("analysis requested state"); }
    BufferAttributes input_agg_buffer_attributes() const override { throw std::logic_error("analysis requested state"); }
    PlanningBorrow<const AggregateFunction> with_ordering_within_group(const SortOrder::Ordering &order) const override {
        return make_node<MetaAggregate>(arguments(),mandatory(),distinct(),order);
    }
    bool ordering_filled() const override { return !fields_.get<3>().empty(); }
    bool is_ordering_mandatory() const override { return fields_.get<1>(); }
    bool is_distinct_supported() const override { return fields_.get<2>(); }
    std::string node_name() const override { return "MetadataAggregate"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &e) const override {
        const auto &other=static_cast<const MetaAggregate &>(e);
        return mandatory()==other.mandatory() && distinct()==other.distinct() && order()==other.order();
    }
    size_t parameter_hash() const override { return mandatory()+2*distinct()+4*fields_.get<3>().size(); }
    Ptr copy_with_children(Children children) const override { return make_node<MetaAggregate>(std::move(children),mandatory(),distinct(),order()); }
private:
    bool mandatory()const{return fields_.get<1>();}bool distinct()const{return fields_.get<2>();}
    PlanningFields<std::vector<cppgc::Member<const Expression>>,bool,bool,std::vector<cppgc::Member<const SortOrder>>> fields_;
};
// Window classification fixture only; native state is deliberately inaccessible.
class MetaWindowAggregate final : public AggregateFunction, public AggregateWindowFunction {
    struct GCArgs{PreparedOrigin origin;std::tuple<std::vector<cppgc::Member<const Expression>>> fields;};friend struct lemo::catalyst::NodeFactory<MetaWindowAggregate>;static GCArgs prepare(PlanningOwnerAccess &access,Children children){auto origin=capture_origin();return {std::move(origin),{FieldCodec<Children>::store(access,std::move(children))}};}
public:MetaWindowAggregate(PlanningOwnerAccess &access,GCArgs &&args)noexcept:AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{AggregateFunction::Trace(v);AggregateWindowFunction::Trace(v);fields_.Trace(v);}PlanningChildrenView<const Expression> children()const override{return member_view(fields_.get<0>());}
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BIGINT; }
    bool nullable() const override { return true; }
    duckdb::LogicalType agg_buffer_schema() const override { throw std::logic_error("window fixture has no state"); }
    BufferAttributes agg_buffer_attributes() const override { throw std::logic_error("window fixture has no state"); }
    BufferAttributes input_agg_buffer_attributes() const override { throw std::logic_error("window fixture has no state"); }
    std::string node_name() const override { return "WindowAggregateDescriptionFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return make_node<MetaWindowAggregate>(std::move(children)); }
private:PlanningFields<std::vector<cppgc::Member<const Expression>>> fields_;
};
auto text() { return make_node<Literal>(duckdb::Value("AbC")); }
auto yes() { return make_node<Literal>(duckdb::Value::BOOLEAN(true)); }
auto integer() { return make_node<Literal>(duckdb::Value::INTEGER(1)); }
auto call(std::string name, Expression::Children args={}, bool distinct=false, std::optional<Expression::Ptr> filter={},
          bool ignore=false, SortOrder::Ordering order={}, bool internal=false) {
    return make_node<UnresolvedFunction>(std::vector<std::string>{std::move(name)},std::move(args),distinct,std::move(filter),ignore,std::move(order),internal);
}
auto project(Expression::Ptr expression) {
    return make_node<Project>(Project::ProjectList{make_node<Alias>(std::move(expression),"result")},make_node<OneRowRelation>());
}
Expression::Ptr projected(const LogicalPlan::Ptr &plan) {
    const auto p=CurrentAccess::get().cast<const Project>(plan); check(bool(p),"expected project");
    return CurrentAccess::get().cast<const Alias>(p->project_list()[0])->child();
}
using Build=PlanningClosure<Expression::Ptr(const Expression::Children &)>;
template<class F>Build make_builder(F callback){auto access=CurrentAccess::get();return Build::make(access,std::tuple<>{},std::move(callback));}
class Builds final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<int> fields;};friend struct lemo::catalyst::NodeFactory<Builds>;static GCArgs prepare(PlanningOwnerAccess &){return {{0}};}
public:Builds(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}void increment()const{++fields_.get<0>();}int value()const{return fields_.get<0>();}
private:mutable PlanningFields<int> fields_;
};
struct Fixture {
    duckdb::DuckDB database{nullptr};lemo::NativePlanningConnection owner=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));duckdb::Connection &connection=*owner.get();
    lemo::CatalystExpressionCompiler compiler{connection,AttributeSeq({})};
    PlanningBorrow<const SimpleFunctionRegistry> builtins=make_node<SimpleFunctionRegistry>(),registry=make_node<SimpleFunctionRegistry>(),internal=make_node<SimpleFunctionRegistry>();
    PlanningBorrow<const Session> session=make_node<Session>(registry,builtins);
    PlanningBorrow<const CatalogManager> manager=make_node<CatalogManager>(make_node<Plugin>(),session);
    RelationResolution::NameComparator comparator(){auto access=CurrentAccess::get();return RelationResolution::NameComparator::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::string &a,const std::string &b)->bool{return a==b;});}
    PlanningBorrow<const RelationResolution> relations=make_node<RelationResolution>(manager,comparator());
    PlanningBorrow<const FunctionResolution> functions=make_node<FunctionResolution>(manager,relations,internal);
    PlanningBorrow<const ResolveFunctions> rule=make_node<ResolveFunctions>(functions);
    PlanningBorrow<const Builds> builds=make_node<Builds>();
    void add(const std::string &name,Build build,bool builtin=false){auto info=make_node<ExpressionInfo>("NativeExpressionBuilder",name);auto builder=make_node<FunctionRegistry::Builder>("NativeExpressionBuilder",std::move(build));registry->register_function(FunctionIdentifier(name),info,builder);if(builtin)builtins->register_function(FunctionIdentifier(name),info,builder);}
    void scalar(const std::string &name,CaseConversionKind kind){auto access=CurrentAccess::get();using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,PlanningBorrow<const Builds>,CaseConversionKind>;add(name,Build::make(access,Captures{qualify_native(owner),builds,kind},[](PlanningOwnerAccess &,const Captures &captured,const Expression::Children &args)->Expression::Ptr{std::get<1>(captured)->increment();if(args.size()!=1)throw std::invalid_argument("native case fixture arity");return lemo::bind_native_case_conversion(*std::get<0>(captured).get().get(),std::get<2>(captured),args[0]);}),true);}
};
template<class F> void error(F action,const std::string &condition,const std::string &state) {
    try { action(); } catch(const AnalysisException &e) {check(e.condition==condition && e.sql_state==state,"structured error identity");return;}
    throw std::runtime_error("expected analysis failure");
}
void binding_and_scope() {
    AnalysisContext::with_new_analysis_context([] {
        Fixture f;f.scalar("upper",CaseConversionKind::Upper);f.scalar("lower",CaseConversionKind::Lower);
        auto input=project(call("lower",{call("UPPER",{text()})}));
        auto result=f.rule->apply(input);
        check(projected(result)->resolved() && f.builds->value()==2 && !result->analyzed(),"bottom-up native function binding without analysis acceptance");
        check(f.compiler.evaluate_constant(projected(result))==duckdb::Value("abc"),"resolved permanent expressions execute through DuckDB");
        check(f.rule->apply(result)->fast_equals(*result) && f.builds->value()==2,"resolved tree is stable and builders are not repeated");
        check(AnalysisContext::get()->values().referred_temp_function_names->empty(),"builtin binding does not capture temp references");
        auto unresolved=project(call("upper",{make_node<UnresolvedAttribute>(std::vector<std::string>{"missing"})}));
        check(f.rule->apply(unresolved)->fast_equals(*unresolved) && f.builds->value()==2,"unresolved arguments defer builder invocation");
        auto marked=project(call("upper",{text()}));marked->set_analyzed();
        check(f.rule->apply(marked)==marked && f.builds->value()==2,"source analyzed subtree protection");
        auto access=CurrentAccess::get();f.add("Tmp",Build::make(access,f.builds,[](PlanningOwnerAccess &,const PlanningBorrow<const Builds> &builds,const Expression::Children &)->Expression::Ptr{builds->increment();return yes();}));
        check(f.functions->resolve_function(call("Tmp"))->resolved() && f.builds->value()==3,"temp builder returns a real expression");
        check(AnalysisContext::get()->values().referred_temp_function_names->count("Tmp"),"temp capture preserves raw name spelling");
        AnalysisContext::ViewMetadata view;view.catalog_and_namespace={"spark_catalog","default"};view.referred_temp_function_names={"Tmp"};
        AnalysisContext::with_analysis_context(view,4,[&] {
            const int before=f.builds->value();
            check(!f.functions->resolve_builtin_or_temp_function({"tmp"},{},call("tmp")) && f.builds->value()==before,"view temp gate precedes builder and uses captured spelling");
            check(f.functions->resolve_builtin_or_temp_function({"Tmp"},{},call("Tmp")) && f.builds->value()==before+1,"captured temp name remains visible");
            check(f.functions->resolve_function(call("upper",{text()}))->resolved(),"builtin remains visible in captured view");
        });
        f.add("broken",make_builder([](PlanningOwnerAccess &,const std::tuple<> &,const Expression::Children &)->Expression::Ptr{throw std::runtime_error("builder failed");}));
        bool propagated=false;try{f.functions->resolve_function(call("broken"));}catch(const std::runtime_error &e){propagated=std::string(e.what())=="builder failed";}
        check(propagated && !AnalysisContext::get()->values().referred_temp_function_names->count("broken"),"builder error propagates without fallback or successful capture");
        error([&]{f.functions->resolve_function(call("upper",{text()},false,{},false,{},true));},"UNRESOLVED_ROUTINE","42883");
        bool qualified_rejected=false;
        try{f.functions->resolve_function(make_node<UnresolvedFunction>(std::vector<std::string>{"default","upper"},Expression::Children{text()},false));}
        catch(const UnsupportedAnalysisPath &){qualified_rejected=true;}
        check(qualified_rejected,"qualified name does not fall back to a builtin");
        f.add("transform",make_builder([](PlanningOwnerAccess &,const std::tuple<> &,const Expression::Children &args)->Expression::Ptr{return make_node<ArrayTransform>(args.at(0),args.at(1));}),true);
        auto variable=make_node<UnresolvedNamedLambdaVariable>(std::vector<std::string>{"x"});
        auto lambda=make_node<LambdaFunction>(variable,LambdaFunction::Arguments{variable});
        auto values=make_node<Literal>(duckdb::Value::LIST(duckdb::LogicalType::INTEGER,{duckdb::Value::INTEGER(1)}));
        check(bool(CurrentAccess::get().cast<const HigherOrderFunction>(projected(f.rule->apply(project(call("transform",{values,lambda})))))),
              "lambda classification occurs before general children-resolved guard");
        error([&]{f.rule->apply(project(call("not_found",{values,lambda})));},"UNRESOLVED_ROUTINE","42883");
        f.add("not_higher_order",make_builder([](PlanningOwnerAccess &,const std::tuple<> &,const Expression::Children &)->Expression::Ptr{return yes();}));
        error([&]{f.rule->apply(project(call("not_higher_order",{values,lambda})));},"INVALID_LAMBDA_FUNCTION_CALL.NON_HIGHER_ORDER_FUNCTION","42K0D");

    });
}
void clauses() {
    Fixture f;
    f.add("window_agg",make_builder([](PlanningOwnerAccess &,const std::tuple<> &,const Expression::Children &args)->Expression::Ptr{ return make_node<MetaWindowAggregate>(args); }));
    const auto window_function = f.functions->resolve_function(call("window_agg"));
    check(CurrentAccess::get().cast<const MetaWindowAggregate>(window_function) &&
        !CurrentAccess::get().cast<const AggregateExpression>(window_function), "window aggregate classification precedes ordinary AggregateExpression wrapping");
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
    f.add("agg",make_builder([](PlanningOwnerAccess &,const std::tuple<> &,const Expression::Children &args)->Expression::Ptr{return make_node<MetaAggregate>(args);}));
    auto aggregate=CurrentAccess::get().cast<const AggregateExpression>(f.functions->resolve_function(call("agg",{yes()},true,yes())));
    check(aggregate && aggregate->is_distinct() && aggregate->filter() && aggregate->mode()==AggregateMode::Complete,"aggregate wrapper retains distinct/filter/Complete mode");
    error([&]{f.functions->resolve_function(call("agg",{},false,integer()));},"INVALID_AGGREGATE_FILTER.NOT_BOOLEAN","42903");
    error([&]{f.functions->resolve_function(call("agg",{},false,make_node<RandomFixture>(4)));},"INVALID_AGGREGATE_FILTER.NON_DETERMINISTIC","42903");

    error([&]{f.functions->resolve_function(call("agg",{},false,aggregate));},"INVALID_AGGREGATE_FILTER.CONTAINS_AGGREGATE","42903");
    auto order=make_node<SortOrder>(integer(),SortDirection::ascending());
    error([&]{f.functions->resolve_function(call("upper",{text()},false,{},false,{order}));},"INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX","42000");
    f.add("ordered",make_builder([](PlanningOwnerAccess &,const std::tuple<> &,const Expression::Children &args)->Expression::Ptr{return make_node<MetaAggregate>(args,true,false);}));
    error([&]{f.functions->resolve_function(call("ordered"));},"INVALID_WITHIN_GROUP_EXPRESSION.WITHIN_GROUP_MISSING","42K0K");
    // Spark Analyzer.scala:2120 visits child operators before their parents.
    // Both calls fail, so the observed error identifies the operator traversal order.
    auto child_failure=project(call("ordered"));
    auto parent_failure=make_node<Project>(Project::ProjectList{
        make_node<Alias>(call("upper",{text()},true),"parent")},child_failure);
    const int before_parent=f.builds->value();
    error([&]{f.rule->apply(parent_failure);},"INVALID_WITHIN_GROUP_EXPRESSION.WITHIN_GROUP_MISSING","42K0K");
    check(f.builds->value()==before_parent,"child failure prevents parent native builder execution");

    error([&]{f.functions->resolve_function(call("ordered",{},true));},"INVALID_WITHIN_GROUP_EXPRESSION.DISTINCT_UNSUPPORTED","42K0K");
    auto ordered=CurrentAccess::get().cast<const AggregateExpression>(f.functions->resolve_function(call("ordered",{},false,{},false,{order})));
    check(ordered && CurrentAccess::get().cast<const SupportsOrderingWithinGroup>(ordered->aggregate_function())->ordering_filled(),"WITHIN GROUP installed before AggregateExpression wrapping");
    Origin origin;origin.line=17;
    auto located=CurrentOrigin::with_origin(origin,[&]{return call("upper",{text()},true);});
    try{f.functions->resolve_function(located);throw std::runtime_error("missing error");}catch(const AnalysisException &e){check(e.origin.line==17,"validation errors keep unresolved-call position");}
}
}

TEST(CatalystResolveFunctions, UnresolvedGeneratorContract) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { unresolved_generator_contract(); });
}

TEST(CatalystResolveFunctions, BindingAndScope) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { binding_and_scope(); });
}

TEST(CatalystResolveFunctions, Clauses) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { clauses(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
