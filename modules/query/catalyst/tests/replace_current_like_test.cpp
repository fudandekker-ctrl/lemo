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
#include "lemo/catalyst/optimizer/replace_current_like.hpp"
#include "lemo/catalyst/expressions/current_context.hpp"
#include "lemo/catalyst/expressions/current_time.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/current_user_context.hpp"
#include "lemo/catalyst/analysis/function_registry.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <iostream>
#include <thread>
namespace {
using namespace lemo::catalyst;
void check(bool v,const char *message) { if(!v) throw std::runtime_error(message); }
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
class TestSession final : public SessionCatalog {
    struct GCArgs{BaseGCArgs base;std::tuple<std::string>fields;};friend struct NodeFactory<TestSession>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access),std::tuple<std::string>("default")};}
public:
    TestSession(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SessionCatalog::Trace(v);fields_.Trace(v);}
    std::string get_current_database()const override{return fields_.get<0>();}
    void set_current_database(const std::string &name)const override{fields_.get<0>()=name;}
    void set_current_database_with_name_check(const std::string &name,const std::function<void(const std::string &)> &check)const override{check(name);set_current_database(name);}
private:mutable PlanningFields<std::string>fields_;
};
class TestPlugin final : public CatalogPlugin {
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<TestPlugin>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    TestPlugin(PlanningOwnerAccess &access,GCArgs &&args)noexcept:CatalogPlugin(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{CatalogPlugin::Trace(v);fields_.Trace(v);}
    void initialize(std::string,CaseInsensitiveStringMap)const override{}
    std::string name()const override{return "spark_catalog";}
private:PlanningFields<>fields_;
};
class Manager final : public CatalogManager {
    struct GCArgs{BaseGCArgs base;std::tuple<size_t,size_t>fields;};friend struct NodeFactory<Manager>;
    static GCArgs prepare(PlanningOwnerAccess &access){
        auto plugin=make<TestPlugin>();auto session=make<TestSession>();auto settings=make<CatalogManagerSettings>();
        return {prepare_base(access,plugin,session,settings),{0,0}};
    }
public:
    Manager(PlanningOwnerAccess &access,GCArgs &&args)noexcept:CatalogManager(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{CatalogManager::Trace(v);fields_.Trace(v);}
    std::vector<std::string>current_namespace()const override{++fields_.get<0>();return CatalogManager::current_namespace();}
    PlanningBorrow<const CatalogPlugin> current_catalog()const override{++fields_.get<1>();return CatalogManager::current_catalog();}
    void reset_counts()const{fields_.get<0>()=0;fields_.get<1>()=0;}
    size_t namespace_reads()const{return fields_.get<0>();}size_t catalog_reads()const{return fields_.get<1>();}
private:mutable PlanningFields<size_t,size_t>fields_;
};
auto project(Expression::Children expressions) {
    Project::ProjectList outputs;
    for(auto &e:expressions) outputs.push_back(make<Alias>(e,"value"));
    return make<Project>(std::move(outputs),make<OneRowRelation>());
}
Expression::Ptr selected(const LogicalPlan::Ptr &plan,size_t i=0) {
    auto p=cast<const Project>(plan);check(bool(p),"Project expected");
    return cast<const Alias>(p->project_list()[i])->child();
}
std::string value(const LogicalPlan::Ptr &plan,size_t i=0) {
    auto literal=cast<const Literal>(selected(plan,i));check(bool(literal),"Literal expected");
    check(!literal->nullable() && literal->data_type()==duckdb::LogicalType::VARCHAR,"non-null native string result");
    return literal->value().GetValue<std::string>();
}
void contracts() {
    auto manager=make<Manager>();auto rule=make<ReplaceCurrentLike>(manager);
    auto user=make<CurrentUser>();
    check(user->resolved() && !user->foldable() && !user->nullable() &&
        dynamic_cast<const DefaultStringProducingExpression *>(&*user),"source current user traits");
    check(make<CurrentDatabase>()->pretty_name()=="current_schema" && make<CurrentCatalog>()->pretty_name()=="current_catalog","source function names");
    user->set_tag_value(FunctionRegistry::func_alias,std::string("session_user"));
    check(user->pretty_name()=="session_user" && user->get_tag_value(function_alias_tag)==std::optional<std::string>("session_user"),"one shared source functionAliasName tag");
    auto none=project({make<Literal>(duckdb::Value::INTEGER(1))});
    check(rule->apply(none)==none && manager->namespace_reads()==0 && manager->catalog_reads()==0,"unused context never read");
    check(CurrentUserContext::get_current_user_or_empty().empty(),"source empty context accessor");
    bool missing=false;
    try { rule->apply(project({user})); } catch(const std::logic_error &) { missing=true; }
    check(missing,"missing trusted session identity rejected without host fallback");
    CurrentUserContext::with_current_user(std::string("pg_alice"),[&] {
        auto input=project({user,make<CurrentUser>()});input->set_analyzed();
        auto rewritten=rule->apply(input);
        check(value(rewritten)=="pg_alice" && value(rewritten,1)=="pg_alice" && rule->apply(rewritten)==rewritten,"current user rewrite and idempotence after analyzed");
        check(manager->namespace_reads()==0 && manager->catalog_reads()==0,"user-only expression has no catalog access");
        struct ExpectedScopeFailure {};
        try { CurrentUserContext::with_current_user(std::string("pg_bob"),[&] {
            check(value(rule->apply(project({make<CurrentUser>()})))=="pg_bob","nested session identity used");
            throw ExpectedScopeFailure{};
        }); } catch(const ExpectedScopeFailure &) {}
        check(CurrentUserContext::get_current_user()=="pg_alice","exception restores outer identity");
        auto captured=CurrentUserContext::capture();bool absent=false,transferred=false;
        std::exception_ptr worker_error;
        std::thread worker([&] {
            try {
            try { CurrentUserContext::get_current_user(); } catch(const std::logic_error &) { absent=true; }
            CurrentUserContext::with_current_user(captured,[&] { transferred=CurrentUserContext::get_current_user()=="pg_alice"; });
            check(CurrentUserContext::get_current_user_or_empty().empty(),"worker scope restored");
            } catch (...) { worker_error=std::current_exception(); }
        });worker.join();if(worker_error)std::rethrow_exception(worker_error);check(absent && transferred,"C++ thread pool identity requires explicit snapshot propagation");
        auto inner=project({make<CurrentUser>()});auto scalar=make<ScalarSubquery>(inner);
        auto host=project({scalar});
        check(rule->apply(host)==host && bool(cast<const CurrentUser>(selected(inner))),"ordinary expression rule leaves held subquery to FinishAnalysis recursion");
    });
    check(CurrentUserContext::get_current_user_or_empty().empty(),"session identity never leaks outside scope");
    manager->set_current_namespace({"root","db.name","tick`name"});manager->reset_counts();
    auto names=rule->apply(project({make<CurrentDatabase>(),make<CurrentDatabase>()}));
    check(value(names)=="root.`db.name`.`tick``name`" && value(names,1)==value(names) && manager->namespace_reads()==1,"source quoted namespace computed once per apply");
    manager->set_current_namespace({"changed"});manager->reset_counts();
    check(value(rule->apply(project({make<CurrentDatabase>()})))=="changed","next apply reads fresh catalog context");
    manager->reset_counts();auto catalogs=rule->apply(project({make<CurrentCatalog>(),make<CurrentCatalog>()}));
    check(value(catalogs)=="spark_catalog" && value(catalogs,1)==value(catalogs) && manager->catalog_reads()==1 && manager->namespace_reads()==0,"source current catalog cached lazily");
    manager->set_current_namespace({});
    check(value(rule->apply(project({make<CurrentDatabase>()}))).empty(),"source empty namespace produces empty string");
    auto clock=project({make<CurrentTimestamp>()});
    check(rule->apply(clock)==clock,"other CURRENT_LIKE families untouched");
    duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));
    auto native=compiler.evaluate_constant(selected(catalogs));
    check(native==duckdb::Value("spark_catalog"),"produced Literal lowers through actual DuckDB constant evaluation");
}
void retained_catalog_manager(lemo::execution::PlanningHeapHost &host){
    auto root=host.export_root([](PlanningOwnerAccess &){
        auto manager=make<Manager>();manager->set_current_namespace({"retained","namespace"});
        return make<ReplaceCurrentLike>(manager);
    });
    host.collect();
    host.invoke([&](PlanningOwnerAccess &access){
        check(value(access.borrow(root)->apply(project({make<CurrentDatabase>()})))=="retained.namespace",
            "current-like rule retains its actual CatalogManager across owner frames and collection");
    });
    root.reset();host.collect();
}

}

static int run_contract() {
    try { lemo::execution::PlanningHeapHost host;host.invoke([](PlanningOwnerAccess &){contracts();});retained_catalog_manager(host); } catch(const std::exception &e) { ADD_FAILURE() <<e.what()<<'\n';return 1; }return 0;
    return 0;
}

TEST(CatalystReplaceCurrentLike, CurrentSessionValuesAndRetainedCatalog) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
