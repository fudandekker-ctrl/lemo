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
#include "cspark/catalyst/optimizer/replace_current_like.hpp"
#include "cspark/catalyst/expressions/current_context.hpp"
#include "cspark/catalyst/expressions/current_time.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/current_user_context.hpp"
#include "cspark/catalyst/analysis/function_registry.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
#include <thread>
namespace {
using namespace cspark::catalyst;
void check(bool v,const char *message) { if(!v) throw std::runtime_error(message); }
class Session final : public SessionCatalog {
public:
    std::string get_current_database() const override { return database; }
    void set_current_database(const std::string &name) override { database=name; }
    void set_current_database_with_name_check(const std::string &name,const std::function<void(const std::string &)> &check) override { check(name);database=name; }
    std::string database="default";
};
class Plugin final : public CatalogPlugin {
public:
    void initialize(std::string,CaseInsensitiveStringMap) override {}
    std::string name() const override { return "spark_catalog"; }
};
class Manager final : public CatalogManager {
public:
    Manager():CatalogManager(std::make_shared<Plugin>(),std::make_shared<Session>()) {}
    std::vector<std::string> current_namespace() override { ++namespace_reads;return CatalogManager::current_namespace(); }
    std::shared_ptr<CatalogPlugin> current_catalog() override { ++catalog_reads;return CatalogManager::current_catalog(); }
    void reset_counts() { namespace_reads=0;catalog_reads=0; }
    size_t namespace_reads=0,catalog_reads=0;
};
auto project(Expression::Children expressions) {
    Project::ProjectList outputs;
    for(auto &e:expressions) outputs.push_back(std::make_shared<Alias>(e,"value"));
    return std::make_shared<Project>(std::move(outputs),std::make_shared<OneRowRelation>());
}
Expression::Ptr selected(const LogicalPlan::Ptr &plan,size_t i=0) {
    auto p=std::dynamic_pointer_cast<const Project>(plan);check(bool(p),"Project expected");
    return std::dynamic_pointer_cast<const Alias>(p->project_list().at(i))->child();
}
std::string value(const LogicalPlan::Ptr &plan,size_t i=0) {
    auto literal=std::dynamic_pointer_cast<const Literal>(selected(plan,i));check(bool(literal),"Literal expected");
    check(!literal->nullable() && literal->data_type()==duckdb::LogicalType::VARCHAR,"non-null native string result");
    return literal->value().GetValue<std::string>();
}
void contracts() {
    auto manager=std::make_shared<Manager>(); ReplaceCurrentLike rule(manager);
    auto user=std::make_shared<CurrentUser>();
    check(user->resolved() && !user->foldable() && !user->nullable() &&
        dynamic_cast<const DefaultStringProducingExpression *>(user.get()),"source current user traits");
    check(CurrentDatabase().pretty_name()=="current_schema" && CurrentCatalog().pretty_name()=="current_catalog","source function names");
    user->set_tag_value(FunctionRegistry::func_alias,std::string("session_user"));
    check(user->pretty_name()=="session_user" && user->get_tag_value(function_alias_tag)==std::optional<std::string>("session_user"),"one shared source functionAliasName tag");
    auto none=project({std::make_shared<Literal>(duckdb::Value::INTEGER(1))});
    check(rule.apply(none)==none && manager->namespace_reads==0 && manager->catalog_reads==0,"unused context never read");
    check(CurrentUserContext::get_current_user_or_empty().empty(),"source empty context accessor");
    bool missing=false;
    try { rule.apply(project({user})); } catch(const std::logic_error &) { missing=true; }
    check(missing,"missing trusted session identity rejected without host fallback");
    CurrentUserContext::with_current_user(std::string("pg_alice"),[&] {
        auto input=project({user,std::make_shared<CurrentUser>()});input->set_analyzed();
        auto rewritten=rule.apply(input);
        check(value(rewritten)=="pg_alice" && value(rewritten,1)=="pg_alice" && rule.apply(rewritten)==rewritten,"current user rewrite and idempotence after analyzed");
        check(manager->namespace_reads==0 && manager->catalog_reads==0,"user-only expression has no catalog access");
        struct ExpectedScopeFailure {};
        try { CurrentUserContext::with_current_user(std::string("pg_bob"),[&] {
            check(value(rule.apply(project({std::make_shared<CurrentUser>()})))=="pg_bob","nested session identity used");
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
        auto inner=project({std::make_shared<CurrentUser>()});auto scalar=std::make_shared<ScalarSubquery>(inner);
        auto host=project({scalar});
        check(rule.apply(host)==host && bool(std::dynamic_pointer_cast<const CurrentUser>(selected(inner))),"ordinary expression rule leaves held subquery to FinishAnalysis recursion");
    });
    check(CurrentUserContext::get_current_user_or_empty().empty(),"session identity never leaks outside scope");
    manager->set_current_namespace({"root","db.name","tick`name"});manager->reset_counts();
    auto names=rule.apply(project({std::make_shared<CurrentDatabase>(),std::make_shared<CurrentDatabase>()}));
    check(value(names)=="root.`db.name`.`tick``name`" && value(names,1)==value(names) && manager->namespace_reads==1,"source quoted namespace computed once per apply");
    manager->set_current_namespace({"changed"});manager->reset_counts();
    check(value(rule.apply(project({std::make_shared<CurrentDatabase>()})))=="changed","next apply reads fresh catalog context");
    manager->reset_counts();auto catalogs=rule.apply(project({std::make_shared<CurrentCatalog>(),std::make_shared<CurrentCatalog>()}));
    check(value(catalogs)=="spark_catalog" && value(catalogs,1)==value(catalogs) && manager->catalog_reads==1 && manager->namespace_reads==0,"source current catalog cached lazily");
    manager->set_current_namespace({});
    check(value(rule.apply(project({std::make_shared<CurrentDatabase>()}))).empty(),"source empty namespace produces empty string");
    auto clock=project({std::make_shared<CurrentTimestamp>()});
    check(rule.apply(clock)==clock,"other CURRENT_LIKE families untouched");
    duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);
    cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));
    auto native=compiler.evaluate_constant(selected(catalogs));
    check(native==duckdb::Value("spark_catalog"),"produced Literal lowers through actual DuckDB constant evaluation");
}
}
int main() {
    try { contracts(); } catch(const std::exception &e) { std::cerr<<e.what()<<'\n';return 1; }return 0;
}
