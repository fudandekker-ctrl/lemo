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
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/plans/logical/v2_resolution_plans.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/sql_scripting_local_variable_manager.hpp"
#include <chrono>
#include <future>
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args) {
    auto access=lemo::execution::CurrentAccess::get();
    return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);
}

using namespace lemo::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
VariableDefinition definition(const std::string &name, int value) {
    return {Identifier::of({"session"}, name), "DEFAULT " + std::to_string(value),
            make_node<Literal>(duckdb::Value::INTEGER(value))};
}
class Plugin final : public CatalogPlugin {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Plugin>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    Plugin(PlanningOwnerAccess &access,GCArgs &&)noexcept:CatalogPlugin(access){}
    void initialize(std::string,CaseInsensitiveStringMap)const override{}
    std::string name()const override{return "spark_catalog";}
};
class Session final : public SessionCatalog {
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<Session>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access)};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)){}
    std::string get_current_database()const override{return "default";}
    void set_current_database(const std::string &)const override{}
    void set_current_database_with_name_check(const std::string &name,const std::function<void(const std::string &)> &check_name)const override{check_name(name);}
};
void state_and_errors() {
    auto manager=make_node<TempVariableManager>();
    check(manager->is_empty() && !manager->get({"missing"}) && !manager->remove({"missing"}), "initial state and absent get/remove");
    auto first = definition("v", 1), replacement = definition("v", 2);
    manager->create({"v"}, first, false);
    auto saved = manager->get({"system", "session", "v"});
    check(saved && saved->identifier!=first.identifier && saved->identifier->equals(*first.identifier) &&
          saved->identifier->name()=="v" && saved->identifier->name_space()==std::vector<std::string>{"session"} &&
          manager->get({"v"}).value().identifier==saved->identifier && CurrentAccess::get().same_identity(saved->current_value,first.current_value) &&
          saved->default_value_sql == "DEFAULT 1", "qualified lookup snapshots native identifier metadata, keeps its internal payload identity and preserves the exact managed Literal");
    try {
        manager->create({"session", "v"}, replacement, false);
        throw std::runtime_error("duplicate create accepted");
    } catch (const AnalysisException &e) {
        check(e.condition == "VARIABLE_ALREADY_EXISTS" && e.sql_state == "42723" &&
              e.parameters.at("variableName") == "`system`.`session`.`v`", "source duplicate identity and qualified diagnostic");
    }
    check(manager->get({"v"}).value().current_value == first.current_value, "duplicate rejection leaves original value");
    manager->create({"system", "session", "v"}, replacement, true);
    check(manager->get({"v"}).value().current_value == replacement.current_value && saved->current_value == first.current_value,
          "replace publishes new definition without changing previously returned snapshot");
    manager->set({"session", "v"}, first);
    check(manager->get({"v"}).value().current_value == first.current_value, "set existing variable");
    manager->create({"V"}, replacement, false);
    check(manager->get({"V"}).value().current_value == replacement.current_value, "manager names remain case sensitive");
    try {
        manager->set({"other", "absent"}, replacement);
        throw std::runtime_error("set absent accepted");
    } catch (const AnalysisException &e) {
        check(e.condition == "UNRESOLVED_VARIABLE" && e.sql_state == "42883" &&
              e.parameters.at("variableName") == "`other`.`absent`" && e.parameters.at("searchPath") == "`SYSTEM`.`SESSION`",
              "set absent preserves source multipart name and search path");
    }
    check(!manager->get({"absent"}), "failed set does not insert");
    check(manager->remove({"session", "v"}) && !manager->remove({"v"}) && !manager->is_empty(), "remove reports existence, other case survives");
    manager->clear();
    check(manager->is_empty(), "clear removes every definition");
    for (int operation = 0; operation != 4; ++operation) {
        try {
            if (operation == 0) manager->create({}, first, false);
            if (operation == 1) manager->set({}, first);
            if (operation == 2) manager->get({});
            if (operation == 3) manager->remove({});
            throw std::runtime_error("empty parts accepted");
        } catch (const std::invalid_argument &) {}
    }
    const bool empty_before = manager->is_empty();
    auto qualified = manager->qualify("MiXeD.name");
    check(qualified->catalog() == FakeSystemCatalog::instance() && qualified->identifier()->name_space() == std::vector<std::string>{"session"} &&
          qualified->identifier()->name() == "MiXeD.name" && manager->is_empty() == empty_before,
          "source qualification returns system/session metadata without normalizing, parsing or mutating variable state");
}
void catalog_ownership_and_atomic_create(lemo::execution::PlanningHeapHost &host){
    auto root=host.export_root([](PlanningOwnerAccess &access){
        auto plugin=NodeFactory<Plugin>::make(access);auto session=NodeFactory<Session>::make(access);
        auto first=NodeFactory<CatalogManager>::make(access,plugin,session),second=NodeFactory<CatalogManager>::make(access,plugin,session);
        const auto manager=first->temp_variable_manager();manager->create({"held"},definition("held",1),false);first->reset();
        check(access.same_identity(first->temp_variable_manager(),manager) && !manager->is_empty() && second->temp_variable_manager()->is_empty(),"source CatalogManager owns one manager; catalog reset does not clear session variables or share across managers");
        manager->clear();return first;
    });
    const auto dispatcher=host.dispatcher();std::vector<std::future<bool>> attempts;
    for(int i=0;i<8;++i)attempts.push_back(std::async(std::launch::async,[dispatcher,&root,i]{return dispatcher.invoke([&](PlanningOwnerAccess &access){
        try{access.borrow(root)->temp_variable_manager()->create({"race"},definition("race",i),false);return true;}
        catch(const AnalysisException &e){check(e.condition=="VARIABLE_ALREADY_EXISTS","race rejects only duplicate");return false;}
    });}));
    size_t winners=0;for(auto &attempt:attempts)winners+=attempt.get();
    host.invoke([&](PlanningOwnerAccess &access){check(winners==1 && access.borrow(root)->temp_variable_manager()->get({"race"}).has_value(),"owner queue admits exactly one of the concurrent creators");});
}
void lexical_context() {
    using Context = SqlScriptingLocalVariableManager;
    auto outer=make_node<TempVariableManager>(),inner=make_node<TempVariableManager>();
    outer->create({"v"}, definition("v", 1), false);
    auto handle = Context::create(outer);
    check(!Context::get(), "creating handle does not install state");
    for (int reuse = 0; reuse != 2; ++reuse) {
        int result = handle->run_with([&] {
            check(Context::get() == outer && !Context::get()->is_empty(), "outer state visible");
            Context::create(inner)->run_with([&] { check(Context::get() == inner && Context::get()->is_empty(), "nested manager replaces current state"); });
            check(Context::get() == outer, "nested return restores outer");
            Context::create(nullptr)->run_with([] { check(!Context::get(), "null handle lexically clears state"); });
            check(Context::get() == outer, "null scope restores outer");
            try {
                Context::create(inner)->run_with([] { throw std::domain_error("body failure"); });
                throw std::runtime_error("body exception swallowed");
            } catch (const std::domain_error &) {}
            check(Context::get() == outer, "exception restores outer manager");
            return 7;
        });
        check(result == 7 && !Context::get(), "run_with returns body result and restores absent state");
    }
    int value = 3;
    int &reference = handle->run_with([&]() -> int & { return value; });
    check(&reference == &value && !Context::get(), "reference results preserved across restore");
}
void lexical_dispatch_and_host_isolation(lemo::execution::PlanningHeapHost &host){
    using Context=SqlScriptingLocalVariableManager;
    auto manager_root=host.export_root([](PlanningOwnerAccess &access){auto outer=NodeFactory<TempVariableManager>::make(access);outer->create({"v"},definition("v",1),false);return outer;});
    auto handle_root=host.export_root([&](PlanningOwnerAccess &access){return Context::create(access.borrow(manager_root));});
    const auto dispatcher=host.dispatcher();
    for(int reuse=0;reuse<2;++reuse){
        auto worker=std::async(std::launch::async,[dispatcher,&handle_root,&manager_root]{return dispatcher.invoke([&](PlanningOwnerAccess &access){
            check(!Context::get(),"new owner invocation starts with absent lexical context");auto handle=access.borrow(handle_root);
            handle->run_with([&]{
                const auto outer=Context::get();check(access.same_identity(outer,access.borrow(manager_root)) && !outer->is_empty(),"explicit handle root installs the exact retained manager from another caller thread");
                auto inner=NodeFactory<TempVariableManager>::make(access);
                Context::create(inner)->run_with([&]{check(Context::get()==inner,"worker has its own nested lexical context");});
                check(Context::get()==outer,"nested worker scope restores the exact outer manager");
            });
            check(!Context::get(),"worker invocation restores initial absent state");return true;
        });});check(worker.get(),"cross-frame rooted handle is reusable");
    }
    lemo::execution::PlanningHeapHost independent;
    std::promise<void> outer_active, independent_done;
    auto outer_ready=outer_active.get_future();auto other_finished=independent_done.get_future();
    auto original=std::async(std::launch::async,[&]{
        bool announced=false;
        try { host.invoke([&](PlanningOwnerAccess &access){access.borrow(handle_root)->run_with([&]{
            const auto outer=Context::get();outer_active.set_value();announced=true;
            // A two-host handshake needs no simulated elapsed time; five seconds
            // bounds scheduler progress inside the unchanged 30-second CTest limit.
            check(other_finished.wait_for(std::chrono::seconds(5)) == std::future_status::ready,
                "independent host did not finish while original lexical context was active (5s)");
            check(Context::get()==outer,"another host cannot alter the active original manager");
        });check(!Context::get(),"original host also restores absence");}); }
        catch (...) {if(!announced)outer_active.set_exception(std::current_exception());throw;}
    });
    try {
        check(outer_ready.wait_for(std::chrono::seconds(5)) == std::future_status::ready,
            "original host did not announce active lexical context (5s)");
        outer_ready.get();
        independent.invoke([](PlanningOwnerAccess &other){check(!Context::get(),"another host does not inherit current lexical context");auto local=NodeFactory<TempVariableManager>::make(other);Context::create(local)->run_with([&]{check(Context::get()==local,"another host owns its independent current manager");});check(!Context::get(),"another host restores its absent context");});
        independent_done.set_value();
    } catch (...) {independent_done.set_value();original.wait();throw;}
    original.get();
}

} // namespace

TEST(CatalystVariableManager, StateAndErrors) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { state_and_errors(); });
}

TEST(CatalystVariableManager, LexicalContext) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { lexical_context(); });
}

TEST(CatalystVariableManager, CatalogOwnershipAndAtomicCreate) {
    lemo::execution::PlanningHeapHost host;
    catalog_ownership_and_atomic_create(host);
}

TEST(CatalystVariableManager, LexicalDispatchAndHostIsolation) {
    lemo::execution::PlanningHeapHost host;
    lexical_dispatch_and_host_isolation(host);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
