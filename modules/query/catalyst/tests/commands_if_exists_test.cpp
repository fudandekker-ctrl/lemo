#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/analysis/resolve_commands_with_if_exists.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/analysis/resolve_functions.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/catalog/session_catalog.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/plans/logical/v2_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_resolution_plans.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
namespace c=lemo::catalyst;
using LP=c::LogicalPlan::Ptr;
using Names=std::vector<std::string>;
void check(bool value,const char *message) { if(!value)throw std::runtime_error(message); }
template<class F> void rejects(F action,const char *message) {
    try { action(); } catch(const std::exception &e) { if(std::string(e.what()).find(message)!=std::string::npos)return;throw; }
    throw std::runtime_error("missing expected rejection");
}
class Events final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<std::vector<std::string>> fields;};friend struct lemo::catalyst::NodeFactory<Events>;static GCArgs prepare(lemo::execution::PlanningOwnerAccess &){return {{std::vector<std::string>{}}};}
public:Events(lemo::execution::PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}void append(std::string event)const{fields_.get<0>().push_back(std::move(event));}const std::vector<std::string> &values()const{return fields_.get<0>();}
private:mutable c::PlanningFields<std::vector<std::string>> fields_;
};
class Observer final:public c::Rule<c::LogicalPlan> {
    struct GCArgs{std::string name;std::tuple<cppgc::Member<const Events>> fields;};friend struct lemo::catalyst::NodeFactory<Observer>;static GCArgs prepare(lemo::execution::PlanningOwnerAccess &access,lemo::execution::PlanningBorrow<const Events> events){return {"PostHocObserver",{access.member(events)}};}
public:Observer(lemo::execution::PlanningOwnerAccess &access,GCArgs &&args)noexcept:Rule(access,std::move(args.name)),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{Rule<c::LogicalPlan>::Trace(v);fields_.Trace(v);}Ptr apply(const Ptr &plan)const override{auto access=lemo::execution::CurrentAccess::get();access.local(fields_.get<0>())->append(plan->node_name());return plan;}
private:c::PlanningFields<cppgc::Member<const Events>> fields_;
};
class Host final:public c::Analyzer {
    struct GCArgs{BaseGCArgs base;std::tuple<cppgc::Member<const Events>,cppgc::Member<const Observer>,bool,int> fields;};friend struct lemo::catalyst::NodeFactory<Host>;
    static GCArgs prepare(lemo::execution::PlanningOwnerAccess &access,bool extension=false,lemo::execution::PlanningBorrow<const c::CatalogManager> manager={}){auto base=prepare_base(access,manager);auto events=make_node<Events>();auto observer=make_node<Observer>(events);return {std::move(base),{access.member(events),access.member(observer),extension,0}};}
public:
    Host(lemo::execution::PlanningOwnerAccess &access,GCArgs &&args)noexcept:Analyzer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Analyzer::Trace(v);fields_.Trace(v);}
    const std::vector<std::string> &events()const{auto access=lemo::execution::CurrentAccess::get();return access.local(fields_.get<0>())->values();}int checks()const{return fields_.get<3>();}
    Batch post_hoc()const{return post_hoc_resolution_batch();}
    std::vector<lemo::execution::PlanningBorrow<const c::Rule<c::LogicalPlan>>> post_hoc_resolution_rules()const override{auto access=lemo::execution::CurrentAccess::get();if(fields_.get<2>())return {access.local(fields_.get<1>())};return {};}
    std::vector<ExtendedCheck> extended_check_rules()const override{auto access=lemo::execution::CurrentAccess::get();return {ExtendedCheck::make(access,local_self<Host>(),[](lemo::execution::PlanningOwnerAccess &,const lemo::execution::PlanningBorrow<const Host> &captured,const LP &){++captured->fields_.get<3>();})};}
protected:
    bool is_view(const Names &)const override{throw c::UnsupportedAnalysisPath("command fixture has no view catalog");}
    std::vector<Batch>batches()const override{return {post_hoc_resolution_batch(),handle_special_command_batch()};}
private:mutable c::PlanningFields<cppgc::Member<const Events>,cppgc::Member<const Observer>,bool,int> fields_;
};
class Session final:public c::SessionCatalog {
    struct GCArgs { BaseGCArgs base; };
    friend struct lemo::catalyst::NodeFactory<Session>;
    static GCArgs prepare(lemo::execution::PlanningOwnerAccess &access,
            lemo::execution::PlanningBorrow<const c::FunctionRegistry> registry,
            lemo::execution::PlanningBorrow<const c::FunctionRegistry> builtin) {
        return {prepare_base(access, registry, builtin, make_node<c::SimpleTableFunctionRegistry>(),
            make_node<c::SimpleTableFunctionRegistry>())};
    }
public:
    Session(lemo::execution::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)){}
    std::string get_current_database()const override{return "default";}
    void set_current_database(const std::string &)const override{throw c::UnsupportedAnalysisPath("fixture database writes");}
    void set_current_database_with_name_check(const std::string &,const std::function<void(const std::string &)> &)const override{throw c::UnsupportedAnalysisPath("fixture database writes");}
};
class Plugin final:public c::CatalogPlugin {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Plugin>;static GCArgs prepare(lemo::execution::PlanningOwnerAccess &){return {};}
public:Plugin(lemo::execution::PlanningOwnerAccess &access,GCArgs &&)noexcept:CatalogPlugin(access){}void initialize(std::string,c::CaseInsensitiveStringMap)const override{}std::string name()const override{return "spark_catalog";}
};
lemo::execution::PlanningBorrow<const c::UnresolvedFunctionName> function_name() {
    return make_node<c::UnresolvedFunctionName>(Names{"f"},"DROP FUNCTION",true,std::optional<std::string>{"persistent required"},Names{"catalog","namespace","f"});
}
void source_rewrite_contract() {
    auto rule=make_node<c::ResolveCommandsWithIfExists>();
    auto relation=make_node<c::UnresolvedRelation>(Names{"schema","MissingTable"});
    auto uncache=make_node<c::UncacheTable>(relation,true);
    auto noop=lemo::execution::CurrentAccess::get().cast<const c::NoopCommand>(rule->apply(uncache));
    check(noop&&noop->command_name()=="UNCACHE TABLE"&&noop->multipart_identifier()==relation->multipart_identifier()&&noop->resolved()&&noop->output().empty(),"source uncache ifExists becomes typed resolved empty-output NoopCommand");
    auto uncache_false=make_node<c::UncacheTable>(relation,false);check(rule->apply(uncache_false)==uncache_false&&!uncache_false->resolved(),"without IF EXISTS unresolved uncache is not suppressed");
    auto function=function_name();auto drop=make_node<c::DropFunction>(function,true);
    auto drop_noop=lemo::execution::CurrentAccess::get().cast<const c::NoopCommand>(rule->apply(drop));
    check(drop_noop&&drop_noop->command_name()=="DROP FUNCTION"&&drop_noop->multipart_identifier()==Names{"f"},"source drop uses original identifier, not possible qualified name");
    auto drop_false=make_node<c::DropFunction>(function,false);check(rule->apply(drop_false)==drop_false&&!drop_false->resolved(),"without IF EXISTS unresolved function is not suppressed");
    auto leaf=make_node<c::LocalRelation>(c::LogicalPlan::Attributes{});
    auto resolved=make_node<c::UncacheTable>(leaf,true);check(rule->apply(resolved)==resolved,"resolved uncache target remains a real command");
    auto resolved_function=make_node<c::DropFunction>(leaf,true);check(rule->apply(resolved_function)==resolved_function,"resolved target does not become NoopCommand");
    auto other=make_node<c::UnresolvedNamespace>(Names{"namespace"});
    auto unrelated=make_node<c::DropFunction>(other,true);check(rule->apply(unrelated)==unrelated,"unresolved alone is insufficient without exact source target class");
    auto wrapped=make_node<c::SubqueryAlias>("wrapped",relation);auto not_direct=make_node<c::UncacheTable>(wrapped,true);
    check(rule->apply(not_direct)==not_direct,"source matcher does not search through wrappers for unresolved target");
    auto analyzed=make_node<c::DropFunction>(function,true);analyzed->set_analyzed();check(rule->apply(analyzed)==analyzed,"source AnalysisHelper analyzed protection");
    check(rule->apply(noop)==noop,"NoopCommand is a fixed point, not another unresolved command");
}
void permanent_descriptors_and_analysis() {
    auto function=function_name();auto clone=lemo::execution::CurrentAccess::get().cast<const c::UnresolvedFunctionName>(function->clone());
    check(clone&&clone->fast_equals(*function)&&clone->command_name()=="DROP FUNCTION"&&clone->require_persistent()&&clone->func_type_mismatch_hint()==std::optional<std::string>("persistent required")&&clone->possible_qualified_name()==std::optional<Names>(Names{"catalog","namespace","f"}),"unresolved command function preserves every source field");
    check(!function->resolved()&&function->tree_pattern_bits().contains_pattern(c::TreePattern::UNRESOLVED_FUNC),"source unresolved function-name role is distinct from function-call expression");
    auto changed=make_node<c::UnresolvedFunctionName>(Names{"f"},"DROP FUNCTION",true,std::optional<std::string>{},Names{"catalog","namespace","f"});
    check(!function->fast_equals(*changed),"mismatch hint participates in structural identity");
    auto leaf=make_node<c::LocalRelation>(c::LogicalPlan::Attributes{});auto uncache=make_node<c::UncacheTable>(leaf,true);
    check(uncache->children().size()==1&&uncache->inner_children().empty()&&!uncache->is_analyzed(),"source UncacheTable exposes target during analysis");
    auto copied=lemo::execution::CurrentAccess::get().cast<const c::UncacheTable>(uncache->clone());check(copied&&copied->fast_equals(*uncache)&&copied->if_exists(),"unanalysed command clone retains flags and target");
    auto host=make_node<Host>();auto result=lemo::execution::CurrentAccess::get().cast<const c::UncacheTable>(host->execute(uncache));
    check(result&&result->is_analyzed()&&result->children().empty()&&result->inner_children().size()==1&&result->table()==leaf&&host->checks()==1,"actual UncacheTable producer consumes same-owner HandleSpecialCommand and real CheckAnalysis");
    auto hidden=lemo::execution::CurrentAccess::get().cast<const c::UncacheTable>(result->clone());
    check(hidden&&hidden->is_analyzed()&&hidden->children().empty()&&hidden->table()==leaf&&hidden->fast_equals(*result),"C++ zero-child clone retains hidden analyzed table field");
    auto another=make_node<c::LocalRelation>(c::LogicalPlan::Attributes{make_node<c::AttributeReference>("x",duckdb::LogicalType::INTEGER)});
    auto hidden_other=make_node<c::UncacheTable>(another,true,true);check(!result->fast_equals(*hidden_other),"hidden analyzed target remains part of command identity");
    auto replacement=lemo::execution::CurrentAccess::get().cast<const c::UncacheTable>(uncache->with_new_children({another}));
    check(replacement->table()==another&&!replacement->is_analyzed(),"ordinary target replacement retains unanalysed source state");
    auto noop=make_node<c::NoopCommand>("DROP FUNCTION",Names{"a","b"});
    check(noop->clone()->fast_equals(*noop)&&noop->stats(c::StatisticsOptions{}).size_in_bytes==c::Statistics::dummy().size_in_bytes,"source NoopCommand uses ordinary command copy and DUMMY stats");
}
void post_hoc_batch_and_unsupported_lookup() {
    auto host=make_node<Host>(true);auto batch=host->post_hoc();
    check(batch.name=="Post-Hoc Resolution"&&batch.strategy.kind==Host::Strategy::Kind::Once&&batch.rules.size()==2&&lemo::execution::CurrentAccess::get().cast<const c::ResolveCommandsWithIfExists>(batch.rules[0])&&lemo::execution::CurrentAccess::get().cast<const Observer>(batch.rules[1]),"original Once batch places core before postHocResolutionRules");
    auto input=make_node<c::UncacheTable>(make_node<c::UnresolvedRelation>(Names{"missing"}),true);
    auto result=host->execute(input);check(lemo::execution::CurrentAccess::get().cast<const c::NoopCommand>(result)&&host->events()==std::vector<std::string>{"NoopCommand"}&&host->checks()==0,"post-hoc extension observes core result without executing an uncache action");
    auto registry=make_node<c::SimpleFunctionRegistry>();auto builtins=make_node<c::SimpleFunctionRegistry>();
    auto session=make_node<Session>(registry,builtins);auto manager=make_node<c::CatalogManager>(make_node<Plugin>(),session);
    auto access=lemo::execution::CurrentAccess::get();auto comparator=c::RelationResolution::NameComparator::make(access,std::tuple<>{},[](lemo::execution::PlanningOwnerAccess &,const std::tuple<> &,const std::string &a,const std::string &b)->bool{return a==b;});auto relations=make_node<c::RelationResolution>(manager,std::move(comparator));
    auto functions=make_node<c::FunctionResolution>(manager,relations,make_node<c::SimpleFunctionRegistry>());
    auto resolution=make_node<c::ResolveFunctions>(functions);auto drop=make_node<c::DropFunction>(function_name(),true);
    try {
        const auto resolved = resolution->apply(drop);
        (void)make_node<c::ResolveCommandsWithIfExists>()->apply(resolved);
        throw std::runtime_error("IF EXISTS must not suppress a catalog capability error");
    } catch (const c::AnalysisException &error) {
        check(error.condition == "_LEGACY_ERROR_TEMP_1184" &&
            error.parameters.at("plugin") == "spark_catalog" && error.parameters.at("ability") == "functions",
            "DROP FUNCTION reports the missing catalog capability");
    }
    auto checker=make_node<Host>(false,manager);auto required=make_node<c::DropFunction>(function_name(),false);
    try { checker->check_analysis(required);throw std::runtime_error("missing unresolved function diagnostic"); }
    catch(const c::AnalysisException &e) {
        check(e.condition=="UNRESOLVED_ROUTINE"&&e.sql_state=="42883"&&e.parameters.at("routineName")=="`f`", "new unresolved function target uses original CheckAnalysis routine diagnostic");
        check(e.parameters.at("searchPath")=="[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]", "diagnostic consumes the same Analyzer CatalogManager namespace");
    }
    rejects([&]{make_node<Host>()->check_analysis(required);},"CatalogManager");
    // Unsupported command-name lookup still rejects before Post-Hoc. It is
    // not reclassified as a missing function to gain a silent no-op.
}
}

TEST(CatalystCommandsIfExists, SourceRewriteContract) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](lemo::execution::PlanningOwnerAccess &) { source_rewrite_contract(); });
}

TEST(CatalystCommandsIfExists, PermanentDescriptorsAndAnalysis) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](lemo::execution::PlanningOwnerAccess &) { permanent_descriptors_and_analysis(); });
}

TEST(CatalystCommandsIfExists, PostHocBatchAndUnsupportedLookup) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](lemo::execution::PlanningOwnerAccess &) { post_hoc_batch_and_unsupported_lookup(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
