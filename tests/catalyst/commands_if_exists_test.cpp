#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/analysis/resolve_commands_with_if_exists.hpp"
#include "cspark/catalyst/analysis/analyzer.hpp"
#include "cspark/catalyst/analysis/resolve_functions.hpp"
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
#include "cspark/catalyst/catalog/session_catalog.hpp"
#include "cspark/catalyst/catalog/catalog_manager.hpp"
#include "cspark/catalyst/plans/logical/v2_commands.hpp"
#include "cspark/catalyst/plans/logical/v2_resolution_plans.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
namespace {
namespace c=cspark::catalyst;
using LP=c::LogicalPlan::Ptr;
using Names=std::vector<std::string>;
void check(bool value,const char *message) { if(!value)throw std::runtime_error(message); }
template<class F> void rejects(F action,const char *message) {
    try { action(); } catch(const std::exception &e) { if(std::string(e.what()).find(message)!=std::string::npos)return;throw; }
    throw std::runtime_error("missing expected rejection");
}
class Observer final:public c::Rule<c::LogicalPlan> {
public:
    explicit Observer(std::shared_ptr<std::vector<std::string>> events):Rule("PostHocObserver"),events_(std::move(events)) {}
    Ptr apply(const Ptr &plan) const override { events_->push_back(plan->node_name());return plan; }
private:
    const std::shared_ptr<std::vector<std::string>> events_;
};
class Host final:public c::Analyzer {
public:
    explicit Host(bool extension=false,std::shared_ptr<c::CatalogManager> manager={}):Analyzer(std::move(manager)),observer_(std::make_shared<Observer>(events)),extension_(extension) {}
    std::shared_ptr<std::vector<std::string>> events=std::make_shared<std::vector<std::string>>();
    mutable int checks=0;
    Batch post_hoc() const { return post_hoc_resolution_batch(); }
    std::vector<std::shared_ptr<const c::Rule<c::LogicalPlan>>> post_hoc_resolution_rules() const override {
        return extension_?std::vector<std::shared_ptr<const c::Rule<c::LogicalPlan>>>{observer_}:std::vector<std::shared_ptr<const c::Rule<c::LogicalPlan>>>{};
    }
    std::vector<ExtendedCheck> extended_check_rules() const override { return {[this](const LP &){++checks;}}; }
protected:
    bool is_view(const Names &) const override { throw c::UnsupportedAnalysisPath("command fixture has no view catalog"); }
    std::vector<Batch> batches() const override { return {post_hoc_resolution_batch(),handle_special_command_batch()}; }
private:
    const std::shared_ptr<Observer> observer_;
    const bool extension_;
};
class Session final:public c::SessionCatalog {
public:
    using SessionCatalog::SessionCatalog;
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) override { throw c::UnsupportedAnalysisPath("fixture database writes"); }
    void set_current_database_with_name_check(const std::string &,const std::function<void(const std::string &)> &) override { throw c::UnsupportedAnalysisPath("fixture database writes"); }
};
class Plugin final:public c::CatalogPlugin {
public:
    void initialize(std::string,c::CaseInsensitiveStringMap) override {}
    std::string name() const override { return "spark_catalog"; }
};
std::shared_ptr<const c::UnresolvedFunctionName> function_name() {
    return std::make_shared<c::UnresolvedFunctionName>(Names{"f"},"DROP FUNCTION",true,std::optional<std::string>{"persistent required"},Names{"catalog","namespace","f"});
}
void source_rewrite_contract() {
    c::ResolveCommandsWithIfExists rule;
    auto relation=std::make_shared<c::UnresolvedRelation>(Names{"schema","MissingTable"});
    auto uncache=std::make_shared<c::UncacheTable>(relation,true);
    auto noop=std::dynamic_pointer_cast<const c::NoopCommand>(rule.apply(uncache));
    check(noop&&noop->command_name()=="UNCACHE TABLE"&&noop->multipart_identifier()==relation->multipart_identifier()&&noop->resolved()&&noop->output().empty(),"source uncache ifExists becomes typed resolved empty-output NoopCommand");
    auto uncache_false=std::make_shared<c::UncacheTable>(relation,false);check(rule.apply(uncache_false)==uncache_false&&!uncache_false->resolved(),"without IF EXISTS unresolved uncache is not suppressed");
    auto function=function_name();auto drop=std::make_shared<c::DropFunction>(function,true);
    auto drop_noop=std::dynamic_pointer_cast<const c::NoopCommand>(rule.apply(drop));
    check(drop_noop&&drop_noop->command_name()=="DROP FUNCTION"&&drop_noop->multipart_identifier()==Names{"f"},"source drop uses original identifier, not possible qualified name");
    auto drop_false=std::make_shared<c::DropFunction>(function,false);check(rule.apply(drop_false)==drop_false&&!drop_false->resolved(),"without IF EXISTS unresolved function is not suppressed");
    auto leaf=std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{});
    auto resolved=std::make_shared<c::UncacheTable>(leaf,true);check(rule.apply(resolved)==resolved,"resolved uncache target remains a real command");
    auto resolved_function=std::make_shared<c::DropFunction>(leaf,true);check(rule.apply(resolved_function)==resolved_function,"resolved target does not become NoopCommand");
    auto other=std::make_shared<c::UnresolvedNamespace>(Names{"namespace"});
    auto unrelated=std::make_shared<c::DropFunction>(other,true);check(rule.apply(unrelated)==unrelated,"unresolved alone is insufficient without exact source target class");
    auto wrapped=std::make_shared<c::SubqueryAlias>("wrapped",relation);auto not_direct=std::make_shared<c::UncacheTable>(wrapped,true);
    check(rule.apply(not_direct)==not_direct,"source matcher does not search through wrappers for unresolved target");
    auto analyzed=std::make_shared<c::DropFunction>(function,true);analyzed->set_analyzed();check(rule.apply(analyzed)==analyzed,"source AnalysisHelper analyzed protection");
    check(rule.apply(noop)==noop,"NoopCommand is a fixed point, not another unresolved command");
}
void permanent_descriptors_and_analysis() {
    auto function=function_name();auto clone=std::dynamic_pointer_cast<const c::UnresolvedFunctionName>(function->clone());
    check(clone&&clone->fast_equals(*function)&&clone->command_name()=="DROP FUNCTION"&&clone->require_persistent()&&clone->func_type_mismatch_hint()==std::optional<std::string>("persistent required")&&clone->possible_qualified_name()==std::optional<Names>(Names{"catalog","namespace","f"}),"unresolved command function preserves every source field");
    check(!function->resolved()&&function->tree_pattern_bits().contains_pattern(c::TreePattern::UNRESOLVED_FUNC),"source unresolved function-name role is distinct from function-call expression");
    auto changed=std::make_shared<c::UnresolvedFunctionName>(Names{"f"},"DROP FUNCTION",true,std::optional<std::string>{},Names{"catalog","namespace","f"});
    check(!function->fast_equals(*changed),"mismatch hint participates in structural identity");
    auto leaf=std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{});auto uncache=std::make_shared<c::UncacheTable>(leaf,true);
    check(uncache->children().size()==1&&uncache->inner_children().empty()&&!uncache->is_analyzed(),"source UncacheTable exposes target during analysis");
    auto copied=std::dynamic_pointer_cast<const c::UncacheTable>(uncache->clone());check(copied&&copied->fast_equals(*uncache)&&copied->if_exists(),"unanalysed command clone retains flags and target");
    Host host;auto result=std::dynamic_pointer_cast<const c::UncacheTable>(host.execute(uncache));
    check(result&&result->is_analyzed()&&result->children().empty()&&result->inner_children().size()==1&&result->table()==leaf&&host.checks==1,"actual UncacheTable producer consumes same-owner HandleSpecialCommand and real CheckAnalysis");
    auto hidden=std::dynamic_pointer_cast<const c::UncacheTable>(result->clone());
    check(hidden&&hidden->is_analyzed()&&hidden->children().empty()&&hidden->table()==leaf&&hidden->fast_equals(*result),"C++ zero-child clone retains hidden analyzed table field");
    auto another=std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{std::make_shared<c::AttributeReference>("x",duckdb::LogicalType::INTEGER)});
    auto hidden_other=std::make_shared<c::UncacheTable>(another,true,true);check(!result->fast_equals(*hidden_other),"hidden analyzed target remains part of command identity");
    auto replacement=std::dynamic_pointer_cast<const c::UncacheTable>(uncache->with_new_children({another}));
    check(replacement->table()==another&&!replacement->is_analyzed(),"ordinary target replacement retains unanalysed source state");
    auto noop=std::make_shared<c::NoopCommand>("DROP FUNCTION",Names{"a","b"});
    check(noop->clone()->fast_equals(*noop)&&noop->stats(c::StatisticsOptions{}).size_in_bytes==c::Statistics::dummy().size_in_bytes,"source NoopCommand uses ordinary command copy and DUMMY stats");
}
void post_hoc_batch_and_unsupported_lookup() {
    Host host(true);auto batch=host.post_hoc();
    check(batch.name=="Post-Hoc Resolution"&&batch.strategy.kind==Host::Strategy::Kind::Once&&batch.rules.size()==2&&dynamic_cast<const c::ResolveCommandsWithIfExists *>(batch.rules[0].get())&&dynamic_cast<const Observer *>(batch.rules[1].get()),"original Once batch places core before postHocResolutionRules");
    auto input=std::make_shared<c::UncacheTable>(std::make_shared<c::UnresolvedRelation>(Names{"missing"}),true);
    auto result=host.execute(input);check(dynamic_cast<const c::NoopCommand *>(result.get())&&*host.events==std::vector<std::string>{"NoopCommand"}&&host.checks==0,"post-hoc extension observes core result without executing an uncache action");
    auto registry=std::make_shared<c::SimpleFunctionRegistry>();auto builtins=std::make_shared<c::SimpleFunctionRegistry>();
    auto session=std::make_shared<Session>(registry,builtins);auto manager=std::make_shared<c::CatalogManager>(std::make_shared<Plugin>(),session);
    auto relations=std::make_shared<c::RelationResolution>(manager,[](const std::string &a,const std::string &b){return a==b;});
    auto functions=std::make_shared<c::FunctionResolution>(manager,relations,std::make_shared<c::SimpleFunctionRegistry>());
    c::ResolveFunctions resolution(functions);auto drop=std::make_shared<c::DropFunction>(function_name(),true);
    rejects([&]{auto resolved=resolution.apply(drop);c::ResolveCommandsWithIfExists().apply(resolved);},"function command/TVF/TABLE-argument");
    Host checker(false,manager);auto required=std::make_shared<c::DropFunction>(function_name(),false);
    try { checker.check_analysis(required);throw std::runtime_error("missing unresolved function diagnostic"); }
    catch(const c::AnalysisException &e) {
        check(e.condition=="UNRESOLVED_ROUTINE"&&e.sql_state=="42883"&&e.parameters.at("routineName")=="`f`", "new unresolved function target uses original CheckAnalysis routine diagnostic");
        check(e.parameters.at("searchPath")=="[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]", "diagnostic consumes the same Analyzer CatalogManager namespace");
    }
    rejects([&]{Host().check_analysis(required);},"CatalogManager");
    // Unsupported command-name lookup still rejects before Post-Hoc. It is
    // not reclassified as a missing function to gain a silent no-op.
}
}
int main() { cspark::test::initialize_planner_conf();
    try { source_rewrite_contract();permanent_descriptors_and_analysis();post_hoc_batch_and_unsupported_lookup(); }
    catch(const std::exception &e) { std::cerr<<e.what()<<'\n';return 1; }
    return 0;
}
