#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/analysis/analyzer.hpp"
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
#include "cspark/catalyst/plans/logical/command.hpp"
#include "cspark/catalyst/plans/logical/v2_commands.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/normalize_plan.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=cspark::execution::CurrentAccess::get();return cspark::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
namespace c = cspark::catalyst;
using LP = c::LogicalPlan::Ptr;
void check(bool value,const char *message) { if(!value)throw std::runtime_error(message); }
template<class F> void rejects(F action,const char *message) {
    try { action(); } catch(const std::exception &e) { if(std::string(e.what()).find(message)!=std::string::npos)return;throw; }
    throw std::runtime_error("missing expected rejection");
}
// Source PlanResolutionSuite.DummyAnalysisOnlyCommand with metadata-only
// context capture. This is not a production DDL command or executor.
class Marks final:public cspark::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<int> fields;};friend struct cspark::catalyst::NodeFactory<Marks>;static GCArgs prepare(cspark::execution::PlanningOwnerAccess &){return {{0}};}
public:Marks(cspark::execution::PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}void increment()const{++fields_.get<0>();}int value()const{return fields_.get<0>();}
private:mutable c::PlanningFields<int> fields_;
};
class OnlyCommand final : public c::AnalysisOnlyCommand {
    struct GCArgs{PreparedOrigin origin;std::tuple<bool,std::vector<cppgc::Member<const c::LogicalPlan>>,std::optional<bool>,cppgc::Member<const Marks>> fields;};friend struct cspark::catalyst::NodeFactory<OnlyCommand>;
    static GCArgs prepare(cspark::execution::PlanningOwnerAccess &access,bool analyzed,Children plans,std::optional<bool> immediate={},cspark::execution::PlanningBorrow<const Marks> marks={}){auto origin=capture_origin();if(!marks)marks=make_node<Marks>();return {std::move(origin),{analyzed,c::FieldCodec<Children>::store(access,std::move(plans)),immediate,access.member(marks)}};}
public:OnlyCommand(cspark::execution::PlanningOwnerAccess &access,GCArgs &&args)noexcept:AnalysisOnlyCommand(access,std::move(args.origin)),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{AnalysisOnlyCommand::Trace(v);fields_.Trace(v);}
    Children plans()const{auto access=cspark::execution::CurrentAccess::get();return c::FieldRead<std::vector<cppgc::Member<const c::LogicalPlan>>>::read(access,fields_.get<1>());}cspark::execution::PlanningBorrow<const Marks> marks()const{auto access=cspark::execution::CurrentAccess::get();return access.local(fields_.get<3>());}
    bool is_analyzed() const override { return fields_.get<0>(); }
    c::PlanningChildrenView<const c::LogicalPlan> children_to_analyze()const override{return member_view(fields_.get<1>());}
    const auto &captured_immediate() const { return fields_.get<2>(); }
    Ptr mark_as_analyzed(const c::AnalysisContext &context) const override {
        marks()->increment();return make_node<OnlyCommand>(true,plans(),context.values().is_execute_immediate,marks());
    }
    std::string node_name() const override { return "SourceAnalysisOnlyCommandFixture"; }
    std::string arg_string(size_t) const override { return fields_.get<0>()?"true":"false"; }
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return make_node<OnlyCommand>(fields_.get<0>(),plans(),fields_.get<2>(),marks()); }
    Ptr copy_with_children(Children children) const override { return make_node<OnlyCommand>(fields_.get<0>(),fields_.get<0>()?plans():std::move(children),fields_.get<2>(),marks()); }
    bool same_parameters(const c::LogicalPlan &other) const override {
        const auto &command=static_cast<const OnlyCommand &>(other);
        if(fields_.get<0>()!=command.fields_.get<0>()||fields_.get<2>()!=command.fields_.get<2>())return false;
        if(!fields_.get<0>())return true;
        if(plans().size()!=command.plans().size())return false;
        for(size_t i=0;i<plans().size();++i)if(!plans()[i]->fast_equals(*command.plans()[i]))return false;
        return true;
    }
    size_t parameter_hash() const override { return fields_.get<0>()?1:0; }
private: c::PlanningFields<bool,std::vector<cppgc::Member<const c::LogicalPlan>>,std::optional<bool>,cppgc::Member<const Marks>> fields_;
};
// The source KeepAnalyzedQuery role, independently of V2 write execution.
class KeepCommand final : public c::UnaryCommand,public c::KeepAnalyzedQuery {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<cppgc::Member<const c::LogicalPlan>> fields;};friend struct cspark::catalyst::NodeFactory<KeepCommand>;static GCArgs prepare(cspark::execution::PlanningOwnerAccess &access,Ptr query,Ptr saved={}){auto origin=capture_origin();auto children=prepare_children(access,Children{std::move(query)});return {std::move(origin),std::move(children),{access.member(saved)}};}
public:KeepCommand(cspark::execution::PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryCommand(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{UnaryCommand::Trace(v);fields_.Trace(v);}
    Ptr saved()const{auto access=cspark::execution::CurrentAccess::get();return access.local(fields_.get<0>());}
    cspark::execution::PlanningBorrow<const c::Command> store_analyzed_query() const override { return make_node<KeepCommand>(child(),child()); }
    std::string node_name() const override { return "SourceKeepAnalyzedQueryFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return make_node<KeepCommand>(child(),saved()); }
    Ptr copy_with_children(Children children) const override { return make_node<KeepCommand>(children.at(0),saved()); }
    bool same_parameters(const c::LogicalPlan &other) const override { return saved()==static_cast<const KeepCommand &>(other).saved(); }
    size_t parameter_hash() const override { return saved()?1:0; }
private:
    c::PlanningFields<cppgc::Member<const c::LogicalPlan>> fields_;
};
class Host final : public c::Analyzer {
    struct GCArgs{BaseGCArgs base;std::tuple<int,bool> fields;};friend struct cspark::catalyst::NodeFactory<Host>;static GCArgs prepare(cspark::execution::PlanningOwnerAccess &access){return {prepare_base(access,{}),{0,false}};}
public:Host(cspark::execution::PlanningOwnerAccess &access,GCArgs &&args)noexcept:Analyzer(access,std::move(args.base)),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{Analyzer::Trace(v);fields_.Trace(v);}
    Batch command_batch()const{return handle_special_command_batch();}int checks()const{return fields_.get<0>();}void fail(bool value)const{fields_.get<1>()=value;}
    std::vector<ExtendedCheck> extended_check_rules()const override{auto access=cspark::execution::CurrentAccess::get();return {ExtendedCheck::make(access,local_self<Host>(),[](cspark::execution::PlanningOwnerAccess &,const cspark::execution::PlanningBorrow<const Host> &captured,const LP &){++captured->fields_.get<0>();if(captured->fields_.get<1>())throw std::runtime_error("command check failed");})};}
protected:
    bool is_view(const std::vector<std::string> &)const override{throw c::UnsupportedAnalysisPath("fixture has no view catalog");}
    std::vector<Batch>batches()const override{return {handle_special_command_batch()};}
private:mutable c::PlanningFields<int,bool> fields_;
};
void traits_and_rule_contract() {
    auto leaf=make_node<c::LocalRelation>(c::LogicalPlan::Attributes{});
    auto marks=make_node<Marks>();auto command=make_node<OnlyCommand>(false,c::LogicalPlan::Children{leaf},std::nullopt,marks);
    check(command->children().size()==1&&command->inner_children().empty(),"source SPARK-34701 initial children and innerChildren exclusive");
    auto hidden=cspark::execution::CurrentAccess::get().cast<const OnlyCommand>(command->mark_as_analyzed(*c::AnalysisContext::get()));
    check(hidden->children().empty()&&hidden->inner_children().size()==1&&hidden->children_to_analyze()[0]==leaf,"source SPARK-34701 retains analyzed subplan as inner child");
    auto clone=cspark::execution::CurrentAccess::get().cast<const OnlyCommand>(hidden->clone());
    check(clone->children().empty()&&clone->inner_children()[0]==leaf,"copy retains hidden plan ownership");
    auto unresolved=make_node<c::UnresolvedRelation>(std::vector<std::string>{"missing"});
    auto host=make_node<Host>();auto batch=host->command_batch();
    check(batch.name=="HandleSpecialCommand"&&batch.strategy.kind==Host::Strategy::Kind::Once&&batch.rules.size()==1,"source Analyzer Once group contains its real rule");
    check(batch.rules[0]->rule_name()=="org.apache.spark.sql.catalyst.analysis.Analyzer$HandleSpecialCommand","source nested rule identity");
    auto waiting=make_node<OnlyCommand>(false,c::LogicalPlan::Children{unresolved});
    check(batch.rules[0]->apply(waiting)==waiting&&host->checks()==0,"unresolved AnalysisOnly command is not checked or hidden");
    auto keep_waiting=make_node<KeepCommand>(unresolved);
    check(batch.rules[0]->apply(keep_waiting)==keep_waiting,"unresolved KeepAnalyzedQuery remains unchanged");
    const auto count_before=marks->value();
    c::AnalysisContext::with_execute_immediate_context([&] {
        auto analyzed=cspark::execution::CurrentAccess::get().cast<const OnlyCommand>(batch.rules[0]->apply(command));
        check(analyzed&&analyzed->is_analyzed()&&analyzed->captured_immediate()==true,"current analysis context passed after checking");
        check(host->checks()==1&&command->analyzed()&&marks->value()==count_before+1,"same Analyzer real CheckAnalysis completes before command transition");
    });
    check(!c::AnalysisContext::get()->values().is_execute_immediate,"outer context restored after command handling");
    auto keep=make_node<KeepCommand>(leaf);auto stored=cspark::execution::CurrentAccess::get().cast<const KeepCommand>(batch.rules[0]->apply(keep));
    check(stored&&stored->saved()==leaf&&stored->child()==leaf&&host->checks()==1,"KeepAnalyzedQuery stores exact query without AnalysisOnly check branch");
    auto alias=make_node<c::Alias>(make_node<c::Literal>(duckdb::Value::INTEGER(1)),"value",c::ExprId(42));
    auto query=make_node<c::Project>(c::Project::ProjectList{alias},leaf);
    auto write=make_node<KeepCommand>(query,query);
    auto normalized=cspark::execution::CurrentAccess::get().cast<const KeepCommand>(c::NormalizePlan::apply(write));
    check(normalized&&normalized->child()!=query&&normalized->saved()==normalized->child(),"normalization refreshes saved analyzed query after expression identity normalization");
    check(normalized->saved()->output()[0]->expr_id().id==0,"saved query receives normalized output ExprId");
    auto plain=make_node<c::LocalRelation>(c::LogicalPlan::Attributes{});check(batch.rules[0]->apply(plain)==plain,"non-command tree unchanged");
}
void execution_failure_and_tree_boundary() {
    auto host=make_node<Host>();auto leaf=make_node<c::LocalRelation>(c::LogicalPlan::Attributes{});
    auto command=make_node<OnlyCommand>(false,c::LogicalPlan::Children{leaf});
    auto result=cspark::execution::CurrentAccess::get().cast<const OnlyCommand>(host->execute(command));
    check(result&&result->is_analyzed()&&result->children_to_analyze()[0]==leaf&&host->checks()==1,"Analyzer RuleExecutor really consumes command batch");
    auto failed=make_node<Host>();failed->fail(true);auto marks=make_node<Marks>();
    auto input=make_node<OnlyCommand>(false,c::LogicalPlan::Children{leaf},std::nullopt,marks);
    auto context=c::AnalysisContext::get();rejects([&]{failed->execute(input);},"command check failed");
    check(marks->value()==0&&!input->is_analyzed()&&!input->analyzed()&&failed->checks()==1,"failed real checker does not hide child or call command transition");
    check(c::AnalysisContext::get()==context,"Analyzer restores caller context on check failure");
    auto nested=make_node<OnlyCommand>(false,c::LogicalPlan::Children{leaf});
    auto hidden=make_node<OnlyCommand>(true,c::LogicalPlan::Children{nested});
    auto saved=cspark::execution::CurrentAccess::get().cast<const OnlyCommand>(host->execute(hidden));
    check(saved&&saved->children_to_analyze()[0]==nested&&!nested->is_analyzed(),"ordinary analysis never descends into hidden innerChildren");
}
}
int main() { cspark::test::initialize_planner_conf();
    try {cspark::execution::PlanningHeapHost heap;heap.invoke([](cspark::execution::PlanningOwnerAccess &){traits_and_rule_contract();execution_failure_and_tree_boundary();});}
    catch(const std::exception &e) { std::cerr<<e.what()<<'\n';return 1; }
    return 0;
}
