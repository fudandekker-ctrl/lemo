#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/analysis/analyzer.hpp"
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
#include "cspark/catalyst/plans/logical/command.hpp"
#include "cspark/catalyst/plans/logical/v2_commands.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/normalize_plan.hpp"
#include <iostream>
namespace {
namespace c = cspark::catalyst;
using LP = c::LogicalPlan::Ptr;
void check(bool value,const char *message) { if(!value)throw std::runtime_error(message); }
template<class F> void rejects(F action,const char *message) {
    try { action(); } catch(const std::exception &e) { if(std::string(e.what()).find(message)!=std::string::npos)return;throw; }
    throw std::runtime_error("missing expected rejection");
}
// Source PlanResolutionSuite.DummyAnalysisOnlyCommand with metadata-only
// context capture. This is not a production DDL command or executor.
class OnlyCommand final : public c::AnalysisOnlyCommand {
public:
    OnlyCommand(bool analyzed,Children plans,std::optional<bool> immediate = {},std::shared_ptr<int> marks = std::make_shared<int>(0))
        : analyzed_(analyzed),plans_(std::move(plans)),immediate_(immediate),marks_(std::move(marks)) {}
    bool is_analyzed() const override { return analyzed_; }
    const Children &children_to_analyze() const override { return plans_; }
    const auto &captured_immediate() const { return immediate_; }
    Ptr mark_as_analyzed(const c::AnalysisContext &context) const override {
        ++*marks_;return std::make_shared<OnlyCommand>(true,plans_,context.values().is_execute_immediate,marks_);
    }
    std::string node_name() const override { return "SourceAnalysisOnlyCommandFixture"; }
    std::string arg_string(size_t) const override { return analyzed_?"true":"false"; }
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return std::make_shared<OnlyCommand>(analyzed_,plans_,immediate_,marks_); }
    Ptr copy_with_children(Children children) const override { return std::make_shared<OnlyCommand>(analyzed_,analyzed_?plans_:std::move(children),immediate_,marks_); }
    bool same_parameters(const c::LogicalPlan &other) const override {
        const auto &command=static_cast<const OnlyCommand &>(other);
        if(analyzed_!=command.analyzed_||immediate_!=command.immediate_)return false;
        if(!analyzed_)return true;
        if(plans_.size()!=command.plans_.size())return false;
        for(size_t i=0;i<plans_.size();++i)if(!plans_[i]->fast_equals(*command.plans_[i]))return false;
        return true;
    }
    size_t parameter_hash() const override { return analyzed_?1:0; }
private:
    const bool analyzed_;
    const Children plans_;
    const std::optional<bool> immediate_;
    const std::shared_ptr<int> marks_;
};
// The source KeepAnalyzedQuery role, independently of V2 write execution.
class KeepCommand final : public c::UnaryCommand,public c::KeepAnalyzedQuery {
public:
    explicit KeepCommand(Ptr query,Ptr saved = {}) : UnaryCommand(std::move(query)),saved_(std::move(saved)) {}
    const Ptr &saved() const { return saved_; }
    std::shared_ptr<const c::Command> store_analyzed_query() const override { return std::make_shared<KeepCommand>(child(),child()); }
    std::string node_name() const override { return "SourceKeepAnalyzedQueryFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return std::make_shared<KeepCommand>(child(),saved_); }
    Ptr copy_with_children(Children children) const override { return std::make_shared<KeepCommand>(children.at(0),saved_); }
    bool same_parameters(const c::LogicalPlan &other) const override { return saved_==static_cast<const KeepCommand &>(other).saved_; }
    size_t parameter_hash() const override { return saved_?1:0; }
private:
    const Ptr saved_;
};
class Host final : public c::Analyzer {
public:
    Host() : Analyzer(nullptr) {}
    Batch command_batch() const { return handle_special_command_batch(); }
    mutable int checks=0;
    bool fail=false;
    std::vector<ExtendedCheck> extended_check_rules() const override {
        return {[this](const LP &){++checks;if(fail)throw std::runtime_error("command check failed");}};
    }
protected:
    bool is_view(const std::vector<std::string> &) const override { throw c::UnsupportedAnalysisPath("fixture has no view catalog"); }
    std::vector<Batch> batches() const override { return {handle_special_command_batch()}; }

};
void traits_and_rule_contract() {
    auto leaf=std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{});
    auto marks=std::make_shared<int>(0);auto command=std::make_shared<OnlyCommand>(false,c::LogicalPlan::Children{leaf},std::nullopt,marks);
    check(command->children().size()==1&&command->inner_children().empty(),"source SPARK-34701 initial children and innerChildren exclusive");
    auto hidden=std::dynamic_pointer_cast<const OnlyCommand>(command->mark_as_analyzed(*c::AnalysisContext::get()));
    check(hidden->children().empty()&&hidden->inner_children().size()==1&&hidden->children_to_analyze()[0]==leaf,"source SPARK-34701 retains analyzed subplan as inner child");
    auto clone=std::dynamic_pointer_cast<const OnlyCommand>(hidden->clone());
    check(clone->children().empty()&&clone->inner_children()[0]==leaf,"copy retains hidden plan ownership");
    auto unresolved=std::make_shared<c::UnresolvedRelation>(std::vector<std::string>{"missing"});
    Host host;auto batch=host.command_batch();
    check(batch.name=="HandleSpecialCommand"&&batch.strategy.kind==Host::Strategy::Kind::Once&&batch.rules.size()==1,"source Analyzer Once group contains its real rule");
    check(batch.rules[0]->rule_name()=="org.apache.spark.sql.catalyst.analysis.Analyzer$HandleSpecialCommand","source nested rule identity");
    auto waiting=std::make_shared<OnlyCommand>(false,c::LogicalPlan::Children{unresolved});
    check(batch.rules[0]->apply(waiting)==waiting&&host.checks==0,"unresolved AnalysisOnly command is not checked or hidden");
    auto keep_waiting=std::make_shared<KeepCommand>(unresolved);
    check(batch.rules[0]->apply(keep_waiting)==keep_waiting,"unresolved KeepAnalyzedQuery remains unchanged");
    const auto count_before=*marks;
    c::AnalysisContext::with_execute_immediate_context([&] {
        auto analyzed=std::dynamic_pointer_cast<const OnlyCommand>(batch.rules[0]->apply(command));
        check(analyzed&&analyzed->is_analyzed()&&analyzed->captured_immediate()==true,"current analysis context passed after checking");
        check(host.checks==1&&command->analyzed()&&*marks==count_before+1,"same Analyzer real CheckAnalysis completes before command transition");
    });
    check(!c::AnalysisContext::get()->values().is_execute_immediate,"outer context restored after command handling");
    auto keep=std::make_shared<KeepCommand>(leaf);auto stored=std::dynamic_pointer_cast<const KeepCommand>(batch.rules[0]->apply(keep));
    check(stored&&stored->saved()==leaf&&stored->child()==leaf&&host.checks==1,"KeepAnalyzedQuery stores exact query without AnalysisOnly check branch");
    auto alias=std::make_shared<c::Alias>(std::make_shared<c::Literal>(duckdb::Value::INTEGER(1)),"value",c::ExprId(42));
    auto query=std::make_shared<c::Project>(c::Project::ProjectList{alias},leaf);
    auto write=std::make_shared<KeepCommand>(query,query);
    auto normalized=std::dynamic_pointer_cast<const KeepCommand>(c::NormalizePlan::apply(write));
    check(normalized&&normalized->child()!=query&&normalized->saved()==normalized->child(),"normalization refreshes saved analyzed query after expression identity normalization");
    check(normalized->saved()->output()[0]->expr_id().id==0,"saved query receives normalized output ExprId");
    auto plain=std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{});check(batch.rules[0]->apply(plain)==plain,"non-command tree unchanged");
}
void execution_failure_and_tree_boundary() {
    Host host;auto leaf=std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{});
    auto command=std::make_shared<OnlyCommand>(false,c::LogicalPlan::Children{leaf});
    auto result=std::dynamic_pointer_cast<const OnlyCommand>(host.execute(command));
    check(result&&result->is_analyzed()&&result->children_to_analyze()[0]==leaf&&host.checks==1,"Analyzer RuleExecutor really consumes command batch");
    Host failed;failed.fail=true;auto marks=std::make_shared<int>(0);
    auto input=std::make_shared<OnlyCommand>(false,c::LogicalPlan::Children{leaf},std::nullopt,marks);
    auto context=c::AnalysisContext::get();rejects([&]{failed.execute(input);},"command check failed");
    check(*marks==0&&!input->is_analyzed()&&!input->analyzed()&&failed.checks==1,"failed real checker does not hide child or call command transition");
    check(c::AnalysisContext::get()==context,"Analyzer restores caller context on check failure");
    auto nested=std::make_shared<OnlyCommand>(false,c::LogicalPlan::Children{leaf});
    auto hidden=std::make_shared<OnlyCommand>(true,c::LogicalPlan::Children{nested});
    auto saved=std::dynamic_pointer_cast<const OnlyCommand>(host.execute(hidden));
    check(saved&&saved->children_to_analyze()[0]==nested&&!nested->is_analyzed(),"ordinary analysis never descends into hidden innerChildren");
}
}
int main() { cspark::test::initialize_planner_conf();
    try { traits_and_rule_contract();execution_failure_and_tree_boundary(); }
    catch(const std::exception &e) { std::cerr<<e.what()<<'\n';return 1; }
    return 0;
}
