#include "cspark/catalyst/optimizer/push_projection_through_union.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
namespace c=cspark::catalyst;namespace d=duckdb;
using Ptr=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
void check(bool v,const char *message) {if (!v) throw std::runtime_error(message);}
template<class F>void rejects(F action,const std::string &text) {try {action();}catch (const std::exception &e) {if (std::string(e.what()).find(text)!=std::string::npos) return;throw;}throw std::runtime_error("expected: "+text);}
class Source final : public c::LeafNode {
public:
    explicit Source(Attrs attrs):attrs_(std::move(attrs)) {}
    Attrs output() const override {if (fail_output) throw std::runtime_error("fixture output read");return attrs_;}
    mutable bool fail_output=false;
    std::string node_name() const override {return "UnionProjectionSourceFixture";}
    std::string arg_string(size_t) const override {return {};}
    std::string code_arguments() const override {return {};}
    JsonFields json_fields() const override {return {};}
protected:
    Expressions expression_arguments() const override {return {};}
    Ptr copy_with_expressions(Expressions) const override {return copy_with_children({});}
    Ptr copy_with_children(Children) const override {return std::make_shared<Source>(attrs_);}
    bool same_parameters(const c::LogicalPlan &p) const override {const auto &s=static_cast<const Source &>(p);if (attrs_.size()!=s.attrs_.size()) return false;for (size_t i=0;i<attrs_.size();++i) if (!attrs_[i]->fast_equals(*s.attrs_[i])) return false;return true;}
    size_t parameter_hash() const override {return attrs_.size();}
private:const Attrs attrs_;
};
class Unstable final : public c::UnaryExpression {
public:
    explicit Unstable(Expr input):UnaryExpression(std::move(input)) {}
    bool deterministic() const override {return false;}
    d::LogicalType data_type() const override {return child()->data_type();}
    std::string node_name() const override {return "UnstableFixture";}
    std::string arg_string(size_t) const override {return {};}
    std::string code_arguments() const override {return {};}
    JsonFields json_fields() const override {return {};}
protected:
    bool same_parameters(const c::Expression &) const override {return true;}
    size_t parameter_hash() const override {return 0;}
    Expr copy_with_children(Children children) const override {return std::make_shared<Unstable>(children.at(0));}
};
class Executor final : public c::RuleExecutor<c::LogicalPlan> {
public:explicit Executor(bool enabled=true):enabled_(enabled) {}
protected:
    std::string name() const override {return "UnionProjectionFixture";}
    std::vector<Batch> batches() const override {return {{"Union projection",fixed_point(100),enabled_?std::vector<std::shared_ptr<const c::Rule<c::LogicalPlan>>>{std::make_shared<c::PushProjectionThroughUnion>()}:std::vector<std::shared_ptr<const c::Rule<c::LogicalPlan>>>{}}};}
private:const bool enabled_;
};
void rewrite_contracts() {
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::VARCHAR),b=std::make_shared<c::AttributeReference>("b",d::LogicalType::VARCHAR),z=std::make_shared<c::AttributeReference>("z",d::LogicalType::VARCHAR);
    auto left=std::make_shared<Source>(Attrs{a}),right=std::make_shared<Source>(Attrs{b}),third=std::make_shared<Source>(Attrs{z});
    auto u=std::make_shared<c::Union>(c::LogicalPlan::Children{left,right,third},false,false,c::SetOperationOptions{false});
    auto metadata=c::MetadataBuilder().put("owner",std::string("top")).build();
    auto named=std::make_shared<c::Alias>(a,"n",c::ExprId::new_expr_id(),std::vector<std::string>{"outer"},metadata,std::vector<std::string>{"drop"});
    auto project=std::make_shared<c::Project>(c::Project::ProjectList{named,a},u,c::AliasProjectionOptions{7,true});
    c::PushProjectionThroughUnion rule;
    auto result=std::dynamic_pointer_cast<const c::Union>(rule.apply(project));
    check(result && result->children().size()==3 && !result->options().lazy_output,"replace Project with original Union carrying projected branches and query settings");
    check(result->output()[0]->expr_id()==named->expr_id() && result->output()[1]->expr_id()==a->expr_id(),"first branch preserves exact output identities");
    std::vector<c::ExprId> alias_ids;
    const Attrs originals{a,b,z};
    for (size_t i=0;i<3;++i) {
        auto p=std::dynamic_pointer_cast<const c::Project>(result->children()[i]);
        check(p && p->child()==u->children()[i] && p->project_list()[1]->expr_id()==originals[i]->expr_id(),"map plain attributes by position and retain original branch");
        auto alias=std::dynamic_pointer_cast<const c::Alias>(p->project_list()[0]);
        check(alias && alias->child()->semantic_equals(*originals[i]) && alias->name()=="n", "rewrite alias child to corresponding branch attribute");
        alias_ids.push_back(alias->expr_id());
        if (i==0) check(alias==named,"first alias is retained verbatim");
        else check(alias->qualifier().empty() && !alias->explicit_metadata() && alias->non_inheritable_metadata_keys().empty(),"source creates right Alias with default optional fields");
        check(p->projection_options().candidate_limit==7 && !p->projection_options().empty_to_null_ordering_compatible,"retain query candidate limit and invalidate old relation's native ordering proof");
        check(p->missing_input().empty(),"rewritten projection references belong to its own branch");
    }
    check(alias_ids[0]!=alias_ids[1] && alias_ids[1]!=alias_ids[2] && alias_ids[0]!=alias_ids[2],"SPARK-25450: each right branch top alias receives a distinct ExprId");
    check(result->duplicate_resolved() && rule.apply(result)==result,"valid branch identities and idempotent rule");
    auto inner_alias=std::make_shared<c::Alias>(a,"inner");
    auto nested_alias=std::make_shared<c::Alias>(inner_alias,"outer");
    auto nested_alias_branches=c::PushProjectionThroughUnion::push_projection_through_union({nested_alias},*u);
    auto right_project=std::dynamic_pointer_cast<const c::Project>(nested_alias_branches[1]);
    auto right_top_alias=std::dynamic_pointer_cast<const c::Alias>(right_project->project_list()[0]);
    auto right_inner_alias=std::dynamic_pointer_cast<const c::Alias>(right_top_alias->child());
    check(right_top_alias->expr_id()!=nested_alias->expr_id() && right_inner_alias->expr_id()==inner_alias->expr_id() && right_inner_alias->child()->semantic_equals(*b),"only top-level Alias identity resets; nested aliases retain source fields");
    auto zero_projection=std::dynamic_pointer_cast<const c::Union>(rule.apply(std::make_shared<c::Project>(c::Project::ProjectList{},u)));
    check(zero_projection && zero_projection->children().size()==3 && zero_projection->output().empty(),"empty projection retains every UNION ALL branch");
    auto flagged=std::make_shared<c::Union>(c::LogicalPlan::Children{left,right},true,true,c::SetOperationOptions{false});
    auto flagged_result=std::dynamic_pointer_cast<const c::Union>(rule.apply(std::make_shared<c::Project>(c::Project::ProjectList{named},flagged)));
    check(flagged_result && flagged_result->by_name() && flagged_result->allow_missing_col() && !flagged_result->options().lazy_output,"source rule preserves Union resolution flags without adding an extra resolved guard");
    auto literal=std::make_shared<c::Alias>(std::make_shared<c::Literal>(d::Value("dummy")),"constant");
    auto inner=std::make_shared<c::Project>(c::Project::ProjectList{named},u);
    auto outer=std::make_shared<c::Project>(c::Project::ProjectList{inner->output()[0],literal},inner);
    Executor executor;auto nested=std::dynamic_pointer_cast<const c::Union>(executor.execute(outer));
    check(nested && nested->duplicate_resolved(),"fixed-point batch pushes nested Projects with unique branch outputs");
    for (const auto &child:nested->children()) {
        auto top=std::dynamic_pointer_cast<const c::Project>(child);auto bottom=std::dynamic_pointer_cast<const c::Project>(top->child());
        check(bottom && top->project_list()[0]->expr_id()==bottom->output()[0]->expr_id() && top->missing_input().empty(),"outer reference follows each fresh inner alias, preventing cross-branch foldable propagation");
    }
    check(Executor(false).execute(project)==project,"excluding the optional rule preserves the original legal plan");
    auto unstable=std::make_shared<c::Alias>(std::make_shared<Unstable>(a),"random");
    auto nondeterministic=std::make_shared<c::Project>(c::Project::ProjectList{unstable},u);
    check(rule.apply(nondeterministic)==nondeterministic,"nondeterministic projection is not duplicated");
    check(rule.apply(left)==left && rule.apply(u)==u,"pruning preserves unaffected plans");
    auto empty=std::make_shared<c::Project>(c::Project::ProjectList{literal},std::make_shared<c::Union>(c::LogicalPlan::Children{}));
    check(rule.apply(empty)==empty,"empty Union does not access head or push projection");
    auto one=std::make_shared<Source>(Attrs{a});one->fail_output=true;
    auto single=std::make_shared<c::Project>(c::Project::ProjectList{literal},std::make_shared<c::Union>(c::LogicalPlan::Children{one}));
    check(dynamic_cast<const c::Union *>(rule.apply(single).get()),"one-child descriptor needs no buildRewrites or child output read");
    rejects([&] {c::PushProjectionThroughUnion::push_projection_through_union({named},c::Union(left,std::make_shared<Source>(Attrs{b,z})));},"output arity");
    auto alien=std::make_shared<c::AttributeReference>("alien",d::LogicalType::VARCHAR);
    rejects([&] {c::PushProjectionThroughUnion::push_projection_through_union({alien},*u);},"missing from first output");
    c::AnalysisHelperContext::TestingScope testing(true);
    c::AnalysisHelperContext::mark_in_analyzer([&] {rejects([&] {rule.apply(project);},"transform method called in Analyzer");});
}
void native_execution() {
    d::DuckDB database(nullptr);d::Connection connection(database);
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::VARCHAR),b=std::make_shared<c::AttributeReference>("b",d::LogicalType::VARCHAR);
    auto left=std::make_shared<Source>(Attrs{a}),right=std::make_shared<Source>(Attrs{b});auto u=std::make_shared<c::Union>(left,right);
    auto condition=std::make_shared<c::If>(std::make_shared<c::IsNull>(a),std::make_shared<c::Literal>(d::Value("fallback")),a);
    auto p=std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(condition,"n"),std::make_shared<c::Alias>(std::make_shared<c::Literal>(d::Value("dummy")),"c")},u);
    auto rewritten=std::dynamic_pointer_cast<const c::Union>(Executor().execute(p));
    cspark::CatalystExpressionCompiler before(connection,c::AttributeSeq(u->output()));
    for (size_t branch=0;branch<2;++branch) {
        auto projected=std::dynamic_pointer_cast<const c::Project>(rewritten->children()[branch]);
        cspark::CatalystExpressionCompiler after(connection,c::AttributeSeq(projected->child()->output()));
        d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::VARCHAR});input.SetChildCardinality(2);
        input.data[0].SetValue(0,d::Value(branch==0?"left":"right"));input.data[0].SetValue(1,d::Value(d::LogicalType::VARCHAR));
        for (size_t col=0;col<p->project_list().size();++col) {
            auto old_native=before.compile(p->project_list()[col]),new_native=after.compile(projected->project_list()[col]);
            connection.context->RunFunctionInTransaction([&] {
                d::ExpressionExecutor old_executor(*connection.context,*old_native),new_executor(*connection.context,*new_native);
                d::Vector old_output(d::LogicalType::VARCHAR),new_output(d::LogicalType::VARCHAR);
                old_executor.ExecuteExpression(input,old_output);new_executor.ExecuteExpression(input,new_output);
                for (d::idx_t row=0;row<input.size();++row) check(d::Value::NotDistinctFrom(old_output.GetValue(row),new_output.GetValue(row)),"native projection results match with rule enabled/disabled including NULL and branch-specific values");
            });
        }
    }
    cspark::CatalystExpressionCompiler binder(connection,c::AttributeSeq({}));
    auto bad=binder.bind_cast(std::make_shared<c::Cast>(std::make_shared<c::Literal>(d::Value("bad")),d::LogicalType::INTEGER));
    auto throwing=std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(bad,"bad")},u);
    check(bad->deterministic() && bad->throwable() && dynamic_cast<const c::Union *>(Executor().execute(throwing).get()),"source only guards determinism; deterministic throwing expressions remain eligible");
}
}
int main() {try {rewrite_contracts();native_execution();std::cout<<"Union projection rule, identities and native equivalence passed\n";return 0;}
catch (const std::exception &e) {std::cerr<<e.what()<<'\n';return 1;}}
