#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/push_projection_through_union.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace d=duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Ptr=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
void check(bool v,const char *message) {if (!v) throw std::runtime_error(message);}
template<class F>void rejects(F action,const std::string &text) {try {action();}catch (const std::exception &e) {if (std::string(e.what()).find(text)!=std::string::npos) return;throw;}throw std::runtime_error("expected: "+text);}
class Source final:public c::LeafNode {
    using Stored=c::FieldCodec<Attrs>::Stored;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<Stored,bool> fields;};friend struct c::NodeFactory<Source>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Attrs attrs){return {capture_origin(),prepare_children(access,{}),{c::FieldCodec<Attrs>::store(access,std::move(attrs)),false}};}
public:
    Source(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    Attrs output()const override{if(fail_output())throw std::runtime_error("fixture output read");auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    bool &fail_output()const{return fields_.get<1>();}
    std::string node_name()const override{return "UnionProjectionSourceFixture";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *visitor)const override{LeafNode::Trace(visitor);fields_.Trace(visitor);}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    Ptr copy_with_children(Children)const override{auto access=c::CurrentAccess::get();return planning_node<Source>(c::FieldRead<Stored>::read(access,fields_.get<0>()));}
    bool same_parameters(const c::LogicalPlan &other)const override{auto access=c::CurrentAccess::get();const auto ours=c::FieldRead<Stored>::read(access,fields_.get<0>()),theirs=c::FieldRead<Stored>::read(access,static_cast<const Source&>(other).fields_.get<0>());if(ours.size()!=theirs.size())return false;for(size_t i=0;i<ours.size();++i)if(!ours[i]->fast_equals(*theirs[i]))return false;return true;}
    size_t parameter_hash()const override{return fields_.get<0>().size();}
private:mutable c::PlanningFields<Stored,bool> fields_;
};
class Unstable final:public c::UnaryExpression {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct c::NodeFactory<Unstable>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Expr input){return {capture_origin(),prepare_children(access,{input})};}
public:
    Unstable(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)){}
    bool deterministic()const override{return false;}
    d::LogicalType data_type()const override{return child()->data_type();}
    std::string node_name()const override{return "UnstableFixture";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const c::Expression &)const override{return true;}
    size_t parameter_hash()const override{return 0;}
    Expr copy_with_children(Children children)const override{return planning_node<Unstable>(children.at(0));}
};
class Executor final:public c::RuleExecutor<c::LogicalPlan> {
    struct GCArgs{std::tuple<bool> fields;};friend struct c::NodeFactory<Executor>;
    static GCArgs prepare(c::PlanningOwnerAccess &,bool enabled=true){return {{enabled}};}
public:
    Executor(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name()const override{return "UnionProjectionFixture";}
    std::vector<Batch> batches()const override{return {{"Union projection",fixed_point(100),fields_.get<0>()?std::vector<Batch::RulePtr>{planning_node<c::PushProjectionThroughUnion>()}:std::vector<Batch::RulePtr>{}}};}
private:c::PlanningFields<bool> fields_;
};
void rewrite_contracts() {
    auto a=planning_node<c::AttributeReference>("a",d::LogicalType::VARCHAR),b=planning_node<c::AttributeReference>("b",d::LogicalType::VARCHAR),z=planning_node<c::AttributeReference>("z",d::LogicalType::VARCHAR);
    auto left=planning_node<Source>(Attrs{a}),right=planning_node<Source>(Attrs{b}),third=planning_node<Source>(Attrs{z});
    auto u=planning_node<c::Union>(c::LogicalPlan::Children{left,right,third},false,false,c::SetOperationOptions{false});
    auto metadata=c::MetadataBuilder().put("owner",std::string("top")).build();
    auto named=planning_node<c::Alias>(a,"n",c::ExprId::new_expr_id(),std::vector<std::string>{"outer"},metadata,std::vector<std::string>{"drop"});
    auto project=planning_node<c::Project>(c::Project::ProjectList{named,a},u,c::AliasProjectionOptions{7,true});
    auto rule=planning_node<c::PushProjectionThroughUnion>();
    auto result=planning_cast<const c::Union>(rule->apply(project));
    check(result && result->children().size()==3 && !result->options().lazy_output,"replace Project with original Union carrying projected branches and query settings");
    check(result->output()[0]->expr_id()==named->expr_id() && result->output()[1]->expr_id()==a->expr_id(),"first branch preserves exact output identities");
    std::vector<c::ExprId> alias_ids;
    const Attrs originals{a,b,z};
    for (size_t i=0;i<3;++i) {
        auto p=planning_cast<const c::Project>(result->children()[i]);
        check(p && p->child()==u->children()[i] && p->project_list()[1]->expr_id()==originals[i]->expr_id(),"map plain attributes by position and retain original branch");
        auto alias=planning_cast<const c::Alias>(p->project_list()[0]);
        check(alias && alias->child()->semantic_equals(*originals[i]) && alias->name()=="n", "rewrite alias child to corresponding branch attribute");
        alias_ids.push_back(alias->expr_id());
        if (i==0) check(alias==named,"first alias is retained verbatim");
        else check(alias->qualifier().empty() && !alias->explicit_metadata() && alias->non_inheritable_metadata_keys().empty(),"source creates right Alias with default optional fields");
        check(p->projection_options().candidate_limit==7 && !p->projection_options().empty_to_null_ordering_compatible,"retain query candidate limit and invalidate old relation's native ordering proof");
        check(p->missing_input().empty(),"rewritten projection references belong to its own branch");
    }
    check(alias_ids[0]!=alias_ids[1] && alias_ids[1]!=alias_ids[2] && alias_ids[0]!=alias_ids[2],"SPARK-25450: each right branch top alias receives a distinct ExprId");
    check(result->duplicate_resolved() && rule->apply(result)==result,"valid branch identities and idempotent rule");
    auto inner_alias=planning_node<c::Alias>(a,"inner");
    auto nested_alias=planning_node<c::Alias>(inner_alias,"outer");
    auto nested_alias_branches=c::PushProjectionThroughUnion::push_projection_through_union({nested_alias},*u);
    auto right_project=planning_cast<const c::Project>(nested_alias_branches[1]);
    auto right_top_alias=planning_cast<const c::Alias>(right_project->project_list()[0]);
    auto right_inner_alias=planning_cast<const c::Alias>(right_top_alias->child());
    check(right_top_alias->expr_id()!=nested_alias->expr_id() && right_inner_alias->expr_id()==inner_alias->expr_id() && right_inner_alias->child()->semantic_equals(*b),"only top-level Alias identity resets; nested aliases retain source fields");
    auto zero_projection=planning_cast<const c::Union>(rule->apply(planning_node<c::Project>(c::Project::ProjectList{},u)));
    check(zero_projection && zero_projection->children().size()==3 && zero_projection->output().empty(),"empty projection retains every UNION ALL branch");
    auto flagged=planning_node<c::Union>(c::LogicalPlan::Children{left,right},true,true,c::SetOperationOptions{false});
    auto flagged_result=planning_cast<const c::Union>(rule->apply(planning_node<c::Project>(c::Project::ProjectList{named},flagged)));
    check(flagged_result && flagged_result->by_name() && flagged_result->allow_missing_col() && !flagged_result->options().lazy_output,"source rule preserves Union resolution flags without adding an extra resolved guard");
    auto literal=planning_node<c::Alias>(planning_node<c::Literal>(d::Value("dummy")),"constant");
    auto inner=planning_node<c::Project>(c::Project::ProjectList{named},u);
    auto outer=planning_node<c::Project>(c::Project::ProjectList{inner->output()[0],literal},inner);
    auto executor=planning_node<Executor>();auto nested=planning_cast<const c::Union>(executor->execute(outer));
    check(nested && nested->duplicate_resolved(),"fixed-point batch pushes nested Projects with unique branch outputs");
    for (const auto &child:nested->children()) {
        auto top=planning_cast<const c::Project>(child);auto bottom=planning_cast<const c::Project>(top->child());
        check(bottom && top->project_list()[0]->expr_id()==bottom->output()[0]->expr_id() && top->missing_input().empty(),"outer reference follows each fresh inner alias, preventing cross-branch foldable propagation");
    }
    check(planning_node<Executor>(false)->execute(project)==project,"excluding the optional rule preserves the original legal plan");
    auto unstable=planning_node<c::Alias>(planning_node<Unstable>(a),"random");
    auto nondeterministic=planning_node<c::Project>(c::Project::ProjectList{unstable},u);
    check(rule->apply(nondeterministic)==nondeterministic,"nondeterministic projection is not duplicated");
    check(rule->apply(left)==left && rule->apply(u)==u,"pruning preserves unaffected plans");
    auto empty=planning_node<c::Project>(c::Project::ProjectList{literal},planning_node<c::Union>(c::LogicalPlan::Children{}));
    check(rule->apply(empty)==empty,"empty Union does not access head or push projection");
    auto one=planning_node<Source>(Attrs{a});one->fail_output()=true;
    auto single=planning_node<c::Project>(c::Project::ProjectList{literal},planning_node<c::Union>(c::LogicalPlan::Children{one}));
    check(bool(planning_cast<const c::Union>(rule->apply(single))),"one-child descriptor needs no buildRewrites or child output read");
    rejects([&] {c::PushProjectionThroughUnion::push_projection_through_union({named},*planning_node<c::Union>(left,planning_node<Source>(Attrs{b,z})));},"output arity");
    auto alien=planning_node<c::AttributeReference>("alien",d::LogicalType::VARCHAR);
    rejects([&] {c::PushProjectionThroughUnion::push_projection_through_union({alien},*u);},"missing from first output");
    c::AnalysisHelperContext::TestingScope testing(true);
    c::AnalysisHelperContext::mark_in_analyzer([&] {rejects([&] {rule->apply(project);},"transform method called in Analyzer");});
}
void native_execution() {
    d::DuckDB database(nullptr);d::Connection connection(database);
    auto a=planning_node<c::AttributeReference>("a",d::LogicalType::VARCHAR),b=planning_node<c::AttributeReference>("b",d::LogicalType::VARCHAR);
    auto left=planning_node<Source>(Attrs{a}),right=planning_node<Source>(Attrs{b});auto u=planning_node<c::Union>(left,right);
    auto condition=planning_node<c::If>(planning_node<c::IsNull>(a),planning_node<c::Literal>(d::Value("fallback")),a);
    auto p=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(condition,"n"),planning_node<c::Alias>(planning_node<c::Literal>(d::Value("dummy")),"c")},u);
    auto rewritten=planning_cast<const c::Union>(planning_node<Executor>()->execute(p));
    lemo::CatalystExpressionCompiler before(connection,c::AttributeSeq(u->output()));
    for (size_t branch=0;branch<2;++branch) {
        auto projected=planning_cast<const c::Project>(rewritten->children()[branch]);
        lemo::CatalystExpressionCompiler after(connection,c::AttributeSeq(projected->child()->output()));
        d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::VARCHAR});input.SetChildCardinality(2);
        input.data[0].SetValue(0,d::Value(branch==0?"left":"right"));input.data[0].SetValue(1,d::Value(d::LogicalType::VARCHAR));
        for (size_t col=0;col<p->project_list().size();++col) {
            auto old_native=before.compile(p->project_list()[col]),new_native=after.compile(projected->project_list()[col]);
            connection.context->RunFunctionInTransaction([&] {
                d::ExpressionExecutor old_executor(*connection.context,*old_native),new_executor(*connection.context,*new_native);
                d::Vector old_output(d::LogicalType::VARCHAR),new_output(d::LogicalType::VARCHAR);
                old_executor.ExecuteExpression(input,old_output);new_executor.ExecuteExpression(input,new_output);
                for (d::idx_t row=0;row<input.size();++row) {
                    const auto expected = col == 1 ? d::Value("dummy") :
                        (row == 1 ? d::Value("fallback") : d::Value(branch == 0 ? "left" : "right"));
                    check(d::Value::NotDistinctFrom(old_output.GetValue(row), expected) &&
                        d::Value::NotDistinctFrom(new_output.GetValue(row), expected),
                        "both native paths match independent complete branch/column/NULL expectations");
                }
            });
        }
    }
    lemo::CatalystExpressionCompiler binder(connection,c::AttributeSeq({}));
    auto bad=binder.bind_cast(planning_node<c::Cast>(planning_node<c::Literal>(d::Value("bad")),d::LogicalType::INTEGER));
    auto throwing=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(bad,"bad")},u);
    check(bad->deterministic() && bad->throwable() && bool(planning_cast<const c::Union>(planning_node<Executor>()->execute(throwing))),"source only guards determinism; deterministic throwing expressions remain eligible");
}
}

TEST(CatalystUnionProjection, RewriteContracts) {
    lemo::test::physical::owner_run([] {
        rewrite_contracts();
    });
}

TEST(CatalystUnionProjection, PushOnlyWhenReferencedColumnsKeepTheirBoundTypes) {
    lemo::test::physical::owner_run([] {
        const auto small = planning_node<c::AttributeReference>("price", d::LogicalType::DECIMAL(9, 2));
        const auto wide = planning_node<c::AttributeReference>("cost", d::LogicalType::DECIMAL(18, 2));
        const auto key = planning_node<c::AttributeReference>("id", d::LogicalType::INTEGER, false);
        const auto other = planning_node<c::AttributeReference>("key", d::LogicalType::INTEGER, true);
        const auto input = planning_node<c::Union>(planning_node<Source>(Attrs{small, key}),
            planning_node<Source>(Attrs{wide, other}));
        const auto output = input->output();
        ASSERT_EQ(output[0]->data_type(), wide->data_type());
        const auto rule = planning_node<c::PushProjectionThroughUnion>();
        const auto unsafe = planning_node<c::Project>(c::Project::ProjectList{output[0]}, input);
        EXPECT_EQ(rule->apply(unsafe), unsafe);
        const auto safe = planning_node<c::Project>(c::Project::ProjectList{output[1]}, input);
        const auto pushed = planning_cast<const c::Union>(rule->apply(safe));
        ASSERT_TRUE(pushed);
        EXPECT_TRUE(pushed->output()[0]->nullable());
        EXPECT_EQ(pushed->children()[1]->output()[0]->expr_id(), other->expr_id());
    });
}

TEST(CatalystUnionProjection, NativeExecution) {
    lemo::test::physical::owner_run([] {
        native_execution();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
