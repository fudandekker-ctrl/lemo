#include "gtest_runner.hpp"
#include "lemo/catalyst/expressions/objects/assert_not_null.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/optimizer/simplify_binary_comparison.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace d=duckdb;using Expr=c::Expression::Ptr;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F f,const char *message){try{f();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected assertion compilation rejection");}
auto attr(const char *name,bool nullable){return planning_node<c::AttributeReference>(name,d::LogicalType::INTEGER,nullable);}
auto project(Expr expression,c::LogicalPlan::Ptr child){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(expression,"value")},child);}
Expr value(c::LogicalPlan::Ptr plan){return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();}
void contracts(){
    for(bool nullable:{false,true}){
        auto a=attr("column",nullable);auto assertion=planning_node<c::AssertNotNull>(a,std::vector<std::string>{"root","field \"nested\""});
        check(assertion->resolved()&&!assertion->foldable()&&!assertion->nullable()&&assertion->data_type()==a->data_type(),"source AssertNotNull type/foldability/nullability");
        check(c::Expression::Children(assertion->children().begin(),assertion->children().end())==c::Expression::Children{a}&&assertion->references()==c::AttributeSet(a),"unary child/reference contract");
        check(assertion->tree_pattern_bits().contains_pattern(c::TreePattern::NULL_CHECK),"source NULL_CHECK pattern");
        check(assertion->throwable()==nullable,"native error metadata must expose possible assertion failure");
        check(assertion->error_message()=="\nroot\nfield \"nested\"\n","source walkedTypePath newline framing");
        check(assertion->arg_string(25).find("root")==std::string::npos,"flat diagnostic arguments exclude walked type path");
        check(assertion->sql().find("column")!=std::string::npos&&assertion->sql().find('#')==std::string::npos,"NonSQL diagnostic strips Attribute identity");
        auto clone=planning_cast<const c::AssertNotNull>(assertion->clone());
        check(clone->fast_equals(*assertion)&&clone->hash_code()==assertion->hash_code()&&clone->walked_type_path()==assertion->walked_type_path(),"clone preserves child/path identity");
        auto replacement=attr("other",!nullable);auto copied=planning_cast<const c::AssertNotNull>(assertion->with_new_children({replacement}));
        check(copied->child()==replacement&&copied->walked_type_path()==assertion->walked_type_path()&&copied->throwable()==!nullable,"child copy keeps path and recomputes failure facts");
        auto different=planning_node<c::AssertNotNull>(a,std::vector<std::string>{"other"});check(!different->fast_equals(*assertion),"walked path participates in structural identity");
        check(assertion->to_json().find("walkedTypePath")!=std::string::npos&&assertion->to_json().find("nested")!=std::string::npos,"JSON retains escaped error path");
        auto alias=planning_node<c::Alias>(a,"renamed");auto via_alias=planning_node<c::AssertNotNull>(alias);
        check(via_alias->sql().find(alias->sql())!=std::string::npos,"source NonSQL Alias rendering preserves alias SQL");
    }
    auto zero=planning_node<c::AssertNotNull>(planning_node<c::Literal>(d::Value(d::LogicalType::INTEGER)));
    check(zero->error_message()=="\n\n"&&zero->throwable()&&!zero->foldable(),"source empty walked path and NULL error metadata");
    auto structure=d::LogicalType::STRUCT({{"field",d::LogicalType::INTEGER}});auto annotations=c::TypeAnnotations::struct_type(structure,{{"field",d::LogicalType::INTEGER,false,c::MetadataBuilder().put("source",true).build(),{}}});
    auto complex=planning_node<c::AttributeReference>("nested",structure,true,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},annotations);
    auto assertion=planning_node<c::AssertNotNull>(complex);check(assertion->type_annotations()==complex->type_annotations()&&c::same_type_annotations(assertion->type_annotations(),annotations),"assertion preserves recursive planning annotations");
}
void compiler_boundary(){
    d::DuckDB db(nullptr);d::Connection connection(db);auto a=attr("a",true);lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({a}));
    auto assertion=planning_node<c::AssertNotNull>(a);rejects([&]{compiler.compile(assertion);},"Unsupported");
    auto comparison=compiler.bind_equality(planning_node<c::EqualNullSafe>(assertion,assertion));auto leaf=planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{a});
    auto result=value(planning_node<c::SimplifyBinaryComparison>()->apply(project(comparison,leaf)));
    check(result==comparison,"native comparison simplification must not erase a potentially failing assertion");
    // The description intentionally exposes no C++ eval or fallback calculation.
}
} // namespace

TEST(CatalystAssertNotNull, Contracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        contracts();
    });
    host.close();
}

TEST(CatalystAssertNotNull, CompilerBoundary) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        compiler_boundary();
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
