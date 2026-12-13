#include "gtest_runner.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/optimizer/simplify_binary_comparison.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace d=duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F f,const char *message){try{f();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected InSubquery rejection");}
auto attr(const char *name,bool nullable=false,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,type,nullable);}
auto relation(Attrs output){return planning_node<c::LocalRelation>(std::move(output));}
auto query(Plan plan,int columns,c::Expression::Children outer={},c::Expression::Children conditions={}){return planning_node<c::ListQuery>(plan,outer,c::ExprId::new_expr_id(),columns,conditions);}
auto project(Expr expression,Plan child){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(expression,"result")},child);}
Expr value(Plan plan){return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();}
struct Fixture{d::DuckDB db{nullptr};d::Connection connection{db};lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};};
void scalar_and_nullability(Fixture &f){
    for(bool left_nullable:{false,true})for(bool right_nullable:{false,true})for(bool legacy:{false,true}){
        auto left=attr("left",left_nullable),right=attr("right",right_nullable);auto q=query(relation({right}),1);
        auto raw=planning_node<c::InSubquery>(c::Expression::Children{left},q,legacy);auto bound=f.compiler.bind_in_subquery(raw);
        check(bound->resolved()&&bound->binding_matches_input()&&!bound->foldable(),"native-bound InSubquery is resolved and unevaluable/nonfoldable");
        check(bound->nullable()==(left_nullable||(!legacy&&right_nullable)),"source left/right nullable matrix and explicit legacy snapshot");
        check(bound->value()==left&&c::Expression::Children(bound->children().begin(),bound->children().end())==c::Expression::Children{left,q},"scalar value and values-plus-query children layout");
        check(bound->references()==c::AttributeSet(left),"query local outputs do not become outer references");
        check(bound->tree_pattern_bits().contains_pattern(c::TreePattern::IN_SUBQUERY)&&dynamic_cast<const c::detail::UnevaluableMarker *>(bound.operator->()),"real InSubquery pattern and Unevaluable trait");
        check(bound->sql().find(" IN (")!=std::string::npos,"source SQL diagnostic shape");
        auto clone=bound->clone();check(clone->fast_equals(*bound)&&clone->hash_code()==bound->hash_code(),"clone preserves native binding and explicit policy");
        auto other=f.compiler.bind_in_subquery(planning_node<c::InSubquery>(c::Expression::Children{left},q,!legacy));
        check(!other->fast_equals(*bound),"explicit native query option participates in C++ identity");
        auto changed=left->with_nullability(!left_nullable);auto copy=planning_cast<const c::InSubquery>(bound->with_new_children({changed,q}));
        check(copy->resolved()&&copy->nullable()==(!left_nullable||(!legacy&&right_nullable))&&copy->legacy_in_subquery_nullability()==legacy,"child copies refresh nullable and retain type-only binding");
        // SPARK-43413: the real predicate, not a stand-in, controls literal unwrapping.
        for(bool truth:{false,true}){
            auto literal=truth?c::Literal::true_literal():c::Literal::false_literal();auto comparison=f.compiler.bind_equality(planning_node<c::EqualNullSafe>(bound,literal));
            auto result=value(planning_node<c::SimplifyBinaryComparison>()->apply(project(comparison,relation({left}))));
            if(bound->nullable())check(result==comparison,"nullable IN subquery keeps NULL-safe comparison");
            else check(result->fast_equals(*(truth?Expr(bound):Expr(planning_node<c::Not>(bound)))),"nonnullable IN subquery unwraps source Boolean literal comparison");
        }
        lemo::CatalystExpressionCompiler task_compiler(f.connection,c::AttributeSeq({left}));
        rejects([&]{task_compiler.compile(bound);},"Unsupported");
    }
}
void rows_and_copy(Fixture &f){
    auto a=attr("named"),b=attr("right_one"),c1=attr("right_two");auto constant=planning_node<c::Literal>(d::Value::INTEGER(2));auto q=query(relation({b,c1,attr("hidden_nullable",true)}),2);
    auto original=f.compiler.bind_in_subquery(planning_node<c::InSubquery>(c::Expression::Children{a,constant},q));
    check(original->resolved()&&!original->nullable(),"hidden query columns beyond numCols do not affect nullability");
    auto row=planning_cast<const c::CreateNamedStruct>(original->value());
    check(row&&row->resolved()&&row->names()==std::vector<std::optional<std::string>>{"named","_1"},"source multi-value lazy row naming uses NamedExpression names and positional fallback");
    check(row->val_exprs()==c::Expression::Children{a,constant}&&original->value()==original->value(),"lazy row is stable and keeps current value inputs");
    auto replacement=attr("named");auto copied=planning_cast<const c::InSubquery>(original->with_new_children({replacement,constant,q}));
    auto copied_row=planning_cast<const c::CreateNamedStruct>(copied->value());
    check(copied->resolved()&&copied_row->val_exprs()[0]==replacement&&copied_row->val_exprs()[0]!=a,"copy rebuilds lazy row for new ExprIds rather than retaining old value tree");
    auto renamed=a->with_name("renamed");auto stale=planning_cast<const c::InSubquery>(original->with_new_children({renamed,constant,q}));
    check(!stale->resolved(),"renamed synthetic row invalidates old native name binding");
    auto rebound=f.compiler.bind_in_subquery(stale);check(rebound->resolved(),"native row rebinding restores renamed descriptor");
    auto outer=attr("outer");auto correlated=query(relation({b}),1,{outer});auto corr=f.compiler.bind_in_subquery(planning_node<c::InSubquery>(c::Expression::Children{a},correlated));
    check(corr->references()==c::AttributeSet(a).added(outer),"ListQuery explicit outer attributes participate in predicate references");
    rejects([&]{original->with_new_children({a,constant,planning_node<c::Literal>(d::Value::INTEGER(0))});},"final child must be ListQuery");
}
void native_row_values(Fixture &f){
    auto one=planning_node<c::Literal>(d::Value::INTEGER(1)),two=planning_node<c::Literal>(d::Value::INTEGER(2));
    auto left=planning_node<c::Alias>(one,"duplicate"),right=planning_node<c::Alias>(two,"duplicate");
    auto in=f.compiler.bind_in_subquery(planning_node<c::InSubquery>(c::Expression::Children{left,right},query(relation({attr("x"),attr("y")}),2)));
    check(in->resolved(),"duplicate logical row names bind through native positional representation");
    const auto result=f.compiler.evaluate_constant(in->value());const auto &fields=d::StructValue::GetChildren(result);
    check(fields.size()==2&&fields[0].GetValue<int32_t>()==1&&fields[1].GetValue<int32_t>()==2,"native composite value computes source input positions without a C++ row evaluator");
    const auto annotations=in->value()->type_annotations();check(annotations&&annotations->fields()[0].name=="duplicate"&&annotations->fields()[1].name=="duplicate","native positional row preserves duplicate logical field annotations");
}
void failures(Fixture &f){
    auto a=attr("a"),b=attr("b");auto q=query(relation({b}),1);auto raw=planning_node<c::InSubquery>(c::Expression::Children{a},q);
    check(!raw->resolved()&&raw->check_input_data_types().message=="NATIVE_IN_SUBQUERY_NOT_BOUND","unknown native order capability is not accepted");
    auto width=planning_node<c::InSubquery>(c::Expression::Children{a,a},q);auto mismatch=width->check_input_data_types();
    check(mismatch.message=="IN_SUBQUERY_LENGTH_MISMATCH"&&mismatch.parameters.at("leftLength")=="2"&&mismatch.parameters.at("rightLength")=="1","source length mismatch precedes native row construction");
    auto text=attr("text",false,d::LogicalType::VARCHAR);auto type=planning_node<c::InSubquery>(c::Expression::Children{a},query(relation({text}),1));
    check(type->check_input_data_types().message=="IN_SUBQUERY_DATA_TYPE_MISMATCH"&&type->check_input_data_types().parameters.count("mismatchedColumns"),"native positional type mismatch retains source error keys");
    rejects([&]{f.compiler.bind_in_subquery(type);},"IN_SUBQUERY_DATA_TYPE_MISMATCH");
    auto left_struct=attr("left_struct",false,d::LogicalType::STRUCT({{"left_name",d::LogicalType::INTEGER}}));
    auto right_struct=attr("right_struct",false,d::LogicalType::STRUCT({{"right_name",d::LogicalType::INTEGER}}));
    auto needs_native_unification=planning_node<c::InSubquery>(c::Expression::Children{left_struct},query(relation({right_struct}),1));
    check(needs_native_unification->check_input_data_types().message=="IN_SUBQUERY_DATA_TYPE_MISMATCH","nested native field names require adapter type unification rather than silently applying Spark type rules");

    auto bound=f.compiler.bind_in_subquery(raw);auto wide=attr("wide",false,d::LogicalType::BIGINT);
    auto changed=planning_cast<const c::InSubquery>(bound->with_new_children({wide,q}));check(!changed->binding_matches_input()&&!changed->resolved(),"changed left type invalidates native proof");
    auto changed_query=query(relation({wide}),1);auto changed_right=planning_cast<const c::InSubquery>(bound->with_new_children({a,changed_query}));check(!changed_right->binding_matches_input(),"changed query output type invalidates native proof");
    auto fact=*bound->native_binding();fact.query_types={d::LogicalType::BIGINT};auto stale=bound->with_native_binding(fact);check(!stale->fast_equals(*bound)&&!stale->binding_matches_input(),"stale native signature participates in identity and matching");
    rejects([&]{planning_node<c::InSubquery>(c::Expression::Children{a},lemo::execution::PlanningBorrow<const c::ListQuery>{});},"requires ListQuery");
    auto empty=planning_node<c::InSubquery>(c::Expression::Children{},query(relation({}),0));bool empty_rejected=false;try{empty->value();}catch(const std::out_of_range &){empty_rejected=true;}check(empty_rejected,"source empty value head fails rather than inventing a scalar");
}
} // namespace

TEST(CatalystInSubquery, ScalarAndNullability) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        Fixture f;
        scalar_and_nullability(f);
    });
    host.close();
}

TEST(CatalystInSubquery, RowsAndCopy) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        Fixture f;
        rows_and_copy(f);
    });
    host.close();
}

TEST(CatalystInSubquery, NativeRowValues) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        Fixture f;
        native_row_values(f);
    });
    host.close();
}

TEST(CatalystInSubquery, Failures) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        Fixture f;
        failures(f);
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
