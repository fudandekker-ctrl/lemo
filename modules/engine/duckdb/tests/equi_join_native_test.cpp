#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <limits>
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace d=duckdb;
using lemo::test::planning_node;using lemo::test::planning_cast;
void check(bool b,const char*m){if(!b)throw std::runtime_error(m);}
void domain(d::Connection&connection,const d::Value&sentinel,const std::vector<d::Value>&values){
 auto source=[&](const char*name){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(planning_node<c::Literal>(sentinel),name)},planning_node<c::OneRowRelation>());};
 auto left=source("l"),right=source("r");auto l=left->output()[0],r=right->output()[0];
 auto logical=planning_node<c::Join>(left,right,planning_node<c::Inner>(),planning_node<c::EqualNullSafe>(l,r));
 auto access=c::CurrentAccess::get();using Native=c::QualifiedNative<d::Value>;
 auto defaults=c::DefaultLiteralFactory::make(access,c::qualify_native(sentinel),[](c::PlanningOwnerAccess &,const Native &value,const c::Expression::Ptr &e)->c::PlanningBorrow<const c::Literal>{return planning_node<c::Literal>(value.get(),e->type_annotations());});
 auto extracted=c::ExtractEquiJoinKeys::unapply(*logical,defaults);
 check(extracted && extracted->left_keys.size()==2 && extracted->right_keys.size()==2,"actual extractor produces NULL-safe two-key shape");
 lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
 for(const auto&lv:values)for(const auto&rv:values){
  auto replace=[&](const c::Expression::Ptr&expression){return expression->transform_down([&](const c::Expression::Ptr&node)->std::optional<c::Expression::Ptr>{
   if(auto a=planning_cast<const c::Attribute>(node)){
    if(a->expr_id()==l->expr_id())return planning_node<c::Literal>(lv);
    if(a->expr_id()==r->expr_id())return planning_node<c::Literal>(rv);
   }return {};
  });};
  auto key=compiler.bind_comparison(planning_node<c::EqualTo>(replace(extracted->left_keys[0]),replace(extracted->right_keys[0])));
  auto null_guard=compiler.bind_comparison(planning_node<c::EqualTo>(replace(extracted->left_keys[1]),replace(extracted->right_keys[1])));
  auto observed=compiler.evaluate_constant(planning_node<c::And>(key,null_guard));
  auto expected=connection.Query("SELECT ("+lv.ToSQLString()+") IS NOT DISTINCT FROM ("+rv.ToSQLString()+")");
  if(expected->HasError())throw std::runtime_error(expected->GetError());
  auto expected_batch=expected->Fetch();
  check(expected_batch && expected_batch->size()==1,"native SQL oracle returns one row");
  check(!observed.IsNull() && observed==expected_batch->GetValue(0,0),"extracted native keys/NULL guard match DuckDB null-safe equality");
 }
}
}
int main(){try{lemo::test::initialize_planner_conf();lemo::test::physical::owner_run([]{
 d::DuckDB database(nullptr);d::Connection connection(database);
 domain(connection,d::Value::INTEGER(0),{d::Value(d::LogicalType::INTEGER),d::Value::INTEGER(0),d::Value::INTEGER(-1),d::Value::INTEGER(1)});
 domain(connection,d::Value(""),{d::Value(d::LogicalType::VARCHAR),d::Value(""),d::Value("x")});
 domain(connection,d::Value::DOUBLE(0),{d::Value(d::LogicalType::DOUBLE),d::Value::DOUBLE(0),d::Value::DOUBLE(-0.0),d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()),d::Value::DOUBLE(std::numeric_limits<double>::infinity())});
 });
 std::cout<<"50 native NULL-safe equi-key pairs match DuckDB\n";
}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
