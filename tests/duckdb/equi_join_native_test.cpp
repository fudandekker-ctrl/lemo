#include "cspark/catalyst/planning/patterns.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <limits>
#include <iostream>
namespace {
namespace c=cspark::catalyst;namespace d=duckdb;
void check(bool b,const char*m){if(!b)throw std::runtime_error(m);}
void domain(d::Connection&connection,const d::Value&sentinel,const std::vector<d::Value>&values){
 auto source=[&](const char*name){return std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(std::make_shared<c::Literal>(sentinel),name)},std::make_shared<c::OneRowRelation>());};
 auto left=source("l"),right=source("r");auto l=left->output()[0],r=right->output()[0];
 c::Join logical(left,right,std::make_shared<c::Inner>(),std::make_shared<c::EqualNullSafe>(l,r));
 auto extracted=c::ExtractEquiJoinKeys::unapply(logical,[&](const c::Expression::Ptr&e){return std::make_shared<c::Literal>(sentinel,e->type_annotations());});
 check(extracted && extracted->left_keys.size()==2,"actual extractor produces NULL-safe two-key shape");
 cspark::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
 for(const auto&lv:values)for(const auto&rv:values){
  auto replace=[&](const c::Expression::Ptr&expression){return expression->transform_down([&](const c::Expression::Ptr&node)->std::optional<c::Expression::Ptr>{
   if(auto a=std::dynamic_pointer_cast<const c::Attribute>(node)){
    if(a->expr_id()==l->expr_id())return std::make_shared<c::Literal>(lv);
    if(a->expr_id()==r->expr_id())return std::make_shared<c::Literal>(rv);
   }return {};
  });};
  auto key=compiler.bind_comparison(std::make_shared<c::EqualTo>(replace(extracted->left_keys[0]),replace(extracted->right_keys[0])));
  auto null_guard=compiler.bind_comparison(std::make_shared<c::EqualTo>(replace(extracted->left_keys[1]),replace(extracted->right_keys[1])));
  auto observed=compiler.evaluate_constant(std::make_shared<c::And>(key,null_guard));
  auto expected=connection.Query("SELECT ("+lv.ToSQLString()+") IS NOT DISTINCT FROM ("+rv.ToSQLString()+")");
  if(expected->HasError())throw std::runtime_error(expected->GetError());
  auto expected_batch=expected->Fetch();
  check(expected_batch && expected_batch->size()==1,"native SQL oracle returns one row");
  check(!observed.IsNull() && observed==expected_batch->GetValue(0,0),"extracted native keys/NULL guard match DuckDB null-safe equality");
 }
}
}
int main(){try{
 d::DuckDB database(nullptr);d::Connection connection(database);
 domain(connection,d::Value::INTEGER(0),{d::Value(d::LogicalType::INTEGER),d::Value::INTEGER(0),d::Value::INTEGER(-1),d::Value::INTEGER(1)});
 domain(connection,d::Value(""),{d::Value(d::LogicalType::VARCHAR),d::Value(""),d::Value("x")});
 domain(connection,d::Value::DOUBLE(0),{d::Value(d::LogicalType::DOUBLE),d::Value::DOUBLE(0),d::Value::DOUBLE(-0.0),d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()),d::Value::DOUBLE(std::numeric_limits<double>::infinity())});
 std::cout<<"50 native NULL-safe equi-key pairs match DuckDB\n";
}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
