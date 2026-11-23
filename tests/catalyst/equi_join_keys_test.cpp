#include "cspark/catalyst/planning/patterns.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;using LP=LogicalPlan::Ptr;using Expr=Expression::Ptr;
using Extract=ExtractEquiJoinKeys;
void check(bool b,const char*m){if(!b)throw std::runtime_error(m);}
template<class F>void rejects(F f){try{f();}catch(const std::exception&){return;}throw std::runtime_error("expected source/factory failure");}
std::shared_ptr<const Literal> integer(int x){return std::make_shared<Literal>(duckdb::Value::INTEGER(x));}
LP source(const char*name){return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(integer(1),name)},std::make_shared<OneRowRelation>());}
std::shared_ptr<Join> join(LP left,LP right,std::optional<Expr>condition={},JoinType::Ptr type=std::make_shared<Inner>(),JoinHint hint=JoinHint::NONE){return std::make_shared<Join>(left,right,type,condition,hint);}
Expr both(Expr a,Expr b){return std::make_shared<And>(a,b);}
struct Scope:PredicateHelper {static bool evaluate(const Expr&e,const LogicalPlan&p){return can_evaluate(e,p);}};
void ordinary_and_residuals(){
 auto left=source("l"),right=source("r"),third=source("outside");auto l=left->output()[0],r=right->output()[0],o=third->output()[0];
 auto equal=std::make_shared<EqualTo>(l,r);auto less=std::make_shared<LessThan>(l,r);auto constant=std::make_shared<EqualTo>(integer(1),integer(2));auto local=std::make_shared<EqualTo>(l,l);auto unrelated=std::make_shared<EqualTo>(l,o);
 auto result=Extract::unapply(*join(left,right,both(both(equal,less),both(constant,both(local,unrelated)))),{});
 check(result && result->left_keys==Expression::Children{l} && result->right_keys==Expression::Children{r},"equi keys retain original identities and orientation");
 check(result->condition_on_join_keys && *result->condition_on_join_keys==equal,"join-key condition retains original predicate, not expanded keys");
 check(PredicateHelper::split_conjunctive_predicates(*result->other_condition)==Expression::Children({less,constant,local,unrelated}),"residual predicate order and original pointers");
 auto reversed=Extract::unapply(*join(left,right,std::make_shared<EqualTo>(r,l)),{});
 check(reversed && reversed->left_keys[0]==l && reversed->right_keys[0]==r,"reverse equality oriented by reference scopes");
 check(!Extract::unapply(*join(left,right),{}) && !Extract::unapply(*join(left,right,less),{}) && !Extract::unapply(*join(left,right,constant),{}),"no keys returns None");
 check(!Extract::unapply(*join(left,right,std::make_shared<EqualTo>(l,integer(1))),{}),"ordinary equality to no-reference expression is residual only");
 auto duplicated=Extract::unapply(*join(left,right,both(equal,equal)),{});
 check(duplicated && duplicated->left_keys==Expression::Children({l,l}) && PredicateHelper::split_conjunctive_predicates(*duplicated->condition_on_join_keys)==Expression::Children({equal,equal}),"no predicate/key deduplication");
 auto mixed=std::make_shared<Coalesce>(Expression::Children{l,r});check(!Extract::unapply(*join(left,right,std::make_shared<EqualTo>(mixed,r)),{}),"expression requiring both scopes cannot be pre-join key");
 check(Scope::evaluate(integer(1),*left) && Scope::evaluate(l,*left) && !Scope::evaluate(r,*left),"PredicateHelper.canEvaluate is reference subset including constants");
 check(Equality::unapply(*equal) && !Equality::unapply(*less) && !Equality::unapply(*Literal::true_literal()),"source Equality extractor excludes other comparisons");
}
void nullsafe_and_factory_contract(){
 auto left=source("l"),right=source("r");auto l=left->output()[0],r=right->output()[0];
 std::vector<Expr> calls;Extract::DefaultLiteralFactory defaults=[&](const Expr&e){calls.push_back(e);return integer(0);};
 auto safe=std::make_shared<EqualNullSafe>(l,r);auto result=Extract::unapply(*join(left,right,safe),defaults);
 check(result && calls==std::vector<Expr>({l,r}) && result->left_keys.size()==2 && result->right_keys.size()==2 && !result->other_condition && *result->condition_on_join_keys==safe,"nullsafe source two-pair expansion and factory order");
 auto lc=std::dynamic_pointer_cast<const Coalesce>(result->left_keys[0]),rc=std::dynamic_pointer_cast<const Coalesce>(result->right_keys[0]);
 auto ln=std::dynamic_pointer_cast<const IsNull>(result->left_keys[1]),rn=std::dynamic_pointer_cast<const IsNull>(result->right_keys[1]);
 check(lc && rc && ln && rn && lc->children()[0]==l && rc->children()[0]==r && ln->child()==l && rn->child()==r,"Coalesce keys are paired with IsNull collision guard");
 check(std::dynamic_pointer_cast<const Literal>(lc->children()[1])->value()==duckdb::Value::INTEGER(0),"factory-owned native Literal retained");
 calls.clear();auto reversed=Extract::unapply(*join(left,right,std::make_shared<EqualNullSafe>(r,l)),defaults);
 check(reversed && calls==std::vector<Expr>({l,r}) && std::dynamic_pointer_cast<const Coalesce>(reversed->left_keys[0])->children()[0]==l,"reverse nullsafe default order follows oriented sides");
 calls.clear();auto constant_safe=Extract::unapply(*join(left,right,std::make_shared<EqualNullSafe>(integer(1),integer(2))),defaults);
 check(constant_safe && calls.size()==2 && constant_safe->left_keys.size()==2,"nullsafe constant predicates are not subject to ordinary empty-reference guard");
 calls.clear();check(!Extract::unapply(*join(left,right,std::make_shared<EqualNullSafe>(l,l)),defaults) && calls.empty(),"ineligible nullsafe predicate does not request defaults");
 calls.clear();check(Extract::unapply(*join(left,right,std::make_shared<EqualTo>(l,r)),defaults).has_value() && calls.empty(),"ordinary equi extraction does not call native default provider");
 rejects([&]{Extract::unapply(*join(left,right,safe),{});});
 rejects([&]{Extract::unapply(*join(left,right,safe),[](const Expr&)->std::shared_ptr<const Literal>{return {};});});
 rejects([&]{Extract::unapply(*join(left,right,safe),[](const Expr&){return std::make_shared<Literal>(duckdb::Value("wrong type"));});});
 rejects([&]{Extract::unapply(*join(left,right,safe),[](const Expr&){return std::make_shared<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER));});});
 rejects([&]{Extract::unapply(*join(left,right,safe),[](const Expr&)->std::shared_ptr<const Literal>{throw std::runtime_error("native default unavailable");});});
 auto null=std::make_shared<Literal>(duckdb::Value());auto nulls=Extract::unapply(*join(left,right,std::make_shared<EqualNullSafe>(null,null)),[](const Expr&e){return std::make_shared<Literal>(duckdb::Value(e->data_type()));});
 check(nulls && nulls->left_keys.size()==2,"source NullType permits a null default descriptor");
 check(Equality::unapply(*safe).has_value(),"nullsafe is source Equality");
}
void types_hints_and_reference_only_scope(){
 auto left=source("l"),right=source("r");auto l=left->output()[0],r=right->output()[0];JoinHint hint{HintInfo{BROADCAST},HintInfo{SHUFFLE_HASH}};
 for(auto type:std::vector<JoinType::Ptr>{std::make_shared<Inner>(),std::make_shared<Cross>(),std::make_shared<LeftOuter>(),std::make_shared<RightOuter>(),std::make_shared<FullOuter>(),std::make_shared<LeftSemi>(),std::make_shared<LeftAnti>(),std::make_shared<LeftSingle>()}){
  auto result=Extract::unapply(*join(left,right,std::make_shared<EqualTo>(l,r),type,hint),{});
  check(result && result->join_type==type && result->left==left && result->right==right && result->hint==hint,"extractor keeps join type, source children and hint without selecting strategy");
 }
 auto strings=std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::make_shared<Literal>(duckdb::Value("x")),"s")},std::make_shared<OneRowRelation>());auto s=strings->output()[0];
 auto mixed=Extract::unapply(*join(left,strings,std::make_shared<EqualTo>(l,s)),{});
 check(mixed && mixed->left_keys[0]==l && mixed->right_keys[0]==s,"type coordination remains separate, no Single/gather fallback here");
}
}
int main(){try{ordinary_and_residuals();nullsafe_and_factory_contract();types_hints_and_reference_only_scope();std::cout<<"ExtractEquiJoinKeys source contracts passed\n";}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
