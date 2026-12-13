#include "gtest_runner.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;using LP=LogicalPlan::Ptr;using Expr=Expression::Ptr;
using Extract=ExtractEquiJoinKeys;
void check(bool b,const char*m){if(!b)throw std::runtime_error(m);}
template<class F>void rejects(F f){try{f();}catch(const std::exception&){return;}throw std::runtime_error("expected source/factory failure");}
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
class Calls final:public lemo::execution::PlanningHeapObject {
    using Members=std::vector<cppgc::Member<const Expression>>;
    struct GCArgs{std::tuple<Members>fields;};friend struct NodeFactory<Calls>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{Members{}}};}
public:
    Calls(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    void record(const Expr&e)const{auto access=CurrentAccess::get();fields_.get<0>().push_back(access.member(e));}
    void clear()const{fields_.get<0>().clear();}
    std::vector<Expr>values()const{auto access=CurrentAccess::get();return FieldRead<Members>::read(access,fields_.get<0>());}
private:mutable PlanningFields<Members>fields_;
};
template<class F>auto factory(F fn){auto access=CurrentAccess::get();return Extract::DefaultLiteralFactory::make(access,std::tuple<>{},fn);}
PlanningBorrow<const Literal> integer(int x){return make<Literal>(duckdb::Value::INTEGER(x));}
LP source(const char*name){return make<Project>(Project::ProjectList{make<Alias>(integer(1),name)},make<OneRowRelation>());}
PlanningBorrow<const Join> join(LP left,LP right,std::optional<Expr>condition={},JoinType::Ptr type=make<Inner>(),JoinHint hint=JoinHint::NONE){return make<Join>(left,right,type,condition,hint);}
Expr both(Expr a,Expr b){return make<And>(a,b);}
struct Scope:PredicateHelper {static bool evaluate(const Expr&e,const LogicalPlan&p){return can_evaluate(e,p);}};
void ordinary_and_residuals(){
 auto left=source("l"),right=source("r"),third=source("outside");auto l=left->output()[0],r=right->output()[0],o=third->output()[0];
 auto equal=make<EqualTo>(l,r);auto less=make<LessThan>(l,r);auto constant=make<EqualTo>(integer(1),integer(2));auto local=make<EqualTo>(l,l);auto unrelated=make<EqualTo>(l,o);
 auto result=Extract::unapply(*join(left,right,both(both(equal,less),both(constant,both(local,unrelated)))),{});
 check(result && result->left_keys==Expression::Children{l} && result->right_keys==Expression::Children{r},"equi keys retain original identities and orientation");
 check(result->condition_on_join_keys && *result->condition_on_join_keys==equal,"join-key condition retains original predicate, not expanded keys");
 check(PredicateHelper::split_conjunctive_predicates(*result->other_condition)==Expression::Children({less,constant,local,unrelated}),"residual predicate order and original pointers");
 auto reversed=Extract::unapply(*join(left,right,make<EqualTo>(r,l)),{});
 check(reversed && reversed->left_keys[0]==l && reversed->right_keys[0]==r,"reverse equality oriented by reference scopes");
 check(!Extract::unapply(*join(left,right),{}) && !Extract::unapply(*join(left,right,less),{}) && !Extract::unapply(*join(left,right,constant),{}),"no keys returns None");
 check(!Extract::unapply(*join(left,right,make<EqualTo>(l,integer(1))),{}),"ordinary equality to no-reference expression is residual only");
 auto duplicated=Extract::unapply(*join(left,right,both(equal,equal)),{});
 check(duplicated && duplicated->left_keys==Expression::Children({l,l}) && PredicateHelper::split_conjunctive_predicates(*duplicated->condition_on_join_keys)==Expression::Children({equal,equal}),"no predicate/key deduplication");
 auto mixed=make<Coalesce>(Expression::Children{l,r});check(!Extract::unapply(*join(left,right,make<EqualTo>(mixed,r)),{}),"expression requiring both scopes cannot be pre-join key");
 check(Scope::evaluate(integer(1),*left) && Scope::evaluate(l,*left) && !Scope::evaluate(r,*left),"PredicateHelper.canEvaluate is reference subset including constants");
 check(Equality::unapply(*equal) && !Equality::unapply(*less) && !Equality::unapply(*Literal::true_literal()),"source Equality extractor excludes other comparisons");
}
auto nullsafe_and_factory_contract(){
 auto left=source("l"),right=source("r");auto l=left->output()[0],r=right->output()[0];
 auto access=CurrentAccess::get();auto calls=make<Calls>();using Captures=std::tuple<PlanningBorrow<const Calls>>;auto defaults=Extract::DefaultLiteralFactory::make(access,Captures(calls),[](PlanningOwnerAccess &,const Captures&values,const Expr&e)->PlanningBorrow<const Literal>{std::get<0>(values)->record(e);return integer(0);});
 auto safe=make<EqualNullSafe>(l,r);auto result=Extract::unapply(*join(left,right,safe),defaults);
 check(result && calls->values()==std::vector<Expr>({l,r}) && result->left_keys.size()==2 && result->right_keys.size()==2 && !result->other_condition && *result->condition_on_join_keys==safe,"nullsafe source two-pair expansion and factory order");
 auto lc=cast<const Coalesce>(result->left_keys[0]),rc=cast<const Coalesce>(result->right_keys[0]);
 auto ln=cast<const IsNull>(result->left_keys[1]),rn=cast<const IsNull>(result->right_keys[1]);
 check(lc && rc && ln && rn && lc->children()[0]==l && rc->children()[0]==r && ln->child()==l && rn->child()==r,"Coalesce keys are paired with IsNull collision guard");
 check(cast<const Literal>(lc->children()[1])->value()==duckdb::Value::INTEGER(0),"factory-owned native Literal retained");
 calls->clear();auto reversed=Extract::unapply(*join(left,right,make<EqualNullSafe>(r,l)),defaults);
 check(reversed && calls->values()==std::vector<Expr>({l,r}) && cast<const Coalesce>(reversed->left_keys[0])->children()[0]==l,"reverse nullsafe default order follows oriented sides");
 calls->clear();auto constant_safe=Extract::unapply(*join(left,right,make<EqualNullSafe>(integer(1),integer(2))),defaults);
 check(constant_safe && calls->values().size()==2 && constant_safe->left_keys.size()==2,"nullsafe constant predicates are not subject to ordinary empty-reference guard");
 calls->clear();check(!Extract::unapply(*join(left,right,make<EqualNullSafe>(l,l)),defaults) && calls->values().empty(),"ineligible nullsafe predicate does not request defaults");
 calls->clear();check(Extract::unapply(*join(left,right,make<EqualTo>(l,r)),defaults).has_value() && calls->values().empty(),"ordinary equi extraction does not call native default provider");
 rejects([&]{Extract::unapply(*join(left,right,safe),{});});
 rejects([&]{Extract::unapply(*join(left,right,safe),factory([](PlanningOwnerAccess &,const std::tuple<> &,const Expr&)->PlanningBorrow<const Literal>{return {};}));});
 rejects([&]{Extract::unapply(*join(left,right,safe),factory([](PlanningOwnerAccess &,const std::tuple<> &,const Expr&){return make<Literal>(duckdb::Value("wrong type"));}));});
 rejects([&]{Extract::unapply(*join(left,right,safe),factory([](PlanningOwnerAccess &,const std::tuple<> &,const Expr&){return make<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER));}));});
 rejects([&]{Extract::unapply(*join(left,right,safe),factory([](PlanningOwnerAccess &,const std::tuple<> &,const Expr&)->PlanningBorrow<const Literal>{throw std::runtime_error("native default unavailable");}));});
 auto null=make<Literal>(duckdb::Value());auto nulls=Extract::unapply(*join(left,right,make<EqualNullSafe>(null,null)),factory([](PlanningOwnerAccess &,const std::tuple<> &,const Expr&e){return make<Literal>(duckdb::Value(e->data_type()));}));
 check(nulls && nulls->left_keys.size()==2,"source NullType permits a null default descriptor");
 check(Equality::unapply(*safe).has_value(),"nullsafe is source Equality");
 return join(left,right,safe);
}
void types_hints_and_reference_only_scope(){
 auto left=source("l"),right=source("r");auto l=left->output()[0],r=right->output()[0];JoinHint hint{HintInfo{BROADCAST},HintInfo{SHUFFLE_HASH}};
 for(auto type:std::vector<JoinType::Ptr>{make<Inner>(),make<Cross>(),make<LeftOuter>(),make<RightOuter>(),make<FullOuter>(),make<LeftSemi>(),make<LeftAnti>(),make<LeftSingle>()}){
  auto result=Extract::unapply(*join(left,right,make<EqualTo>(l,r),type,hint),{});
  check(result && result->join_type==type && result->left==left && result->right==right && result->hint==hint,"extractor keeps join type, source children and hint without selecting strategy");
 }
 auto strings=make<Project>(Project::ProjectList{make<Alias>(make<Literal>(duckdb::Value("x")),"s")},make<OneRowRelation>());auto s=strings->output()[0];
 auto mixed=Extract::unapply(*join(left,strings,make<EqualTo>(l,s)),{});
 check(mixed && mixed->left_keys[0]==l && mixed->right_keys[0]==s,"type coordination remains separate, no Single/gather fallback here");
}
}

TEST(EquiJoinKeys, OrdinaryAndResiduals) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { ordinary_and_residuals(); });
}

TEST(EquiJoinKeys, TypesHintsAndReferenceOnlyScope) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { types_hints_and_reference_only_scope(); });
}

TEST(EquiJoinKeys, NullsafeAndFactoryContractAcrossCollection) {
    lemo::execution::PlanningHeapHost heap;auto root=heap.export_root([](PlanningOwnerAccess &){auto plan=nullsafe_and_factory_contract();return plan;});heap.collect();heap.invoke([&](PlanningOwnerAccess &access){auto plan=access.borrow(root);auto keys=Extract::unapply(*plan,factory([](PlanningOwnerAccess &,const std::tuple<> &,const Expr&){return integer(0);}));const auto predicate=cast<const EqualNullSafe>(*plan->condition());check(keys && keys->left_keys.size()==2 && keys->right_keys.size()==2 && cast<const Coalesce>(keys->left_keys[0])->children()[0]==predicate->left() && cast<const IsNull>(keys->right_keys[1])->child()==predicate->right() && predicate->left()->fast_equals(*plan->left()->output()[0]) && predicate->right()->fast_equals(*plan->right()->output()[0]),"Root retains full null-safe key pairs and actual scope identities across frames");});
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
