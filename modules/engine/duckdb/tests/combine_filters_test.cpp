#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/combine_filters.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace d=duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Ptr=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
void check(bool value,const char *message) {if (!value) throw std::runtime_error(message);}
template<class F>void rejects(F action,const std::string &text) {try {action();}catch (const std::exception &e) {if (std::string(e.what()).find(text)!=std::string::npos) return;throw;}throw std::runtime_error("expected: "+text);}
class Source final:public c::LeafNode {
    using Stored=c::FieldCodec<Attrs>::Stored;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<Stored> fields;};friend struct c::NodeFactory<Source>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Attrs attrs){return {capture_origin(),prepare_children(access,{}),{c::FieldCodec<Attrs>::store(access,std::move(attrs))}};}
public:
    Source(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    Attrs output()const override{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    std::string node_name()const override{return "CombineFiltersSourceFixture";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *visitor)const override{LeafNode::Trace(visitor);fields_.Trace(visitor);}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    Ptr copy_with_children(Children)const override{return planning_node<Source>(output());}
    bool same_parameters(const c::LogicalPlan &other)const override{const auto ours=output(),theirs=static_cast<const Source &>(other).output();if(ours.size()!=theirs.size())return false;for(size_t i=0;i<ours.size();++i)if(!ours[i]->fast_equals(*theirs[i]))return false;return true;}
    size_t parameter_hash()const override{return output().size();}
private:c::PlanningFields<Stored> fields_;
};
class Flagged final:public c::UnaryExpression {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<bool,bool> fields;};friend struct c::NodeFactory<Flagged>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Expr child,bool deterministic,bool throwable){return {capture_origin(),prepare_children(access,{child}),{deterministic,throwable}};}
public:
    Flagged(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    bool deterministic()const override{return fields_.get<0>();}bool throwable()const override{return fields_.get<1>();}
    d::LogicalType data_type()const override{return d::LogicalType::BOOLEAN;}
    std::string node_name()const override{return "FlaggedPredicateFixture";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *visitor)const override{UnaryExpression::Trace(visitor);fields_.Trace(visitor);}
protected:
    bool same_parameters(const c::Expression &other)const override{const auto &value=static_cast<const Flagged &>(other);return deterministic()==value.deterministic()&&throwable()==value.throwable();}
    size_t parameter_hash()const override{return deterministic()|(throwable()<<1);}
    Expr copy_with_children(Children children)const override{return planning_node<Flagged>(children.at(0),deterministic(),throwable());}
private:c::PlanningFields<bool,bool> fields_;
};
class Executor final:public c::RuleExecutor<c::LogicalPlan> {
    struct GCArgs{std::tuple<bool> fields;};friend struct c::NodeFactory<Executor>;
    static GCArgs prepare(c::PlanningOwnerAccess &,bool enabled=true){return {{enabled}};}
public:
    Executor(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name()const override{return "CombineFiltersFixture";}
    std::vector<Batch> batches()const override{std::vector<Batch::RulePtr> rules;if(fields_.get<0>())rules.push_back(planning_node<c::CombineFilters>());return {{"Combine Filters",fixed_point(100),std::move(rules)}};}
private:c::PlanningFields<bool> fields_;
};
Expr both(Expr left,Expr right) {return planning_node<c::And>(left,right);}
c::PlanningBorrow<const c::Filter> filter(Expr condition,Ptr child,c::AliasProjectionOptions options={}) {return planning_node<c::Filter>(std::move(condition),std::move(child),options);}
void rule_contracts() {
    auto a=planning_node<c::AttributeReference>("a",d::LogicalType::BOOLEAN),b=planning_node<c::AttributeReference>("b",d::LogicalType::BOOLEAN),z=planning_node<c::AttributeReference>("z",d::LogicalType::BOOLEAN);
    auto source=planning_node<Source>(Attrs{a,b,z});auto rule=planning_node<c::CombineFilters>();
    auto inner=filter(both(a,b),source);auto outer=filter(both(a,z),inner);
    auto result=planning_cast<const c::Filter>(planning_node<Executor>()->execute(outer));
    check(result && result->child()==source && result->condition()->semantic_equals(*both(both(a,b),z)),"source redundant-conjunct case combines into one Filter");
    check(result->same_output(*outer) && result->missing_input().empty(),"output identity and input scope remain intact");
    check(rule->apply(result)==result && planning_node<Executor>(false)->execute(outer)==outer,"idempotence and optional-rule exclusion");
    auto redundant=filter(both(a,b),inner);check(rule->apply(redundant)==inner,"all redundant outer predicates reuse exact inner node");
    auto duplicated=filter(both(z,z),inner);auto once=planning_cast<const c::Filter>(rule->apply(duplicated));
    check(c::PredicateHelper::split_conjunctive_predicates(once->condition()).size()==3,"outer candidates deduplicate through ExpressionSet");
    auto inner_duplicates=filter(both(a,a),source);check(rule->apply(filter(a,inner_duplicates))==inner_duplicates,"source does not deduplicate the pre-existing inner condition");
    auto unstable=planning_node<Flagged>(b,false,false),throwing=planning_node<Flagged>(z,true,true);
    auto volatile_inner=filter(both(unstable,a),source);auto volatile_outer=filter(both(unstable,a),volatile_inner);
    check(rule->apply(volatile_outer)==volatile_outer,"identical nondeterministic inner filters remain separate");
    auto mixed=filter(both(z,both(unstable,throwing)),filter(a,source,c::AliasProjectionOptions{5,true}),c::AliasProjectionOptions{7,true});
    auto mixed_result=planning_cast<const c::Filter>(planning_node<Executor>()->execute(mixed));auto mixed_inner=planning_cast<const c::Filter>(mixed_result->child());
    check(mixed_inner && mixed_inner->child()==source && mixed_inner->condition()->semantic_equals(*both(a,z)),"only safe deterministic candidates move into inner filter");
    auto rest=c::PredicateHelper::split_conjunctive_predicates(mixed_result->condition());
    check(rest.size()==2 && rest[0]==unstable && rest[1]==throwing,"unsafe remainder retains order and stays outside");
    check(mixed_inner->projection_options().candidate_limit==5 && mixed_result->projection_options().candidate_limit==7 && !mixed_inner->projection_options().empty_to_null_ordering_compatible && !mixed_result->projection_options().empty_to_null_ordering_compatible,"reconstruction retains configuration and invalidates relation-specific backend proof");
    auto twice_volatile=filter(both(unstable,unstable),inner);auto unchanged=planning_cast<const c::Filter>(planning_node<Executor>()->execute(twice_volatile));
    check(c::PredicateHelper::split_conjunctive_predicates(unchanged->condition()).size()==2,"remainder is not a set: nondeterministic duplicate evaluations are retained");
    auto throwing_inner=filter(throwing,source);auto allow_inner=planning_cast<const c::Filter>(rule->apply(filter(a,throwing_inner)));
    check(allow_inner && allow_inner->child()==source && allow_inner->condition()->semantic_equals(*both(throwing,a)),"deterministic throwing inner condition is permitted by fixed source guard");
    check(rule->apply(filter(throwing,inner))->children()[0]==inner,"throwing outer condition is not merged");
    auto barrier=planning_node<c::LocalLimit>(planning_node<c::Literal>(d::Value::INTEGER(2)),inner);
    auto bounded=filter(z,barrier);check(rule->apply(bounded)==bounded,"only adjacent Filter nodes combine, not across Limit");
    auto three=filter(z,filter(b,filter(a,source)));auto fixed=planning_cast<const c::Filter>(planning_node<Executor>()->execute(three));
    check(fixed && fixed->child()==source && c::PredicateHelper::split_conjunctive_predicates(fixed->condition()).size()==3,"real FixedPoint handles an entire nested chain");
    auto disjunction=planning_node<c::Or>(b,z);auto or_result=planning_cast<const c::Filter>(rule->apply(filter(disjunction,filter(a,source))));
    check(c::PredicateHelper::split_conjunctive_predicates(or_result->condition()).size()==2,"Or remains one conjunct; rule does not distribute or split it");
    check(!rule->apply_locally(source) && !rule->apply_locally(inner),"public source partial local rule exposes nonmatches");
    c::AnalysisHelperContext::TestingScope testing(true);c::AnalysisHelperContext::mark_in_analyzer([&] {rejects([&] {rule->apply(outer);},"transform method called in Analyzer");});
}
void prepared_filter_entry_contracts() {
    auto a=planning_node<c::AttributeReference>("prepared_a",d::LogicalType::BOOLEAN);
    auto b=planning_node<c::AttributeReference>("prepared_b",d::LogicalType::BOOLEAN);
    auto source=planning_node<Source>(Attrs{a,b});
    // Preserve the old parent-child check before Filter's own condition check.
    rejects([&] { planning_node<c::Filter>(Expr{},Ptr{}); },"null Catalyst child");
    rejects([&] { planning_node<c::Filter>(Expr{},source); },"null Filter condition");
    c::Origin origin;origin.line=71;origin.object_name=std::u16string(2048,u'P');
    c::PlanningBorrow<const c::Filter> original;
    c::CurrentOrigin::with_origin(origin,[&] {
        original=planning_node<c::Filter>(a,source,c::AliasProjectionOptions{9,true});
    });
    check(original->child()==source && original->condition()==a && original->origin().line==71 &&
        original->origin().object_name==origin.object_name && original->projection_options().candidate_limit==9,
        "public Filter constructor retains actual legacy child/predicate identities and prepared Origin");
    auto integer=planning_node<c::Literal>(d::Value::INTEGER(1));
    auto described=planning_node<c::Filter>(integer,source);
    check(described->condition()==integer,"Filter preparation must not move CheckAnalysis type checks into construction");
    const c::TreeNodeTag<int> tag{"prepared_filter_tag"};original->set_tag_value(tag,8);
    auto cloned=planning_cast<const c::Filter>(original->clone());
    check(cloned && cloned!=original && cloned->child()!=source && cloned->condition()==a &&
        cloned->origin().line==71 && cloned->get_tag_value(tag)==8 &&
        cloned->projection_options().candidate_limit==9 && !cloned->projection_options().empty_to_null_ordering_compatible,
        "Filter clone retains tags/Origin and clears only the original child-specific ordering proof");
    const auto original_expressions=original->expressions();
    const auto cloned_expressions=cloned->expressions();
    const auto changed=cloned->map_expressions([&](const Expr &){return b;});
    check(original_expressions.front()==a && cloned_expressions.front()==a &&
        changed->expressions().front()==b && original->expressions().front()==a &&
        cloned->expressions().front()==a && &original->schema()!=&cloned->schema(),
        "real Filter clones rebuild independent QueryPlan cache objects");
    auto canonical=original->canonicalized();
    check(canonical!=original && canonical->is_canonicalized_plan() && !original->is_canonicalized_plan() &&
        canonical==original->canonicalized(),"real prepared Filter keeps independent stable canonical publication");
    bool missing_child=false;
    try { original->make_copy({}); } catch (const std::out_of_range &) { missing_child=true; }
    check(missing_child,"Filter copy retains the original at(0) missing-child error boundary");
    auto combined=planning_cast<const c::Filter>(planning_node<c::CombineFilters>()->apply(filter(b,original)));
    check(combined && combined->child()==source && planning_cast<const c::And>(combined->condition()) &&
        c::PredicateHelper::split_conjunctive_predicates(combined->condition()).size()==2,
        "actual CombineFilters constructs the permanent prepared Filter/And chain without a shadow node");
}
void native_selection_and_facts() {
    d::DuckDB database(nullptr);d::Connection connection(database);
    auto a=planning_node<c::AttributeReference>("a",d::LogicalType::BOOLEAN),b=planning_node<c::AttributeReference>("b",d::LogicalType::BOOLEAN),z=planning_node<c::AttributeReference>("z",d::LogicalType::BOOLEAN);
    auto row_id=planning_node<c::AttributeReference>("row",d::LogicalType::INTEGER);Attrs attrs{a,b,z,row_id};auto source=planning_node<Source>(attrs);
    lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq(attrs));
    auto equal_ab=compiler.bind_equality(planning_node<c::EqualTo>(a,b));auto equal_ba=compiler.bind_equality(planning_node<c::EqualTo>(b,a));
    auto eq_inner=filter(equal_ab,source);check(planning_node<c::CombineFilters>()->apply(filter(equal_ba,eq_inner))==eq_inner,"semantic equality removes reversed native equality predicates");
    auto input=d::make_uniq<d::DataChunk>();input->Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::BOOLEAN,d::LogicalType::BOOLEAN,d::LogicalType::BOOLEAN,d::LogicalType::INTEGER});input->SetChildCardinality(27);
    const std::vector<d::Value> values{d::Value::BOOLEAN(true),d::Value::BOOLEAN(false),d::Value(d::LogicalType::BOOLEAN)};
    for (int i=0;i<27;++i) {input->data[0].SetValue(i,values[i/9]);input->data[1].SetValue(i,values[(i/3)%3]);input->data[2].SetValue(i,values[i%3]);input->data[3].SetValue(i,d::Value::INTEGER(i));}
    auto select=[&](const Expr &condition,d::DataChunk &rows) {
        auto native=compiler.compile(condition);auto output=d::make_uniq<d::DataChunk>();
        output->Initialize(d::Allocator::DefaultAllocator(),rows.GetTypes());
        connection.context->RunFunctionInTransaction([&] {d::ExpressionExecutor executor(*connection.context,*native);d::SelectionVector selection(rows.size());auto count=executor.SelectExpression(rows,selection);output->Slice(rows,selection,count);});
        return output;
    };
    const std::vector<std::pair<Expr,Expr>> scenarios{{both(a,b),both(b,z)},{a,planning_node<c::Or>(b,z)},{equal_ab,both(equal_ba,z)},{both(a,b),both(a,b)}};
    const std::vector<d::idx_t> expected_counts{1,5,2,3};
    const std::vector<std::vector<int32_t>> expected_ids{{0},{0,1,2,3,6},{0,12},{0,1,2}};
    for (size_t scenario=0;scenario<scenarios.size();++scenario) {
        const auto &conditions=scenarios[scenario];
        auto original=filter(conditions.second,filter(conditions.first,source));auto merged=planning_cast<const c::Filter>(planning_node<Executor>()->execute(original));
        check(merged && merged->child()==source,"native fixture produces one combined filter");
        auto intermediate=select(conditions.first,*input),before=select(conditions.second,*intermediate),after=select(merged->condition(),*input);
        check(before->size()==expected_counts[scenario] && before->size()==after->size(),"native two-step and combined selections agree with known three-valued cardinalities");
        for (d::idx_t i=0;i<before->size();++i)
            check(before->GetValue(3,i)==d::Value::INTEGER(expected_ids[scenario][i]) &&
                  after->GetValue(3,i)==d::Value::INTEGER(expected_ids[scenario][i]),
                  "native selected row identities/order differ from fixed three-valued truth table");
    }
    auto bad=compiler.bind_cast(planning_node<c::Cast>(planning_node<c::Literal>(d::Value("bad")),d::LogicalType::BOOLEAN));
    check(bad->deterministic() && bad->throwable(),"native binder supplies exception facts, not a local cast table");
    auto inner=filter(a,source);auto outer=filter(bad,inner);check(planning_node<c::CombineFilters>()->apply(outer)==outer,"actual native throwing outer Cast remains in its original Filter");
    auto allowed=planning_cast<const c::Filter>(planning_node<c::CombineFilters>()->apply(filter(a,filter(bad,source))));
    check(allowed && allowed->child()==source,"actual deterministic native throwing inner is allowed by source mechanism");
}
}

TEST(CatalystCombineFilters, RuleContracts) {
    lemo::test::physical::owner_run([] {
        rule_contracts();
    });
}

TEST(CatalystCombineFilters, PreparedFilterEntryContracts) {
    lemo::test::physical::owner_run([] {
        prepared_filter_entry_contracts();
    });
}

TEST(CatalystCombineFilters, NativeSelectionAndFacts) {
    lemo::test::physical::owner_run([] {
        native_selection_and_facts();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
