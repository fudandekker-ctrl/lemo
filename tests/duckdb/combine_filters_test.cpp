#include "cspark/catalyst/optimizer/combine_filters.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
namespace c=cspark::catalyst;namespace d=duckdb;
using Ptr=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
void check(bool value,const char *message) {if (!value) throw std::runtime_error(message);}
template<class F>void rejects(F action,const std::string &text) {try {action();}catch (const std::exception &e) {if (std::string(e.what()).find(text)!=std::string::npos) return;throw;}throw std::runtime_error("expected: "+text);}
class Source final : public c::LeafNode {
public:
    explicit Source(Attrs attrs):attrs_(std::move(attrs)) {}
    Attrs output() const override {return attrs_;}
    std::string node_name() const override {return "CombineFiltersSourceFixture";}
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
class Flagged final : public c::UnaryExpression {
public:
    Flagged(Expr child,bool deterministic,bool throwable):UnaryExpression(std::move(child)),deterministic_(deterministic),throwable_(throwable) {}
    bool deterministic() const override {return deterministic_;}
    bool throwable() const override {return throwable_;}
    d::LogicalType data_type() const override {return d::LogicalType::BOOLEAN;}
    std::string node_name() const override {return "FlaggedPredicateFixture";}
    std::string arg_string(size_t) const override {return {};}
    std::string code_arguments() const override {return {};}
    JsonFields json_fields() const override {return {};}
protected:
    bool same_parameters(const c::Expression &e) const override {const auto &f=static_cast<const Flagged &>(e);return deterministic_==f.deterministic_ && throwable_==f.throwable_;}
    size_t parameter_hash() const override {return deterministic_|(throwable_<<1);}
    Expr copy_with_children(Children children) const override {return std::make_shared<Flagged>(children.at(0),deterministic_,throwable_);}
private:const bool deterministic_,throwable_;
};
class Executor final : public c::RuleExecutor<c::LogicalPlan> {
public:explicit Executor(bool enabled=true):enabled_(enabled) {}
protected:
    std::string name() const override {return "CombineFiltersFixture";}
    std::vector<Batch> batches() const override {std::vector<std::shared_ptr<const c::Rule<c::LogicalPlan>>> rules;if (enabled_) rules.push_back(std::make_shared<c::CombineFilters>());return {{"Combine Filters",fixed_point(100),std::move(rules)}};}
private:const bool enabled_;
};
Expr both(Expr left,Expr right) {return std::make_shared<c::And>(left,right);}
std::shared_ptr<const c::Filter> filter(Expr condition,Ptr child,c::AliasProjectionOptions options={}) {return std::make_shared<c::Filter>(std::move(condition),std::move(child),options);}
void rule_contracts() {
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::BOOLEAN),b=std::make_shared<c::AttributeReference>("b",d::LogicalType::BOOLEAN),z=std::make_shared<c::AttributeReference>("z",d::LogicalType::BOOLEAN);
    auto source=std::make_shared<Source>(Attrs{a,b,z});c::CombineFilters rule;
    auto inner=filter(both(a,b),source);auto outer=filter(both(a,z),inner);
    auto result=std::dynamic_pointer_cast<const c::Filter>(Executor().execute(outer));
    check(result && result->child()==source && result->condition()->semantic_equals(*both(both(a,b),z)),"source redundant-conjunct case combines into one Filter");
    check(result->same_output(*outer) && result->missing_input().empty(),"output identity and input scope remain intact");
    check(rule.apply(result)==result && Executor(false).execute(outer)==outer,"idempotence and optional-rule exclusion");
    auto redundant=filter(both(a,b),inner);check(rule.apply(redundant)==inner,"all redundant outer predicates reuse exact inner node");
    auto duplicated=filter(both(z,z),inner);auto once=std::dynamic_pointer_cast<const c::Filter>(rule.apply(duplicated));
    check(c::PredicateHelper::split_conjunctive_predicates(once->condition()).size()==3,"outer candidates deduplicate through ExpressionSet");
    auto inner_duplicates=filter(both(a,a),source);check(rule.apply(filter(a,inner_duplicates))==inner_duplicates,"source does not deduplicate the pre-existing inner condition");
    auto unstable=std::make_shared<Flagged>(b,false,false),throwing=std::make_shared<Flagged>(z,true,true);
    auto volatile_inner=filter(both(unstable,a),source);auto volatile_outer=filter(both(unstable,a),volatile_inner);
    check(rule.apply(volatile_outer)==volatile_outer,"identical nondeterministic inner filters remain separate");
    auto mixed=filter(both(z,both(unstable,throwing)),filter(a,source,c::AliasProjectionOptions{5,true}),c::AliasProjectionOptions{7,true});
    auto mixed_result=std::dynamic_pointer_cast<const c::Filter>(Executor().execute(mixed));auto mixed_inner=std::dynamic_pointer_cast<const c::Filter>(mixed_result->child());
    check(mixed_inner && mixed_inner->child()==source && mixed_inner->condition()->semantic_equals(*both(a,z)),"only safe deterministic candidates move into inner filter");
    auto rest=c::PredicateHelper::split_conjunctive_predicates(mixed_result->condition());
    check(rest.size()==2 && rest[0]==unstable && rest[1]==throwing,"unsafe remainder retains order and stays outside");
    check(mixed_inner->projection_options().candidate_limit==5 && mixed_result->projection_options().candidate_limit==7 && !mixed_inner->projection_options().empty_to_null_ordering_compatible && !mixed_result->projection_options().empty_to_null_ordering_compatible,"reconstruction retains configuration and invalidates relation-specific backend proof");
    auto twice_volatile=filter(both(unstable,unstable),inner);auto unchanged=std::dynamic_pointer_cast<const c::Filter>(Executor().execute(twice_volatile));
    check(c::PredicateHelper::split_conjunctive_predicates(unchanged->condition()).size()==2,"remainder is not a set: nondeterministic duplicate evaluations are retained");
    auto throwing_inner=filter(throwing,source);auto allow_inner=std::dynamic_pointer_cast<const c::Filter>(rule.apply(filter(a,throwing_inner)));
    check(allow_inner && allow_inner->child()==source && allow_inner->condition()->semantic_equals(*both(throwing,a)),"deterministic throwing inner condition is permitted by fixed source guard");
    check(rule.apply(filter(throwing,inner))->children()[0]==inner,"throwing outer condition is not merged");
    auto barrier=std::make_shared<c::LocalLimit>(std::make_shared<c::Literal>(d::Value::INTEGER(2)),inner);
    auto bounded=filter(z,barrier);check(rule.apply(bounded)==bounded,"only adjacent Filter nodes combine, not across Limit");
    auto three=filter(z,filter(b,filter(a,source)));auto fixed=std::dynamic_pointer_cast<const c::Filter>(Executor().execute(three));
    check(fixed && fixed->child()==source && c::PredicateHelper::split_conjunctive_predicates(fixed->condition()).size()==3,"real FixedPoint handles an entire nested chain");
    auto disjunction=std::make_shared<c::Or>(b,z);auto or_result=std::dynamic_pointer_cast<const c::Filter>(rule.apply(filter(disjunction,filter(a,source))));
    check(c::PredicateHelper::split_conjunctive_predicates(or_result->condition()).size()==2,"Or remains one conjunct; rule does not distribute or split it");
    check(!rule.apply_locally(source) && !rule.apply_locally(inner),"public source partial local rule exposes nonmatches");
    c::AnalysisHelperContext::TestingScope testing(true);c::AnalysisHelperContext::mark_in_analyzer([&] {rejects([&] {rule.apply(outer);},"transform method called in Analyzer");});
}
void prepared_filter_entry_contracts() {
    auto a=std::make_shared<c::AttributeReference>("prepared_a",d::LogicalType::BOOLEAN);
    auto b=std::make_shared<c::AttributeReference>("prepared_b",d::LogicalType::BOOLEAN);
    auto source=std::make_shared<Source>(Attrs{a,b});
    // Preserve the old parent-child check before Filter's own condition check.
    rejects([&] { std::make_shared<c::Filter>(Expr{},Ptr{}); },"null Catalyst child");
    rejects([&] { std::make_shared<c::Filter>(Expr{},source); },"null Filter condition");
    c::Origin origin;origin.line=71;origin.object_name=std::u16string(2048,u'P');
    std::shared_ptr<c::Filter> original;
    c::CurrentOrigin::with_origin(origin,[&] {
        original=std::make_shared<c::Filter>(a,source,c::AliasProjectionOptions{9,true});
    });
    check(original->child()==source && original->condition()==a && original->origin().line==71 &&
        original->origin().object_name==origin.object_name && original->projection_options().candidate_limit==9,
        "public Filter constructor retains actual legacy child/predicate identities and prepared Origin");
    auto integer=std::make_shared<c::Literal>(d::Value::INTEGER(1));
    auto described=std::make_shared<c::Filter>(integer,source);
    check(described->condition()==integer,"Filter preparation must not move CheckAnalysis type checks into construction");
    const c::TreeNodeTag<int> tag{"prepared_filter_tag"};original->set_tag_value(tag,8);
    auto cloned=std::dynamic_pointer_cast<const c::Filter>(original->clone());
    check(cloned && cloned.get()!=original.get() && cloned->child()!=source && cloned->condition()==a &&
        cloned->origin().line==71 && cloned->get_tag_value(tag)==8 &&
        cloned->projection_options().candidate_limit==9 && !cloned->projection_options().empty_to_null_ordering_compatible,
        "Filter clone retains tags/Origin and clears only the original child-specific ordering proof");
    check(&original->expressions()!=&cloned->expressions() && &original->schema()!=&cloned->schema(),
        "real Filter clones rebuild independent QueryPlan cache objects");
    auto canonical=original->canonicalized();
    check(canonical!=original && canonical->is_canonicalized_plan() && !original->is_canonicalized_plan() &&
        canonical==original->canonicalized(),"real prepared Filter keeps independent stable canonical publication");
    bool missing_child=false;
    try { original->make_copy({}); } catch (const std::out_of_range &) { missing_child=true; }
    check(missing_child,"Filter copy retains the original at(0) missing-child error boundary");
    auto combined=std::dynamic_pointer_cast<const c::Filter>(c::CombineFilters().apply(filter(b,original)));
    check(combined && combined->child()==source && std::dynamic_pointer_cast<const c::And>(combined->condition()) &&
        c::PredicateHelper::split_conjunctive_predicates(combined->condition()).size()==2,
        "actual CombineFilters constructs the permanent prepared Filter/And chain without a shadow node");
}
void native_selection_and_facts() {
    d::DuckDB database(nullptr);d::Connection connection(database);
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::BOOLEAN),b=std::make_shared<c::AttributeReference>("b",d::LogicalType::BOOLEAN),z=std::make_shared<c::AttributeReference>("z",d::LogicalType::BOOLEAN);
    auto row_id=std::make_shared<c::AttributeReference>("row",d::LogicalType::INTEGER);Attrs attrs{a,b,z,row_id};auto source=std::make_shared<Source>(attrs);
    cspark::CatalystExpressionCompiler compiler(connection,c::AttributeSeq(attrs));
    auto equal_ab=compiler.bind_equality(std::make_shared<c::EqualTo>(a,b));auto equal_ba=compiler.bind_equality(std::make_shared<c::EqualTo>(b,a));
    auto eq_inner=filter(equal_ab,source);check(c::CombineFilters().apply(filter(equal_ba,eq_inner))==eq_inner,"semantic equality removes reversed native equality predicates");
    auto input=d::make_uniq<d::DataChunk>();input->Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::BOOLEAN,d::LogicalType::BOOLEAN,d::LogicalType::BOOLEAN,d::LogicalType::INTEGER});input->SetChildCardinality(27);
    const std::vector<d::Value> values{d::Value::BOOLEAN(true),d::Value::BOOLEAN(false),d::Value(d::LogicalType::BOOLEAN)};
    for (int i=0;i<27;++i) {input->data[0].SetValue(i,values[i/9]);input->data[1].SetValue(i,values[(i/3)%3]);input->data[2].SetValue(i,values[i%3]);input->data[3].SetValue(i,d::Value::INTEGER(i));}
    auto select=[&](const Expr &condition,d::DataChunk &rows) {
        auto native=compiler.compile(condition);auto output=d::make_uniq<d::DataChunk>();
        output->Initialize(d::Allocator::DefaultAllocator(),rows.GetTypes());
        connection.context->RunFunctionInTransaction([&] {d::ExpressionExecutor executor(*connection.context,*native);d::SelectionVector selection(rows.size());auto count=executor.SelectExpression(rows,selection);output->Slice(rows,selection,count);});
        return output;
    };
    const std::vector<std::pair<Expr,Expr>> scenarios{{both(a,b),both(b,z)},{a,std::make_shared<c::Or>(b,z)},{equal_ab,both(equal_ba,z)},{both(a,b),both(a,b)}};
    const std::vector<d::idx_t> expected_counts{1,5,2,3};
    for (size_t scenario=0;scenario<scenarios.size();++scenario) {
        const auto &conditions=scenarios[scenario];
        auto original=filter(conditions.second,filter(conditions.first,source));auto merged=std::dynamic_pointer_cast<const c::Filter>(Executor().execute(original));
        check(merged && merged->child()==source,"native fixture produces one combined filter");
        auto intermediate=select(conditions.first,*input),before=select(conditions.second,*intermediate),after=select(merged->condition(),*input);
        check(before->size()==expected_counts[scenario] && before->size()==after->size(),"native two-step and combined selections agree with known three-valued cardinalities");
        for (d::idx_t i=0;i<before->size();++i) check(d::Value::NotDistinctFrom(before->GetValue(3,i),after->GetValue(3,i)),"native selected row identities/order agree across complete three-valued input matrix");
    }
    auto bad=compiler.bind_cast(std::make_shared<c::Cast>(std::make_shared<c::Literal>(d::Value("bad")),d::LogicalType::BOOLEAN));
    check(bad->deterministic() && bad->throwable(),"native binder supplies exception facts, not a local cast table");
    auto inner=filter(a,source);auto outer=filter(bad,inner);check(c::CombineFilters().apply(outer)==outer,"actual native throwing outer Cast remains in its original Filter");
    auto allowed=std::dynamic_pointer_cast<const c::Filter>(c::CombineFilters().apply(filter(a,filter(bad,source))));
    check(allowed && allowed->child()==source,"actual deterministic native throwing inner is allowed by source mechanism");
}
}
int main() {try {rule_contracts();prepared_filter_entry_contracts();native_selection_and_facts();std::cout<<"CombineFilters source guards and native selections passed\n";return 0;}
catch (const std::exception &e) {std::cerr<<e.what()<<'\n';return 1;}}
