#include "cspark/catalyst/optimizer/remove_noop_union.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include <iostream>
namespace {
namespace c=cspark::catalyst;namespace d=duckdb;
using Ptr=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
void check(bool value,const char *message) {if (!value) throw std::runtime_error(message);}
template<class F>void rejects(F action,const std::string &text) {try {action();}catch (const std::exception &e) {if (std::string(e.what()).find(text)!=std::string::npos) return;throw;}throw std::runtime_error("expected: "+text);}
class Source final : public c::LeafNode {
public:
    Source(Attrs attrs,int identity=0):attrs_(std::move(attrs)),identity_(identity) {}
    Attrs output() const override {return attrs_;}
    Attrs metadata_output() const override {return attrs_;}
    std::optional<int64_t> max_rows() const override {return 42;}
    std::optional<int64_t> max_rows_per_partition() const override {return 5;}
    c::Statistics compute_stats(const c::StatisticsOptions &) const override {return c::Statistics(100,7,{},true);}
    std::string node_name() const override {return "NoopUnionSourceFixture";}
    std::string arg_string(size_t) const override {return std::to_string(identity_);}
    std::string code_arguments() const override {return arg_string(0);}
    JsonFields json_fields() const override {return {{"identity",std::to_string(identity_)}};}
protected:
    Expressions expression_arguments() const override {return {};}
    Ptr copy_with_expressions(Expressions) const override {return copy_with_children({});}
    Ptr copy_with_children(Children) const override {return std::make_shared<Source>(attrs_,identity_);}
    bool same_parameters(const c::LogicalPlan &p) const override {
        const auto &s=static_cast<const Source &>(p);if (identity_!=s.identity_ || attrs_.size()!=s.attrs_.size()) return false;
        for (size_t i=0;i<attrs_.size();++i) if (!attrs_[i]->fast_equals(*s.attrs_[i])) return false;return true;
    }
    // Deliberately collide so the rule must compare canonical plans, not hashes.
    size_t parameter_hash() const override {return 0;}
private:const Attrs attrs_;const int identity_;
};
class Executor final : public c::RuleExecutor<c::LogicalPlan> {
public:explicit Executor(bool enabled=true):enabled_(enabled) {}
protected:
    std::string name() const override {return "RemoveNoopUnionFixture";}
    std::vector<Batch> batches() const override {
        std::vector<std::shared_ptr<const c::Rule<c::LogicalPlan>>> rules;
        if (enabled_) rules.push_back(std::make_shared<c::RemoveNoopUnion>());
        return {{"RemoveNoopUnion",once,std::move(rules)}};
    }
private:const bool enabled_;
};
void deduplicate_contracts() {
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::INTEGER),b=std::make_shared<c::AttributeReference>("b",d::LogicalType::INTEGER);
    auto source=std::make_shared<Source>(Attrs{a,b});auto node=std::make_shared<c::Deduplicate>(Attrs{a},source);
    check(node->output()[1]==b && node->metadata_output()[0]==a && node->max_rows()==42 && node->max_rows_per_partition()==42,"source output/metadata and total-row default per-partition bound");
    check(node->keys()==Attrs{a} && node->expressions().size()==1 && node->references()==c::AttributeSet(a),"keys are ordinary Attribute expression fields and references");
    check(node->resolved() && node->output_ordering().empty() && node->has_own_pattern(c::TreePattern::DISTINCT_LIKE),"source resolution, pattern and absent ordering guarantee");
    check(node->distinct_keys({}).empty(),"source visitor default does not claim Deduplicate keys are already unique");
    check(node->stats({})==c::Statistics(100) && std::make_shared<c::Deduplicate>(Attrs{a},source)->stats({true})==c::Statistics(100,7),"source generic statistics dispatch, not Distinct/Aggregate special estimation");
    auto filtered=std::make_shared<c::Filter>(std::make_shared<c::IsNotNull>(b),source);
    check(std::make_shared<c::Deduplicate>(Attrs{a},filtered)->constraints({}).contains(std::make_shared<c::IsNotNull>(b)),"Unary constraints preserve predicates on non-key output columns");
    check(node->clone()->fast_equals(*node) && node->clone()->hash_code()==node->hash_code(),"key fields survive clone/hash");
    auto all=std::make_shared<c::Deduplicate>(Attrs{a,b},source),reversed=std::make_shared<c::Deduplicate>(Attrs{b,a},source);
    check(!all->fast_equals(*reversed) && !all->fast_equals(*node),"ordered key sequence belongs to node identity");
    auto empty=std::make_shared<c::Deduplicate>(Attrs{},source);check(empty->resolved() && empty->references().empty() && empty->output().size()==2,"empty keys preserve full source output and remain a descriptor");
    auto changed=std::dynamic_pointer_cast<const c::Deduplicate>(node->map_expressions([&](const Expr &e)->Expr {return e->fast_equals(*a)?b:e;}));
    check(changed && changed->keys()==Attrs{b} && changed->child()==source,"ordinary expression rewrite retains Attribute family");
    rejects([&] {node->map_expressions([](const Expr &)->Expr {return std::make_shared<c::Literal>(d::Value::INTEGER(1));});},"keys require Attribute");
    auto foreign=std::make_shared<c::AttributeReference>("foreign",d::LogicalType::INTEGER);
    auto invalid=std::make_shared<c::Deduplicate>(Attrs{foreign},source);
    check(invalid->resolved() && invalid->missing_input().contains(*foreign),"missing key scope remains an integrity/CheckAnalysis responsibility");
    rejects([&] {std::make_shared<c::Deduplicate>(Attrs{c::AttributePtr{}},source);},"key is missing");
}
void source_rule_cases() {
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::INTEGER),b=std::make_shared<c::AttributeReference>("b",d::LogicalType::INTEGER);
    auto first=std::make_shared<Source>(Attrs{a,b}),second=std::make_shared<Source>(Attrs{a,b},1),third=std::make_shared<Source>(Attrs{a,b},2);
    check(first->hash_code()==second->hash_code() && !first->fast_equals(*second),"canonical-key collision fixture");
    auto u=std::make_shared<c::Union>(first,first);auto distinct=std::make_shared<c::Distinct>(u);
    Executor executor;c::RemoveNoopUnion rule;
    auto optimized=std::dynamic_pointer_cast<const c::Distinct>(executor.execute(distinct));
    check(optimized && optimized->child()==first,"SPARK-34474: duplicate Union collapses under Distinct");
    for (Attrs keys:{Attrs{a,b},Attrs{a},Attrs{}}) {
        auto dedup=std::make_shared<c::Deduplicate>(keys,u);auto result=std::dynamic_pointer_cast<const c::Deduplicate>(executor.execute(dedup));
        check(result && result->keys()==keys && result->child()==first,"batch Deduplicate keeps original full/subset/empty keys while replacing child");
    }
    auto many=std::make_shared<c::Union>(c::LogicalPlan::Children{first,first,second,first,third,second},false,false,c::SetOperationOptions{false});
    auto many_result=std::dynamic_pointer_cast<const c::Distinct>(executor.execute(std::make_shared<c::Distinct>(many)));
    auto remaining=std::dynamic_pointer_cast<const c::Union>(many_result->child());
    check(remaining && remaining->children()==c::LogicalPlan::Children({first,second,third}) && !remaining->options().lazy_output,"SPARK-34548: preserve first representatives/order, compare collisions, retain Union configuration");
    check(rule.apply(many)==many && Executor(false).execute(distinct)==distinct,"ordinary UNION ALL and excluded optional rule preserve multiplicities");
    check(rule.apply(many_result)==many_result,"idempotent source rule");
    auto first_alias=std::make_shared<c::Alias>(a,"renamed",c::ExprId::new_expr_id(),std::vector<std::string>{"q"},c::MetadataBuilder().put("tag",std::string("first")).build());
    auto first_project=std::make_shared<c::Project>(c::Project::ProjectList{first_alias,b},first);
    auto alias_only_union=std::make_shared<c::Union>(first_project,first);
    auto alias_result=std::dynamic_pointer_cast<const c::Distinct>(executor.execute(std::make_shared<c::Distinct>(alias_only_union)));
    check(alias_result->child()==first_project && alias_result->output()[0]->expr_id()==first_alias->expr_id(),"strip aliases for canonical key only; retain first original projection including identity and metadata");
    auto keyed=std::make_shared<c::Deduplicate>(Attrs{first_project->output()[0]},alias_only_union);
    auto keyed_result=std::dynamic_pointer_cast<const c::Deduplicate>(executor.execute(keyed));
    check(keyed_result->child()==first_project && keyed_result->missing_input().empty(),"retained representative preserves Deduplicate key scope");
    auto swapped=std::make_shared<c::Project>(c::Project::ProjectList{b,a},first);
    auto reorder=std::make_shared<c::Distinct>(std::make_shared<c::Union>(first,swapped));
    check(rule.apply(reorder)==reorder,"SPARK-34474: column reorder is a necessary projection");
    auto computed1=std::make_shared<c::Project>(c::Project::ProjectList{a,b,std::make_shared<c::Alias>(std::make_shared<c::Literal>(d::Value::INTEGER(1)),"expr")},first);
    auto computed2=std::make_shared<c::Project>(c::Project::ProjectList{a,b,std::make_shared<c::Alias>(std::make_shared<c::Literal>(d::Value::INTEGER(2)),"expr")},first);
    auto computations=std::make_shared<c::Distinct>(std::make_shared<c::Union>(computed1,computed2));
    check(rule.apply(computations)==computations,"SPARK-34474: distinct computed projections are not stripped");
    auto dropped=std::make_shared<c::Project>(c::Project::ProjectList{a},first);
    auto dropped_other=std::make_shared<c::Project>(c::Project::ProjectList{b},first);
    auto pruned=std::make_shared<c::Distinct>(std::make_shared<c::Union>(dropped,dropped_other));
    check(rule.apply(pruned)==pruned,"dropping different columns does not create equivalent canonical keys");
    auto inner=std::make_shared<c::Distinct>(std::make_shared<c::Union>(first,first));
    auto outer=std::make_shared<c::Distinct>(std::make_shared<c::Union>(inner,inner));
    auto nested=rule.apply(outer);check(!nested->exists([](const Ptr &p) {return dynamic_cast<const c::Union *>(p.get())!=nullptr;}),"bottom-up traversal simplifies nested distinct Union subtrees");
    auto empty=std::make_shared<c::Distinct>(std::make_shared<c::Union>(c::LogicalPlan::Children{}));check(rule.apply(empty)==empty,"empty Union descriptor has no representative to access");
    auto single=std::make_shared<c::Distinct>(std::make_shared<c::Union>(c::LogicalPlan::Children{first}));check(std::dynamic_pointer_cast<const c::Distinct>(rule.apply(single))->child()==first,"single-branch Union is eliminated under its existing distinct wrapper");
    c::AnalysisHelperContext::TestingScope testing(true);c::AnalysisHelperContext::mark_in_analyzer([&] {rejects([&] {rule.apply(distinct);},"transform method called in Analyzer");});
}
}
int main() {try {deduplicate_contracts();source_rule_cases();std::cout<<"Deduplicate descriptors and batch RemoveNoopUnion passed\n";return 0;}
catch (const std::exception &e) {std::cerr<<e.what()<<'\n';return 1;}}
