#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/optimizer/collapse_repartition.hpp"
#include "cspark/catalyst/optimizer/optimize_repartition.hpp"
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include <iostream>
namespace {
namespace c=cspark::catalyst;namespace d=duckdb;using Ptr=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
void check(bool v,const char *s) {if (!v) throw std::runtime_error(s);}
template<class F>void rejects(F f,const std::string &s) {try {f();}catch (const std::exception &e) {if (std::string(e.what()).find(s)!=std::string::npos) return;throw;}throw std::runtime_error("expected: "+s);}
class Source final : public c::LeafNode {
public:
    explicit Source(Attrs attrs):attrs_(std::move(attrs)) {}
    Attrs output() const override {return attrs_;}
    Attrs metadata_output() const override {return attrs_;}
    std::optional<int64_t> max_rows() const override {return 31;}
    std::optional<int64_t> max_rows_per_partition() const override {return 6;}
    c::Statistics compute_stats(const c::StatisticsOptions &) const override {c::ColumnStat column;column.null_count=c::BigInt(2);return c::Statistics(200,17,c::AttributeMap<c::ColumnStat>({{attrs_[0],column}}),true);}
    std::string node_name() const override {return "RepartitionSourceFixture";}
    std::string arg_string(size_t) const override {return {};}
    std::string code_arguments() const override {return {};}
    JsonFields json_fields() const override {return {};}
protected:
    Expressions expression_arguments() const override {return {};}
    Ptr copy_with_expressions(Expressions) const override {return copy_with_children({});}
    Ptr copy_with_children(Children) const override {return std::make_shared<Source>(attrs_);}
    bool same_parameters(const c::LogicalPlan &other) const override {const auto &s=static_cast<const Source &>(other);if (attrs_.size()!=s.attrs_.size()) return false;for (size_t i=0;i<attrs_.size();++i) if (!attrs_[i]->fast_equals(*s.attrs_[i])) return false;return true;}
    size_t parameter_hash() const override {return attrs_.size();}
private:const Attrs attrs_;
};
class Executor final : public c::RuleExecutor<c::LogicalPlan> {
public:explicit Executor(bool enabled=true):enabled_(enabled) {}
protected:
    std::string name() const override {return "CollapseRepartitionFixture";}
    std::vector<Batch> batches() const override {std::vector<std::shared_ptr<const c::Rule<c::LogicalPlan>>> rules;if (enabled_) rules.push_back(std::make_shared<c::CollapseRepartition>());return {{"CollapseRepartition",fixed_point(10),std::move(rules)}};}
private:const bool enabled_;
};
auto asc(Expr e) {return std::make_shared<c::SortOrder>(std::move(e),c::SortDirection::ascending());}
void descriptors() {
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::INTEGER),b=std::make_shared<c::AttributeReference>("b",d::LogicalType::INTEGER);
    auto source=std::make_shared<Source>(Attrs{a,b});auto coalesce=std::make_shared<c::Repartition>(1,false,source),shuffle=std::make_shared<c::Repartition>(8,true,source);
    check(!coalesce->shuffle() && shuffle->shuffle() && shuffle->num_partitions()==8,"explicit shuffle/coalesce fields");
    check(dynamic_cast<const c::RoundRobinPartitioning *>(shuffle->partitioning().get()) && dynamic_cast<const c::SinglePartition *>(c::Repartition(1,true,source).partitioning().get()),"shuffle Repartition selects RoundRobin except explicit one");
    rejects([&] {coalesce->partitioning();},"only be used in shuffle");rejects([&] {c::Repartition(0,true,source);},"positive");
    auto default_hash=std::make_shared<c::RepartitionByExpression>(c::Expression::Children{a},source,std::nullopt);
    check(default_hash->num_partitions()==200 && default_hash->shuffle() && dynamic_cast<const c::HashPartitioning *>(default_hash->partitioning().get()),"source default shuffle count and hash selection");
    c::PartitionExpressionOptions options{37};auto configured=std::make_shared<c::RepartitionByExpression>(c::Expression::Children{a},source,std::nullopt,4096,options);options.num_shuffle_partitions=99;
    check(configured->num_partitions()==37 && configured->opt_advisory_partition_size()==4096 && !configured->opt_num_partitions(),"query effective-count snapshot and advisory are independent from explicit partition count");
    auto copied=std::dynamic_pointer_cast<const c::RepartitionByExpression>(configured->clone());
    check(copied && copied->num_partitions()==37 && copied->partition_expression_options().num_shuffle_partitions==37 && copied->fast_equals(*configured) && copied->hash_code()==configured->hash_code(),"clone retains config, optional fields and structural identity");
    c::RepartitionByExpression empty({},source,8);check(dynamic_cast<const c::RoundRobinPartitioning *>(empty.partitioning().get()),"no partition expressions means RoundRobin");
    auto order=asc(a);c::RepartitionByExpression range({order},source,8);check(dynamic_cast<const c::RangePartitioning *>(range.partitioning().get()),"all actual SortOrder expressions select Range");
    rejects([&] {c::RepartitionByExpression mixed({order,b},source,8);},"all SortOrder");
    check(dynamic_cast<const c::SinglePartition *>(c::RepartitionByExpression({order,b},source,1).partitioning().get()),"source one-partition branch bypasses expression-kind selection, not an error fallback");
    check(dynamic_cast<const c::SinglePartition *>(c::RepartitionByExpression({},source,std::nullopt,std::nullopt,{1}).partitioning().get()),"configured effective count one follows the explicit source branch");
    rejects([&] {c::RepartitionByExpression bad({a},source,4,4096);},"mutually exclusive");
    rejects([&] {c::RepartitionByExpression bad({a},source,std::nullopt,std::nullopt,{0});},"positive");
    check(c::RepartitionByExpression({a},source,7,std::nullopt,{0}).num_partitions()==7,"explicit count overrides unused default count");
    c::RebalancePartitions rebalance_hash({a},source,1),rebalance_range({order},source,1),rebalance_round({},source,1);
    check(dynamic_cast<const c::HashPartitioning *>(rebalance_hash.partitioning().get()) && dynamic_cast<const c::RangePartitioning *>(rebalance_range.partitioning().get()) && dynamic_cast<const c::RoundRobinPartitioning *>(rebalance_round.partitioning().get()),"Rebalance count one retains Hash/Range/RoundRobin kind, unlike RepartitionByExpression");
    check(!dynamic_cast<const c::RepartitionOperation *>(&rebalance_hash) && rebalance_hash.has_own_pattern(c::TreePattern::REBALANCE_PARTITIONS) && shuffle->has_own_pattern(c::TreePattern::REPARTITION_OPERATION),"source family and distinct pattern identities");
    rejects([&] {c::RebalancePartitions mixed({order,b},source,1);},"all SortOrder");
    rejects([&] {c::RebalancePartitions both({a},source,1,32);},"mutually exclusive");
    c::RebalancePartitions advisory({a},source,std::nullopt,-1,{11});check(advisory.num_partitions()==11 && advisory.opt_advisory_partition_size()==-1,"node preserves advisory field; hint/input validation is separate");
    auto rebalance=std::make_shared<c::RebalancePartitions>(c::Expression::Children{a},source,std::nullopt,512,c::PartitionExpressionOptions{23});
    auto rewritten=std::dynamic_pointer_cast<const c::RebalancePartitions>(rebalance->map_expressions([&](const Expr &e)->Expr {return e->fast_equals(*a)?b:e;}));
    check(rewritten && rewritten->partition_expressions()==c::Expression::Children{b} && rewritten->num_partitions()==23 && rewritten->opt_advisory_partition_size()==512,"expression rewrite rebuilds partitioning and retains query/optional fields");
    check(std::dynamic_pointer_cast<const c::HashPartitioning>(rewritten->partitioning())->expressions()==c::Expression::Children{b},"partitioning val reflects new expressions");
    auto distinct=std::make_shared<c::Distinct>(source);auto filter=std::make_shared<c::Filter>(std::make_shared<c::IsNotNull>(b),source);
    const std::vector<Ptr> plans{shuffle,default_hash,rebalance};
    for (const auto &plan:plans) {
        check(plan->output()[0]==a && plan->metadata_output()[1]==b && plan->max_rows()==31 && plan->max_rows_per_partition()==31 && plan->output_ordering().empty(),"outputs/metadata/maxRows preserved; source default per-partition bound and no ordering guarantee");
        check(plan->stats({})==source->stats({}),"all visitor fields including rows/columns/runtime are forwarded");
        auto fresh=plan->clone();check(fresh->stats({true})==source->stats({true}),"CBO fallback preserves full child statistics");
        auto keyed=plan->with_new_children({distinct});check(keyed->distinct_keys({})==distinct->distinct_keys({}),"DistinctKeyVisitor propagates child keys through each repartition case");
        auto constrained=plan->with_new_children({filter});check(constrained->constraints({}).contains(std::make_shared<c::IsNotNull>(b)),"Unary constraints pass through repartition");
    }
    check(default_hash->references()==c::AttributeSet(a) && default_hash->missing_input().empty(),"partition expressions are regular scoped query expressions");
}
void collapse_rule() {
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::INTEGER),b=std::make_shared<c::AttributeReference>("b",d::LogicalType::INTEGER);
    auto source=std::make_shared<Source>(Attrs{a,b});Executor executor;c::CollapseRepartition rule;
    for (bool upper_shuffle:{false,true}) for (bool lower_shuffle:{false,true}) for (int lower_count:{10,30}) {
        auto child=std::make_shared<c::Repartition>(lower_count,lower_shuffle,source);auto top=std::make_shared<c::Repartition>(20,upper_shuffle,child);auto result=executor.execute(top);
        if (!upper_shuffle && lower_shuffle) check(result==(lower_count<=20?Ptr(child):Ptr(top)),"coalesce cannot increase a shuffled partition count; lower requested count preserves the original pair");
        else {auto repart=std::dynamic_pointer_cast<const c::Repartition>(result);check(repart && repart->num_partitions()==20 && repart->shuffle()==upper_shuffle && repart->child()==source,"all other adjacent Repartition cases preserve upper intent");}
    }
    for (int count:{10,30}) for (bool shuffle:{false,true}) {
        auto inner=std::make_shared<c::Repartition>(count,shuffle,source);
        auto distribute=std::make_shared<c::RepartitionByExpression>(c::Expression::Children{a},inner,20);
        auto result=std::dynamic_pointer_cast<const c::RepartitionByExpression>(executor.execute(distribute));check(result && result->child()==source && result->num_partitions()==20,"distribute above repartition/coalesce removes overwritten child");
        auto hash_inner=std::make_shared<c::RepartitionByExpression>(c::Expression::Children{b},source,count);
        auto repart_top=std::make_shared<c::Repartition>(20,shuffle,hash_inner);auto result_top=executor.execute(repart_top);
        if (!shuffle) check(result_top==(count<=20?Ptr(hash_inner):Ptr(repart_top)),"coalesce above distribute keeps source count boundary");
        else check(std::dynamic_pointer_cast<const c::Repartition>(result_top)->child()==source,"repartition above distribute removes child operation");
    }
    auto inner_hash=std::make_shared<c::RepartitionByExpression>(c::Expression::Children{b},source,10);
    auto outer_hash=std::make_shared<c::RepartitionByExpression>(c::Expression::Children{a},inner_hash,std::nullopt,4096,c::PartitionExpressionOptions{29});
    auto collapsed=std::dynamic_pointer_cast<const c::RepartitionByExpression>(executor.execute(outer_hash));check(collapsed && collapsed->child()==source && collapsed->partition_expressions()==c::Expression::Children{a} && collapsed->opt_advisory_partition_size()==4096 && collapsed->num_partitions()==29,"adjacent distributes keep outer expressions, advisory and query snapshot");
    for (bool global:{false,true}) {
        auto sort=std::make_shared<c::Sort>(c::SortOrder::Ordering{asc(a)},global,inner_hash);
        auto top=std::make_shared<c::RepartitionByExpression>(c::Expression::Children{a},sort,20);auto result=executor.execute(top);
        check(global?std::dynamic_pointer_cast<const c::RepartitionByExpression>(result)->child()==source:result==top,"SPARK-36703: distribute removes global Sort only and respects local Sort barrier");
    }
    const std::vector<Ptr> prefixes{std::make_shared<c::Sort>(c::SortOrder::Ordering{asc(a)},false,source),std::make_shared<c::Sort>(c::SortOrder::Ordering{asc(a)},true,source),std::make_shared<c::Repartition>(1,false,source),std::make_shared<c::Repartition>(1,true,source),std::make_shared<c::RepartitionByExpression>(c::Expression::Children{b},source,1),std::make_shared<c::RebalancePartitions>(c::Expression::Children{b},source)};
    for (const auto &prefix:prefixes) {
        auto top=std::make_shared<c::RebalancePartitions>(c::Expression::Children{a},prefix,std::nullopt,2048,c::PartitionExpressionOptions{41});
        auto result=std::dynamic_pointer_cast<const c::RebalancePartitions>(executor.execute(top));check(result && result->child()==source && result->partition_expressions()==c::Expression::Children{a} && result->num_partitions()==41 && result->opt_advisory_partition_size()==2048,"SPARK-37904: rebalance replaces sort/repartition/rebalance while retaining outer fields");
        check(rule.apply(result)==result && Executor(false).execute(top)==top,"rule idempotence and optional exclusion");
    }
    auto not_overwritten=std::make_shared<c::Repartition>(5,true,std::make_shared<c::RebalancePartitions>(c::Expression::Children{a},source));check(rule.apply(not_overwritten)==not_overwritten,"ordinary Repartition does not invent a Rebalance collapse branch");
    c::AnalysisHelperContext::TestingScope testing(true);c::AnalysisHelperContext::mark_in_analyzer([&] {rejects([&] {rule.apply(outer_hash);},"transform method called in Analyzer");});
}
// The fixed original rule is Optimizer.scala1346-1354, with no direct named
// upstream suite. RepartitionByExpression.scala constructor fields are checked
// against basicLogicalOperators.scala1867-1887; no row evaluation fixture.
class OptimizeExecutor final : public c::Optimizer {
public:
    explicit OptimizeExecutor(c::OptimizerSettings settings = {}) : Optimizer(nullptr,std::move(settings)) {}
    std::vector<Batch> default_batches() const override {
        return {{"repartition rules",fixed_point(10),{std::make_shared<c::CollapseRepartition>(),std::make_shared<c::OptimizeRepartition>()}}};
    }
};
void optimize_rule() {
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::INTEGER);
    auto text=std::make_shared<c::AttributeReference>("text",d::LogicalType::VARCHAR);
    auto map=std::make_shared<c::AttributeReference>("map",d::LogicalType::MAP(d::LogicalType::INTEGER,d::LogicalType::INTEGER));
    auto source=std::make_shared<Source>(Attrs{a,text,map});
    auto one=std::make_shared<c::Literal>(d::Value::INTEGER(1));
    auto null=std::make_shared<c::Literal>(d::Value(d::LogicalType::INTEGER));
    auto is_null=std::make_shared<c::IsNull>(null);
    check(is_null->foldable(),"real nonliteral foldable key description");
    c::OptimizeRepartition rule;
    c::TreeNodeTag<std::string> tag{"optimize-repartition-test"};
    for (int32_t configured : {1,7,23}) {
        auto input=std::make_shared<c::RepartitionByExpression>(c::Expression::Children{one,is_null,null},source,std::nullopt,std::nullopt,c::PartitionExpressionOptions{configured});
        input->set_tag_value(tag,std::string("original"));
        auto output=std::dynamic_pointer_cast<const c::RepartitionByExpression>(rule.apply(input));
        check(output && output->opt_num_partitions()==1 && output->num_partitions()==1 &&
            dynamic_cast<const c::SinglePartition *>(output->partitioning().get()),"all foldable nonempty keys with unspecified count become explicit one/SinglePartition");
        check(output->partition_expressions()==input->partition_expressions() && output->child()==source && output->output()==input->output() &&
            output->partition_expression_options().num_shuffle_partitions==configured && !output->opt_advisory_partition_size(),"keys/child/output/query snapshot preserved");
        check(output->get_tag_value(tag)==input->get_tag_value(tag) && !input->opt_num_partitions() && input->num_partitions()==configured,
            "original tags copied and input remains unchanged even configured count already one");
        check(rule.apply(output)==output,"explicit rewritten count prevents repeated rewrite");
        for (int32_t specified : {1,3,11}) {
            auto explicit_count=std::make_shared<c::RepartitionByExpression>(c::Expression::Children{one},source,specified,std::nullopt,c::PartitionExpressionOptions{configured});
            check(rule.apply(explicit_count)==explicit_count,"explicit count always respected for constant keys");
        }
    }
    for (const auto &keys : std::vector<c::Expression::Children>{{},{a},{text},{map},{one,a},{one,text},{one,map},{asc(one)}}) {
        auto input=std::make_shared<c::RepartitionByExpression>(keys,source,std::nullopt,std::nullopt,c::PartitionExpressionOptions{13});
        check(rule.apply(input)==input && !input->opt_num_partitions() && input->num_partitions()==13,
            "empty/nonfoldable/mixed types/SortOrder retain distributed description; no type-based SinglePartition fallback");
    }
    for (bool shuffle : {true,false}) {
        auto input=std::make_shared<c::Repartition>(5,shuffle,source);
        check(rule.apply(input)==input,"ordinary Repartition/coalesce have no matching case");
    }
    auto rebalance=std::make_shared<c::RebalancePartitions>(c::Expression::Children{one},source,std::nullopt,std::nullopt,c::PartitionExpressionOptions{19});
    check(rule.apply(rebalance)==rebalance,"Rebalance is not a RepartitionOperation match");
    auto folded=std::make_shared<c::RepartitionByExpression>(c::Expression::Children{one},source,std::nullopt,std::nullopt,c::PartitionExpressionOptions{17});
    auto outer=std::make_shared<c::Project>(c::Project::ProjectList{a,text,map},folded);
    auto projected=std::dynamic_pointer_cast<const c::Project>(rule.apply(outer));
    check(projected && projected->project_list()==outer->project_list() && std::dynamic_pointer_cast<const c::RepartitionByExpression>(projected->child())->opt_num_partitions()==1,
        "preorder/pruning traverses parents without changing their expressions");
    auto lower=std::make_shared<c::RepartitionByExpression>(c::Expression::Children{a},source,std::nullopt);
    auto upper=std::make_shared<c::RepartitionByExpression>(c::Expression::Children{one},lower,std::nullopt,std::nullopt,c::PartitionExpressionOptions{29});
    auto combined=std::dynamic_pointer_cast<const c::RepartitionByExpression>(OptimizeExecutor().execute(upper));
    check(combined && combined->child()==source && combined->opt_num_partitions()==1 && combined->partition_expression_options().num_shuffle_partitions==29,
        "real original-order collapse/optimize FixedPoint combination");
    {
        auto exclusion_conf = cspark::sql::internal::SQLConf::get()->clone();
        exclusion_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.OptimizeRepartition");
        cspark::sql::internal::SQLConf::with_existing_conf(exclusion_conf, [&] {
            auto unchanged=std::dynamic_pointer_cast<const c::RepartitionByExpression>(OptimizeExecutor().execute(upper));
            check(unchanged && unchanged->child()==source && !unchanged->opt_num_partitions() && unchanged->num_partitions()==29,
                "real optional exclusion keeps default parallelism while collapse still executes");
        });
    }
    auto advisory=std::make_shared<c::RepartitionByExpression>(c::Expression::Children{one},source,std::nullopt,4096,c::PartitionExpressionOptions{31});
    rejects([&] {rule.apply(advisory);},"mutually exclusive");
    check(!advisory->opt_num_partitions() && advisory->opt_advisory_partition_size()==4096 && advisory->num_partitions()==31,
        "source count/advisory conflict throws and never clears advisory or mutates original");
    rejects([&] {rule.apply({});},"null");
    check(rule.apply(source)==source,"irrelevant source unchanged");
}

}
int main() { cspark::test::initialize_planner_conf();try {descriptors();collapse_rule();optimize_rule();std::cout<<"Repartition family, property visitors and CollapseRepartition/OptimizeRepartition passed\n";return 0;}
catch (const std::exception &e) {std::cerr<<e.what()<<'\n';return 1;}}
