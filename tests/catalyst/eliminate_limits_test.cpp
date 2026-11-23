#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/optimizer/eliminate_limits.hpp"
#include "cspark/catalyst/optimizer/limit_push_down.hpp"
#include "cspark/catalyst/optimizer/push_projection_through_limit.hpp"
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/native_planning/catalyst_least.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include <iostream>
#include <limits>

// Spark 4.0.1 / 29434ea: Optimizer.scala2123-2146, CombiningLimitsSuite,
// OptimizeLimitZeroSuite, PushProjectionThroughLimitSuite, LimitPushdownSuite.
namespace {
using namespace cspark::catalyst;
using LP = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class T> auto as(const LP &plan) {
    auto result = std::dynamic_pointer_cast<const T>(plan); check(bool(result), "unexpected plan"); return result;
}
template<class F> void rejects(F action, const char *part) {
    try { action(); } catch (const std::exception &e) { check(std::string(e.what()).find(part) != std::string::npos, "wrong rejection"); return; }
    throw std::runtime_error("expected rejection");
}
auto literal(int n) { return std::make_shared<Literal>(duckdb::Value::INTEGER(n)); }
// Describes explicit bounds only; not measured data or a substitute executor.
class Source final : public LeafNode {
public:
    Source(Attributes output, std::optional<int64_t> total = {}, std::optional<int64_t> per_partition = {})
        : output_(std::move(output)), total_(total), partition_(per_partition) {}
    Attributes output() const override { return output_; }
    std::optional<int64_t> max_rows() const override { return total_; }
    std::optional<int64_t> max_rows_per_partition() const override { return partition_; }
    std::string node_name() const override { return "LimitBoundFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        check(children.empty(),"leaf children"); return std::make_shared<Source>(output_,total_,partition_);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        check(expressions.empty(),"leaf expressions"); return std::make_shared<Source>(output_,total_,partition_);
    }
    bool same_parameters(const LogicalPlan &other) const override {
        const auto &source = static_cast<const Source &>(other);
        if (total_ != source.total_ || partition_ != source.partition_ || output_.size() != source.output_.size()) return false;
        for (size_t i = 0; i < output_.size(); ++i) if (!output_[i]->fast_equals(*source.output_[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { return output_.size(); }
private:
    const Attributes output_;
    const std::optional<int64_t> total_, partition_;
};

struct Fixture {
    duckdb::DuckDB database{nullptr}; duckdb::Connection connection{database};
    AttributePtr a = std::make_shared<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    cspark::CatalystExpressionCompiler compiler{connection,AttributeSeq({a})};
    LP unknown = std::make_shared<Source>(LogicalPlan::Attributes{a});
    int evaluations = 0, bindings = 0;
    Expr last_inner, last_outer;
    EliminateLimitsOptions options() {
        EliminateLimitsOptions o;
        o.evaluate = [&](const Expr &e) { ++evaluations; return compiler.evaluate_for_folding(e); };
        o.bind_least = [&](const std::shared_ptr<const Least> &e) {
            ++bindings; last_inner=e->children()[0]; last_outer=e->children()[1];
            return cspark::bind_native_least(connection,e);
        };
        return o;
    }
};
class Executor final : public RuleExecutor<LogicalPlan> {
public:
    explicit Executor(std::vector<std::shared_ptr<const Rule<LogicalPlan>>> rules) : rules_(std::move(rules)) {}
protected:
    std::string name() const override { return "EliminateLimitsFixture"; }
    std::vector<Batch> batches() const override { return {{"limit rules",fixed_point(100),rules_}}; }
private:
    const std::vector<std::shared_ptr<const Rule<LogicalPlan>>> rules_;
};
// Source-supported defaultBatches fixture exercises real optional exclusion;
// it does not replace the unassembled production default rule sequence.
class ExclusionFixture final : public Optimizer {
public:
    explicit ExclusionFixture(OptimizerSettings settings) : Optimizer(nullptr,std::move(settings)) {}
    std::vector<Batch> default_batches() const override {
        return {{"limit rules",fixed_point(10),{std::make_shared<EliminateLimits>()}}};
    }
};
class FullDefaultFixture final : public Optimizer {
public:
    FullDefaultFixture() : Optimizer(nullptr) {}
};
void bounds_and_zero() {
    Fixture f; EliminateLimits rule(f.options());
    for (int n : {5,10,20}) for (int kind=0;kind<3;++kind) {
        auto child=std::make_shared<Source>(LogicalPlan::Attributes{f.a},10,1);
        LP input=kind==0 ? LP(Limit::apply(literal(n),child)) : kind==1 ? LP(std::make_shared<GlobalLimit>(literal(n),child)) : LP(std::make_shared<LocalLimit>(literal(n),child));
        int before=f.evaluations; auto output=rule.apply(input);
        check((kind<2 && n>=10) ? output==child : output==input, "only pair/Global eliminated at total upper bound");
        check(f.evaluations-before==(kind<2?1:0), "standalone Local never evaluates nonzero bound for elimination");
    }
    auto unknown=Limit::apply(literal(20),f.unknown); int before=f.evaluations;
    check(rule.apply(unknown)==unknown && f.evaluations==before,"unknown total bound cannot use partition knowledge or evaluate count");
    auto partition_only=std::make_shared<Source>(LogicalPlan::Attributes{f.a},std::nullopt,1);
    auto partition_pair=Limit::apply(literal(20),partition_only);
    check(rule.apply(partition_pair)==partition_pair,"partition upper bound not a total proof");
    auto empty=std::make_shared<Source>(LogicalPlan::Attributes{f.a},0);
    check(rule.apply(Limit::apply(literal(0),empty))==empty && rule.apply(std::make_shared<GlobalLimit>(literal(0),empty))==empty,
        "redundant elimination precedes zero replacement and retains original child");
    auto streaming=std::make_shared<LocalRelation>(LogicalPlan::Attributes{f.a},nullptr,true);
    for(int kind=0;kind<3;++kind) {
        LP input=kind==0 ? LP(Limit::apply(literal(0),f.unknown)) : kind==1 ? LP(std::make_shared<GlobalLimit>(literal(0),f.unknown)) : LP(std::make_shared<LocalLimit>(literal(0),streaming));
        auto result=as<LocalRelation>(rule.apply(input));
        check(result->output()==input->output() && result->max_rows()==0 && result->is_streaming()==(kind==2),"empty replacement schema/identity/streaming");
    }
    auto native_zero=std::dynamic_pointer_cast<const Add>(cspark::bind_native_binary_arithmetic(f.connection,std::make_shared<Add>(literal(0),literal(0))));
    auto nonliteral_zero=std::make_shared<LocalLimit>(native_zero,f.unknown);
    check(rule.apply(nonliteral_zero)==nonliteral_zero,"zero case is IntegerLiteral only, no invented folding");
    auto known=std::make_shared<Source>(LogicalPlan::Attributes{f.a},2);
    auto two=std::dynamic_pointer_cast<const Add>(cspark::bind_native_binary_arithmetic(f.connection,std::make_shared<Add>(literal(1),literal(1))));
    check(rule.apply(Limit::apply(two,known))==known,"foldable nonliteral count uses native evaluator when maxRows known");
    auto malformed=std::make_shared<GlobalLimit>(literal(2),std::make_shared<LocalLimit>(two,known));
    check(rule.apply(malformed)==malformed,"structurally unequal equal-value expressions do not form Limit pair");
    auto nonfold=std::make_shared<GlobalLimit>(f.a,known);
    check(EliminateLimits().apply(nonfold)==nonfold,"nonfoldable guard skips evaluator (pre-analysis fixture only)");
    auto huge=std::make_shared<Source>(LogicalPlan::Attributes{f.a},std::numeric_limits<int64_t>::max());
    auto retained=Limit::apply(literal(std::numeric_limits<int32_t>::max()),huge);
    check(rule.apply(retained)==retained,"total bounds are never narrowed from Long to Integer");
}
void combinations() {
    Fixture f; auto options=f.options(); EliminateLimits rule(options); auto five=literal(5),ten=literal(10);
    for(int kind=0;kind<3;++kind) {
        LP input=kind==0 ? LP(std::make_shared<GlobalLimit>(five,std::make_shared<GlobalLimit>(ten,f.unknown))) :
            kind==1 ? LP(std::make_shared<LocalLimit>(five,std::make_shared<LocalLimit>(ten,f.unknown))) :
            LP(Limit::apply(five,Limit::apply(ten,f.unknown)));
        TreeNodeTag<std::string> tag{"eliminate-limit-test"};input->set_tag_value(tag,std::string("outer"));
        int before=f.bindings; auto output=rule.apply(input);
        check(f.bindings==before+1 && f.last_inner==ten && f.last_outer==five,"all three merge cases bind Least(inner,outer) preserving source operand order");
        check(output->get_tag_value(tag)==input->get_tag_value(tag) && output->same_output(*input),"identity and outer tags retained");
        if(kind==1) { auto local=as<LocalLimit>(output); check(IntegerLiteral::unapply(*local->limit_expr())==5 && local->child()==f.unknown,"local/local merge"); }
        else { auto global=as<GlobalLimit>(output); check(IntegerLiteral::unapply(*global->limit_expr())==5,"global/pair merged literal");
            check((kind==0?global->child():as<LocalLimit>(global->child())->child())==f.unknown,"proper remaining layer count"); }
    }
    auto inner=Limit::apply(five,f.unknown); int before=f.bindings;
    check(rule.apply(Limit::apply(ten,inner))==inner && f.bindings==before,"redundant outer pair returns inner before native Least binding");
    Executor executor({std::make_shared<EliminateLimits>(options)});
    auto nested=Limit::apply(five,Limit::apply(literal(7),Limit::apply(literal(2),f.unknown)));
    auto final=as<GlobalLimit>(executor.execute(nested));
    check(IntegerLiteral::unapply(*final->limit_expr())==2 && as<LocalLimit>(final->child())->child()==f.unknown,"FixedPoint converges multiple complete pairs");
    auto alias=std::make_shared<Alias>(f.a,"renamed");
    auto source=std::make_shared<Source>(LogicalPlan::Attributes{f.a},20);
    auto original=Limit::apply(literal(15),std::make_shared<Project>(Project::ProjectList{alias},Limit::apply(ten,source)));
    Executor projection({std::make_shared<PushProjectionThroughLimit>(),std::make_shared<EliminateLimits>(options)});
    auto projected=as<GlobalLimit>(projection.execute(original));
    auto project=as<Project>(as<LocalLimit>(projected->child())->child());
    check(IntegerLiteral::unapply(*projected->limit_expr())==10 && project->child()==source && project->project_list()[0]==alias,"source projection/limit real rule combination");
    auto u=std::make_shared<Union>(LogicalPlan::Children{std::make_shared<LocalLimit>(ten,f.unknown),std::make_shared<LocalLimit>(literal(2),f.unknown)});
    Executor pushdown({std::make_shared<LimitPushDown>(),std::make_shared<EliminateLimits>(options)});
    auto pushed=as<Union>(as<LocalLimit>(pushdown.execute(std::make_shared<LocalLimit>(five,u)))->child());
    check(IntegerLiteral::unapply(*as<LocalLimit>(pushed->children()[0])->limit_expr())==5 && as<LocalLimit>(pushed->children()[0])->child()==f.unknown && IntegerLiteral::unapply(*as<LocalLimit>(pushed->children()[1])->limit_expr())==2,"source Union pushdown/merge combination");
}
void failures() {
    Fixture f; auto options=f.options(); auto known=std::make_shared<Source>(LogicalPlan::Attributes{f.a},1);
    auto pair=Limit::apply(literal(2),known);
    rejects([&]{EliminateLimits().apply(pair);},"constant evaluation");
    auto merge=std::make_shared<LocalLimit>(literal(2),std::make_shared<LocalLimit>(literal(3),f.unknown));
    rejects([&]{EliminateLimits().apply(merge);},"Least binding");
    options.bind_least=[](const std::shared_ptr<const Least>&){return std::shared_ptr<const Least>{};};
    rejects([&]{EliminateLimits(options).apply(merge);},"valid native binding");
    options=f.options();options.bind_least=[](const std::shared_ptr<const Least>&e){return e;};
    rejects([&]{EliminateLimits(options).apply(merge);},"valid native binding");
    options=f.options();options.evaluate=[](const Expr&){return ConstantEvaluation::not_foldable();};
    rejects([&]{EliminateLimits(options).apply(pair);},"foldable evaluation");
    options=f.options();options.evaluate=[](const Expr&){return ConstantEvaluation::failed(std::make_exception_ptr(std::runtime_error("native execution error")));};
    rejects([&]{EliminateLimits(options).apply(pair);},"native execution error");
    for(auto value:std::vector<duckdb::Value>{duckdb::Value(duckdb::LogicalType::INTEGER),duckdb::Value::BIGINT(2)}) {
        options=f.options();options.evaluate=[value](const Expr&){return ConstantEvaluation::evaluated(value);};
        rejects([&]{EliminateLimits(options).apply(pair);},"non-NULL native INTEGER");
    }
    options=f.options();options.bind_least=[&](const std::shared_ptr<const Least>&e){return cspark::bind_native_least(f.connection,std::make_shared<Least>(Expression::Children{e->children()[1],e->children()[0]}));};
    rejects([&]{EliminateLimits(options).apply(merge);},"original INTEGER Least");
    check(EliminateLimits().apply(f.unknown)==f.unknown,"missing services do not execute on irrelevant tree");
    rejects([&]{EliminateLimits().apply({});},"null plan");
    OptimizerSettings settings;
    {
        using Conf = cspark::sql::internal::SQLConf;
        auto excluded_conf = Conf::get()->clone();
        excluded_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.EliminateLimits");
        Conf::with_existing_conf(excluded_conf, [&] {
            check(ExclusionFixture(settings).execute(merge)==merge,"actual optional exclusion retains original legal limit plan without invoking unavailable services");
        });
    }
    rejects([&]{FullDefaultFixture().execute(merge);},"Operator Optimization");

}
}
int main() { cspark::test::initialize_planner_conf();
    try { bounds_and_zero();combinations();failures();std::cout<<"EliminateLimits contracts passed"<<std::endl;return 0; }
    catch(const std::exception&e){std::cerr<<e.what()<<std::endl;return 1;}
}
