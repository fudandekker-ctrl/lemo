#include "cspark/catalyst/optimizer/eliminate_offsets.hpp"
#include "cspark/catalyst/optimizer/constant_folding.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
#include <limits>

// Fixed Spark 4.0.1 / 29434ea: Optimizer.scala2157-2167 and
// EliminateOffsetsSuite.scala33-99; native evaluation replaces Scala eval.
namespace {
using namespace cspark::catalyst;
using LP = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class T> auto as(const LP &plan){auto n=std::dynamic_pointer_cast<const T>(plan);check(bool(n),"unexpected plan");return n;}
template<class F> void rejects(F f,const char *part){try{f();}catch(const std::exception &e){check(std::string(e.what()).find(part)!=std::string::npos,"wrong rejection");return;}throw std::runtime_error("expected rejection");}
auto literal(int32_t n){return std::make_shared<Literal>(duckdb::Value::INTEGER(n));}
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
    duckdb::DuckDB database{nullptr};
    duckdb::Connection connection{database};
    AttributePtr a=std::make_shared<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    cspark::CatalystExpressionCompiler compiler{connection,AttributeSeq({a})};
    LP unknown=std::make_shared<Source>(LogicalPlan::Attributes{a});
    int evaluations=0,bindings=0;
    EliminateOffsetsOptions options(){
        EliminateOffsetsOptions o;
        o.evaluate=[this](const Expr &e){++evaluations;return compiler.evaluate_for_folding(e);};
        o.bind_add=[this](const std::shared_ptr<const Add> &e){++bindings;return std::dynamic_pointer_cast<const Add>(cspark::bind_native_binary_arithmetic(connection,e));};
        return o;
    }
};
class Executor final : public RuleExecutor<LogicalPlan> {
public:
    explicit Executor(EliminateOffsetsOptions options,bool fold=false):options_(std::move(options)),fold_(fold){}
protected:
    std::string name()const override{return "EliminateOffsetsFixture";}
    std::vector<Batch> batches()const override{
        std::vector<std::shared_ptr<const Rule<LogicalPlan>>> rules{std::make_shared<EliminateOffsets>(options_)};
        if(fold_)rules.push_back(std::make_shared<ConstantFolding>(options_.evaluate));
        return {{"offset rules",fixed_point(10),rules}};
    }
private:
    const EliminateOffsetsOptions options_;
    const bool fold_;
};
void source_contracts(){
    Fixture f; EliminateOffsets rule(f.options());
    auto zero=std::make_shared<Offset>(literal(0),f.unknown);
    check(rule.apply(zero)==f.unknown && f.evaluations==1 && f.bindings==0,"zero eliminates before inspecting child bound");
    for(int n:{3,10,20}){
        auto child=std::make_shared<Source>(LogicalPlan::Attributes{f.a},10,1);
        auto input=std::make_shared<Offset>(literal(n),child);
        int before=f.evaluations;
        auto output=rule.apply(input);
        check(f.evaluations-before==2,"source two lazy evaluations with known maxRows");
        if(n<10)check(output==input,"uses total maxRows, not partition bound");
        else{auto empty=as<LocalRelation>(output);check(empty->max_rows()==0 && empty->output()==child->output(),"equal/greater offset gives empty relation with original output identities");}
    }
    auto unknown=std::make_shared<Offset>(literal(20),f.unknown);
    int before=f.evaluations;
    check(rule.apply(unknown)==unknown && f.evaluations-before==1,"unknown bound skips second evaluation");
    auto stream=std::make_shared<LocalRelation>(LogicalPlan::Attributes{f.a},nullptr,true);
    auto empty=as<LocalRelation>(rule.apply(std::make_shared<Offset>(literal(1),stream)));
    check(empty->is_streaming() && empty->output()==stream->output() && empty->max_rows()==0,"empty result retains streaming and output metadata");
    auto sum_zero=f.options().bind_add(std::make_shared<Add>(literal(0),literal(0)));
    check(rule.apply(std::make_shared<Offset>(sum_zero,f.unknown))==f.unknown,"foldable nonliteral zero evaluated by native engine");
    auto nonfoldable=std::make_shared<Offset>(f.a,f.unknown);
    check(EliminateOffsets().apply(nonfoldable)==nonfoldable,"source nonfoldable non-merge path needs no evaluator");
    auto two=literal(2),three=literal(3);
    auto inner=std::make_shared<Offset>(two,f.unknown);
    auto outer=std::make_shared<Offset>(three,inner,AliasProjectionOptions{31,true});
    TreeNodeTag<std::string> tag{"offset-rule-test"};outer->set_tag_value(tag,std::string("outer"));
    auto output=as<Offset>(rule.apply(outer));
    auto add=std::dynamic_pointer_cast<const Add>(output->offset_expr());
    check(add && add->left()==three && add->right()==two && add->binding_matches_input(),"merges using original outer then inner Add operands");
    check(output->child()==f.unknown && outer->child()==inner && output->output()==outer->output(),"immutable input and output identity");
    check(output->get_tag_value(tag)==outer->get_tag_value(tag),"original outer tags retained");
    // Offset options stay encapsulated; their copy/invalidation contract is
    // verified against Offset::copy_with_children/copy_with_expressions.
    check(f.compiler.evaluate_constant(add).GetValue<int32_t>()==5,"actual native sum");
    check(rule.apply(output)==output,"standalone bound Add remains stable without forced folding");
    auto bound=std::make_shared<Source>(LogicalPlan::Attributes{f.a},10);
    auto exhausted=std::make_shared<Offset>(literal(7),std::make_shared<Offset>(literal(5),bound));
    int binds=f.bindings;
    check(as<LocalRelation>(rule.apply(exhausted))->max_rows()==0 && f.bindings==binds,"empty case wins before merge using inner Offset.maxRows");
    auto nested=std::make_shared<Offset>(three,std::make_shared<Offset>(two,std::make_shared<Offset>(literal(1),f.unknown)));
    auto once=as<Offset>(rule.apply(nested));
    check(bool(std::dynamic_pointer_cast<const Offset>(once->child())),"preorder applies current match once, not a custom repeated local loop");
    Executor executor(f.options());auto fixed=as<Offset>(executor.execute(nested));
    auto combined=std::dynamic_pointer_cast<const Add>(fixed->offset_expr());
    check(combined && bool(std::dynamic_pointer_cast<const Add>(combined->left())) && fixed->child()==f.unknown && f.compiler.evaluate_constant(combined).GetValue<int32_t>()==6,"real FixedPoint merges layers without reassociation");
    Executor folding(f.options(),true);
    check(IntegerLiteral::unapply(*as<Offset>(folding.execute(nested))->offset_expr())==6,"real ConstantFolding consumes native Add");
    check(rule.apply(f.unknown)==f.unknown,"unmatched tree remains unchanged");
}
void failures(){
    Fixture f;auto opts=f.options();EliminateOffsets rule(opts);
    auto cast=f.compiler.bind_cast(std::make_shared<Cast>(std::make_shared<Literal>(duckdb::Value("bad")),duckdb::LogicalType::INTEGER));
    rejects([&]{rule.apply(std::make_shared<Offset>(cast,f.unknown));},"convert");
    auto overflow=opts.bind_add(std::make_shared<Add>(literal(std::numeric_limits<int32_t>::max()),literal(1),EvalMode::Ansi));
    rejects([&]{rule.apply(std::make_shared<Offset>(overflow,f.unknown));},"Overflow");
    auto chain=std::make_shared<Offset>(literal(3),std::make_shared<Offset>(literal(2),f.unknown));
    auto wide=std::make_shared<Offset>(std::make_shared<Literal>(duckdb::Value::BIGINT(2)),f.unknown);
    auto null=std::make_shared<Offset>(std::make_shared<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER)),f.unknown);
    rejects([&]{rule.apply(wide);},"INTEGER");rejects([&]{rule.apply(null);},"non-NULL");
    EliminateOffsets missing;
    rejects([&]{missing.apply(chain);},"constant evaluation");
    check(missing.apply(f.unknown)==f.unknown,"unused service not required");
    opts.evaluate=[](const Expr&){return ConstantEvaluation::not_foldable();};
    rejects([&]{EliminateOffsets(opts).apply(chain);},"qualification");
    opts=f.options();opts.evaluate=[](const Expr&){return ConstantEvaluation::failed(std::make_exception_ptr(std::runtime_error("native execution failure")));};
    rejects([&]{EliminateOffsets(opts).apply(chain);},"native execution failure");
    opts=f.options();opts.evaluate=[](const Expr&)->ConstantEvaluation{throw std::logic_error("binding failure");};
    rejects([&]{EliminateOffsets(opts).apply(chain);},"binding failure");
    for(auto bad_value:std::vector<duckdb::Value>{duckdb::Value(duckdb::LogicalType::INTEGER),duckdb::Value::BIGINT(2)}) {
        opts=f.options();opts.evaluate=[bad_value](const Expr&){return ConstantEvaluation::evaluated(bad_value);};
        rejects([&]{EliminateOffsets(opts).apply(chain);},"non-NULL native INTEGER");
    }
    opts=f.options();opts.bind_add={};
    rejects([&]{EliminateOffsets(opts).apply(chain);},"Add binding");
    opts=f.options();opts.bind_add=[](const std::shared_ptr<const Add>&){return std::shared_ptr<const Add>{};};
    rejects([&]{EliminateOffsets(opts).apply(chain);},"original INTEGER");
    opts=f.options();opts.bind_add=[](const std::shared_ptr<const Add>&e){return e;};
    rejects([&]{EliminateOffsets(opts).apply(chain);},"original INTEGER");
    opts=f.options();opts.bind_add=[&](const std::shared_ptr<const Add>&e){return f.options().bind_add(std::make_shared<Add>(e->right(),e->left(),e->eval_mode()));};
    rejects([&]{EliminateOffsets(opts).apply(chain);},"original INTEGER");
    auto big=std::make_shared<Offset>(literal(std::numeric_limits<int32_t>::max()),std::make_shared<Offset>(literal(1),f.unknown));
    // Source first creates Add without evaluating it; the next optimizer pass
    // evaluates it and must preserve the native overflow, never wrap in C++.
    auto combined=rule.apply(big);
    check(bool(std::dynamic_pointer_cast<const Add>(as<Offset>(combined)->offset_expr())),"merge leaves arithmetic as native plan");
    rejects([&]{rule.apply(combined);},"Overflow");
    opts=f.options();opts.arithmetic_mode=EvalMode::Legacy;
    rejects([&]{EliminateOffsets(opts).apply(chain);},"requires native engine support");
    rejects([&]{rule.apply({});},"null plan");
}
}
int main(){try{source_contracts();failures();std::cout<<"EliminateOffsets contracts passed"<<std::endl;return 0;}catch(const std::exception&e){std::cerr<<e.what()<<std::endl;return 1;}}
