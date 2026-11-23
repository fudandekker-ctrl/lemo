// Real fixed Spark 4.0.1 LikeSimplification Rule tests. Core source:
// expressions.scala:751-837 and complete LikeSimplificationSuite at commit
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Additional refusal expectations
// follow the explicitly approved deterministic/nonthrowing and UTF16 guards.
#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/optimizer/like_simplification.hpp"
#include "cspark/catalyst/optimizer/optimizer_services.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/native_planning/catalyst_string_predicate.hpp"
#include "cspark/native_planning/catalyst_string_unary.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/optimizer/collapse_project.hpp"
#include "cspark/native_planning/catalyst_like.hpp"
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>

#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/spark_task/region.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
#include <functional>
#include <stdexcept>
#include <utility>
namespace {
namespace c=cspark::catalyst;namespace e=cspark::execution;namespace d=duckdb;
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected qualified error");}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return std::make_shared<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return std::make_shared<c::Literal>(std::move(value));}
auto project(Expr value,Plan child){return std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(value,"result")},child);}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};cspark::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};

};
class Input final:public e::LeafExecNode{
public:
    explicit Input(Attrs output):output_(std::move(output)){}
    Attributes output()const override{return output_;}c::PartitioningPtr output_partitioning()const override{return c::SinglePartition::instance();}
    std::string node_name()const override{return "PushdownTaskInput";}std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"input leaf arity");return std::make_shared<Input>(output_);}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"input expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output_==static_cast<const Input&>(other).output_;}
    size_t parameter_hash()const override{return output_.size();}
    BatchRDDPtr do_execute()const override{throw std::logic_error("Task fixture inputs are provided natively");}
private:const Attrs output_;
};
class Inputs final:public e::SparkStrategy{
public:
    std::vector<std::pair<Plan,e::SparkPlan::Ptr>> bindings;
    Candidates apply(const Plan &logical)const override{for(const auto &binding:bindings)if(binding.first==logical)return {binding.second};return {};}
};
class Planner final:public e::SparkPlanner{
public:std::vector<StrategyPtr> configured;std::vector<StrategyPtr> strategies()const override{return configured;}
};
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const cspark::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &a:output)types.push_back(a->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"native fixture row arity");d::vector<d::unique_ptr<d::Expression>> values;
        for(size_t i=0;i<row.size();++i){auto constant=d::make_uniq<d::BoundConstantExpression>(row[i]);constant->SetReturnType(types[i]);values.push_back(std::move(constant));}expressions.push_back(std::move(values));}
    auto result=d::make_uniq<d::LogicalExpressionGet>(allocate(),std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}

std::vector<std::string> execute_branch(Fixture &f,const Plan &logical,const Plan &leaf,const Rows &rows) {
    auto input_plan=std::make_shared<Input>(leaf->output());auto inputs=std::make_shared<Inputs>();inputs->bindings={{leaf,input_plan}};
    auto planner=std::make_shared<Planner>();planner->configured={inputs,std::make_shared<e::BasicOperators>()};auto prepared=e::exchange::EnsureRequirements().apply(planner->plan(logical).next());
    uint64_t next=1000;cspark::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    cspark::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=cspark::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    f.connection.context->RunFunctionInTransaction([&]{
        d::MemoryStream stream;d::BinarySerializer::Serialize(*native,stream);stream.Rewind();
        d::bound_parameter_map_t parameters;native=d::BinaryDeserializer::Deserialize<d::LogicalOperator>(stream,*f.connection.context,parameters);native->ResolveOperatorTypes();
    });
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}


using Patterns = c::MultiLikeBase::Patterns;
using LP = c::LogicalPlan::Ptr;
Expr text(const std::string &value) { return literal(d::Value(value)); }
Expr result(const LP &plan) {
    return std::dynamic_pointer_cast<const c::Alias>(std::dynamic_pointer_cast<const c::Project>(plan)->project_list()[0])->child();
}
std::shared_ptr<const c::MultiLikeBase> multi(int kind, Expr child, Patterns patterns) {
    switch (kind) {
    case 0: return std::make_shared<c::LikeAll>(child, patterns);
    case 1: return std::make_shared<c::NotLikeAll>(child, patterns);
    case 2: return std::make_shared<c::LikeAny>(child, patterns);
    case 3: return std::make_shared<c::NotLikeAny>(child, patterns);
    }
    throw std::logic_error("invalid MultiLike kind");
}
Expr native_like(Fixture &f, Expr child, Expr pattern, char16_t escape = u'\\') {
    return cspark::bind_native_like(f.connection, std::make_shared<c::Like>(child, pattern, escape));
}
Expr native_multi(Fixture &f, int kind, Expr child, Patterns patterns) {
    return cspark::bind_native_multi_like(f.connection, multi(kind, child, std::move(patterns)));
}
c::LikeSimplificationBindings bindings(Fixture &f) {
    c::LikeSimplificationBindings b;
    b.validate_source = [&f](const Expr &expression) {
        if (auto like = std::dynamic_pointer_cast<const c::Like>(expression)) {
            (void)cspark::restore_native_like(f.connection, *like); return;
        }
        auto many = std::dynamic_pointer_cast<const c::MultiLikeBase>(expression);
        if (!many) throw std::logic_error("unexpected source expression family");
        (void)cspark::restore_native_multi_like(f.connection, *many);
    };
    b.bind_string_predicate = [&f](const auto &p) { return cspark::bind_native_string_predicate(f.connection, p); };
    b.bind_length = [&f](const auto &p) { return cspark::bind_native_string_unary(f.connection, p); };
    b.bind_comparison = [&f](const auto &p) { return f.compiler.bind_comparison(p); };
    b.bind_multi = [&f](const auto &p) { return cspark::bind_native_multi_like(f.connection, p); };
    return b;
}
template<class F> void rejected(F action) {
    try { action(); }
    catch (const std::bad_function_call &) { throw; } // not an explicit unsupported-path decision
    catch (const std::exception &) { return; }
    throw std::runtime_error("required path or collaborator rejection missing");
}
template<class F> void guard_rejected(F action) {
    try { action(); }
    catch (const c::UnsupportedLikeSimplificationPath &) { return; }
    throw std::runtime_error("approved qualification must explicitly refuse the path");
}
class SourceOnce final : public c::RuleExecutor<c::LogicalPlan> {
public:
    explicit SourceOnce(c::LikeSimplificationBindings b) : bindings_(std::move(b)) {}
protected:
    std::string name() const override { return "LikeSimplificationSourceSuite"; }
    std::vector<Batch> batches() const override {
        return {{"Like Simplification", once, {std::make_shared<c::LikeSimplification>(bindings_)}}};
    }
private:
    const c::LikeSimplificationBindings bindings_;
};
class Configured final : public c::Optimizer {
public:
    explicit Configured(c::OptimizerSettings settings) : Optimizer(nullptr, std::move(settings)) {}
    std::vector<Batch> default_batches() const override {
        return {{"Like Simplification", once, {std::make_shared<c::LikeSimplification>(services().like_simplification)}}};
    }
};
class Unassembled final : public c::Optimizer {
public:
    explicit Unassembled(c::OptimizerSettings settings) : Optimizer(nullptr, std::move(settings)) {}
};
// Metadata fixture only. It is never sent to the compiler or used as a value oracle.
class InputFacts final : public c::LeafExpression {
public:
    InputFacts(bool deterministic, bool throwable, bool foldable = false)
        : deterministic_(deterministic), throwable_(throwable), foldable_(foldable) {}
    d::LogicalType data_type() const override { return d::LogicalType::VARCHAR; }
    bool nullable() const override { return true; }
    bool deterministic() const override { return deterministic_; }
    bool throwable() const override { return throwable_; }
    bool foldable() const override { return foldable_; }
    std::string node_name() const override { return "LikeInputFacts"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "input facts has no children");
        return std::make_shared<InputFacts>(deterministic_, throwable_, foldable_);
    }
    bool same_parameters(const c::Expression &other) const override {
        const auto &o = static_cast<const InputFacts &>(other);
        return deterministic_ == o.deterministic_ && throwable_ == o.throwable_ && foldable_ == o.foldable_;
    }
    size_t parameter_hash() const override { return size_t(deterministic_) | (size_t(throwable_) << 1) | (size_t(foldable_) << 2); }
private:
    const bool deterministic_, throwable_, foldable_;
};
std::vector<Expr> nodes(const Expr &expression) {
    std::vector<Expr> result;
    expression->foreach([&](const Expr &node) { result.push_back(node); });
    return result;
}
std::pair<Expr,Expr> connective_children(const Expr &expression, bool all) {
    if(all) {
        auto node=std::dynamic_pointer_cast<const c::And>(expression);
        check(bool(node),"source balanced ALL connective is And");
        return {node->left(),node->right()};
    }
    auto node=std::dynamic_pointer_cast<const c::Or>(expression);
    check(bool(node),"source balanced ANY connective is Or");
    return {node->left(),node->right()};
}
void source_six_leaf_shape(const Expr &expression, int kind) {
    // Fixed predicates.scala:160-185 explicitly specifies the six-leaf shape:
    // ((a op b) op (c op d)) op (e op f), not a left-deep fold.
    const bool all=kind<2;
    const auto root=connective_children(expression,all);
    const auto left=connective_children(root.first,all);
    const auto ab=connective_children(left.first,all);
    const auto cd=connective_children(left.second,all);
    const auto ef=connective_children(root.second,all);
    const std::vector<std::string> names{"StartsWith","EndsWith","And","Contains","EqualTo","EqualTo"};
    std::vector<Expr> leaves{ab.first,ab.second,cd.first,cd.second,ef.first,ef.second};
    for(size_t i=0;i<leaves.size();++i) {
        if(kind%2) {
            auto negation=std::dynamic_pointer_cast<const c::Not>(leaves[i]);
            check(bool(negation),"source negative MultiLike negates each replacement leaf");
            leaves[i]=negation->child();
        }
        check(leaves[i]->node_name()==names[i],"source balanced reconstruction preserves replacement order and kinds");
    }
    auto empty=std::dynamic_pointer_cast<const c::EqualTo>(leaves[4]);
    auto abc=std::dynamic_pointer_cast<const c::EqualTo>(leaves[5]);
    check(empty && abc && std::dynamic_pointer_cast<const c::Literal>(empty->right())->value().GetValue<std::string>().empty() &&
          std::dynamic_pointer_cast<const c::Literal>(abc->right())->value().GetValue<std::string>()=="abc",
          "source distinct empty/equality leaves retain their literal identity");
}
void single_branches(Fixture &f) {
    auto input = attr("v", true, d::LogicalType::VARCHAR);
    LP leaf = std::make_shared<c::LocalRelation>(Attrs{input});
    auto without_like=project(text("ordinary expression"),leaf);
    check(c::LikeSimplification().apply(without_like)==without_like,"non-LIKE plan retains identity without collaborators");
    rejected([&]{c::LikeSimplification().apply({});});
    const Rows rows{{"abc"},{"abcxyz"},{"xyz"},{"abcdef"},{"abcZZdef"},{"amnb"},{"mn"},
        {""},{"a"},{"aa"},{"aba"},{"中文"},{"中a文"},{"😀"},{"😀x"},{"x😀"},{"a😀b"},
        {d::Value(d::LogicalType::VARCHAR)}};
    struct Example { std::string pattern, node; };
    const std::vector<Example> examples{{"abc%","StartsWith"},{"%xyz","EndsWith"},{"abc%def","And"},
        {"%mn%","Contains"},{"abc","EqualTo"},{"","EqualTo"},{"a%a","And"},{"中%文","And"},
        {"😀%","StartsWith"},{"%😀","EndsWith"},{"%😀%","Contains"},{"😀","EqualTo"}};
    for (const auto &example : examples) {
        auto original = project(native_like(f, input, text(example.pattern)), leaf);
        auto rewritten = SourceOnce(bindings(f)).execute(original);
        check(result(rewritten)->node_name() == example.node, "real Rule follows fixed source branch classification");
        check(std::dynamic_pointer_cast<const c::Alias>(std::dynamic_pointer_cast<const c::Project>(rewritten)->project_list()[0])->expr_id() ==
              std::dynamic_pointer_cast<const c::Alias>(std::dynamic_pointer_cast<const c::Project>(original)->project_list()[0])->expr_id(),
              "rewriting preserves output ExprId");
        check(execute_branch(f, original, leaf, rows) == execute_branch(f, rewritten, leaf, rows),
              "real Rule preserves native Task results in source-qualified single-pattern branches");
        check(c::LikeSimplification(bindings(f)).apply(rewritten) == rewritten, "single-pattern result is idempotent");
        if (example.pattern == "abc%def") {
            auto conjunction = std::dynamic_pointer_cast<const c::And>(result(rewritten));
            auto length_check = conjunction ? std::dynamic_pointer_cast<const c::GreaterThanOrEqual>(conjunction->left()) : nullptr;
            auto threshold = length_check ? std::dynamic_pointer_cast<const c::Literal>(length_check->right()) : nullptr;
            check(length_check && threshold && std::dynamic_pointer_cast<const c::Length>(length_check->left()) &&
                  threshold->value().GetValue<int64_t>() == 6,
                  "prefix/suffix source length threshold is preserved under native integer widening");
        }
    }
    auto null_pattern = project(native_like(f, input, literal(d::Value(d::LogicalType::VARCHAR))), leaf);
    auto null_result = SourceOnce(bindings(f)).execute(null_pattern);
    auto null_literal=std::dynamic_pointer_cast<const c::Literal>(result(null_result));
    check(null_literal && null_literal->value().IsNull() && result(null_result)->data_type() == d::LogicalType::BOOLEAN,
          "qualified NULL pattern becomes typed BOOLEAN NULL");
    check(execute_branch(f, null_pattern, leaf, rows) == execute_branch(f, null_result, leaf, rows),
          "safe NULL elimination preserves native Task results");
    auto custom = project(native_like(f, input, text("abc%"), u'#'), leaf);
    auto custom_result = SourceOnce(bindings(f)).execute(custom);
    check(result(custom_result)->node_name() == "StartsWith" &&
          execute_branch(f, custom, leaf, rows) == execute_branch(f, custom_result, leaf, rows),
          "non-present custom ASCII escape does not inhibit source simplification");
    for (const auto &pattern : std::vector<std::string>{"%", "%%", "a_b", "abc\\%", "\\abc%", "abc%def%xyz"}) {
        auto original = project(native_like(f, input, text(pattern)), leaf);
        check(c::LikeSimplification().apply(original) == original, "no replacement does not demand native services");
    }
    auto escaped = project(native_like(f, input, text("abc#%"), u'#'), leaf);
    check(c::LikeSimplification().apply(escaped) == escaped, "present custom escape keeps the exact original plan");
    auto dynamic_pattern = attr("pattern", true, d::LogicalType::VARCHAR);
    auto dynamic_leaf = std::make_shared<c::LocalRelation>(Attrs{input,dynamic_pattern});
    auto dynamic = project(native_like(f, input, dynamic_pattern), dynamic_leaf);
    check(c::LikeSimplification().apply(dynamic) == dynamic, "nonliteral pattern is not matched");
    auto nonstring = project(std::make_shared<c::Like>(input, literal(d::Value::INTEGER(1))), leaf);
    check(c::LikeSimplification().apply(nonstring) == nonstring, "only exact native string literal patterns are matched");
}
void multi_branches(Fixture &f) {
    auto input = attr("v", true, d::LogicalType::VARCHAR);
    LP leaf = std::make_shared<c::LocalRelation>(Attrs{input});
    const Rows rows{{"abc"},{"abcdef"},{"abcxyz"},{"abc%"},{"a_b"},{""},{"mn"},{d::Value(d::LogicalType::VARCHAR)}};
    for (int kind = 0; kind != 4; ++kind) {
        const Patterns patterns{"abc%",std::nullopt,"abc\\%","abc%","%a_b%"};
        auto original = project(native_multi(f,kind,input,patterns), leaf);
        auto rewritten = SourceOnce(bindings(f)).execute(original);
        size_t primitive_count=0, residual_count=0;
        for (const auto &node : nodes(result(rewritten))) {
            if (auto p=std::dynamic_pointer_cast<const c::StartsWith>(node)) {
                check(p->left() == input && p->right()->data_type() == input->data_type(), "generated primitive keeps native child and string type");
                ++primitive_count;
            }
            if (auto residual=std::dynamic_pointer_cast<const c::MultiLikeBase>(node)) {
                check(residual->node_name()==multi(kind,input,{})->node_name() &&
                      residual->patterns()==Patterns{std::nullopt,"abc\\%","%a_b%"} && residual->binding_matches_input(),
                      "remaining patterns retain NULL/escape/ordering and are freshly natively rebound");
                ++residual_count;
            }
        }
        check(primitive_count==2 && residual_count==1, "duplicate source replacements survive with one residual source family");
        check(execute_branch(f, original, leaf, rows)==execute_branch(f, rewritten, leaf, rows), "four MultiLike source splits preserve native Task values");
        auto singleton=project(native_multi(f,kind,input,{"abc%"}),leaf);
        auto no_residual=SourceOnce(bindings(f)).execute(singleton);
        auto singleton_result=result(no_residual);
        if(kind%2) {
            auto negated=std::dynamic_pointer_cast<const c::Not>(singleton_result);
            check(negated && negated->child()->node_name()=="StartsWith", "source no-residual negative branch negates each replacement");
        } else check(singleton_result->node_name()=="StartsWith", "source no-residual positive branch returns replacement");
        check(execute_branch(f,singleton,leaf,rows)==execute_branch(f,no_residual,leaf,rows), "source singleton/no-residual split preserves NULL");
        for(const auto &ps:std::vector<Patterns>{{},{std::nullopt},{std::nullopt,std::nullopt},{"a_b","%"}}) {
            auto unchanged=project(native_multi(f,kind,input,ps),leaf);
            check(c::LikeSimplification().apply(unchanged)==unchanged,"empty/all-NULL/no-match MultiLike preserves identity without services");
        }
        auto balanced=project(native_multi(f,kind,input,{"abc%","%xyz","abc%def","%mn%","","abc"}),leaf);
        auto combined=SourceOnce(bindings(f)).execute(balanced);
        source_six_leaf_shape(result(combined),kind);
        check(execute_branch(f,balanced,leaf,rows)==execute_branch(f,combined,leaf,rows),"all six source normal replacements compose through balanced native predicates");
    }
    // Fixed source SPARK-40228 accepts foldable children, including literals.
    auto constant=project(native_multi(f,2,text("abc"),{"abc%","","ab"}),leaf);
    auto folded=SourceOnce(bindings(f)).execute(constant);
    check(execute_branch(f,constant,leaf,rows)==execute_branch(f,folded,leaf,rows),"foldable cheap source child remains eligible");
}
void approved_qualification_and_no_match(Fixture &f) {
    auto input = attr("v", true, d::LogicalType::VARCHAR);
    LP leaf=std::make_shared<c::LocalRelation>(Attrs{input});
    c::LikeSimplification rule(bindings(f));
    auto supplementary=project(native_like(f,input,text("😀%x")),leaf);
    guard_rejected([&]{rule.apply(supplementary);});
    auto supplementary_suffix=project(native_like(f,input,text("x%😀")),leaf);
    guard_rejected([&]{rule.apply(supplementary_suffix);});
    auto integer=f.compiler.bind_cast(std::make_shared<c::Cast>(text("like_invalid_integer"),d::LogicalType::BIGINT));
    auto throwing=f.compiler.bind_cast(std::make_shared<c::Cast>(integer,d::LogicalType::VARCHAR));
    check(throwing->deterministic() && throwing->throwable() && c::CollapseProject::is_cheap(throwing),"foldable native Cast can still throw despite source cheap status");
    for(const auto &child:std::vector<Expr>{throwing,std::make_shared<InputFacts>(false,false)}) {
        guard_rejected([&]{rule.apply(project(native_like(f,child,literal(d::Value(d::LogicalType::VARCHAR))),leaf));});
        guard_rejected([&]{rule.apply(project(native_like(f,child,text("a%b")),leaf));});
    }
    for(int kind=0;kind!=4;++kind) {
        guard_rejected([&]{rule.apply(project(native_multi(f,kind,throwing,{"abc%"}),leaf));});
        auto expensive=std::make_shared<InputFacts>(false,true);
        check(!c::CollapseProject::is_cheap(expensive),"noncheap source input fixture");
        auto original=project(native_multi(f,kind,expensive,{"abc%"}),leaf);
        check(c::LikeSimplification().apply(original)==original,"source cheap gate precedes native qualification and service requirements");
        auto no_match=project(native_multi(f,kind,throwing,{std::nullopt,"a_b"}),leaf);
        check(c::LikeSimplification().apply(no_match)==no_match,"no actual MultiLike split does not over-reject throwable child");
    }
    auto nondeterministic=std::make_shared<InputFacts>(false,false);
    auto prefix=rule.apply(project(native_like(f,nondeterministic,text("abc%")),leaf));
    check(result(prefix)->node_name()=="StartsWith","nonduplicating single prefix preserves source applicability");
    auto unchanged=project(native_like(f,nondeterministic,text("%")),leaf);
    check(c::LikeSimplification().apply(unchanged)==unchanged,"no-match single path does not apply duplication guard");
}
class ForeignLike final : public c::NativeLikeDefinition {
public:
    explicit ForeignLike(std::shared_ptr<const c::NativeLikeDefinition> original):original_(std::move(original)){}
    char16_t escape_char()const override{return original_->escape_char();}
    std::vector<c::AnnotatedType> input_types()const override{return original_->input_types();}
    const c::AnnotatedType &result_type()const override{return original_->result_type();}
    const std::string &debug_name()const override{return original_->debug_name();}
    bool result_nullable()const override{return original_->result_nullable();}
    bool deterministic()const override{return original_->deterministic();}
    bool throwable()const override{return original_->throwable();}
    bool equals(const c::NativeScalarFunction &other)const override{return this==&other;}
    size_t hash_code()const override{return original_->hash_code();}
private:const std::shared_ptr<const c::NativeLikeDefinition> original_;
};
void collaborator_and_source_boundaries(Fixture &f) {
    auto input=attr("v",true,d::LogicalType::VARCHAR);LP leaf=std::make_shared<c::LocalRelation>(Attrs{input});
    const auto original=project(native_like(f,input,text("abc%")),leaf);
    const auto both=project(native_like(f,input,text("abc%def")),leaf);
    const auto equality=project(native_like(f,input,text("abc")),leaf);
    const auto many=project(native_multi(f,0,input,{"abc%",std::nullopt,"abc\\%"}),leaf);
    auto b=bindings(f);
    rejected([&]{c::LikeSimplification().apply(original);});
    auto bad=b;bad.validate_source={};rejected([&]{c::LikeSimplification(bad).apply(original);});
    auto raw=project(std::make_shared<c::Like>(input,text("abc%")),leaf);
    rejected([&]{c::LikeSimplification(b).apply(raw);});
    auto qualified=std::dynamic_pointer_cast<const c::Like>(result(original));
    auto foreign=qualified->with_native_definition(std::make_shared<ForeignLike>(qualified->function()));
    rejected([&]{c::LikeSimplification(b).apply(project(foreign,leaf));});
    auto stale=project(std::make_shared<c::Like>(input,text("abc%"),u'#',qualified->function()),leaf);
    rejected([&]{c::LikeSimplification(b).apply(stale);});
    bad=b;bad.bind_string_predicate={};rejected([&]{c::LikeSimplification(bad).apply(original);});
    bad=b;bad.bind_string_predicate=[](const auto &)->std::shared_ptr<const c::StringPredicate>{return {};};
    rejected([&]{c::LikeSimplification(bad).apply(original);});
    bad=b;bad.bind_string_predicate=[&](const auto &p){return cspark::bind_native_string_predicate(f.connection,std::make_shared<c::EndsWith>(p->left(),p->right()));};
    rejected([&]{c::LikeSimplification(bad).apply(original);});
    bad=b;bad.bind_string_predicate=[&](const auto &p){return cspark::bind_native_string_predicate(f.connection,std::make_shared<c::StartsWith>(text("different input"),p->right()));};
    rejected([&]{c::LikeSimplification(bad).apply(original);});
    bad=b;bad.bind_length={};rejected([&]{c::LikeSimplification(bad).apply(both);});
    bad=b;bad.bind_length=[](const auto &)->std::shared_ptr<const c::Length>{return {};};rejected([&]{c::LikeSimplification(bad).apply(both);});
    bad=b;bad.bind_comparison={};rejected([&]{c::LikeSimplification(bad).apply(equality);});
    bad=b;bad.bind_comparison=[&](const auto &p){return f.compiler.bind_comparison(std::make_shared<c::LessThan>(p->left(),p->right()));};
    rejected([&]{c::LikeSimplification(bad).apply(equality);});
    bad=b;bad.bind_multi={};rejected([&]{c::LikeSimplification(bad).apply(many);});
    bad=b;bad.bind_multi=[](const auto &)->std::shared_ptr<const c::MultiLikeBase>{return {};};rejected([&]{c::LikeSimplification(bad).apply(many);});
    bad=b;bad.bind_multi=[&](const auto &p){return cspark::bind_native_multi_like(f.connection,std::make_shared<c::LikeAny>(p->child(),p->patterns()));};
    rejected([&]{c::LikeSimplification(bad).apply(many);});
    bad=b;bad.bind_multi=[&](const auto &p){return cspark::bind_native_multi_like(f.connection,p->with_new_patterns({"different%"}));};
    rejected([&]{c::LikeSimplification(bad).apply(many);});
    bad=b;bad.bind_comparison=[](const auto &)->std::shared_ptr<const c::BinaryComparison>{throw std::runtime_error("like comparison sentinel");};
    rejects([&]{c::LikeSimplification(bad).apply(equality);},"like comparison sentinel");
}
void traversal_identity_and_exclusion(Fixture &f) {
    auto input=attr("v",true,d::LogicalType::VARCHAR);LP leaf=std::make_shared<c::LocalRelation>(Attrs{input});
    c::Origin origin;origin.line=17;
    auto original=c::CurrentOrigin::with_origin(origin,[&]{return project(native_like(f,input,text("abc%")),leaf);});
    const c::TreeNodeTag<std::string> tag{"like-rule-identity"};original->set_tag_value(tag,std::string("kept"));
    const auto old_alias=std::dynamic_pointer_cast<const c::Alias>(std::dynamic_pointer_cast<const c::Project>(original)->project_list()[0]);
    old_alias->set_tag_value(tag,std::string("alias kept"));
    auto rewritten=SourceOnce(bindings(f)).execute(original);
    auto new_alias=std::dynamic_pointer_cast<const c::Alias>(std::dynamic_pointer_cast<const c::Project>(rewritten)->project_list()[0]);
    check(rewritten->origin().line==17 && rewritten->get_tag_value(tag)==std::optional<std::string>{"kept"} &&
          new_alias->expr_id()==old_alias->expr_id() && new_alias->origin().line==17 &&
          new_alias->get_tag_value(tag)==std::optional<std::string>{"alias kept"},"native/source rewrite preserves outer plan/alias metadata and identity");
    auto inner_input=attr("inner",true,d::LogicalType::VARCHAR);auto inner_leaf=std::make_shared<c::LocalRelation>(Attrs{inner_input});
    auto inner=project(native_like(f,inner_input,text("abc%")),inner_leaf);auto scalar=std::make_shared<c::ScalarSubquery>(inner);
    auto mixed=project(std::make_shared<c::And>(scalar,native_like(f,input,text("abc%"))),leaf);
    auto changed=c::LikeSimplification(bindings(f)).apply(mixed);
    auto conjunction=std::dynamic_pointer_cast<const c::And>(result(changed));
    auto kept=std::dynamic_pointer_cast<const c::ScalarSubquery>(conjunction->left());
    check(kept && kept->plan()==inner && result(kept->plan())->node_name()=="Like" &&
          conjunction->right()->node_name()=="StartsWith", "source transform changes outer expression but never enters subquery plan");
    c::OptimizerSettings settings;auto services=std::make_shared<c::OptimizerServices>();services->like_simplification=bindings(f);settings.services=services;
    auto optimized=Configured(settings).execute(original);check(result(optimized)->node_name()=="StartsWith","query-owned OptimizerServices supplies actual Rule");
    using Conf=cspark::sql::internal::SQLConf;auto excluded=Conf::get()->clone();
    excluded->set_conf_string("spark.sql.optimizer.excludedRules","org.apache.spark.sql.catalyst.optimizer.LikeSimplification");
    Conf::with_existing_conf(excluded,[&]{
        check(Configured(settings).execute(original)==original,"real optional rule exclusion preserves original legal plan");
        auto blocked=project(native_like(f,input,text("😀%x")),leaf);
        check(Configured(settings).execute(blocked)==blocked &&
              execute_branch(f,blocked,leaf,Rows{{"😀x"}})==std::vector<std::string>{"true"},"excluding the optional rule keeps unsupported-rewrite query legal");
    });
    bool default_rejected=false;
    try { (void)Unassembled(settings).execute(original); }
    catch(const c::UnsupportedOptimizerPath &) { default_rejected=true; }
    check(default_rejected,"real Rule does not open the incomplete full default Optimizer chain");
}
} // namespace
int main() {
    try {
        cspark::test::initialize_planner_conf();
        Fixture fixture;
        single_branches(fixture);
        multi_branches(fixture);
        approved_qualification_and_no_match(fixture);
        collaborator_and_source_boundaries(fixture);
        traversal_identity_and_exclusion(fixture);
        std::cout<<"LikeSimplification real Rule, native Task and approved qualification contracts passed\n";
        return 0;
    } catch(const std::exception &error) { std::cerr<<error.what()<<'\n'; return 1; }
}
