#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
#include <limits>

namespace {
namespace c=cspark::catalyst;
namespace d=duckdb;
using Ptr=c::LogicalPlan::Ptr;
using Expr=c::Expression::Ptr;
using Attrs=c::LogicalPlan::Attributes;
void check(bool v,const char *message) {if (!v) throw std::runtime_error(message);}
template<class F> void rejects(F action,const std::string &expected) {
    try {action();} catch (const std::exception &error) {if (std::string(error.what()).find(expected)!=std::string::npos) return;throw;}
    throw std::runtime_error("expected rejection: "+expected);
}
class Source final : public c::LeafNode {
public:
    Source(Attrs attrs,std::optional<int64_t> total=10,std::optional<int64_t> per_partition=4,
        c::Statistics stats=c::Statistics(100,10),bool resolved=true)
        :attrs_(std::move(attrs)),total_(total),per_partition_(per_partition),stats_(std::move(stats)),resolved_(resolved) {}
    Attrs output() const override {++reads;if (fail_output) throw std::runtime_error("fixture output failure");return attrs_;}
    Attrs metadata_output() const override {return attrs_;}
    bool resolved() const override {return resolved_;}
    std::optional<int64_t> max_rows() const override {++total_reads;return total_;}
    std::optional<int64_t> max_rows_per_partition() const override {++partition_reads;return per_partition_;}
    c::Statistics compute_stats(const c::StatisticsOptions &) const override {++stats_reads;return stats_;}
    std::string node_name() const override {return "UnionSourceFixture";}
    std::string arg_string(size_t) const override {return {};}
    std::string code_arguments() const override {return {};}
    JsonFields json_fields() const override {return {};}
    mutable int reads=0,total_reads=0,partition_reads=0,stats_reads=0;
    mutable bool fail_output=false;
protected:
    Expressions expression_arguments() const override {return {};}
    Ptr copy_with_expressions(Expressions) const override {return copy_with_children({});}
    Ptr copy_with_children(Children) const override {return std::make_shared<Source>(attrs_,total_,per_partition_,stats_,resolved_);}
    bool same_parameters(const c::LogicalPlan &plan) const override {
        const auto &other=static_cast<const Source &>(plan);
        if (attrs_.size()!=other.attrs_.size() || total_!=other.total_ || per_partition_!=other.per_partition_ || resolved_!=other.resolved_ || !(stats_==other.stats_)) return false;
        for (size_t i=0;i<attrs_.size();++i) if (!attrs_[i]->fast_equals(*other.attrs_[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {return attrs_.size();}
private:
    const Attrs attrs_;
    const std::optional<int64_t> total_,per_partition_;
    const c::Statistics stats_;
    const bool resolved_;
};
void structure_and_output() {
    const auto metadata=c::MetadataBuilder().put("source",std::string("left")).build();
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::INTEGER,false,metadata,c::ExprId::new_expr_id(),std::vector<std::string>{"db","left"});
    auto b=std::make_shared<c::AttributeReference>("b",d::LogicalType::INTEGER,true);
    auto left=std::make_shared<Source>(Attrs{a}),right=std::make_shared<Source>(Attrs{b});
    auto u=std::make_shared<c::Union>(left,right);
    check(dynamic_cast<const c::UnionBase *>(u.get()) && !dynamic_cast<const c::BinaryNode *>(u.get()),"permanent variadic UnionBase family");
    const auto output=u->output();
    check(output.size()==1 && output[0]->expr_id()==a->expr_id() && output[0]->name()=="a" && output[0]->nullable(),"first output identity and OR-nullability");
    check(output[0]->metadata()==metadata && output[0]->qualifier()==a->qualifier() && !a->nullable(),"preserve first metadata/qualifier and immutable inputs");
    check(u->metadata_output().empty() && u->output_ordering().empty() && u->expressions().empty(),"Union introduces no metadata or ordering guarantee");
    const auto reads=left->reads;u->output();u->output();check(left->reads==reads,"lazy output captures first successful result");
    auto eager=std::make_shared<c::Union>(left,right,c::SetOperationOptions{false});
    const auto before=left->reads;eager->output();eager->output();check(left->reads==before+2,"configuration disables lazy output");
    check(u->resolved() && u->duplicate_resolved() && u->has_own_pattern(c::TreePattern::UNION),"Union resolution and own pattern");
    auto repeated=std::make_shared<c::Union>(left,left);
    check(repeated->resolved() && !repeated->duplicate_resolved(),"resolved does not conflate duplicateResolved: self-union still needs analyzer deduplication");
    auto local_duplicate=std::make_shared<Source>(Attrs{a,a});
    auto separate_duplicate=std::make_shared<Source>(Attrs{b,b});
    check(std::make_shared<c::Union>(local_duplicate,separate_duplicate)->duplicate_resolved(),"duplicateResolved counts each child's outputSet, not raw output count");
    auto foreign=a->expr_id().process_id;foreign[0]^=1;
    auto remote=std::make_shared<c::AttributeReference>("remote",d::LogicalType::INTEGER,true,c::Metadata{},c::ExprId(a->expr_id().id,foreign));
    check(std::make_shared<c::Union>(left,std::make_shared<Source>(Attrs{remote}))->duplicate_resolved(),"full ExprId UUID separates remote identities");
    auto by_name=std::make_shared<c::Union>(c::LogicalPlan::Children{left,right},true,true,c::SetOperationOptions{false});
    check(!by_name->resolved() && by_name->by_name() && by_name->allow_missing_col(),"by-name and missing columns require analysis rules");
    auto copied=std::dynamic_pointer_cast<const c::Union>(by_name->clone());
    check(copied && copied->fast_equals(*by_name) && !copied->options().lazy_output && copied->hash_code()==by_name->hash_code(),"copy preserves flags, query configuration, and hash");
    check(!by_name->fast_equals(*u),"node flags are structural parameters");
    rejects([&] {std::make_shared<c::Union>(c::LogicalPlan::Children{left,right},false,true);},"only if");
    rejects([&] {std::make_shared<c::Union>(left,Ptr{});},"child is missing");
    auto empty=std::make_shared<c::Union>(c::LogicalPlan::Children{});
    auto single=std::make_shared<c::Union>(c::LogicalPlan::Children{left});
    check(!empty->resolved() && empty->output().empty() && empty->max_rows()==0 && !single->resolved() && single->output()[0]->expr_id()==a->expr_id(),"empty/unary descriptors are constructible but unresolved");
    rejects([&] {empty->constraints({});},"nonempty");
    auto width=std::make_shared<c::Union>(left,std::make_shared<Source>(Attrs{b,b}));
    check(!width->resolved(),"width mismatch stays unresolved");rejects([&] {width->output();},"arity mismatch");
    auto wide=std::make_shared<c::Union>(left,std::make_shared<Source>(Attrs{std::make_shared<c::AttributeReference>("wide",d::LogicalType::BIGINT)}));
    check(!wide->resolved(),"type mismatch stays unresolved");rejects([&] {wide->output();},"aligned native types");
    auto text1=std::make_shared<Source>(Attrs{std::make_shared<c::AttributeReference>("s",d::LogicalType::VARCHAR_COLLATION("nocase"))});
    auto text2=std::make_shared<Source>(Attrs{std::make_shared<c::AttributeReference>("s",d::LogicalType::VARCHAR)});
    check(!std::make_shared<c::Union>(text1,text2)->resolved(),"collation is part of native type identity");
    auto unresolved=std::make_shared<Source>(Attrs{a},10,4,c::Statistics(100),false);unresolved->fail_output=true;
    check(!std::make_shared<c::Union>(unresolved,right)->resolved(),"childrenResolved guard precedes output inspection");
    auto failing=std::make_shared<Source>(Attrs{a});auto retry=std::make_shared<c::Union>(failing,right);failing->fail_output=true;
    rejects([&] {retry->output();},"fixture output failure");failing->fail_output=false;check(retry->output().size()==1,"failed lazy computation retries without publishing a partial schema");
    auto third=std::make_shared<Source>(Attrs{std::make_shared<c::AttributeReference>("c",d::LogicalType::INTEGER)});
    auto variadic=std::make_shared<c::Union>(c::LogicalPlan::Children{left,right,third});
    int visited=0;variadic->foreach([&](const Ptr &){++visited;});check(visited==4,"ordinary tree traversal visits every branch");
    auto swapped=std::dynamic_pointer_cast<const c::Union>(variadic->with_new_children({third,left,right}));
    check(swapped && swapped->children().size()==3 && swapped->output()[0]->expr_id()==third->output()[0]->expr_id(),"variadic rewrite reconstructs output identity from new first child");
    auto zero1=std::make_shared<Source>(Attrs{}),zero2=std::make_shared<Source>(Attrs{});
    check(std::make_shared<c::Union>(zero1,zero2)->resolved() && std::make_shared<c::Union>(zero1,zero2)->output().empty(),"two zero-column inputs are a legal Union shape");
}
void bounds_stats_and_keys() {
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::INTEGER);
    auto b=std::make_shared<c::AttributeReference>("b",d::LogicalType::INTEGER);
    c::ColumnStat stat;stat.null_count=c::BigInt(1);
    auto left=std::make_shared<Source>(Attrs{a},12,4,c::Statistics(100,12,c::AttributeMap<c::ColumnStat>({{a,stat}}),true));
    auto right=std::make_shared<Source>(Attrs{b},23,7,c::Statistics(200,23));
    auto u=std::make_shared<c::Union>(left,right);
    check(u->max_rows()==35 && u->max_rows_per_partition()==11,"sum total and per-partition independently, without asserting physical implementation");
    auto unknown=std::make_shared<Source>(Attrs{b},std::nullopt,std::nullopt);
    auto never=std::make_shared<Source>(Attrs{a});auto short_circuit=std::make_shared<c::Union>(c::LogicalPlan::Children{unknown,never});
    check(!short_circuit->max_rows() && !short_circuit->max_rows_per_partition() && never->total_reads==0 && never->partition_reads==0,"unknown bound short-circuits remaining branches");
    auto maximum=std::make_shared<Source>(Attrs{a},std::numeric_limits<int64_t>::max(),std::numeric_limits<int64_t>::max());
    auto overflow=std::make_shared<c::Union>(c::LogicalPlan::Children{maximum,right,never});
    check(!overflow->max_rows() && !overflow->max_rows_per_partition() && never->total_reads==0,"overflow yields unknown and short-circuits");
    const auto stats=u->stats({});check(stats.size_in_bytes==300 && !stats.row_count && stats.attribute_stats.size()==0 && !stats.is_runtime,"size-only Union sums bytes and does not invent rows/column/runtime statistics");
    auto huge=std::make_shared<Source>(Attrs{a},1,1,c::Statistics(c::BigInt(1)<<100));
    check(std::make_shared<c::Union>(huge,huge)->stats({}).size_in_bytes==(c::BigInt(1)<<101),"statistics summation is arbitrary precision");
    auto cbo=std::make_shared<c::Union>(left,right);check(cbo->stats({true})==c::Statistics(300,35),"Union CBO sums known rows but excludes incomplete positional column facts");
    check(cbo->stats({})==c::Statistics(300,35),"first successful CBO result retains original statistics cache contract");
    auto distinct1=std::make_shared<c::Distinct>(left),distinct2=std::make_shared<c::Distinct>(right);
    check(!distinct1->distinct_keys({}).empty() && std::make_shared<c::Union>(distinct1,distinct2)->distinct_keys({}).empty(),"UNION ALL does not preserve child uniqueness");
    check(std::make_shared<c::Union>(c::LogicalPlan::Children{})->stats({}).size_in_bytes==0,"empty Union descriptor byte sum is zero, not default product");
}
void constraints() {
    d::DuckDB database(nullptr);d::Connection connection(database);
    cspark::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
    auto attrs=[](const std::string &prefix) {Attrs result;for (int i=0;i<3;++i) result.push_back(std::make_shared<c::AttributeReference>(prefix+std::to_string(i),d::LogicalType::INTEGER));return result;};
    auto a=attrs("a"),b=attrs("b"),z=attrs("z");
    auto left=std::make_shared<Source>(a),right=std::make_shared<Source>(b),third=std::make_shared<Source>(z);
    auto greater=[&](Expr attr,int value)->Expr {return compiler.bind_comparison(std::make_shared<c::GreaterThan>(attr,std::make_shared<c::Literal>(d::Value::INTEGER(value))));};
    auto less=[&](Expr attr,int value)->Expr {return compiler.bind_comparison(std::make_shared<c::LessThan>(attr,std::make_shared<c::Literal>(d::Value::INTEGER(value))));};
    auto filter=[](Ptr child,Expr condition)->Ptr {return std::make_shared<c::Filter>(condition,child);};
    auto common=std::make_shared<c::Union>(c::LogicalPlan::Children{filter(left,greater(a[0],10)),filter(right,greater(b[0],10)),filter(third,greater(z[0],10))});
    const c::ExpressionSet expected({greater(a[0],10),std::make_shared<c::IsNotNull>(a[0])});
    check(common->constraints({})==expected,"map every branch to first output identities before taking common constraints");
    auto disjoint=std::make_shared<c::Union>(c::LogicalPlan::Children{filter(left,greater(a[0],10)),filter(right,greater(b[1],10)),filter(third,greater(z[2],10))});
    check(disjoint->constraints({}).empty(),"different columns do not produce a false common filter");
    auto relaxed=std::make_shared<c::Union>(filter(left,greater(a[0],10)),filter(right,greater(b[0],11)));
    check(relaxed->constraints({})==c::ExpressionSet({std::make_shared<c::Or>(greater(a[0],10),greater(a[0],11)),std::make_shared<c::IsNotNull>(a[0])}),"different predicates for one column relax through OR");
    auto grouped=std::make_shared<c::Union>(filter(left,std::make_shared<c::And>(greater(a[0],10),less(a[0],20))),filter(right,std::make_shared<c::And>(greater(b[0],11),less(b[0],21))));
    auto grouped_expected=std::make_shared<c::Or>(std::make_shared<c::And>(greater(a[0],10),less(a[0],20)),std::make_shared<c::And>(greater(a[0],11),less(a[0],21)));
    check(grouped->constraints({})==c::ExpressionSet({grouped_expected,std::make_shared<c::IsNotNull>(a[0])}),"conjoin each column's branch predicates before OR, retaining common nonnull separately");
    auto multiple=std::make_shared<c::Union>(filter(left,std::make_shared<c::And>(greater(a[0],10),less(a[1],10))),filter(right,std::make_shared<c::And>(greater(b[0],11),less(b[1],11))));
    check(multiple->constraints({})==c::ExpressionSet({std::make_shared<c::Or>(greater(a[0],10),greater(a[0],11)),std::make_shared<c::Or>(less(a[1],10),less(a[1],11)),std::make_shared<c::IsNotNull>(a[0]),std::make_shared<c::IsNotNull>(a[1])}),"relax independently per shared reference, as fixed ConstraintPropagationSuite");
    auto multi_left=compiler.bind_comparison(std::make_shared<c::GreaterThan>(a[0],a[1]));
    auto multi_right=compiler.bind_comparison(std::make_shared<c::LessThan>(b[0],b[1]));
    auto multi=std::make_shared<c::Union>(filter(left,multi_left),filter(right,multi_right));
    check(multi->constraints({})==c::ExpressionSet({std::make_shared<c::IsNotNull>(a[0]),std::make_shared<c::IsNotNull>(a[1])}),"noncommon multi-column constraints do not participate in single-reference relaxation");
    auto disabled=std::make_shared<c::Union>(left,right);left->fail_output=true;right->fail_output=true;
    c::ConstraintOptions options;options.constraint_propagation_enabled=false;
    check(disabled->constraints(options).empty(),"disabled propagation skips all child/schema inference");left->fail_output=false;right->fail_output=false;
    auto malformed=std::make_shared<c::Union>(left,std::make_shared<Source>(Attrs{b[0]}));rejects([&] {malformed->constraints({});},"constraint output arity");
}
}
int main() {try {structure_and_output();bounds_stats_and_keys();constraints();std::cout<<"Union structure, attributes, constraints and visitors passed\n";return 0;}
catch (const std::exception &error) {std::cerr<<error.what()<<'\n';return 1;}}
