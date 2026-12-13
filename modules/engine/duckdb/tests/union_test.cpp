#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <iostream>
#include <limits>

namespace {
namespace c=lemo::catalyst;
namespace d=duckdb;
using lemo::test::planning_node;using lemo::test::planning_cast;
using Ptr=c::LogicalPlan::Ptr;
using Expr=c::Expression::Ptr;
using Attrs=c::LogicalPlan::Attributes;
void check(bool v,const char *message) {if (!v) throw std::runtime_error(message);}
template<class F> void rejects(F action,const std::string &expected) {
    try {action();} catch (const std::exception &error) {if (std::string(error.what()).find(expected)!=std::string::npos) return;throw;}
    throw std::runtime_error("expected rejection: "+expected);
}
class Source final : public c::LeafNode {
    using Output=c::FieldCodec<Attrs>::Stored;using Stats=c::FieldCodec<c::Statistics>::Stored;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<Output,std::optional<int64_t>,std::optional<int64_t>,Stats,bool> fields;};friend struct c::NodeFactory<Source>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Attrs attrs,std::optional<int64_t> total=10,std::optional<int64_t> per_partition=4,c::Statistics stats=c::Statistics(100,10),bool resolved=true){return {capture_origin(),prepare_children(access,{}),{c::FieldCodec<Attrs>::store(access,std::move(attrs)),total,per_partition,c::FieldCodec<c::Statistics>::store(access,std::move(stats)),resolved}};}
    Attrs attributes()const{auto access=c::CurrentAccess::get();return c::FieldRead<Output>::read(access,fields_.get<0>());}
    auto total()const{return fields_.get<1>();}auto per_partition()const{return fields_.get<2>();}
    c::Statistics statistics()const{auto access=c::CurrentAccess::get();return c::FieldRead<Stats>::read(access,fields_.get<3>());}
    bool resolved_value()const{return fields_.get<4>();}
public:
    Source(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{LeafNode::Trace(visitor);fields_.Trace(visitor);}
    Attrs output() const override {++reads;if (fail_output) throw std::runtime_error("fixture output failure");return attributes();}
    Attrs metadata_output() const override {return attributes();}
    bool resolved() const override {return resolved_value();}
    std::optional<int64_t> max_rows() const override {++total_reads;return total();}
    std::optional<int64_t> max_rows_per_partition() const override {++partition_reads;return per_partition();}
    c::Statistics compute_stats(const c::StatisticsOptions &) const override {++stats_reads;return statistics();}
    std::string node_name() const override {return "UnionSourceFixture";}
    std::string arg_string(int32_t) const override {return {};}
    std::string code_arguments() const override {return {};}
    JsonFields json_fields() const override {return {};}
    mutable int reads=0,total_reads=0,partition_reads=0,stats_reads=0;
    mutable bool fail_output=false;
protected:
    Expressions expression_arguments() const override {return {};}
    Ptr copy_with_expressions(Expressions) const override {return copy_with_children({});}
    Ptr copy_with_children(Children) const override {return planning_node<Source>(attributes(),total(),per_partition(),statistics(),resolved_value());}
    bool same_parameters(const c::LogicalPlan &plan) const override {
        const auto &other=static_cast<const Source &>(plan);
        if (attributes().size()!=other.attributes().size() || total()!=other.total() || per_partition()!=other.per_partition() || resolved_value()!=other.resolved_value() || !(statistics()==other.statistics())) return false;
        for (size_t i=0;i<attributes().size();++i) if (!attributes()[i]->fast_equals(*other.attributes()[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {return attributes().size();}
private:c::PlanningFields<Output,std::optional<int64_t>,std::optional<int64_t>,Stats,bool> fields_;
};
void structure_and_output() {
    const auto metadata=c::MetadataBuilder().put("source",std::string("left")).build();
    auto a=planning_node<c::AttributeReference>("a",d::LogicalType::INTEGER,false,metadata,c::ExprId::new_expr_id(),std::vector<std::string>{"db","left"});
    auto b=planning_node<c::AttributeReference>("b",d::LogicalType::INTEGER,true);
    auto left=planning_node<Source>(Attrs{a}),right=planning_node<Source>(Attrs{b});
    auto u=planning_node<c::Union>(left,right);
    check(dynamic_cast<const c::UnionBase *>(&*u) && !dynamic_cast<const c::BinaryNode *>(&*u),"permanent variadic UnionBase family");
    const auto output=u->output();
    check(output.size()==1 && output[0]->expr_id()==a->expr_id() && output[0]->name()=="a" && output[0]->nullable(),"first output identity and OR-nullability");
    check(output[0]->metadata()==metadata && output[0]->qualifier()==a->qualifier() && !a->nullable(),"preserve first metadata/qualifier and immutable inputs");
    check(u->metadata_output().empty() && u->output_ordering().empty() && u->expressions().empty(),"Union introduces no metadata or ordering guarantee");
    const auto reads=left->reads;u->output();u->output();check(left->reads==reads,"lazy output captures first successful result");
    auto eager=planning_node<c::Union>(left,right,c::SetOperationOptions{false});
    const auto before=left->reads;eager->output();eager->output();check(left->reads==before+2,"configuration disables lazy output");
    check(u->resolved() && u->duplicate_resolved() && u->has_own_pattern(c::TreePattern::UNION),"Union resolution and own pattern");
    auto repeated=planning_node<c::Union>(left,left);
    check(repeated->resolved() && !repeated->duplicate_resolved(),"resolved does not conflate duplicateResolved: self-union still needs analyzer deduplication");
    auto local_duplicate=planning_node<Source>(Attrs{a,a});
    auto separate_duplicate=planning_node<Source>(Attrs{b,b});
    check(planning_node<c::Union>(local_duplicate,separate_duplicate)->duplicate_resolved(),"duplicateResolved counts each child's outputSet, not raw output count");
    auto foreign=a->expr_id().process_id;foreign[0]^=1;
    auto remote=planning_node<c::AttributeReference>("remote",d::LogicalType::INTEGER,true,c::Metadata{},c::ExprId(a->expr_id().id,foreign));
    check(planning_node<c::Union>(left,planning_node<Source>(Attrs{remote}))->duplicate_resolved(),"full ExprId UUID separates remote identities");
    auto by_name=planning_node<c::Union>(c::LogicalPlan::Children{left,right},true,true,c::SetOperationOptions{false});
    check(!by_name->resolved() && by_name->by_name() && by_name->allow_missing_col(),"by-name and missing columns require analysis rules");
    auto copied=planning_cast<const c::Union>(by_name->clone());
    check(copied && copied->fast_equals(*by_name) && !copied->options().lazy_output && copied->hash_code()==by_name->hash_code(),"copy preserves flags, query configuration, and hash");
    check(!by_name->fast_equals(*u),"node flags are structural parameters");
    rejects([&] {planning_node<c::Union>(c::LogicalPlan::Children{left,right},false,true);},"only if");
    rejects([&] {planning_node<c::Union>(left,Ptr{});},"child is missing");
    auto empty=planning_node<c::Union>(c::LogicalPlan::Children{});
    auto single=planning_node<c::Union>(c::LogicalPlan::Children{left});
    check(!empty->resolved() && empty->output().empty() && empty->max_rows()==0 && !single->resolved() && single->output()[0]->expr_id()==a->expr_id(),"empty/unary descriptors are constructible but unresolved");
    rejects([&] {empty->constraints({});},"nonempty");
    auto width=planning_node<c::Union>(left,planning_node<Source>(Attrs{b,b}));
    check(!width->resolved(),"width mismatch stays unresolved");rejects([&] {width->output();},"arity mismatch");
    auto wide=planning_node<c::Union>(left,planning_node<Source>(Attrs{planning_node<c::AttributeReference>("wide",d::LogicalType::BIGINT)}));
    check(!wide->resolved(),"type mismatch stays unresolved");rejects([&] {wide->output();},"incompatible native types");
    auto text1=planning_node<Source>(Attrs{planning_node<c::AttributeReference>("s",d::LogicalType::VARCHAR_COLLATION("nocase"))});
    auto text2=planning_node<Source>(Attrs{planning_node<c::AttributeReference>("s",d::LogicalType::VARCHAR)});
    check(!planning_node<c::Union>(text1,text2)->resolved(),"collation is part of native type identity");
    auto unresolved=planning_node<Source>(Attrs{a},10,4,c::Statistics(100),false);unresolved->fail_output=true;
    check(!planning_node<c::Union>(unresolved,right)->resolved(),"childrenResolved guard precedes output inspection");
    auto failing=planning_node<Source>(Attrs{a});auto retry=planning_node<c::Union>(failing,right);failing->fail_output=true;
    rejects([&] {retry->output();},"fixture output failure");failing->fail_output=false;check(retry->output().size()==1,"failed lazy computation retries without publishing a partial schema");
    auto third=planning_node<Source>(Attrs{planning_node<c::AttributeReference>("c",d::LogicalType::INTEGER)});
    auto variadic=planning_node<c::Union>(c::LogicalPlan::Children{left,right,third});
    int visited=0;variadic->foreach([&](const Ptr &){++visited;});check(visited==4,"ordinary tree traversal visits every branch");
    auto swapped=planning_cast<const c::Union>(variadic->with_new_children({third,left,right}));
    check(swapped && swapped->children().size()==3 && swapped->output()[0]->expr_id()==third->output()[0]->expr_id(),"variadic rewrite reconstructs output identity from new first child");
    auto zero1=planning_node<Source>(Attrs{}),zero2=planning_node<Source>(Attrs{});
    check(planning_node<c::Union>(zero1,zero2)->resolved() && planning_node<c::Union>(zero1,zero2)->output().empty(),"two zero-column inputs are a legal Union shape");
}
void bounds_stats_and_keys() {
    auto a=planning_node<c::AttributeReference>("a",d::LogicalType::INTEGER);
    auto b=planning_node<c::AttributeReference>("b",d::LogicalType::INTEGER);
    c::ColumnStat stat;stat.null_count=c::BigInt(1);
    auto left=planning_node<Source>(Attrs{a},12,4,c::Statistics(100,12,c::AttributeMap<c::ColumnStat>({{a,stat}}),true));
    auto right=planning_node<Source>(Attrs{b},23,7,c::Statistics(200,23));
    auto u=planning_node<c::Union>(left,right);
    check(u->max_rows()==35 && u->max_rows_per_partition()==11,"sum total and per-partition independently, without asserting physical implementation");
    auto unknown=planning_node<Source>(Attrs{b},std::nullopt,std::nullopt);
    auto never=planning_node<Source>(Attrs{a});auto short_circuit=planning_node<c::Union>(c::LogicalPlan::Children{unknown,never});
    check(!short_circuit->max_rows() && !short_circuit->max_rows_per_partition() && never->total_reads==0 && never->partition_reads==0,"unknown bound short-circuits remaining branches");
    auto maximum=planning_node<Source>(Attrs{a},std::numeric_limits<int64_t>::max(),std::numeric_limits<int64_t>::max());
    auto overflow=planning_node<c::Union>(c::LogicalPlan::Children{maximum,right,never});
    check(!overflow->max_rows() && !overflow->max_rows_per_partition() && never->total_reads==0,"overflow yields unknown and short-circuits");
    const auto stats=u->stats({});check(stats.size_in_bytes==300 && !stats.row_count && stats.attribute_stats.size()==0 && !stats.is_runtime,"size-only Union sums bytes and does not invent rows/column/runtime statistics");
    auto huge=planning_node<Source>(Attrs{a},1,1,c::Statistics(c::BigInt(1)<<100));
    check(planning_node<c::Union>(huge,huge)->stats({}).size_in_bytes==(c::BigInt(1)<<101),"statistics summation is arbitrary precision");
    auto cbo=planning_node<c::Union>(left,right);check(cbo->stats({true})==c::Statistics(300,35),"Union CBO sums known rows but excludes incomplete positional column facts");
    check(cbo->stats({})==c::Statistics(300,35),"first successful CBO result retains original statistics cache contract");
    auto distinct1=planning_node<c::Distinct>(left),distinct2=planning_node<c::Distinct>(right);
    check(!distinct1->distinct_keys({}).empty() && planning_node<c::Union>(distinct1,distinct2)->distinct_keys({}).empty(),"UNION ALL does not preserve child uniqueness");
    check(planning_node<c::Union>(c::LogicalPlan::Children{})->stats({}).size_in_bytes==0,"empty Union descriptor byte sum is zero, not default product");
}
void constraints() {
    d::DuckDB database(nullptr);d::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
    auto attrs=[](const std::string &prefix) {Attrs result;for (int i=0;i<3;++i) result.push_back(planning_node<c::AttributeReference>(prefix+std::to_string(i),d::LogicalType::INTEGER));return result;};
    auto a=attrs("a"),b=attrs("b"),z=attrs("z");
    auto left=planning_node<Source>(a),right=planning_node<Source>(b),third=planning_node<Source>(z);
    auto greater=[&](Expr attr,int value)->Expr {return compiler.bind_comparison(planning_node<c::GreaterThan>(attr,planning_node<c::Literal>(d::Value::INTEGER(value))));};
    auto less=[&](Expr attr,int value)->Expr {return compiler.bind_comparison(planning_node<c::LessThan>(attr,planning_node<c::Literal>(d::Value::INTEGER(value))));};
    auto filter=[](Ptr child,Expr condition)->Ptr {return planning_node<c::Filter>(condition,child);};
    auto common=planning_node<c::Union>(c::LogicalPlan::Children{filter(left,greater(a[0],10)),filter(right,greater(b[0],10)),filter(third,greater(z[0],10))});
    const c::ExpressionSet expected({greater(a[0],10),planning_node<c::IsNotNull>(a[0])});
    check(common->constraints({})==expected,"map every branch to first output identities before taking common constraints");
    auto disjoint=planning_node<c::Union>(c::LogicalPlan::Children{filter(left,greater(a[0],10)),filter(right,greater(b[1],10)),filter(third,greater(z[2],10))});
    check(disjoint->constraints({}).empty(),"different columns do not produce a false common filter");
    auto relaxed=planning_node<c::Union>(filter(left,greater(a[0],10)),filter(right,greater(b[0],11)));
    check(relaxed->constraints({})==c::ExpressionSet({planning_node<c::Or>(greater(a[0],10),greater(a[0],11)),planning_node<c::IsNotNull>(a[0])}),"different predicates for one column relax through OR");
    auto grouped=planning_node<c::Union>(filter(left,planning_node<c::And>(greater(a[0],10),less(a[0],20))),filter(right,planning_node<c::And>(greater(b[0],11),less(b[0],21))));
    auto grouped_expected=planning_node<c::Or>(planning_node<c::And>(greater(a[0],10),less(a[0],20)),planning_node<c::And>(greater(a[0],11),less(a[0],21)));
    check(grouped->constraints({})==c::ExpressionSet({grouped_expected,planning_node<c::IsNotNull>(a[0])}),"conjoin each column's branch predicates before OR, retaining common nonnull separately");
    auto multiple=planning_node<c::Union>(filter(left,planning_node<c::And>(greater(a[0],10),less(a[1],10))),filter(right,planning_node<c::And>(greater(b[0],11),less(b[1],11))));
    check(multiple->constraints({})==c::ExpressionSet({planning_node<c::Or>(greater(a[0],10),greater(a[0],11)),planning_node<c::Or>(less(a[1],10),less(a[1],11)),planning_node<c::IsNotNull>(a[0]),planning_node<c::IsNotNull>(a[1])}),"relax independently per shared reference, as fixed ConstraintPropagationSuite");
    auto multi_left=compiler.bind_comparison(planning_node<c::GreaterThan>(a[0],a[1]));
    auto multi_right=compiler.bind_comparison(planning_node<c::LessThan>(b[0],b[1]));
    auto multi=planning_node<c::Union>(filter(left,multi_left),filter(right,multi_right));
    check(multi->constraints({})==c::ExpressionSet({planning_node<c::IsNotNull>(a[0]),planning_node<c::IsNotNull>(a[1])}),"noncommon multi-column constraints do not participate in single-reference relaxation");
    auto disabled=planning_node<c::Union>(left,right);left->fail_output=true;right->fail_output=true;
    c::ConstraintOptions options;options.constraint_propagation_enabled=false;
    check(disabled->constraints(options).empty(),"disabled propagation skips all child/schema inference");left->fail_output=false;right->fail_output=false;
    auto malformed=planning_node<c::Union>(left,planning_node<Source>(Attrs{b[0]}));rejects([&] {malformed->constraints({});},"constraint output arity");
}
}

TEST(CatalystUnion, StructureAndOutput) {
    lemo::test::physical::owner_run([] {
        structure_and_output();
    });
}

TEST(CatalystUnion, BoundsStatsAndKeys) {
    lemo::test::physical::owner_run([] {
        bounds_stats_and_keys();
    });
}

TEST(CatalystUnion, Constraints) {
    lemo::test::physical::owner_run([] {
        constraints();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
