#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <iostream>

namespace {
namespace c=lemo::catalyst; namespace d=duckdb;
using lemo::test::planning_node;using lemo::test::planning_cast;
using Expr=c::Expression::Ptr; using Ptr=c::LogicalPlan::Ptr;
void check(bool v,const char *m) { if(!v)throw std::runtime_error(m); }
template<class F>void rejects(F f,const std::string &text) {
    try { f(); } catch(const std::exception &e) { if(std::string(e.what()).find(text)!=std::string::npos)return; throw; }
    throw std::runtime_error("expected error: "+text);
}
class Source final : public c::LeafNode {
    using Output=c::FieldCodec<Attributes>::Stored;using Stats=c::FieldCodec<c::Statistics>::Stored;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<Output,Stats> fields;};friend struct c::NodeFactory<Source>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Attributes attrs,c::Statistics stats=c::Statistics(40,10)){return {capture_origin(),prepare_children(access,{}),{c::FieldCodec<Attributes>::store(access,std::move(attrs)),c::FieldCodec<c::Statistics>::store(access,std::move(stats))}};}
    c::Statistics statistics()const{auto access=c::CurrentAccess::get();return c::FieldRead<Stats>::read(access,fields_.get<1>());}
public:
    Source(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{LeafNode::Trace(visitor);fields_.Trace(visitor);}
    c::Statistics compute_stats(const c::StatisticsOptions &) const override { return statistics(); }
    Attributes output() const override { auto access=c::CurrentAccess::get();return c::FieldRead<Output>::read(access,fields_.get<0>()); }
    std::optional<int64_t> max_rows() const override { return 12; }
    std::optional<int64_t> max_rows_per_partition() const override { return 5; }
    c::SortOrder::Ordering output_ordering() const override { return {planning_node<c::SortOrder>(output().at(0),c::SortDirection::ascending())}; }
    c::DistinctKeys distinct_keys(const c::DistinctKeyOptions &o) const override {
        return o.propagate_distinct_keys_enabled ? c::DistinctKeys{c::ExpressionSet({output().at(0)})} : c::DistinctKeys{};
    }
    std::string node_name() const override { return "FilterSourceFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return planning_node<Source>(output(),statistics()); }
    bool same_parameters(const c::LogicalPlan &other) const override { return output().at(0)->fast_equals(*static_cast<const Source &>(other).output().at(0)); }
    size_t parameter_hash() const override { return output().at(0)->hash_code(); }
    Ptr copy_with_children(Children) const override { return planning_node<Source>(output(),statistics()); }
private:c::PlanningFields<Output,Stats> fields_;
};
class Query final : public c::SubqueryExpression<c::LogicalPlan> {
    using Base=c::SubqueryExpression<c::LogicalPlan>;
    struct GCArgs{PreparedBase base;};friend struct c::NodeFactory<Query>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,PlanPtr p,Expressions outer={}){return {prepare_base(access,std::move(p),std::move(outer),c::ExprId(1),{},std::shared_ptr<const c::HintInfo>{})};}
public:
    Query(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:Base(access,std::move(args.base)){}
    bool nullable() const override { return true; }
    d::LogicalType data_type() const override { return d::LogicalType::BOOLEAN; }
    c::PlanningBorrow<const c::PlanExpression<c::LogicalPlan>> with_new_plan(PlanPtr p) const override { return planning_node<Query>(std::move(p),outer_attrs()); }
    c::PlanningBorrow<const SubqueryExpression> with_new_outer_attrs(Expressions e) const override { return planning_node<Query>(plan(),std::move(e)); }
    c::PlanningBorrow<const SubqueryExpression> with_new_hint(std::shared_ptr<const c::HintInfo>) const override { throw std::logic_error("unused fixture hint"); }
    std::string node_name() const override { return "FilterQueryFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &other) const override { return plan()->fast_equals(*static_cast<const Query &>(other).plan()); }
    size_t parameter_hash() const override { return plan()->hash_code(); }
    Expr copy_with_children(Children children) const override { return planning_node<Query>(plan(),std::move(children)); }
};
void canonical_contracts() {
    auto a=planning_node<c::AttributeReference>("a",d::LogicalType::BOOLEAN);
    auto b=planning_node<c::AttributeReference>("b",d::LogicalType::BOOLEAN);
    auto z=planning_node<c::AttributeReference>("z",d::LogicalType::BOOLEAN,false);
    auto left=planning_node<c::And>(a,planning_node<c::And>(b,z));
    auto right=planning_node<c::And>(planning_node<c::And>(z,a),b);
    check(left->semantic_equals(*right),"associative commutative AND canonical form");
    auto multi=planning_cast<const c::MultiCommutativeOp>(left->canonicalized());
    check(multi && multi->children().size()==3 && multi->nullable() && multi->data_type()==d::LogicalType::BOOLEAN,"default threshold 3 uses typed nullable MultiCommutativeOp");
    check(!multi->foldable() && !multi->eval_mode() && multi->op_class()==std::type_index(typeid(c::And)),"Multi is an unevaluable descriptor with operator identity");
    auto other=planning_node<c::Or>(z,planning_node<c::Or>(a,b));
    check(!left->semantic_equals(*other) && other->semantic_equals(*planning_node<c::Or>(b,planning_node<c::Or>(z,a))),"AND and OR remain separate commutative families");
    auto mixed=planning_node<c::And>(a,other);
    check(c::PredicateHelper::split_conjunctive_predicates(mixed)==c::Expression::Children({a,other}),"conjunctive split does not descend through OR");
    check(c::PredicateHelper::split_disjunctive_predicates(other)==c::Expression::Children({z,a,b}),"disjunctive split preserves source left to right order");
    auto gather=c::CommutativeExpression::gather_commutative(left,[](const c::Expression &e)->std::optional<c::Expression::Children> {
        if(const auto *v=dynamic_cast<const c::And *>(&e))return v->children().to_vector(); return {};
    });
    check(gather.size()==3 && gather[0]->semantic_equals(*a) && gather[1]->semantic_equals(*b) && gather[2]->semantic_equals(*z),"SPARK-49977 breadth first gathering canonicalizes leaf operands");
    for(int limit : {-1,0,1,3,100}) {
        c::CommutativeOptions options{limit};
        auto l=planning_node<c::And>(a,planning_node<c::And>(b,z,options),options);
        auto r=planning_node<c::And>(z,planning_node<c::And>(a,b,options),options);
        check(l->semantic_equals(*r),"canonical equality under query threshold snapshots");
        check(bool(planning_cast<const c::MultiCommutativeOp>(l->canonicalized()))==(limit<=3),"threshold boundary including nonpositive SQLConf values");
    }
    auto duplicate=planning_node<c::And>(a,planning_node<c::And>(a,b));
    check(duplicate->canonicalized()->children().size()==3,"canonical gathering preserves duplicate operands");
    check(!planning_node<c::And>(a,planning_node<c::Literal>(d::Value::INTEGER(1)))->resolved(),"boolean input requirement rejects mismatched native type");
    check(left->sql().find("AND")!=std::string::npos && multi->to_json().find("opClass")!=std::string::npos,"SQL and canonical JSON diagnostics");

}
void canonical_lifetime() {
    lemo::execution::PlanningHeapHost host;
    lemo::execution::PlanningRoot<const c::MultiCommutativeOp> canonical;
    lemo::execution::PlanningObjectIdentity original;
    host.invoke([&](c::PlanningOwnerAccess &access){
        auto a=planning_node<c::AttributeReference>("a",d::LogicalType::BOOLEAN);
        auto b=planning_node<c::AttributeReference>("b",d::LogicalType::BOOLEAN);
        auto root=planning_node<c::And>(a,planning_node<c::And>(a,b));
        original=access.identity_key(root);
        canonical=access.export_root(planning_cast<const c::MultiCommutativeOp>(root->canonicalized()));
    });
    host.collect();
    host.invoke([&](c::PlanningOwnerAccess &access){
        auto multi=access.borrow(canonical);
        check(access.matches_identity(original,multi->original_root()),"canonical Member retains the exact originalRoot after external root release and GC");
        check(multi->data_type()==d::LogicalType::BOOLEAN,"canonical description survives original root lifetime");
    });
    canonical.reset();host.collect();host.close();
}
void filter_contracts() {
    auto a=planning_node<c::AttributeReference>("a",d::LogicalType::BOOLEAN);
    auto source=planning_node<Source>(c::LogicalPlan::Attributes{a});
    auto f=planning_node<c::Filter>(a,source);
    check(f->resolved() && f->same_output(*source) && f->max_rows()==12 && f->max_rows_per_partition()==5,"Filter forwards output and independent bounds");
    check(f->output_ordering()[0]->fast_equals(*source->output_ordering()[0]) && f->distinct_keys({})==source->distinct_keys({}),"Filter ordering and typed distinct-key visitor propagation");
    check(f->distinct_keys({false}).size()==1,"distinct-key first successful lazy read retains original enabled snapshot");
    check(planning_node<c::Filter>(a,source)->distinct_keys({false}).empty(),"independent Filter honors disabled key propagation");
    auto no=planning_node<c::Filter>(c::Literal::false_literal(),source);
    check(no->max_rows()==0 && no->max_rows_per_partition()==0,"literal FALSE bounds zero");
    auto null=planning_node<c::Literal>(d::Value(d::LogicalType::BOOLEAN));
    check(planning_node<c::Filter>(null,source)->max_rows()==12,"NULL predicate does not broaden source false-literal special case");
    auto integer=planning_node<c::Filter>(planning_node<c::Literal>(d::Value::INTEGER(0)),source);
    check(integer->resolved() && integer->max_rows()==12,"Filter resolution leaves boolean condition enforcement to CheckAnalysis");
    auto correlated=planning_node<Query>(source,c::Expression::Children{a});
    auto condition=planning_node<c::And>(a,correlated);
    auto with_query=planning_node<c::Filter>(condition,source);
    auto constraints=with_query->constraints({});
    check(constraints.contains(a) && !constraints.contains(correlated),"Filter splits conjunctions and excludes correlated subquery predicates");
    auto disjunction=planning_node<c::Or>(a,correlated);
    check(planning_node<c::Filter>(disjunction,source)->constraints({}).empty(),"entire correlated OR conjunct excluded");
    check(planning_node<c::Filter>(a,source)->constraints({false}).empty(),"constraint propagation disabled remains empty");
    auto cloned=planning_cast<const c::Filter>(f->clone());
    check(cloned && cloned->fast_equals(*f) && cloned->has_own_pattern(c::TreePattern::FILTER),"Filter clone and intrinsic tree pattern");
    auto changed=f->transform_expressions([](const Expr &e)->std::optional<Expr> { if(dynamic_cast<const c::AttributeReference *>(&*e))return c::Literal::false_literal();return {}; });
    check(planning_cast<const c::Filter>(changed)->max_rows()==0 && f->max_rows()==12,"condition rewrite invalidates derived bounds immutably");
    auto size_only=f->stats({});
    check(size_only.size_in_bytes==40 && !size_only.row_count && size_only.attribute_stats.size()==0 && !size_only.is_runtime,"Filter size-only estimate drops unestimated facts");
    check(f->stats({true})==size_only,"Filter statistics cache preserves first successful configuration snapshot");
    c::ColumnStat column;column.distinct_count=c::BigInt(2);
    auto rich_source=planning_node<Source>(c::LogicalPlan::Attributes{a},c::Statistics(90,4,c::AttributeMap<c::ColumnStat>({{a,column}}),true));
    check(planning_node<c::Filter>(a,rich_source)->stats({})==c::Statistics(90),"size-only Filter strips nonempty column statistics and runtime marker");
    c::BigInt huge=c::BigInt(1)<<190;
    auto huge_source=planning_node<Source>(c::LogicalPlan::Attributes{a},c::Statistics(huge));
    check(planning_node<c::Filter>(a,huge_source)->stats({}).size_in_bytes==huge,"size-only Filter preserves arbitrary precision bytes");
    check(no->stats({}).size_in_bytes==40,"size-only FALSE Filter does not apply CBO selectivity");
    auto zero_source=planning_node<Source>(c::LogicalPlan::Attributes{a},c::Statistics(0,0));
    check(planning_node<c::Filter>(a,zero_source)->stats({}).size_in_bytes==1,"Filter size-only clamps zero bytes exactly as source unary fallback");
    auto unknown=planning_node<Source>(c::LogicalPlan::Attributes{a},c::Statistics(71));
    check(planning_node<c::Filter>(a,unknown)->stats({true})==c::Statistics(71),"unknown child row count uses exact size-only CBO fallback");
    auto cbo=planning_node<c::Filter>(a,source);
    check(cbo->stats({true})==c::Statistics(90,10),"unsupported Boolean attribute condition uses conservative CBO rows and native output width");
    check(cbo->stats({})==c::Statistics(90,10),"successful CBO estimate retains the source lazy statistics snapshot");
}
void native_boolean() {
    d::DuckDB database(nullptr);d::Connection connection(database);lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
    const std::vector<d::Value> values{d::Value::BOOLEAN(true),d::Value::BOOLEAN(false),d::Value(d::LogicalType::BOOLEAN)};
    const int and_expected[3][3]={{1,0,-1},{0,0,0},{-1,0,-1}};
    const int or_expected[3][3]={{1,1,1},{1,0,-1},{1,-1,-1}};
    for(size_t i=0;i<3;++i)for(size_t j=0;j<3;++j)for(bool conjunction : {false,true}) {
        Expr l=planning_node<c::Literal>(values[i]),r=planning_node<c::Literal>(values[j]);
        Expr expression=conjunction?Expr(planning_node<c::And>(l,r)):Expr(planning_node<c::Or>(l,r));
        auto native=compiler.compile(expression);
        check(native->GetExpressionClass()==d::ExpressionClass::BOUND_CONJUNCTION,"compiles to native conjunction, no custom evaluation");
        auto value=compiler.evaluate_constant(expression);int expected=conjunction?and_expected[i][j]:or_expected[i][j];
        check(expected<0?value.IsNull():!value.IsNull()&&value.GetValue<bool>()==bool(expected),"complete native three-valued AND/OR matrix");
    }
    auto a=planning_node<c::AttributeReference>("a",d::LogicalType::BOOLEAN);
    auto b=planning_node<c::AttributeReference>("b",d::LogicalType::BOOLEAN);
    lemo::CatalystExpressionCompiler slots(connection,c::AttributeSeq({a,b}));
    d::DataChunk batch;batch.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::BOOLEAN,d::LogicalType::BOOLEAN});batch.SetChildCardinality(9);
    for(size_t i=0;i<3;++i)for(size_t j=0;j<3;++j) { batch.SetValue(0,i*3+j,values[i]);batch.SetValue(1,i*3+j,values[j]); }
    for(bool conjunction : {false,true}) {
        auto native=slots.compile(conjunction?Expr(planning_node<c::And>(a,b)):Expr(planning_node<c::Or>(a,b)));
        connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*connection.context,*native);d::Vector output(d::LogicalType::BOOLEAN);executor.ExecuteExpression(batch,output);
            for(size_t i=0;i<3;++i)for(size_t j=0;j<3;++j) {
                auto value=output.GetValue(i*3+j);int expected=conjunction?and_expected[i][j]:or_expected[i][j];
                check(expected<0?value.IsNull():!value.IsNull()&&value.GetValue<bool>()==bool(expected),"native bound input batch preserves three-valued conjunction results");
            }
        });
    }
    auto bad=compiler.bind_cast(planning_node<c::Cast>(planning_node<c::Literal>(d::Value("bad")),d::LogicalType::BOOLEAN));
    rejects([&]{compiler.evaluate_constant(planning_node<c::And>(c::Literal::false_literal(),bad));},"Could not convert");
    auto canonical=planning_node<c::And>(c::Literal::true_literal(),planning_node<c::And>(c::Literal::false_literal(),c::Literal::true_literal()))->canonicalized();
    rejects([&]{compiler.compile(canonical);},"Unsupported Catalyst");
}
}
int main() { try { lemo::test::initialize_planner_conf();lemo::test::physical::owner_run([]{canonical_contracts();filter_contracts();native_boolean();});canonical_lifetime();std::cout<<"Filter and boolean contracts passed\n";return 0; } catch(const std::exception &e) { std::cerr<<e.what()<<'\n';return 1; } }
