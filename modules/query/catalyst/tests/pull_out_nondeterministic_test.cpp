#include "lemo/catalyst/analysis/pull_out_nondeterministic.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/logical_plan_integrity.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args) {
    auto access=lemo::execution::CurrentAccess::get();
    return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);
}

using namespace lemo::catalyst;
namespace d = duckdb;
using P = LogicalPlan::Ptr;
using E = Expression::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
// Metadata only. There is no C++ RNG, UDF evaluator or partition state.
class RandomFixture final : public NondeterministicExpression<LeafExpression> {
    struct GCArgs{PreparedOrigin origin;LeafLike<Expression>::PreparedChildren children;std::tuple<int64_t> fields;};friend struct lemo::catalyst::NodeFactory<RandomFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,int64_t seed){auto origin=capture_origin();return {std::move(origin),LeafLike<Expression>::prepare_children(access,{}),{seed}};}
public:
    RandomFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:NondeterministicExpression<LeafExpression>(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{NondeterministicExpression<LeafExpression>::Trace(v);fields_.Trace(v);}
    bool nullable()const override{return false;}d::LogicalType data_type()const override{return d::LogicalType::DOUBLE;}
    std::string node_name()const override{return "MetadataRandomFixture";}
    std::string arg_string(int32_t)const override{return std::to_string(seed());}
    std::string code_arguments()const override{return arg_string(0);}JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const Expression &e)const override{return seed()==static_cast<const RandomFixture &>(e).seed();}
    size_t parameter_hash()const override{return std::hash<int64_t>{}(seed());}
    Ptr copy_with_children(Children)const override{return make_node<RandomFixture>(seed());}
private:int64_t seed()const{return fields_.get<0>();}PlanningFields<int64_t> fields_;
};
class UserFunctionFixture final : public LeafExpression, public UserDefinedExpression {
    struct GCArgs{PreparedOrigin origin;LeafLike<Expression>::PreparedChildren children;std::tuple<std::string,bool> fields;};friend struct lemo::catalyst::NodeFactory<UserFunctionFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,bool deterministic){auto origin=capture_origin();return {std::move(origin),LeafLike<Expression>::prepare_children(access,{}),{"native_udf",deterministic}};}
public:
    UserFunctionFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafExpression::Trace(v);fields_.Trace(v);}
    const std::string &name()const override{return fields_.get<0>();}bool deterministic()const override{return fields_.get<1>();}
    bool nullable()const override{return false;}d::LogicalType data_type()const override{return d::LogicalType::DOUBLE;}
    std::string node_name()const override{return "MetadataUserFunctionFixture";}
    std::string arg_string(int32_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const Expression &e)const override{return deterministic()==static_cast<const UserFunctionFixture &>(e).deterministic();}
    size_t parameter_hash()const override{return deterministic();}
    Ptr copy_with_children(Children)const override{return make_node<UserFunctionFixture>(deterministic());}
private:PlanningFields<std::string,bool> fields_;
};
class NamedRandom final : public NondeterministicExpression<LeafLike<NamedExpression>> {
    struct GCArgs{PreparedOrigin origin;LeafLike<NamedExpression>::PreparedChildren children;std::tuple<cppgc::Member<const Attribute>> fields;};friend struct lemo::catalyst::NodeFactory<NamedRandom>;
    static GCArgs prepare(PlanningOwnerAccess &access,AttributePtr a){auto origin=capture_origin();return {std::move(origin),LeafLike<NamedExpression>::prepare_children(access,{}),{access.member(a)}};}
public:
    NamedRandom(PlanningOwnerAccess &access,GCArgs &&args)noexcept:NondeterministicExpression<LeafLike<NamedExpression>>(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{NondeterministicExpression<LeafLike<NamedExpression>>::Trace(v);fields_.Trace(v);}
    const std::string &name()const override{return a()->name();}ExprId expr_id()const override{return a()->expr_id();}
    const std::vector<std::string> &qualifier()const override{return a()->qualifier();}AttributePtr to_attribute()const override{return a();}
    PlanningBorrow<const NamedExpression> new_instance()const override{return make_node<NamedRandom>(a()->with_expr_id(ExprId::new_expr_id()));}
    bool nullable()const override{return a()->nullable();}d::LogicalType data_type()const override{return a()->data_type();}
    std::string node_name()const override{return "MetadataNamedRandomFixture";}
    std::string arg_string(int32_t)const override{return name();}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const Expression &e)const override{return a()->fast_equals(*static_cast<const NamedRandom &>(e).a());}
    size_t parameter_hash()const override{return a()->hash_code();}
    Ptr copy_with_children(Children)const override{return make_node<NamedRandom>(a());}
private:AttributePtr a()const{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}PlanningFields<cppgc::Member<const Attribute>> fields_;
};
class UnaryFixture final : public UnaryNode {
    using StoredExpressions=std::vector<cppgc::Member<const Expression>>;
    struct GCArgs{PreparedOrigin origin;UnaryLike<LogicalPlan>::PreparedChildren children;std::tuple<StoredExpressions,bool,bool,bool> fields;};friend struct lemo::catalyst::NodeFactory<UnaryFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,P child,Expressions expressions,bool ready=true,bool changed_output=false,bool copy_attributes=false){auto origin=capture_origin();auto children=UnaryLike<LogicalPlan>::prepare_children(access,Children{std::move(child)});return {std::move(origin),std::move(children),{FieldCodec<Expressions>::store(access,std::move(expressions)),ready,changed_output,copy_attributes}};}
public:
    UnaryFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{UnaryNode::Trace(v);fields_.Trace(v);}
    bool resolved()const override{return ready();}
    Attributes output()const override{auto attrs=child()->output();if(changed()&&!attrs.empty())attrs[0]=attrs[0]->with_name("different");if(copies())for(auto &a:attrs)a=a->with_name(a->name());return attrs;}
    std::string node_name()const override{return "NondeterministicUnaryFixture";}
    std::string arg_string(int32_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{auto access=CurrentAccess::get();return FieldRead<StoredExpressions>::read(access,fields_.get<0>());}
    P copy_with_expressions(Expressions e)const override{return make_node<UnaryFixture>(child(),std::move(e),ready(),changed(),copies());}
    P copy_with_children(Children c)const override{return make_node<UnaryFixture>(c.at(0),expression_arguments(),ready(),changed(),copies());}
    bool same_parameters(const LogicalPlan &p)const override{const auto &other=static_cast<const UnaryFixture &>(p);if(ready()!=other.ready()||changed()!=other.changed()||copies()!=other.copies())return false;const auto a=expression_arguments(),b=other.expression_arguments();if(a.size()!=b.size())return false;for(size_t i=0;i<a.size();++i)if(!a[i]->fast_equals(*b[i]))return false;return true;}
    size_t parameter_hash()const override{size_t h=ready()^(changed()<<1)^(copies()<<2);for(const auto &e:expression_arguments())h^=e->hash_code();return h;}
private:
    bool ready()const{return fields_.get<1>();}bool changed()const{return fields_.get<2>();}bool copies()const{return fields_.get<3>();}
    PlanningFields<StoredExpressions,bool,bool,bool> fields_;
};
class UdtfFixture final : public UserDefinedGenerator {
    using StoredChildren=std::vector<cppgc::Member<const Expression>>;
    struct GCArgs{PreparedOrigin origin;std::tuple<StoredChildren,std::string> fields;};friend struct lemo::catalyst::NodeFactory<UdtfFixture>;
    static GCArgs prepare(PlanningOwnerAccess &){auto origin=capture_origin();return {std::move(origin),{StoredChildren{},"native_udtf"}};}
public:
    UdtfFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:UserDefinedGenerator(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{UserDefinedGenerator::Trace(v);fields_.Trace(v);}
    const std::string &name()const override{return fields_.get<1>();}
    PlanningChildrenView<const Expression> children()const override{return member_view(fields_.get<0>());}
    bool deterministic()const override{return false;}d::LogicalType element_schema()const override{return d::LogicalType::STRUCT({});}
    std::string node_name()const override{return "MetadataDedicatedUdtfFixture";}
    std::string arg_string(int32_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const Expression &)const override{return true;}size_t parameter_hash()const override{return 0;}
    Ptr copy_with_children(Children)const override{return make_node<UdtfFixture>();}
private:PlanningFields<StoredChildren,std::string> fields_;
};
struct Hint final:AggregateHint{
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Hint>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:Hint(PlanningOwnerAccess &access,GCArgs &&)noexcept:AggregateHint(access){}
};
class ExecutorFixture final : public RuleExecutor<LogicalPlan> {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<ExecutorFixture>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:ExecutorFixture(PlanningOwnerAccess &access,GCArgs &&)noexcept:RuleExecutor<LogicalPlan>(access){}
protected:
    std::string name()const override{return "NondeterministicResolutionFixture";}
    std::vector<Batch>batches()const override{return {{"PullOutNondeterministic",fixed_point(10,true),{make_node<PullOutNondeterministic>()}}};}
};
void rule_contracts(lemo::NativePlanningConnection owner) {
    auto connection=owner.get();lemo::CatalystExpressionCompiler compiler(*connection,AttributeSeq({}));
    auto rule=make_node<PullOutNondeterministic>();
    auto a = make_node<AttributeReference>("a", d::LogicalType::INTEGER);
    auto b = make_node<AttributeReference>("b", d::LogicalType::INTEGER);
    auto leaf = make_node<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto random = make_node<RandomFixture>(10);
    auto same_random = make_node<RandomFixture>(10);
    check(!random->deterministic() && !random->foldable() && random->fast_equals(*same_random) && !random->semantic_equals(*same_random),
          "source structural identity for nondeterministic metadata differs from semantic equality");
    auto condition = compiler.bind_comparison(make_node<GreaterThan>(random, make_node<Literal>(d::Value::DOUBLE(1))));
    auto filter = make_node<Filter>(condition, leaf);
    check(rule->apply(filter) == filter, "source no-op on filter");
    auto direct_project = make_node<Project>(Project::ProjectList{make_node<Alias>(random, "rnd")}, leaf);
    check(rule->apply(direct_project) == direct_project, "source project is already the evaluation location");
    auto order = compiler.bind_order(make_node<SortOrder>(random, SortDirection::ascending()));
    auto sort = make_node<Sort>(SortOrder::Ordering{order}, true, leaf);
    const TreeNodeTag<int64_t> source_tag{"nondeterministic_source"};
    sort->set_tag_value(source_tag, int64_t(7));
    auto pulled = CurrentAccess::get().cast<const Project>(rule->apply(sort));
    auto new_sort = pulled ? CurrentAccess::get().cast<const Sort>(pulled->child()) : nullptr;
    auto inner = new_sort ? CurrentAccess::get().cast<const Project>(new_sort->child()) : nullptr;
    check(pulled && new_sort && inner && inner->project_list().size() == 3 && pulled->output().size() == 2 && new_sort->global(),
          "source sort shape is outer Project -> Sort -> inner Project");
    check(pulled->get_tag_value(source_tag) == 7, "AnalysisHelper copies source plan tags to replacement");
    check(inner->project_list()[0] == a && inner->project_list()[1] == b &&
        pulled->project_list()[0] == a && pulled->project_list()[1] == b,
        "extraction preserves the complete original output sequence");
    auto extracted_alias = CurrentAccess::get().cast<const Alias>(inner->project_list()[2]);
    check(extracted_alias && extracted_alias->child() == random,
        "extracted alias owns the independently supplied random expression");
    auto slot = inner->project_list()[2]->to_attribute();
    check(new_sort->order()[0]->child()->fast_equals(*slot) && inner->project_list()[2]->name() == "_nondeterministic",
          "sort references the extracted named slot and hides it at the parent output");
    check(rule->apply(pulled)->fast_equals(*pulled) && make_node<ExecutorFixture>()->execute(sort)->same_result(*pulled), "source rule reaches fixed point through actual RuleExecutor");
    auto hint = make_node<Hint>();
    auto output = make_node<Alias>(same_random, "rnd");
    auto aggregate = make_node<Aggregate>(Expression::Children{random}, Aggregate::AggregateList{output}, leaf, hint);
    auto extracted = CurrentAccess::get().cast<const Aggregate>(rule->apply(aggregate));
    auto agg_child = extracted ? CurrentAccess::get().cast<const Project>(extracted->child()) : nullptr;
    auto output_alias = extracted ? CurrentAccess::get().cast<const Alias>(extracted->aggregate_expressions()[0]) : nullptr;
    check(extracted && agg_child && agg_child->project_list().size() == 3 && extracted->hint() == hint && output_alias && output_alias->expr_id() == output->expr_id(),
          "grouping extraction keeps aggregate outputs and hints and has no outer Project");
    check(extracted->grouping_expressions()[0]->fast_equals(*output_alias->child()), "structurally equal nondeterministic grouping and output reuse one slot");
    auto access=CurrentAccess::get();
    auto types=ExprUtils::GroupingTypeCheck::make(access,std::tuple{qualify_native(owner)},[](PlanningOwnerAccess &,const std::tuple<QualifiedNative<lemo::NativePlanningConnection>> &captures,const d::LogicalType &type){auto connection=std::get<0>(captures).get().get();lemo::CatalystExpressionCompiler compiler(*connection,AttributeSeq({}));return compiler.check_grouping_type(type);});
    check(!LogicalPlanIntegrity::validate_optimized_plan(aggregate, extracted, false, types), "extracted aggregate passes real full structural validation");
    auto duplicate = make_node<UnaryFixture>(leaf, Expression::Children{random, same_random}, true, false, true);
    auto duplicate_outer = CurrentAccess::get().cast<const Project>(rule->apply(duplicate));
    auto duplicate_node = duplicate_outer ? CurrentAccess::get().cast<const UnaryFixture>(duplicate_outer->child()) : nullptr;
    auto duplicate_inner = duplicate_node ? CurrentAccess::get().cast<const Project>(duplicate_node->child()) : nullptr;
    check(duplicate_inner && duplicate_inner->project_list().size() == 3 && duplicate_node->expressions()[0]->fast_equals(*duplicate_node->expressions()[1]),
          "native attribute copies compare structurally and repeated roots share final map slot");
    auto named = make_node<NamedRandom>(make_node<AttributeReference>("named", d::LogicalType::DOUBLE));
    auto named_plan = make_node<UnaryFixture>(leaf, Expression::Children{named});
    auto named_outer = CurrentAccess::get().cast<const Project>(rule->apply(named_plan));
    auto named_node = CurrentAccess::get().cast<const UnaryFixture>(named_outer->child());
    auto named_inner = CurrentAccess::get().cast<const Project>(named_node->child());
    check(named_inner->project_list()[2] == named && CurrentAccess::get().cast<const Attribute>(named_node->expressions()[0])->expr_id() == named->expr_id(),
          "named nondeterministic expression preserves its original output identity");
    auto udf = make_node<UserFunctionFixture>(false);
    auto udf_plan = make_node<UnaryFixture>(leaf, Expression::Children{udf});
    check(CurrentAccess::get().cast<const Project>(rule->apply(udf_plan)) != nullptr, "nondeterministic UDF is collected without Nondeterministic trait");
    auto deterministic_udf = make_node<UnaryFixture>(leaf, Expression::Children{make_node<UserFunctionFixture>(true)});
    check(rule->apply(deterministic_udf) == deterministic_udf, "deterministic UDF is not extracted");
    auto unresolved = make_node<UnaryFixture>(leaf, Expression::Children{random}, false);
    auto changed = make_node<UnaryFixture>(leaf, Expression::Children{random}, true, true);
    check(rule->apply(unresolved) == unresolved && rule->apply(changed) == changed, "unresolved or output-changing unary nodes are skipped");
    check(!rule->apply_locally(changed) && rule->apply_locally(unresolved).value() == unresolved,
          "source partial-function undefined and matched-identity cases remain distinct");
    auto unresolved_parent = make_node<UnaryFixture>(sort, Expression::Children{}, false);
    auto unresolved_after = CurrentAccess::get().cast<const UnaryFixture>(rule->apply(unresolved_parent));
    check(unresolved_after && !unresolved_after->resolved() && CurrentAccess::get().cast<const Project>(unresolved_after->child()),
          "unresolved local skip does not skip resolved ordinary children");
    auto scalar = make_node<ScalarSubquery>(sort);
    auto subquery_scope = make_node<Project>(Project::ProjectList{make_node<Alias>(scalar, "scalar")}, make_node<OneRowRelation>());
    check(rule->apply(subquery_scope) == subquery_scope && scalar->plan() == sort,
          "resolveOperatorsUp does not enter expression-held subquery plans");
    auto metrics = make_node<CollectMetrics>("event", CollectMetrics::Metrics{make_node<Alias>(random, "metric")}, leaf, 0);
    check(rule->apply(metrics) == metrics, "source CollectMetrics exemption");
    auto udtf = make_node<Generate>(make_node<UdtfFixture>(), std::vector<int32_t>{}, false, std::nullopt, LogicalPlan::Attributes{}, leaf);
    check(udtf->resolved() && rule->apply(udtf) == udtf, "dedicated native UDTF skip precedes same-output unary rewrite");
    auto subquery = make_node<ScalarSubquery>(sort);
    auto outer = make_node<Project>(Project::ProjectList{make_node<Alias>(subquery, "s")}, leaf);
    check(rule->apply(outer) == outer && subquery->plan() == sort, "source ordinary operator traversal does not enter embedded subquery plans");
    auto analyzed = make_node<UnaryFixture>(leaf, Expression::Children{random}); analyzed->set_analyzed();
    check(rule->apply(analyzed) == analyzed, "analyzed plan scope is skipped by source AnalysisHelper traversal");
}
} // namespace
int main() {
    try { d::DuckDB db(nullptr);auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(db));lemo::execution::PlanningHeapHost host;host.invoke([&](PlanningOwnerAccess &){auto connection=owner.get();
          auto native = lemo::bind_native_scalar(*connection, "main", "random", {});
          const auto facts = lemo::native_expression_properties(*native);
          check(facts.volatile_expression && !facts.foldable, "native random property evidence does not evaluate the function");
          rule_contracts(owner);}); std::cout << "Nondeterministic extraction source contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
