#include "gtest_runner.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/analysis/unresolved_alias.hpp"
#include "lemo/catalyst/analysis/name_resolution_error.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F f) {
    try { f(); } catch (const std::invalid_argument &) { return; }
    throw std::runtime_error("expected invalid field rejection");
}
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
class Source final:public LeafNode {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<cppgc::Member<const Attribute>,cppgc::Member<const Attribute>,bool>fields;};friend struct NodeFactory<Source>;
    static GCArgs prepare(PlanningOwnerAccess &access,AttributePtr a,AttributePtr metadata,bool ready=true){return {capture_origin(),prepare_children(access,{}),{access.member(a),access.member(metadata),ready}};}
    AttributePtr a()const{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
    AttributePtr metadata()const{auto access=CurrentAccess::get();return access.local(fields_.get<1>());}
public:
    Source(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output()const override{return {a()};}Attributes metadata_output()const override{return {metadata()};}
    bool resolved()const override{return fields_.get<2>();}
    std::optional<int64_t>max_rows()const override{return 100;}
    std::optional<int64_t>max_rows_per_partition()const override{return 34;}
    Statistics compute_stats(const StatisticsOptions&)const override{return Statistics(1200,BigInt(100),{},true);}
    DistinctKeys distinct_keys(const DistinctKeyOptions&)const override{return {ExpressionSet({a()})};}
    std::string node_name()const override{return "ObservationLateralSourceFixture";}
    std::string arg_string(int32_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions e)const override{if(!e.empty())throw std::invalid_argument("source arity");return copy_with_children({});}
    Ptr copy_with_children(Children)const override{return make<Source>(a(),metadata(),resolved());}
    bool same_parameters(const LogicalPlan&p)const override{const auto &o=static_cast<const Source&>(p);return a()->fast_equals(*o.a())&&metadata()->fast_equals(*o.metadata())&&resolved()==o.resolved();}
    size_t parameter_hash()const override{return a()->hash_code()^metadata()->hash_code()^size_t(resolved());}
private:PlanningFields<cppgc::Member<const Attribute>,cppgc::Member<const Attribute>,bool>fields_;
};
void metrics_contracts() {
    auto a = make<AttributeReference>("a", d::LogicalType::INTEGER);
    auto m = make<AttributeReference>("metadata", d::LogicalType::VARCHAR);
    auto source = make<Source>(a, m);
    auto metric = make<Alias>(a, "metric");
    auto metrics = make<CollectMetrics>("event", CollectMetrics::Metrics{metric}, source, 17);
    check(metrics->resolved() && metrics->name() == "event" && metrics->dataframe_id() == 17, "metrics source fields and resolved");
    check(!make<CollectMetrics>("", CollectMetrics::Metrics{metric}, source, 0)->resolved() &&
          !make<CollectMetrics>("evt", CollectMetrics::Metrics{}, source, 0)->resolved(), "name and metrics must be nonempty for resolution");
    auto unbound = make<UnresolvedAlias>(a);
    check(!make<CollectMetrics>("evt", CollectMetrics::Metrics{unbound}, source, 0)->resolved(), "unresolved metric is not forced");
    check(metrics->output() == source->output() && metrics->metadata_output() == source->metadata_output() &&
          metrics->produced_attributes().empty() && metrics->references() == AttributeSet(a), "metrics are expressions but not relational output");
    check(metrics->max_rows() == 100 && metrics->max_rows_per_partition() == 34 && metrics->output_ordering().empty() &&
          metrics->distinct_keys({}).empty(), "metrics source bounds and default ordering/keys");
    StatisticsOptions cbo; cbo.cbo_enabled = true;
    check(metrics->stats({}).size_in_bytes == 1200 && !metrics->stats({}).row_count, "metrics size-only default visitor");
    metrics->invalidate_stats_cache();
    auto stats = metrics->stats(cbo);
    check(stats.size_in_bytes == 1200 && stats.row_count == BigInt(100) && !stats.is_runtime, "metrics basic default visitor clears runtime facts");
    auto another = make<CollectMetrics>("event", CollectMetrics::Metrics{metric}, source, 99);
    check(!metrics->fast_equals(*another) && metrics->same_result(*another), "source canonicalization clears dataframe identity");
    auto canonical = cast<const CollectMetrics>(metrics->canonicalized());
    check(canonical && canonical->dataframe_id() == 0 && canonical->name() == "event", "canonicalize first then reset ID");
    auto replacement = make<LocalRelation>(LogicalPlan::Attributes{a});
    auto copy = cast<const CollectMetrics>(metrics->with_new_children({replacement}));
    check(copy && copy->child() == replacement && copy->metrics()[0] == metric && copy->dataframe_id() == 17, "metrics child copy preserves descriptions");
    auto new_metric = make<Alias>(make<Literal>(d::Value::INTEGER(1)), "constant");
    auto expressions = cast<const CollectMetrics>(metrics->map_expressions([&](const auto &) { return new_metric; }));
    check(expressions && expressions->metrics()[0] == new_metric && expressions->dataframe_id() == 17, "metrics expression rewrite preserves fields");
    rejects([&] { metrics->map_expressions([&](const auto &) { return make<Literal>(d::Value::INTEGER(1)); }); });
}
auto lateral_contracts() {
    auto a = make<AttributeReference>("x", d::LogicalType::INTEGER, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{"l"});
    auto b = make<AttributeReference>("x", d::LogicalType::BIGINT, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{"r"});
    auto lm = make<AttributeReference>("left_meta", d::LogicalType::INTEGER);
    auto rm = make<AttributeReference>("right_meta", d::LogicalType::INTEGER);
    auto left = make<Source>(a, lm);
    auto right_plan = make<Source>(b, rm);
    auto hint = std::make_shared<HintInfo>(HintInfo{BROADCAST});
    auto subquery = make<LateralSubquery>(right_plan, Expression::Children{a}, ExprId::new_expr_id(), Expression::Children{b}, hint);
    check(subquery->hint()!=hint && *subquery->hint()==*hint,"lateral stores complete hint value independently of caller control block");
    check(subquery->resolved() && subquery->nullable() && !subquery->foldable() && subquery->references() == AttributeSet(a), "lateral expression scope and Unevaluable");
    check(subquery->data_type().id() == d::LogicalTypeId::STRUCT && subquery->has_own_pattern(TreePattern::LATERAL_SUBQUERY) &&
          subquery->has_own_pattern(TreePattern::PLAN_EXPRESSION), "lateral native struct output and intrinsic patterns");
    auto copied_subquery = cast<const LateralSubquery>(subquery->with_new_children({b, a}));
    check(copied_subquery && copied_subquery->outer_attrs()[0] == b && copied_subquery->join_cond()[0] == a && copied_subquery->hint() && *copied_subquery->hint() == *hint,
          "lateral expression children retain outer/join split");
    auto canonical = cast<const LateralSubquery>(subquery->canonicalized());
    check(canonical && canonical->expr_id() == ExprId(0) && !canonical->hint() && canonical->plan()->is_canonicalized_plan(), "lateral canonical plan/expressions resets identity/hint");
    auto empty_subquery = make<LateralSubquery>(make<LocalRelation>(LogicalPlan::Attributes{}));
    check(empty_subquery->data_type().id() == d::LogicalTypeId::STRUCT, "lateral empty schema is a struct, not the scalar zero-column error");
    auto changed_hint = cast<const LateralSubquery>(subquery->with_new_hint({}));
    check(changed_hint && !changed_hint->hint() && changed_hint->expr_id() == subquery->expr_id(), "lateral withNewHint preserves identity");
    auto changed_outer = cast<const LateralSubquery>(subquery->with_new_outer_attrs({b}));
    check(changed_outer && changed_outer->outer_attrs()[0] == b && changed_outer->join_cond()[0] == b && changed_outer->hint() && *changed_outer->hint() == *hint, "lateral withNewOuterAttrs");
    auto join = make<LateralJoin>(left, subquery, make<LeftOuter>(), std::nullopt);
    check(join->children().size() == 1 && join->children()[0] == left && join->subqueries().size() == 1 &&
          join->subqueries()[0] == right_plan, "lateral right is an expression-held plan, never a second ordinary child");
    const QueryPlan<LogicalPlan> &query_base = *join;
    const LogicalPlan &logical_base = *join;
    check(query_base.all_attributes().size() == 2 && logical_base.children_resolved() && join->resolved(), "source overridable base contracts dispatch laterally");
    auto output = join->output();
    check(output.size() == 2 && !output[0]->nullable() && output[1]->nullable() && output[1]->expr_id() == b->expr_id() &&
          !join->all_attributes()[1]->nullable(), "left outer changes right output nullability but not input attributes");
    check(join->metadata_output() == left->metadata_output(), "right metadata is available for resolution but not ordinary unary metadata output");
    for (const JoinType::Ptr &type : std::vector<JoinType::Ptr>{make<Inner>(), make<Cross>()}) {
        auto inner = make<LateralJoin>(left, subquery, type, make<Literal>(d::Value::BOOLEAN(true)));
        check(inner->resolved() && !inner->output()[1]->nullable(), "inner and cross lateral preserve right output nullability");
    }
    auto equivalent_subquery = make<LateralSubquery>(right_plan, subquery->outer_attrs(), ExprId::new_expr_id(), subquery->join_cond());
    auto equivalent_join = make<LateralJoin>(left, equivalent_subquery, make<LeftOuter>(), std::nullopt);
    check(join->same_result(*equivalent_join), "lateral query-plan canonicalization normalizes expression-held identity and input scope");
    check(join->produced_attributes() == AttributeSet(b) && join->references() == AttributeSet(a) && join->missing_input().empty(), "right output produced locally and outer attrs remain inputs");
    const auto resolver = [](const std::string &x, const std::string &y) { return x == y; };
    check(join->resolve_children({"r", "x"}, resolver)->expr_id() == b->expr_id() &&
          join->resolve_children({"right_meta"}, resolver)->expr_id() == rm->expr_id(), "lateral resolution includes right normal and metadata output");
    try { join->resolve_children({"x"}, resolver); throw std::logic_error("expected ambiguous lateral name"); }
    catch (const NameResolutionError &e) { check(e.condition == "AMBIGUOUS_REFERENCE", "source ambiguity is propagated"); }
    check(!join->max_rows() && !join->max_rows_per_partition() && join->distinct_keys({}).empty(), "lateral join has no child row bound or unique-key guarantee");
    check(join->stats({}).size_in_bytes == 1200, "source default statistics sees only ordinary left child");
    auto replaced = cast<const LateralJoin>(join->with_new_children({right_plan}));
    check(replaced && replaced->right() == subquery && replaced->join_type() == join->join_type(), "lateral ordinary child copy retains right expression");
    auto new_subquery = cast<const LateralSubquery>(subquery->with_new_plan(left));
    auto rewritten = cast<const LateralJoin>(join->map_expressions([&](const Expression::Ptr &e) -> Expression::Ptr {
        return e == subquery ? new_subquery : e;
    }));
    check(rewritten && rewritten->right() == new_subquery && !rewritten->duplicate_resolved(), "lateral expression rewrite carries right plan and duplicate output IDs are detected");
    auto unresolved_right = make<LateralSubquery>(make<Source>(b, rm, false));
    auto unresolved = make<LateralJoin>(left, unresolved_right, make<Inner>(), std::nullopt);
    check(!static_cast<const LogicalPlan &>(*unresolved).children_resolved() && !unresolved->resolved(), "right subquery participates in childrenResolved despite unary ordinary tree");
    auto bad_condition = make<LateralJoin>(left, subquery, make<Cross>(), make<Literal>(d::Value::INTEGER(1)));
    check(!bad_condition->resolved(), "condition must resolve to native boolean");
    rejects([&] { make<LateralJoin>(left, subquery, make<RightOuter>(), std::nullopt); });
    rejects([&] { make<LateralJoin>(left, subquery, make<NaturalJoin>(make<Inner>()), std::nullopt); });
    check(join->has_own_pattern(TreePattern::LATERAL_JOIN), "lateral source pattern");
    return join;
}
} // namespace

TEST(ObservationLateral, MetricsContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { metrics_contracts(); });
}

TEST(ObservationLateral, LateralContractsAcrossCollection) {
    lemo::execution::PlanningHeapHost heap;auto root=heap.export_root([](PlanningOwnerAccess &){return lateral_contracts();});heap.collect();heap.invoke([&](PlanningOwnerAccess &access){auto join=access.borrow(root);check(join->resolved() && join->right()->hint() && *join->right()->hint()==HintInfo{BROADCAST} && join->subqueries().size()==1 && join->clone()->fast_equals(*join),"Root retains lateral held plan, hint and ordinary child across frames");});
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
