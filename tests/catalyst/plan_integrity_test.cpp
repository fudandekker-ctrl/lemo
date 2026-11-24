#include "cspark/catalyst/plans/logical/logical_plan_integrity.hpp"
#include "cspark/catalyst/plans/logical/plan_helper.hpp"
#include "cspark/catalyst/plans/logical/udtf.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/planning_connection.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using P = LogicalPlan::Ptr;
using E = Expression::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void analysis_error(F action, const std::string &condition, const std::string &state) {
    try { action(); } catch (const AnalysisException &e) {
        check(e.condition == condition && e.sql_state == state, "source analysis error identity"); return;
    }
    throw std::runtime_error("expected analysis error " + condition);
}
class Function final : public AggregateFunction {
    using StoredChildren=std::vector<cppgc::Member<const Expression>>;
    struct GCArgs{PreparedOrigin origin;std::tuple<StoredChildren> fields;};friend struct cspark::catalyst::NodeFactory<Function>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children args){auto origin=capture_origin();StoredChildren stored;for(const auto &arg:args)stored.push_back(access.member(arg));return {std::move(origin),{std::move(stored)}};}
public:
    Function(PlanningOwnerAccess &access,GCArgs &&args)noexcept:AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    PlanningChildrenView<const Expression> children()const override{return member_view(fields_.get<0>());}
    void Trace(cppgc::Visitor *v)const override{AggregateFunction::Trace(v);fields_.Trace(v);}
    bool nullable() const override { return true; }
    d::LogicalType data_type() const override { return d::LogicalType::BOOLEAN; }
    d::LogicalType agg_buffer_schema() const override { return d::LogicalType::STRUCT({{"state", d::LogicalType::BIGINT}}); }
    BufferAttributes agg_buffer_attributes() const override { return {}; }
    BufferAttributes input_agg_buffer_attributes() const override { return {}; }
    std::string node_name() const override { return "MetadataAggregateFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children c) const override { return NodeFactory<Function>::make(CurrentAccess::get(),std::move(c)); }
private:
    PlanningFields<StoredChildren> fields_;
};
PlanningBorrow<const AggregateExpression> agg(E argument, std::optional<E> filter = {}) {
    return NodeFactory<Function>::make(CurrentAccess::get(),Expression::Children{std::move(argument)})->to_aggregate_expression(false, std::move(filter));
}
class Nondeterministic final : public LeafExpression {
    struct GCArgs{PreparedOrigin origin;LeafLike<Expression>::PreparedChildren children;};friend struct cspark::catalyst::NodeFactory<Nondeterministic>;
    static GCArgs prepare(PlanningOwnerAccess &access){auto origin=capture_origin();return {std::move(origin),LeafLike<Expression>::prepare_children(access,{})};}
public:
    Nondeterministic(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafExpression(access,std::move(args.origin),std::move(args.children)){}
    bool deterministic() const override { return false; }
    bool nullable() const override { return false; }
    d::LogicalType data_type() const override { return d::LogicalType::BOOLEAN; }
    std::string node_name() const override { return "MetadataNondeterministicFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return NodeFactory<Nondeterministic>::make(CurrentAccess::get()); }
};
class Node final : public UnaryNode {
    using StoredExpressions=std::vector<cppgc::Member<const Expression>>;
    using StoredOutput=std::optional<std::vector<cppgc::Member<const Attribute>>>;
    struct GCArgs{PreparedOrigin origin;UnaryLike<LogicalPlan>::PreparedChildren children;std::tuple<StoredExpressions,bool,StoredOutput> fields;};friend struct cspark::catalyst::NodeFactory<Node>;
    static GCArgs prepare(PlanningOwnerAccess &access,P child,Expressions expressions={},bool ready=true,std::optional<Attributes> output={}){
        Children raw{std::move(child)};auto origin=capture_origin();auto children=UnaryLike<LogicalPlan>::prepare_children(access,std::move(raw));
        return {std::move(origin),std::move(children),{FieldCodec<Expressions>::store(access,std::move(expressions)),ready,FieldCodec<std::optional<Attributes>>::store(access,std::move(output))}};
    }
public:
    Node(PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{UnaryNode::Trace(v);fields_.Trace(v);}
    Attributes output()const override{return declared_output().value_or(child()->output());}
    bool resolved() const override { return ready(); }
    std::string node_name() const override { return "IntegrityNodeFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return expressions(); }
    P copy_with_expressions(Expressions e) const override { return NodeFactory<Node>::make(CurrentAccess::get(),child(), std::move(e), ready(), declared_output()); }
    P copy_with_children(Children c) const override { return NodeFactory<Node>::make(CurrentAccess::get(),c.at(0), expressions(), ready(), declared_output()); }
    bool same_parameters(const LogicalPlan &p) const override {
        const auto &other = static_cast<const Node &>(p); return ready() == other.ready() && declared_output() == other.declared_output();
    }
    size_t parameter_hash() const override { return ready() ? 1 : 0; }
private:
    Expressions expressions()const{auto access=CurrentAccess::get();return FieldRead<StoredExpressions>::read(access,fields_.get<0>());}
    bool ready()const{return fields_.get<1>();}
    std::optional<Attributes> declared_output()const{auto access=CurrentAccess::get();return FieldRead<StoredOutput>::read(access,fields_.get<2>());}
    PlanningFields<StoredExpressions,bool,StoredOutput> fields_;
};
class GeneratorFixture final : public Generator {
    using StoredChildren=std::vector<cppgc::Member<const Expression>>;
    struct GCArgs{PreparedOrigin origin;std::tuple<StoredChildren> fields;};friend struct cspark::catalyst::NodeFactory<GeneratorFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,E input){auto origin=capture_origin();return {std::move(origin),{StoredChildren{access.member(input)}}};}
public:
    GeneratorFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Generator(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    PlanningChildrenView<const Expression> children()const override{return member_view(fields_.get<0>());}
    void Trace(cppgc::Visitor *v)const override{Generator::Trace(v);fields_.Trace(v);}
    d::LogicalType element_schema() const override { return d::LogicalType::STRUCT({{"flag", d::LogicalType::BOOLEAN}}); }
    std::string node_name() const override { return "MetadataGeneratorFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children c) const override { return NodeFactory<GeneratorFixture>::make(CurrentAccess::get(),c.at(0)); }
private:
    PlanningFields<StoredChildren> fields_;
};
class UdtfFixture final : public BaseEvalUDTF {
    using StoredOutput=std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs{PreparedOrigin origin;UnaryLike<LogicalPlan>::PreparedChildren children;std::tuple<cppgc::Member<const Generator>,StoredOutput> fields;};friend struct cspark::catalyst::NodeFactory<UdtfFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,P child,PlanningBorrow<const Generator> function,Attributes result){Children raw{std::move(child)};auto origin=capture_origin();auto children=UnaryLike<LogicalPlan>::prepare_children(access,std::move(raw));return {std::move(origin),std::move(children),{access.member(function),FieldCodec<Attributes>::store(access,std::move(result))}};}
public:
    UdtfFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:BaseEvalUDTF(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{BaseEvalUDTF::Trace(v);fields_.Trace(v);}
    PlanningBorrow<const Generator> udtf()const override{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
    Attributes required_child_output() const override { return child()->output(); }
    Attributes result_attrs() const override { return result(); }
    std::string node_name() const override { return "MetadataUdtfFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {udtf()}; }
    P copy_with_expressions(Expressions) const override { return copy_with_children({child()}); }
    P copy_with_children(Children c) const override { return NodeFactory<UdtfFixture>::make(CurrentAccess::get(),c.at(0), udtf(), result()); }
    bool same_parameters(const LogicalPlan &p) const override { return udtf()->fast_equals(*static_cast<const UdtfFixture &>(p).udtf()); }
    size_t parameter_hash() const override { return udtf()->hash_code(); }
private:
    Attributes result()const{auto access=CurrentAccess::get();return FieldRead<StoredOutput>::read(access,fields_.get<1>());}
    PlanningFields<cppgc::Member<const Generator>,StoredOutput> fields_;
};
class BreakPlan final : public Rule<LogicalPlan> {
    struct GCArgs{std::string name;std::tuple<bool> fields;};friend struct cspark::catalyst::NodeFactory<BreakPlan>;
    static GCArgs prepare(PlanningOwnerAccess &,bool unresolved){return {"tests.BreakValidatedPlan",{unresolved}};}
public:
    BreakPlan(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Rule(access,std::move(args.name)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Rule::Trace(v);fields_.Trace(v);}
    P apply(const P &p) const override {
        auto output = p->output(); if (!unresolved()) output[0] = output[0]->with_name("changed");
        return NodeFactory<Node>::make(CurrentAccess::get(),p, LogicalPlan::Expressions{}, !unresolved(), output);
    }
private:
    bool unresolved()const{return fields_.get<0>();}
    PlanningFields<bool> fields_;
};
// Tests the real full/lightweight validator with RuleExecutor; does not claim
// the still-unported Optimizer catalog, rule catalog or complete batches.
class ExecutorFixture final : public RuleExecutor<LogicalPlan> {
    using StoredCheck=FieldCodec<ExprUtils::GroupingTypeCheck>::Stored;
    struct GCArgs{std::tuple<bool,StoredCheck> fields;};friend struct cspark::catalyst::NodeFactory<ExecutorFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,bool full,ExprUtils::GroupingTypeCheck check){return {{full,FieldCodec<ExprUtils::GroupingTypeCheck>::store(access,check)}};}
public:
    ExecutorFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name() const override { return "FullIntegrityFixture"; }
    RuleExecutorSettings settings() const override {
        RuleExecutorSettings s; s.full_validation = full(); s.lightweight_validation = !full(); return s;
    }
    std::vector<Batch> batches() const override { return {{"Validation", once, {NodeFactory<BreakPlan>::make(CurrentAccess::get(),!full())}}}; }
    std::optional<std::string> validate_plan_changes(const P &p, const P &n) const override { return LogicalPlanIntegrity::validate_optimized_plan(p, n, false, check_types()); }
    std::optional<std::string> validate_plan_changes_lightweight(const P &p, const P &n) const override { return LogicalPlanIntegrity::validate_optimized_plan(p, n, true, check_types()); }
private:
    bool full()const{return fields_.get<0>();}
    ExprUtils::GroupingTypeCheck check_types()const{auto access=CurrentAccess::get();return FieldRead<StoredCheck>::read(access,fields_.get<1>());}
    PlanningFields<bool,StoredCheck> fields_;
};
void aggregation(const ExprUtils::GroupingTypeCheck &types) {
    auto a = NodeFactory<AttributeReference>::make(CurrentAccess::get(),"a", d::LogicalType::BOOLEAN);
    auto b = NodeFactory<AttributeReference>::make(CurrentAccess::get(),"b", d::LogicalType::BOOLEAN);
    auto leaf = NodeFactory<LocalRelation>::make(CurrentAccess::get(),LogicalPlan::Attributes{a, b});
    const auto make = [&](Expression::Children grouping, E expression) {
        return NodeFactory<Aggregate>::make(CurrentAccess::get(),std::move(grouping), Aggregate::AggregateList{NodeFactory<Alias>::make(CurrentAccess::get(),std::move(expression), "out")}, leaf);
    };
    auto valid = make({a}, agg(b)); ExprUtils::assert_valid_aggregation(*valid, types);
    check(!LogicalPlanIntegrity::validate_aggregate_expressions(valid, types), "valid grouped native type and aggregate expression");
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({}, a), types); }, "MISSING_GROUP_BY", "42803");
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({a}, b), types); }, "MISSING_AGGREGATION", "42803");
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({}, agg(agg(a))), types); }, "NESTED_AGGREGATE_FUNCTION", "42607");
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({agg(a)}, Literal::true_literal()), {}); }, "GROUP_BY_AGGREGATE", "42903");
    auto random = NodeFactory<Nondeterministic>::make(CurrentAccess::get());
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({a}, a), ExprUtils::GroupingTypeCheck::make(CurrentAccess::get(),std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const d::LogicalType &){return TypeCheckResult{TypeCheckResult::Kind::DataTypeMismatch,"native type rejection",{}};})); }, "GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE", "42822");
    auto nondeterministic_group = make({random}, Literal::true_literal());
    try { LogicalPlanIntegrity::validate_aggregate_expressions(nondeterministic_group, types);
          throw std::runtime_error("expected internal grouping invariant failure"); }
    catch (const CatalystInternalError &e) { check(e.condition == "INTERNAL_ERROR" && e.sql_state == "XX000",
          "internal failures escape analysis-only integrity conversion"); }
    Origin origin; origin.line = 31;
    auto located = CurrentOrigin::with_origin(origin, [&] { return make({}, a); });
    try { ExprUtils::assert_valid_aggregation(*located, types); throw std::runtime_error("expected located analysis error"); }
    catch (const AnalysisException &e) { check(e.origin.line == 31, "MISSING_GROUP_BY preserves Aggregate origin"); }
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({}, agg(random)), types); }, "AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION", "42845");
    auto bad_group = make({random}, Literal::true_literal());
    try { LogicalPlanIntegrity::validate_aggregate_expressions(bad_group, types); throw std::runtime_error("expected internal error"); }
    catch (const CatalystInternalError &) {}
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*bad_group, ExprUtils::GroupingTypeCheck::make(CurrentAccess::get(),std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const d::LogicalType &){return TypeCheckResult{TypeCheckResult::Kind::Failure,"fixture rejected",{}};})); },
                   "GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE", "42822");
    auto grouped_expression = NodeFactory<Not>::make(CurrentAccess::get(),a);
    ExprUtils::assert_valid_aggregation(*make({grouped_expression}, NodeFactory<Not>::make(CurrentAccess::get(),a)), types);
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({grouped_expression}, a), types); }, "MISSING_AGGREGATION", "42803");
    auto scalar = NodeFactory<ScalarSubquery>::make(CurrentAccess::get(),leaf, Expression::Children{a});
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({a}, scalar), types); }, "SCALAR_SUBQUERY_IS_IN_GROUP_BY_OR_AGGREGATE_FUNCTION", "0A000");
    ExprUtils::assert_valid_aggregation(*make({scalar}, scalar), types);
    auto join_only_scalar = NodeFactory<ScalarSubquery>::make(CurrentAccess::get(),leaf, Expression::Children{}, ExprId::new_expr_id(), Expression::Children{a});
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({a}, join_only_scalar), types); }, "SCALAR_SUBQUERY_IS_IN_GROUP_BY_OR_AGGREGATE_FUNCTION", "0A000");
    ExprUtils::assert_valid_aggregation(*make({}, agg(Literal::true_literal(), agg(b))), types);
    auto spec = NodeFactory<WindowSpecDefinition>::make(CurrentAccess::get(),Expression::Children{}, SortOrder::Ordering{},
        NodeFactory<SpecifiedWindowFrame>::make(CurrentAccess::get(),RowFrame, NodeFactory<CurrentRow>::make(CurrentAccess::get()), NodeFactory<CurrentRow>::make(CurrentAccess::get())));
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({a}, NodeFactory<WindowExpression>::make(CurrentAccess::get(),NodeFactory<Not>::make(CurrentAccess::get(),b), spec)), types); }, "MISSING_AGGREGATION", "42803");
    // collectFirst stops at the first matching Aggregate even when it passes.
    auto bad_child = make({}, a);
    auto outer = NodeFactory<Aggregate>::make(CurrentAccess::get(),Expression::Children{}, Aggregate::AggregateList{NodeFactory<Alias>::make(CurrentAccess::get(),Literal::true_literal(), "ok")}, bad_child);
    check(!LogicalPlanIntegrity::validate_aggregate_expressions(outer, types), "aggregate matched-None boundary is preserved");
    check(LogicalPlanIntegrity::validate_aggregate_expressions(NodeFactory<Node>::make(CurrentAccess::get(),bad_child), types).has_value(), "nonaggregate wrapper descends to invalid aggregate");
    bool native_error = false;
    try { ExprUtils::assert_valid_aggregation(*valid, ExprUtils::GroupingTypeCheck::make(CurrentAccess::get(),std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const d::LogicalType &)->TypeCheckResult{throw std::runtime_error("native probe failure");})); }
    catch (const std::runtime_error &e) { native_error = std::string(e.what()) == "native probe failure"; }
    check(native_error, "native capability errors are not turned into validation success");
    try { ExprUtils::assert_valid_aggregation(*valid); throw std::runtime_error("expected missing backend rejection"); } catch (const std::logic_error &) {}
}
void location_and_chain(const ExprUtils::GroupingTypeCheck &types) {
    auto a = NodeFactory<AttributeReference>::make(CurrentAccess::get(),"a", d::LogicalType::BOOLEAN);
    auto leaf = NodeFactory<LocalRelation>::make(CurrentAccess::get(),LogicalPlan::Attributes{a});
    auto aggregate = agg(a);
    auto filter = NodeFactory<Filter>::make(CurrentAccess::get(),aggregate, leaf);
    check(PlanHelper::special_expressions_in_unsupported_operator(*filter).size() == 1, "filter cannot host aggregates");
    auto metrics = NodeFactory<CollectMetrics>::make(CurrentAccess::get(),"event", CollectMetrics::Metrics{NodeFactory<Alias>::make(CurrentAccess::get(),aggregate, "metric")}, leaf, 0);
    check(PlanHelper::special_expressions_in_unsupported_operator(*metrics).empty(), "metrics can host aggregate expressions");
    auto lateral = NodeFactory<LateralSubquery>::make(CurrentAccess::get(),NodeFactory<OneRowRelation>::make(CurrentAccess::get()), Expression::Children{aggregate});
    auto join = NodeFactory<LateralJoin>::make(CurrentAccess::get(),leaf, lateral, NodeFactory<Inner>::make(CurrentAccess::get()), std::nullopt);
    check(PlanHelper::special_expressions_in_unsupported_operator(*join).empty(), "lateral outer expression allowance without aggregate join predicates");
    auto join_bad = NodeFactory<LateralJoin>::make(CurrentAccess::get(),leaf, lateral, NodeFactory<Inner>::make(CurrentAccess::get()), aggregate);
    check(PlanHelper::special_expressions_in_unsupported_operator(*join_bad).size() == 2, "aggregate condition invalidates lateral allowance for every aggregate expression");
    auto right_bad = NodeFactory<LateralSubquery>::make(CurrentAccess::get(),NodeFactory<OneRowRelation>::make(CurrentAccess::get()), Expression::Children{}, ExprId::new_expr_id(), Expression::Children{aggregate});
    check(PlanHelper::special_expressions_in_unsupported_operator(*NodeFactory<LateralJoin>::make(CurrentAccess::get(),leaf, right_bad, NodeFactory<Inner>::make(CurrentAccess::get()), std::nullopt)).size() == 1,
          "lateral right joinCond aggregate is checked");
    auto generator = NodeFactory<GeneratorFixture>::make(CurrentAccess::get(),a);
    auto result = NodeFactory<AttributeReference>::make(CurrentAccess::get(),"generated", d::LogicalType::BOOLEAN);
    auto generate = NodeFactory<Generate>::make(CurrentAccess::get(),generator, std::vector<int32_t>{}, false, std::nullopt,
                                               LogicalPlan::Attributes{result}, leaf);
    check(PlanHelper::special_expressions_in_unsupported_operator(*generate).empty(), "Generate is an allowed generator location");
    auto udtf = NodeFactory<UdtfFixture>::make(CurrentAccess::get(),leaf, generator, LogicalPlan::Attributes{result});
    check(PlanHelper::special_expressions_in_unsupported_operator(*udtf).empty() && udtf->output().size() == 2 && udtf->produced_attributes() == AttributeSet(result),
          "source UDTF framework exception maps to native Generator-backed logical family");
    check(!PlanHelper::special_expressions_in_unsupported_operator(*NodeFactory<Node>::make(CurrentAccess::get(),leaf, LogicalPlan::Expressions{generator})).empty(), "generator elsewhere is invalid");
    auto frame = NodeFactory<SpecifiedWindowFrame>::make(CurrentAccess::get(),RowFrame, NodeFactory<CurrentRow>::make(CurrentAccess::get()), NodeFactory<CurrentRow>::make(CurrentAccess::get()));
    auto spec = NodeFactory<WindowSpecDefinition>::make(CurrentAccess::get(),Expression::Children{}, SortOrder::Ordering{}, frame);
    auto window_expression = NodeFactory<WindowExpression>::make(CurrentAccess::get(),aggregate, spec);
    auto window_alias = NodeFactory<Alias>::make(CurrentAccess::get(),window_expression, "window");
    auto window = NodeFactory<Window>::make(CurrentAccess::get(),Window::WindowExpressions{window_alias}, Expression::Children{}, SortOrder::Ordering{}, leaf);
    check(PlanHelper::special_expressions_in_unsupported_operator(*window).empty(), "Window admits window and nested aggregate descriptions");
    check(PlanHelper::special_expressions_in_unsupported_operator(*NodeFactory<Node>::make(CurrentAccess::get(),leaf, LogicalPlan::Expressions{window_expression})).size() == 2,
          "ordinary node rejects both window and aggregate expression in preorder");
    auto hidden = NodeFactory<ScalarSubquery>::make(CurrentAccess::get(),filter);
    check(PlanHelper::special_expressions_in_unsupported_operator(*NodeFactory<Node>::make(CurrentAccess::get(),leaf, LogicalPlan::Expressions{hidden})).empty(), "position check does not traverse embedded plan scope");
    auto full = LogicalPlanIntegrity::validate_optimized_plan(filter, filter, false, types);
    check(full && full->find("Special expressions are placed") == 0 && full->find("Previous schema:") != std::string::npos, "full chain special-position check precedes remaining validators and adds source context");
    check(!LogicalPlanIntegrity::validate_optimized_plan(filter, filter, true, {}), "lightweight check only cares about resolution regression");
    auto bad_aggregate = NodeFactory<Aggregate>::make(CurrentAccess::get(),Expression::Children{}, Aggregate::AggregateList{a}, leaf);
    check(LogicalPlanIntegrity::validate_optimized_plan(bad_aggregate, bad_aggregate, false, types)->find("Aggregate: ") == 0,
          "full chain reaches aggregation after other structural checks pass");
    auto reused = NodeFactory<Project>::make(CurrentAccess::get(),Project::ProjectList{
        NodeFactory<Alias>::make(CurrentAccess::get(),NodeFactory<Not>::make(CurrentAccess::get(),a), "changed", a->expr_id())}, leaf);
    check(LogicalPlanIntegrity::validate_optimized_plan(leaf, reused, false, types)->find("An alias reuses") == 0,
          "ExprId errors precede simultaneous schema changes");
    auto unresolved = NodeFactory<Node>::make(CurrentAccess::get(),leaf, LogicalPlan::Expressions{}, false);
    check(LogicalPlanIntegrity::validate_optimized_plan(leaf, unresolved, true).has_value() &&
          !LogicalPlanIntegrity::validate_optimized_plan(unresolved, unresolved, true), "source lightweight transition matrix");
    auto dangling = NodeFactory<AttributeReference>::make(CurrentAccess::get(),"dangling", d::LogicalType::BOOLEAN);
    auto bad_refs = NodeFactory<Node>::make(CurrentAccess::get(),leaf, LogicalPlan::Expressions{dangling});
    check(LogicalPlanIntegrity::validate_optimized_plan(leaf, bad_refs, false, types)->find("Aliases ") == 0, "full chain checks dangling refs after unchanged schema");
    auto schema_bad = NodeFactory<Node>::make(CurrentAccess::get(),leaf, LogicalPlan::Expressions{dangling}, true, LogicalPlan::Attributes{a->with_name("changed")});
    check(LogicalPlanIntegrity::validate_optimized_plan(leaf, schema_bad, false, types)->find("The plan output schema has changed") == 0, "schema error has priority over dangling references");
    for (bool full_mode : {true, false}) {
        try { NodeFactory<ExecutorFixture>::make(CurrentAccess::get(),full_mode,types)->execute(leaf); throw std::runtime_error("expected executor failure"); }
        catch (const PlanValidationError &e) { check(e.error_class() == "PLAN_VALIDATION_FAILED_RULE_IN_BATCH" && e.parameters().at("batch") == "Validation", "RuleExecutor uses real full/lightweight hooks"); }
    }
    try { NodeFactory<ExecutorFixture>::make(CurrentAccess::get(),true,types)->execute(unresolved); throw std::runtime_error("expected input validation failure"); }
    catch (const PlanValidationError &e) { check(e.error_class() == "PLAN_VALIDATION_FAILED_RULE_EXECUTOR", "full input validation runs before rules"); }
}
} // namespace
int main() {
    try {
        d::DuckDB db(nullptr);auto lease=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(db));
        cspark::execution::PlanningHeapHost host;host.invoke([lease](PlanningOwnerAccess &access){
        auto types=ExprUtils::GroupingTypeCheck::make(access,qualify_native(lease),[](PlanningOwnerAccess &,const QualifiedNative<cspark::NativePlanningConnection> &captured,const d::LogicalType &type){auto connection=captured.get().get();return cspark::CatalystExpressionCompiler(*connection,AttributeSeq({})).check_grouping_type(type);});
        aggregation(types); location_and_chain(types);
        auto variant = NodeFactory<AttributeReference>::make(CurrentAccess::get(),"v", d::LogicalType::VARIANT());
        auto leaf = NodeFactory<LocalRelation>::make(CurrentAccess::get(),LogicalPlan::Attributes{variant});
        auto grouped = NodeFactory<Aggregate>::make(CurrentAccess::get(),Expression::Children{variant}, Aggregate::AggregateList{variant}, leaf);
        ExprUtils::assert_valid_aggregation(*grouped, types);
        auto actual = lease.get()->Query("SELECT count(*)::BIGINT FROM (SELECT v FROM (VALUES (1::VARIANT), (1::VARIANT), (2::VARIANT)) t(v) GROUP BY v)");
        if (actual->HasError()) throw std::runtime_error(actual->GetError());
        auto batch = actual->Fetch();
        check(batch && batch->size() == 1 && batch->GetValue(0, 0).GetValue<int64_t>() == 2,
              "native VARIANT grouping has native capability and actual native grouping evidence");
        });std::cout << "Full logical plan integrity and native grouping contracts passed\n"; return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
