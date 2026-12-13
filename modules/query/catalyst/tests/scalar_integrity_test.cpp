#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/logical_plan_integrity.hpp"
#include "lemo/catalyst/plans/logical/command.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
using Ptr = LogicalPlan::Ptr;
namespace d = duckdb;
void check(bool v, const char *m) { if (!v) throw std::runtime_error(m); }
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
class OutputFixture:public UnaryNode {
    using Local=std::tuple<Attributes,bool,Expressions>;using Stored=typename FieldCodec<Local>::Stored;
protected:
    struct BaseGCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<Stored>fields;};
    static BaseGCArgs prepare_base(PlanningOwnerAccess &access,Ptr child,Attributes out,bool ready=true,Expressions exprs={}){return {capture_origin(),prepare_children(access,{child}),{FieldCodec<Local>::store(access,Local(std::move(out),ready,std::move(exprs)))}};}
    OutputFixture(PlanningOwnerAccess &access,BaseGCArgs &&args)noexcept:UnaryNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
private:
    struct GCArgs{BaseGCArgs base;};friend struct NodeFactory<OutputFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr child,Attributes out,bool ready=true,Expressions exprs={}){return {prepare_base(access,child,std::move(out),ready,std::move(exprs))};}
    Local values()const{auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}
public:
    OutputFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:OutputFixture(access,std::move(args.base)){}
    void Trace(cppgc::Visitor *v)const override{UnaryNode::Trace(v);fields_.Trace(v);}
    Attributes output()const override{return std::get<0>(values());}bool resolved()const override{return std::get<1>(fields_.get<0>());}
    std::string node_name()const override{return "IntegrityOutputFixture";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return std::get<2>(values());}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({child()});}
    Ptr copy_with_children(Children c)const override{const auto data=values();return make<OutputFixture>(c.at(0),std::get<0>(data),std::get<1>(data),std::get<2>(data));}
    bool same_parameters(const LogicalPlan&p)const override{return output()==static_cast<const OutputFixture&>(p).output()&&resolved()==static_cast<const OutputFixture&>(p).resolved();}
    size_t parameter_hash()const override{return output().size();}
private:PlanningFields<Stored>fields_;
};
class MultiInstanceFixture final:public OutputFixture,public MultiInstanceRelation {
    struct GCArgs{BaseGCArgs base;std::tuple<>fields;};friend struct NodeFactory<MultiInstanceFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr child,Attributes out,bool ready=true,Expressions exprs={}){return {prepare_base(access,child,std::move(out),ready,std::move(exprs)),{}};}
public:
    MultiInstanceFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:OutputFixture(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{OutputFixture::Trace(v);MultiInstanceRelation::Trace(v);fields_.Trace(v);}
    Ptr new_instance()const override{return make<MultiInstanceFixture>(child(),output());}
private:PlanningFields<>fields_;
};
class CommandFixture:public UnaryCommand {
    using Stored=typename FieldCodec<Expressions>::Stored;
protected:
    struct BaseGCArgs{PreparedOrigin origin;UnaryLike<Command>::PreparedChildren children;std::tuple<Stored>fields;};
    static BaseGCArgs prepare_base(PlanningOwnerAccess &access,Ptr child,Expressions exprs){return {capture_origin(),prepare_children(access,{child}),{FieldCodec<Expressions>::store(access,std::move(exprs))}};}
    CommandFixture(PlanningOwnerAccess &access,BaseGCArgs &&args)noexcept:UnaryCommand(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
private:
    struct GCArgs{BaseGCArgs base;};friend struct NodeFactory<CommandFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr child,Expressions exprs){return {prepare_base(access,child,std::move(exprs))};}
public:
    CommandFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:CommandFixture(access,std::move(args.base)){}
    void Trace(cppgc::Visitor *v)const override{UnaryCommand::Trace(v);fields_.Trace(v);}
    std::string node_name()const override{return "IntegrityCommandFixture";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}
    Ptr copy_with_expressions(Expressions e)const override{return make<CommandFixture>(child(),std::move(e));}
    Ptr copy_with_children(Children c)const override{return make<CommandFixture>(c.at(0),expression_arguments());}
    bool same_parameters(const LogicalPlan&)const override{return true;}size_t parameter_hash()const override{return 0;}
private:PlanningFields<Stored>fields_;
};
class OutputCommandFixture final:public CommandFixture {
    struct GCArgs{BaseGCArgs base;std::tuple<>fields;};friend struct NodeFactory<OutputCommandFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr child,Expressions exprs){return {prepare_base(access,child,std::move(exprs)),{}};}
public:
    OutputCommandFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:CommandFixture(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{CommandFixture::Trace(v);fields_.Trace(v);}
    Attributes output()const override{return child()->output();}
private:PlanningFields<>fields_;
};
class StatsBombFixture final:public OutputFixture {
    struct GCArgs{BaseGCArgs base;std::tuple<>fields;};friend struct NodeFactory<StatsBombFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr child,Attributes out,bool ready=true,Expressions exprs={}){return {prepare_base(access,child,std::move(out),ready,std::move(exprs)),{}};}
public:
    StatsBombFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:OutputFixture(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{OutputFixture::Trace(v);fields_.Trace(v);}
    Statistics stats(const StatisticsOptions&)const override{throw std::logic_error("command read child stats");}
private:PlanningFields<>fields_;
};
static_assert(std::is_base_of_v<Command, LeafCommand> && std::is_base_of_v<Command, UnaryCommand> &&
              std::is_base_of_v<Command, BinaryCommand>);
class BadAliasRule final:public Rule<LogicalPlan> {
    struct GCArgs{std::string name;std::tuple<>fields;};friend struct NodeFactory<BadAliasRule>;
    static GCArgs prepare(PlanningOwnerAccess &){return {"tests.IntroduceReusedAlias",{}};}
public:
    BadAliasRule(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Rule(access,std::move(args.name)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Rule::Trace(v);fields_.Trace(v);}
    Ptr apply(const Ptr &plan) const override {
        const auto a = plan->output().at(0);
        return make<Project>(Project::ProjectList{
            make<Alias>(make<Not>(a), "computed", a->expr_id())}, plan);
    }
private:PlanningFields<>fields_;
};
// Exercises only the ExprId integrity hook, not the unported full Optimizer
// validator or its catalog/batches/CheckAnalysis responsibilities.
class ExprIdHookFixture final:public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<ExprIdHookFixture>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    ExprIdHookFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name() const override { return "ExprIdHookFixture"; }
    RuleExecutorSettings settings() const override {
        RuleExecutorSettings s; s.full_validation = true; s.lightweight_validation = false; return s;
    }
    std::vector<Batch> batches() const override { return {{"ExprIds", once, {make<BadAliasRule>()}}}; }
    std::optional<std::string> validate_plan_changes(const Ptr &, const Ptr &next) const override {
        return LogicalPlanIntegrity::validate_expr_id_uniqueness(next);
    }
private:PlanningFields<>fields_;
};
auto scalar_contracts() {
    auto a = make<AttributeReference>("a", d::LogicalType::BOOLEAN);
    auto b = make<AttributeReference>("b", d::LogicalType::INTEGER);
    auto plan = make<LocalRelation>(LogicalPlan::Attributes{a});
    auto hint = std::make_shared<HintInfo>(HintInfo{BROADCAST});
    auto scalar = make<ScalarSubquery>(plan, Expression::Children{a}, ExprId::new_expr_id(),
        Expression::Children{b}, hint, true, false);
    check(scalar->hint()!=hint && *scalar->hint()==*hint,"scalar owns complete hint value independently of caller control block");
    check(scalar->resolved() && scalar->nullable() && !scalar->foldable() && scalar->data_type() == d::LogicalType::BOOLEAN,
          "scalar source resolution, first type, nullable and Unevaluable trait");
    check(scalar->references() == AttributeSet(a) && scalar->children().size() == 2 && scalar->plan() == plan,
          "only outer attributes are references; join conditions remain ordinary expression children");
    check(scalar->has_own_pattern(TreePattern::SCALAR_SUBQUERY) && scalar->has_own_pattern(TreePattern::PLAN_EXPRESSION),
          "source scalar and plan-expression patterns compose");
    auto replacement = make<LocalRelation>(LogicalPlan::Attributes{b});
    auto copied = cast<const ScalarSubquery>(scalar->with_new_plan(replacement));
    check(copied && copied->plan() == replacement && copied->expr_id() == scalar->expr_id() && copied->hint() && *copied->hint() == *hint &&
          copied->may_have_count_bug() == true && copied->need_single_join() == false && copied->outer_attrs()[0] == a,
          "withNewPlan preserves every source constructor field");
    auto outer = cast<const ScalarSubquery>(scalar->with_new_outer_attrs({b}));
    check(outer->outer_attrs()[0] == b && outer->join_cond()[0] == b && outer->may_have_count_bug() == true,
          "withNewOuterAttrs preserves join fields and flags");
    auto no_hint = cast<const ScalarSubquery>(scalar->with_new_hint({}));
    check(!no_hint->hint() && no_hint->need_single_join() == false, "withNewHint changes only hint");
    auto children = cast<const ScalarSubquery>(scalar->with_new_children({b, a}));
    check(children && children->outer_attrs()[0] == b && children->join_cond()[0] == a && children->plan() == plan,
          "ordinary child replacement preserves outer/join split and embedded plan");
    auto canonical = cast<const ScalarSubquery>(scalar->canonicalized());
    check(canonical && canonical->expr_id() == ExprId(0) && !canonical->hint() && !canonical->may_have_count_bug() &&
          !canonical->need_single_join() && canonical->plan()->is_canonicalized_plan(), "source canonicalization resets ID/hint/strategy flags");
    auto equivalent = make<ScalarSubquery>(plan, scalar->outer_attrs(), ExprId::new_expr_id(), scalar->join_cond(), nullptr, false, true);
    check(!scalar->fast_equals(*equivalent) && scalar->semantic_equals(*equivalent), "canonical equivalence ignores source planning flags");
    auto two = make<ScalarSubquery>(make<LocalRelation>(LogicalPlan::Attributes{a, b}));
    check(two->data_type() == a->data_type(), "source accessor does not enforce multi-column analysis check");
    auto empty = make<ScalarSubquery>(make<LocalRelation>(LogicalPlan::Attributes{}));
    try { empty->data_type(); throw std::logic_error("missing zero-column scalar error"); }
    catch (const ScalarSubqueryError &e) {
        check(e.sql_state == "42823" && e.parameters.at("number") == "0" &&
              e.condition == "INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN",
              "source zero-column error identity and parameters");
    }
    auto alias = make<Alias>(empty, "empty_scalar");
    auto root = make<Project>(Project::ProjectList{alias}, make<OneRowRelation>());
    check(root->resolved() && !LogicalPlanIntegrity::can_get_output_attrs(*root) &&
          !LogicalPlanIntegrity::has_unique_expr_ids_for_output(root), "source unsafe scalar-output guard avoids dataType accessor");
    check(ScalarSubquery::has_correlated_scalar_subquery(*make<Not>(scalar)), "ordinary expression wrapper finds correlated scalar");
    auto nested_plan = make<Project>(Project::ProjectList{make<Alias>(scalar, "inner")}, plan);
    auto uncorrelated_outer = make<ScalarSubquery>(nested_plan);
    check(!ScalarSubquery::has_correlated_scalar_subquery(*uncorrelated_outer), "correlation lookup does not cross embedded-plan scope");
    return scalar;
}
void integrity_contracts() {
    auto a = make<AttributeReference>("a", d::LogicalType::BOOLEAN);
    auto b = make<AttributeReference>("b", d::LogicalType::BOOLEAN);
    auto leaf = make<LocalRelation>(LogicalPlan::Attributes{a, b});
    check(!LogicalPlanIntegrity::has_unique_expr_ids_for_output(make<OutputFixture>(leaf, leaf->output())), "source output identity success");
    auto conflict = make<OutputFixture>(leaf, LogicalPlan::Attributes{a->with_data_type(d::LogicalType::BIGINT), b});
    check(LogicalPlanIntegrity::has_unique_expr_ids_for_output(conflict).has_value(), "same ExprId/different type fails");
    auto nullable = make<OutputFixture>(leaf, LogicalPlan::Attributes{a->with_nullability(false)->with_name("other"), b});
    check(!LogicalPlanIntegrity::has_unique_expr_ids_for_output(nullable), "names and nullability do not create a type conflict");
    auto id = a->expr_id(); auto process = id.process_id; process[0] ^= 1;
    auto another_process = a->with_expr_id(ExprId(id.id, process))->with_data_type(d::LogicalType::BIGINT);
    check(!LogicalPlanIntegrity::has_unique_expr_ids_for_output(make<OutputFixture>(leaf, LogicalPlan::Attributes{another_process, b})),
          "full UUID participates in ExprId equality despite identical hash/numeric ID");
    auto project = [&](Expression::Ptr e, ExprId alias_id) { return make<Project>(
        Project::ProjectList{make<Alias>(e, "computed", alias_id)}, leaf); };
    auto fresh = project(make<Not>(a), ExprId::new_expr_id());
    auto reused = project(make<Not>(a), a->expr_id());
    auto unused = project(make<Not>(a), b->expr_id());
    check(!LogicalPlanIntegrity::check_if_same_expr_id_not_reused(fresh) &&
          LogicalPlanIntegrity::check_if_same_expr_id_not_reused(reused).has_value() &&
          !LogicalPlanIntegrity::check_if_same_expr_id_not_reused(unused), "source alias references govern ID reuse");
    auto both = project(make<And>(a, b), b->expr_id());
    check(LogicalPlanIntegrity::validate_expr_id_uniqueness(both).has_value(), "combined helper checks alias reference reuse");
    auto mixed_type = make<If>(a, make<Literal>(d::Value::BIGINT(1)),
                                               make<Literal>(d::Value::BIGINT(0)));
    auto two_errors = project(mixed_type, a->expr_id());
    check(LogicalPlanIntegrity::validate_expr_id_uniqueness(two_errors)->find("An alias reuses") != std::string::npos,
          "source validates alias reuse before output-type uniqueness");
    try { make<ExprIdHookFixture>()->execute(make<LocalRelation>(LogicalPlan::Attributes{a}));
          throw std::logic_error("expected executor ExprId validation failure"); }
    catch (const PlanValidationError &e) {
        check(e.error_class() == "PLAN_VALIDATION_FAILED_RULE_IN_BATCH" && e.parameters().at("batch") == "ExprIds",
              "RuleExecutor surfaces the source integrity helper through its validation hook");
    }
    auto wrapper = make<Sort>(SortOrder::Ordering{}, false, reused);
    check(!LogicalPlanIntegrity::check_if_same_expr_id_not_reused(wrapper), "preserve collectFirst matched-None behavior at resolved root");
    auto union_plan = make<Union>(leaf, make<LocalRelation>(LogicalPlan::Attributes{
        cast<const Attribute>(a->new_instance()), cast<const Attribute>(b->new_instance())}));
    auto union_mask = make<OutputFixture>(union_plan, LogicalPlan::Attributes{a->with_data_type(d::LogicalType::BIGINT), b});
    check(!LogicalPlanIntegrity::has_unique_expr_ids_for_output(union_mask), "source resolved Union output IDs are globally ignored");
}
void schema_and_reference_contracts() {
    auto a = make<AttributeReference>("a", d::LogicalType::BOOLEAN);
    auto b = make<AttributeReference>("b", d::LogicalType::INTEGER);
    auto missing = make<AttributeReference>("missing", d::LogicalType::BOOLEAN);
    auto leaf = make<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto dangling = make<Filter>(missing, leaf);
    auto error = LogicalPlanIntegrity::validate_no_dangling_references(dangling);
    check(error && error->find("Aliases ") == 0 && error->find("missing") != std::string::npos,
          "resolved filter with absent input returns source dangling reference error");
    auto valid = make<Filter>(a, leaf);
    check(!LogicalPlanIntegrity::validate_no_dangling_references(valid), "available reference passes");
    // Source collectFirst stops at the resolved wrapper, even though its child
    // has an invalid reference. An unresolved wrapper is not a match.
    auto resolved_wrapper = make<OutputFixture>(dangling, dangling->output());
    auto unresolved_wrapper = make<OutputFixture>(dangling, dangling->output(), false);
    check(!LogicalPlanIntegrity::validate_no_dangling_references(resolved_wrapper) &&
          LogicalPlanIntegrity::validate_no_dangling_references(unresolved_wrapper).has_value(),
          "source matching None stops while nonmatching unresolved wrapper descends");
    auto multi = make<MultiInstanceFixture>(dangling, dangling->output(), true, LogicalPlan::Expressions{missing});
    check(!multi->missing_input().empty() && !LogicalPlanIntegrity::validate_no_dangling_references(multi),
          "real MultiInstanceRelation trait exception precedes missing input");
    auto bomb = make<StatsBombFixture>(dangling, dangling->output());
    auto command = make<CommandFixture>(bomb, LogicalPlan::Expressions{missing});
    check(command->output().empty() && command->produced_attributes().empty() &&
          command->has_own_pattern(TreePattern::COMMAND) && !command->missing_input().empty() &&
          !LogicalPlanIntegrity::validate_no_dangling_references(command), "Command source family/output/pattern/dangling exception");
    StatisticsOptions cbo; cbo.cbo_enabled = true;
    check(command->stats({}) == Statistics::dummy() && command->stats(cbo) == Statistics::dummy(),
          "command dummy stats do not invoke child visitor for either CBO mode");
    auto output_command = make<OutputCommandFixture>(leaf, LogicalPlan::Expressions{});
    check(output_command->produced_attributes() == output_command->output_set() &&
          output_command->produced_attributes().contains(*a),
          "Command produced attributes use overridden output rather than fixed empty set");
    auto copied_command = cast<const CommandFixture>(command->with_new_children({leaf}));
    check(copied_command && copied_command->child() == leaf && copied_command->has_own_pattern(TreePattern::COMMAND),
          "command uses permanent UnaryLike child copy and pattern");
    auto annotated_a = a->with_nullability(false)->with_expr_id(ExprId::new_expr_id())->with_qualifier({"q"})
        ->with_metadata(MetadataBuilder().put("annotation", std::string("different")).build());
    auto same = make<OutputFixture>(leaf, LogicalPlan::Attributes{annotated_a, b});
    check(!LogicalPlanIntegrity::validate_schema_output(*leaf, *same),
          "schema validator ignores field nullability/metadata/ExprId/qualifier");
    for (const auto &attrs : std::vector<LogicalPlan::Attributes>{{a->with_name("A"), b}, {b, a}, {a},
            {a->with_data_type(d::LogicalType::INTEGER), b}}) {
        auto changed = make<OutputFixture>(leaf, attrs);
        auto mismatch = LogicalPlanIntegrity::validate_schema_output(*leaf, *changed);
        check(mismatch && mismatch->find("The plan output schema has changed from ") == 0 &&
              mismatch->find("The new plan:") != std::string::npos, "schema names/order/count/types must remain equal");
    }
    auto str = make<AttributeReference>("s", d::LogicalType::VARCHAR);
    auto strings = make<LocalRelation>(LogicalPlan::Attributes{str});
    auto collated = make<OutputFixture>(strings, LogicalPlan::Attributes{
        str->with_data_type(d::LogicalType::VARCHAR_COLLATION("nocase"))});
    check(LogicalPlanIntegrity::validate_schema_output(*strings, *collated).has_value(),
          "DuckDB collation remains part of schema type identity");
    auto nested = make<AttributeReference>("nested", d::LogicalType::STRUCT({{"x", d::LogicalType::INTEGER}}));
    auto structs = make<LocalRelation>(LogicalPlan::Attributes{nested});
    auto changed_nested = make<OutputFixture>(structs, LogicalPlan::Attributes{
        nested->with_data_type(d::LogicalType::STRUCT({{"x", d::LogicalType::BIGINT}}))});
    check(LogicalPlanIntegrity::validate_schema_output(*structs, *changed_nested).has_value(), "nested native type change fails");
    auto zero_scalar = make<ScalarSubquery>(make<LocalRelation>(LogicalPlan::Attributes{}));
    auto unsafe = make<Project>(Project::ProjectList{make<Alias>(zero_scalar, "unsafe")}, dangling);
    check(LogicalPlanIntegrity::validate_no_dangling_references(unsafe).has_value(),
          "canGetOutputAttrs zero-column guard skips unsafe node and continues into children");
    try { LogicalPlanIntegrity::validate_schema_output(*leaf, *unsafe);
          throw std::logic_error("expected unsafe schema accessor error"); }
    catch (const ScalarSubqueryError &) { /* Schema validation does not swallow invalid output errors. */ }
}

} // namespace

TEST(ScalarIntegrity, IntegrityContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { integrity_contracts(); });
}

TEST(ScalarIntegrity, SchemaAndReferenceContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { schema_and_reference_contracts(); });
}

TEST(ScalarIntegrity, ScalarContractsAcrossCollection) {
    lemo::execution::PlanningHeapHost heap;auto root=heap.export_root([](PlanningOwnerAccess &){auto scalar=scalar_contracts();return scalar;});heap.collect();heap.invoke([&](PlanningOwnerAccess &access){auto scalar=access.borrow(root);check(scalar->data_type()==d::LogicalType::BOOLEAN && scalar->may_have_count_bug()==true && scalar->need_single_join()==false && scalar->hint() && *scalar->hint()==HintInfo{BROADCAST} && scalar->clone()->fast_equals(*scalar),"Root retains scalar plan, flags, hint and exact clone identity across frames");});
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
