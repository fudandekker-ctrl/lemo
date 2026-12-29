#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
#include "lemo/catalyst/optimizer/propagate_empty_relation.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
using Ptr = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F f, const std::string &text) {
    try { f(); } catch (const std::exception &e) { if (std::string(e.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected: " + text);
}
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto as(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
CastSupport::CastFactory cast_factory(const lemo::NativePlanningConnection &connection,bool incompatible=false){
    auto access=CurrentAccess::get();
    using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,bool>;
    return CastSupport::CastFactory::make(access,Captures(qualify_native(connection),incompatible),
        [](PlanningOwnerAccess &access,const Captures &captures,Expression::Ptr e,d::LogicalType type){
            auto connection=std::get<0>(captures).get().get();
            lemo::CatalystExpressionCompiler compiler(*connection,AttributeSeq({}));
            return compiler.bind_cast(NodeFactory<Cast>::make(access,e,std::get<1>(captures)?d::LogicalType::VARCHAR:type));
        });
}
class Executor final : public RuleExecutor<LogicalPlan> {
    using Stored=typename FieldCodec<CastSupport::CastFactory>::Stored;
    struct GCArgs{std::tuple<Stored,bool>fields;};friend struct NodeFactory<Executor>;
    static GCArgs prepare(PlanningOwnerAccess &access,CastSupport::CastFactory factory={},bool enabled=true){return {{FieldCodec<CastSupport::CastFactory>::store(access,factory),enabled}};}
public:
    Executor(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name()const override{return "PropagateEmptyFixture";}
    std::vector<Batch>batches()const override{
        auto access=CurrentAccess::get();std::vector<PlanningBorrow<const Rule<LogicalPlan>>>rules;
        if(fields_.get<1>())rules.push_back(make<PropagateEmptyRelation>(FieldRead<Stored>::read(access,fields_.get<0>())));
        return {{"Propagate Empty Relation",fixed_point(10),std::move(rules)}};
    }
private:PlanningFields<Stored,bool>fields_;
};
class ProtectedInputs final : public PropagateEmptyRelationBase {
    struct GCArgs{BaseGCArgs base;};friend struct NodeFactory<ProtectedInputs>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access,"tests.ProtectedInputs")};}
public:
    ProtectedInputs(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PropagateEmptyRelationBase(access,std::move(args.base)){}
    std::optional<Ptr>local_match(const Ptr &plan)const{return common_apply_func(plan);}
protected:
    bool can_execute_without_join(const Ptr &)const override{return false;}
    Ptr apply_internal(const Ptr &plan)const override{return plan->transform_up([&](const Ptr &node){return common_apply_func(node);});}
};
PlanningBorrow<const LocalRelation> relation(const lemo::NativePlanningConnection &connection, AttributePtr attr,
                                             bool nonempty, bool stream = false) {
    if (!nonempty) return make<LocalRelation>(LogicalPlan::Attributes{attr}, PlanningBorrow<const LocalRelationData>{}, stream);
    auto result = connection.get()->Query("VALUES (7::INTEGER)");
    if (result->HasError()) throw std::runtime_error(result->GetError());
    auto chunk = result->Fetch();
    auto data = std::make_shared<lemo::NativeLocalRelationData>(connection, result->GetTypes(),
        std::vector<std::reference_wrapper<d::DataChunk>>{*chunk});
    return make<LocalRelation>(LogicalPlan::Attributes{attr}, lemo::catalyst_local_relation_data(data), stream);
}
void expect_empty(const Ptr &plan, const LogicalPlan::Attributes &output, bool stream = false) {
    auto local = as<const LocalRelation>(plan);
    check(local && local->max_rows() == 0 && local->is_streaming() == stream, "empty relation and streaming marker");
    check(local->output().size() == output.size() && local->resolved(), "resolved empty output width");
    for (size_t i = 0; i < output.size(); ++i)
        check(local->output()[i]->fast_equals(*output[i]), "empty relation preserves exact source output attributes");
}
void union_cases(const lemo::NativePlanningConnection &connection) {
    auto metadata = MetadataBuilder().put("test", int64_t(1)).build();
    auto a = make<AttributeReference>("a", d::LogicalType::INTEGER, true, metadata);
    auto b = make<AttributeReference>("b", d::LogicalType::INTEGER, false);
    auto c = make<AttributeReference>("c", d::LogicalType::INTEGER, false);
    auto ae = relation(connection, a, false), av = relation(connection, a, true);
    auto be = relation(connection, b, false), bv = relation(connection, b, true), cv = relation(connection, c, true);
    auto rule=make<PropagateEmptyRelation>();
    auto all = make<Union>(ae, be); expect_empty(rule->apply(all), all->output());
    auto keep_first = make<Union>(av, be);
    check(rule->apply(keep_first) == av, "source keeps first nonempty branch without alias when identities match");
    auto remove_first = make<Union>(ae, bv);
    auto projected = as<const Project>(rule->apply(remove_first));
    check(projected && projected->child() == bv, "empty first union branch is replaced with output alias projection");
    const auto alias = as<const Alias>(projected->project_list()[0]);
    check(alias && alias->expr_id() == a->expr_id() && alias->name() == "a" && alias->child() == b &&
          alias->explicit_metadata() == std::optional<Metadata>(metadata), "source union old identity/name/explicit metadata");
    check(!projected->output()[0]->nullable() && projected->resolved(), "source union nullability may become nonnullable");
    auto many = make<Union>(LogicalPlan::Children{ae, bv, cv}, true, true, SetOperationOptions{false});
    auto result = as<const Project>(rule->apply(many));
    auto reduced = result ? as<const Union>(result->child()) : PlanningBorrow<const Union>{};
    check(reduced && reduced->children().to_vector() == LogicalPlan::Children{bv, cv} && !reduced->by_name() &&
          !reduced->allow_missing_col() && !reduced->options().lazy_output, "source constructs positional Union, retaining query config");
    auto none = make<Union>(av, bv);
    check(rule->apply(none) == none && make<Executor>(CastSupport::CastFactory{},false)->execute(remove_first) == remove_first, "no empty branch and optional-rule exclusion");
    auto streaming = relation(connection, b, false, true);
    auto mixed = make<Union>(ae, streaming);
    expect_empty(rule->apply(mixed), mixed->output(), true);
}
void nested_empty_outputs(const lemo::NativePlanningConnection &connection, lemo::CatalystExpressionCompiler &compiler) {
    const auto type = d::LogicalType::LIST(d::LogicalType::INTEGER);
    const auto facts = TypeAnnotations::collection(type, false);
    const auto metadata = MetadataBuilder().put("source", int64_t(7)).build();
    const auto field = make<AttributeReference>("items", type, false, metadata, ExprId::new_expr_id(),
        std::vector<std::string>{"right_side"}, facts);
    const auto empty = make<LocalRelation>(LogicalPlan::Attributes{field});
    const auto rule = make<PropagateEmptyRelation>(cast_factory(connection));
    const auto join = make<Join>(make<OneRowRelation>(), empty, make<LeftOuter>());
    const auto result = as<const Project>(rule->apply(join));
    check(result && result->resolved() && result->output().size() == 1 &&
        result->output()[0]->fast_equals(*field->with_nullability(true)),
        "outer NULL preserves nested element annotations, qualifier, metadata and ExprId");
    const auto alias = as<const Alias>(result->project_list()[0]);
    check(alias && compiler.evaluate_constant(alias->child()).IsNull(),
        "typed missing side remains a native NULL");

    const auto live = make<Project>(Project::ProjectList{
        make<Alias>(make<Literal>(d::Value(type), facts), "items")}, make<OneRowRelation>());
    const auto relaxed = make<LocalRelation>(LogicalPlan::Attributes{
        make<AttributeReference>("items", type)});
    const auto combined = make<Union>(live, relaxed);
    check(!same_type_annotations(combined->output()[0]->type_annotations(), facts),
        "empty branch contributes nested nullability despite an unchanged first ExprId");
    check(rule->apply(combined) == combined, "removing an empty child cannot narrow the merged element contract");
}
void join_cases(const lemo::NativePlanningConnection &connection, lemo::CatalystExpressionCompiler &compiler) {
    auto a = make<AttributeReference>("a", d::LogicalType::INTEGER, false);
    auto b = make<AttributeReference>("b", d::LogicalType::INTEGER, false);
    auto factory=cast_factory(connection);
    const std::vector<JoinType::Ptr> types{make<Inner>(), make<Cross>(),
        make<LeftOuter>(), make<RightOuter>(), make<FullOuter>(),
        make<LeftAnti>(), make<LeftSemi>()};
    for (bool left_nonempty : {false, true}) for (bool right_nonempty : {false, true}) for (const auto &type : types) {
        auto left = relation(connection, a, left_nonempty), right = relation(connection, b, right_nonempty);
        auto join = make<Join>(left, right, type, make<EqualTo>(a, b));
        auto result = make<Executor>(factory)->execute(join);
        const bool lo = dynamic_cast<const LeftOuter *>(&*type), ro = dynamic_cast<const RightOuter *>(&*type);
        const bool fo = dynamic_cast<const FullOuter *>(&*type), anti = dynamic_cast<const LeftAnti *>(&*type);
        if (left_nonempty && right_nonempty) check(result == join, "nonempty conditional join remains unchanged");
        else if (anti && left_nonempty && !right_nonempty) check(result == left, "anti join with empty right returns left");
        else if (((lo || fo) && left_nonempty && !right_nonempty) || ((ro || fo) && right_nonempty && !left_nonempty)) {
            auto p = as<const Project>(result);
            check(p && p->project_list().size() == 2 && p->missing_input().empty() && p->resolved(), "outer join becomes resolved NULL projection");
            size_t index = left_nonempty ? 1 : 0;
            auto null = as<const Alias>(p->project_list()[index]);
            auto cast = null ? as<const Cast>(null->child()) : PlanningBorrow<const Cast>{};
            check(cast && cast->native_binding() && null->expr_id() == (left_nonempty ? b : a)->expr_id() &&
                  compiler.evaluate_constant(cast).IsNull(), "NULL side uses native bound Cast and original ExprId");
        } else expect_empty(result, join->output());
    }
    for (const auto &type : types) {
        auto left = relation(connection, a, true), right = relation(connection, b, true);
        auto join = make<Join>(left, right, type, Literal::false_literal());
        auto result = make<Executor>(factory)->execute(join);
        if (dynamic_cast<const FullOuter *>(&*type)) check(result == join, "source does not remove nonempty full outer false join");
        else if (dynamic_cast<const LeftAnti *>(&*type)) check(result == left, "source anti false join returns left");
        else if (dynamic_cast<const LeftOuter *>(&*type) || dynamic_cast<const RightOuter *>(&*type)) {
            const bool keep_left = bool(dynamic_cast<const LeftOuter *>(&*type));
            auto projected = as<const Project>(result);
            check(projected && projected->child() == (keep_left ? left : right) &&
                projected->project_list().size() == 2 && projected->resolved() && projected->missing_input().empty(),
                "false outer join preserves the correct surviving input and complete width");
            check(projected->project_list()[keep_left ? 0 : 1] == (keep_left ? a : b),
                "false outer join retains the surviving field in its original position");
            auto nil = as<const Alias>(projected->project_list()[keep_left ? 1 : 0]);
            auto native_null = nil ? as<const Cast>(nil->child()) : PlanningBorrow<const Cast>{};
            check(native_null && native_null->data_type() == d::LogicalType::INTEGER &&
                nil->expr_id() == (keep_left ? b : a)->expr_id() && compiler.evaluate_constant(native_null).IsNull(),
                "false outer join fills the missing field with correctly positioned typed NULL and identity");
        }
        else expect_empty(result, join->output());
    }
    auto left = relation(connection, a, true), right = relation(connection, b, true);
    auto semi = make<Join>(left, right, make<LeftSemi>());
    auto anti = make<Join>(left, right, make<LeftAnti>());
    check(make<Executor>(factory)->execute(semi) == left, "unconditional semi with known nonempty right");
    expect_empty(make<Executor>(factory)->execute(anti), anti->output());
    auto unknown = make<Join>(left, make<OneRowRelation>(), make<LeftSemi>());
    check(make<Executor>(factory)->execute(unknown) == unknown, "nonEmpty only recognizes native LocalRelation");
    auto bound_zero = make<Offset>(make<Literal>(d::Value::INTEGER(1)), make<OneRowRelation>());
    auto bound_join = make<Join>(bound_zero, right, make<Inner>());
    check(bound_zero->max_rows() == 0 && make<Executor>(factory)->execute(bound_join) == bound_join,
          "empty propagation does not replace LocalRelation proof with arbitrary maxRows zero");
    auto protected_rule=make<ProtectedInputs>();
    check(protected_rule->apply(semi) == semi, "canExecuteWithoutJoin protects unconditional semi bypass");
    expect_empty(protected_rule->apply(anti), anti->output());
    auto protected_empty = relation(connection, b, false);
    auto protected_outer = make<Join>(left, protected_empty, make<LeftOuter>());
    auto protected_anti = make<Join>(left, protected_empty, make<LeftAnti>());
    check(protected_rule->apply(protected_outer) == protected_outer && protected_rule->apply(protected_anti) == protected_anti,
          "canExecuteWithoutJoin keeps outer and anti joins when input cannot execute alone");
    check(protected_rule->local_match(protected_outer) == std::optional<Ptr>(protected_outer),
          "source common partial function matches a protected unchanged join");
    auto null_condition = make<Join>(left, right, make<Inner>(),
        make<Literal>(d::Value(d::LogicalType::BOOLEAN)));
    check(make<Executor>(factory)->execute(null_condition) == null_condition, "NULL literal is not the source FalseLiteral case");
    auto stream = relation(connection, a, false, true);
    auto stream_join = make<Join>(stream, right, make<Inner>(), Literal::false_literal());
    check(make<Executor>(factory)->execute(stream_join) == stream_join, "streaming children preserve join state-management boundary");
    check(!protected_rule->local_match(stream_join), "streaming join fails the source partial-function guard");
    auto outer = make<Join>(left, relation(connection, b, false), make<LeftOuter>());
    rejects([&] { make<PropagateEmptyRelation>()->apply(outer); }, "native Cast binding is not configured");
    auto broken=cast_factory(connection,true);
    rejects([&] { make<PropagateEmptyRelation>(broken)->apply(outer); }, "incompatible descriptor");
}
void unary_and_root(const lemo::NativePlanningConnection &connection) {
    auto a = make<AttributeReference>("a", d::LogicalType::INTEGER);
    auto empty = relation(connection, a, false);
    auto one = make<Literal>(d::Value::INTEGER(1));
    std::vector<Ptr> unary{
        make<Project>(Project::ProjectList{a}, empty), make<Filter>(Literal::true_literal(), empty),
        make<Sort>(SortOrder::Ordering{}, false, empty), make<GlobalLimit>(one, empty),
        make<LocalLimit>(one, empty), make<Offset>(one, empty),
        make<RebalancePartitions>(Expression::Children{}, empty),
        make<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{a}, empty)};
    for (const auto &plan : unary) expect_empty(make<Executor>()->execute(plan), plan->output());
    auto scalar = make<Aggregate>(Expression::Children{}, Aggregate::AggregateList{}, empty);
    check(make<Executor>()->execute(scalar) == scalar, "global aggregate may produce one row on empty input");
    auto tail = make<Tail>(one, empty);
    check(make<Executor>()->execute(tail) == tail, "Tail is not an extra source propagation branch");
    check(make<ProtectedInputs>()->local_match(tail) == std::optional<Ptr>(tail),
          "source empty-child unary default is a matched unchanged plan");
    auto root = make<Repartition>(3, true, empty);
    check(make<Executor>()->execute(root) == root, "SPARK-39915 preserves user-specified root repartition");
    auto root2 = make<Repartition>(3, true, relation(connection, a, false));
    auto wrapped = make<Filter>(Literal::true_literal(), make<Project>(Project::ProjectList{a}, root2));
    check(make<Executor>()->execute(wrapped) == wrapped, "root repartition tagging walks through Project and Filter");
    auto object_root = make<Repartition>(3, true, relation(connection, a, false));
    auto decoded = make<DeserializeToObject>(a, a, object_root);
    check(make<Executor>()->execute(decoded) == decoded && decoded->child() == object_root,
        "source root repartition tagging walks through DeserializeToObject");
    auto sort = make<Sort>(SortOrder::Ordering{}, false,
        make<Repartition>(3, true, relation(connection, a, false)));
    expect_empty(make<Executor>()->execute(sort), sort->output());
    auto automatic = make<RepartitionByExpression>(Expression::Children{}, relation(connection, a, false), std::nullopt);
    expect_empty(make<Executor>()->execute(automatic), automatic->output());
    auto explicit_count = make<RepartitionByExpression>(Expression::Children{}, relation(connection, a, false), 2);
    check(make<Executor>()->execute(explicit_count) == explicit_count, "explicit repartition count is user specified");
    auto explicit_keys = make<RepartitionByExpression>(Expression::Children{a}, relation(connection, a, false), std::nullopt);
    check(make<Executor>()->execute(explicit_keys) == explicit_keys, "explicit partition keys are user specified");
    auto stream = relation(connection, a, false, true);
    auto limit = Limit::apply(one, stream);
    check(make<Executor>()->execute(limit) == limit, "source streaming Limit guard");
    auto stream_grouped = make<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{a}, stream);
    check(make<Executor>()->execute(stream_grouped) == stream_grouped, "source streaming grouped aggregate guard");
    auto stream_project = make<Project>(Project::ProjectList{a}, stream);
    expect_empty(make<Executor>()->execute(stream_project), stream_project->output(), true);
}
void retained_cast_executor(lemo::execution::PlanningHeapHost &host,d::DuckDB &database){
    auto root=host.export_root([&](PlanningOwnerAccess &){
        auto connection=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        return make<Executor>(cast_factory(connection));
    });
    host.collect();
    host.invoke([&](PlanningOwnerAccess &access){
        auto connection=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        auto a=make<AttributeReference>("retained_left",d::LogicalType::INTEGER,false);
        auto b=make<AttributeReference>("retained_right",d::LogicalType::INTEGER,false);
        auto join=make<Join>(relation(connection,a,true),relation(connection,b,false),make<LeftOuter>());
        auto projected=as<const Project>(access.borrow(root)->execute(join));
        check(bool(projected),"retained native Cast factory still rewrites the original outer-join case");
        auto null=as<const Alias>(projected->project_list()[1]);auto cast=as<const Cast>(null->child());
        lemo::CatalystExpressionCompiler compiler(*connection.get(),AttributeSeq({}));
        check(cast && cast->native_binding() && null->expr_id()==b->expr_id() && compiler.evaluate_constant(cast).IsNull(),
            "Executor retains its closed native Cast service across owner frames and collection");
    });
    root.reset();host.collect();
}

} // namespace
int main() {
    try {
        const auto conf = lemo::test::initialize_planner_conf();
        d::DuckDB db(nullptr);lemo::execution::PlanningHeapHost host;
        host.invoke([&](PlanningOwnerAccess &){
            auto connection=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(db));
            lemo::CatalystExpressionCompiler compiler(*connection.get(),AttributeSeq({}));
            union_cases(connection);
            nested_empty_outputs(connection, compiler);
            join_cases(connection,compiler);
            unary_and_root(connection);
        });
        retained_cast_executor(host,db);
        std::cout << "Empty relation propagation contracts passed\n"; return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
