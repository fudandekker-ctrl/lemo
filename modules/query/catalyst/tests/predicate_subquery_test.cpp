#include "gtest_runner.hpp"
#include "lemo/catalyst/expressions/list_query.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/lateral_subquery.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/sort_order.hpp"
#include "lemo/catalyst/expressions/lambda_function.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"
namespace {
namespace c = lemo::catalyst; namespace d = duckdb;
using Expr = c::Expression::Ptr;
using Access=lemo::execution::PlanningOwnerAccess;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *message) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(message) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected predicate subquery error");
}
struct Helper : c::PredicateHelper { using c::PredicateHelper::can_evaluate_within_join; };
// Independent expression-shape fixture: not foldable is not Unevaluable.
class Opaque final : public c::UnaryExpression {
    using Fields=c::PlanningFields<bool>;
    struct GCArgs{PreparedOrigin origin;c::UnaryLike<c::Expression>::PreparedChildren children;Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Opaque>;
    static GCArgs prepare(Access &access,Expr child,bool stable){
        auto origin=capture_origin();auto children=c::UnaryLike<c::Expression>::prepare_children(access,Children{child});
        return {std::move(origin),std::move(children),Fields(std::make_tuple(stable))};
    }
public:
    Opaque(Access &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{UnaryExpression::Trace(visitor);fields_.Trace(visitor);}
    bool deterministic() const override { return stable(); }
    bool foldable() const override { return false; }
    d::LogicalType data_type() const override { return d::LogicalType::BOOLEAN; }
    std::string node_name() const override { return "JoinPredicateFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &other) const override { return stable() == static_cast<const Opaque &>(other).stable(); }
    size_t parameter_hash() const override { return stable(); }
    Ptr copy_with_children(Children children) const override { return planning_node<Opaque>(children.at(0), stable()); }
private:
    bool stable()const{return fields_.get<0>();}
    Fields fields_;
};
class CanonicalPlanFailure final : public c::LeafNode {
    struct GCArgs{PreparedOrigin origin;c::LeafLike<c::LogicalPlan>::PreparedChildren children;};
    friend struct lemo::catalyst::NodeFactory<CanonicalPlanFailure>;
    static GCArgs prepare(Access &access){
        auto origin=capture_origin();auto children=c::LeafLike<c::LogicalPlan>::prepare_children(access,Children{});
        return {std::move(origin),std::move(children)};
    }
public:
    CanonicalPlanFailure(Access &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)){}
    void Trace(cppgc::Visitor *visitor)const override{LeafNode::Trace(visitor);}
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "CanonicalPlanFailure"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr do_canonicalize() const override { throw std::runtime_error("plan canonical failed"); }
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override { return planning_node<CanonicalPlanFailure>(); }
    Ptr copy_with_expressions(Expressions) const override { return copy_with_children({}); }
    bool same_parameters(const c::LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
class CanonicalExpressionFailure final : public c::LeafExpression {
    struct GCArgs{PreparedOrigin origin;c::LeafLike<c::Expression>::PreparedChildren children;};
    friend struct lemo::catalyst::NodeFactory<CanonicalExpressionFailure>;
    static GCArgs prepare(Access &access){
        auto origin=capture_origin();auto children=c::LeafLike<c::Expression>::prepare_children(access,Children{});
        return {std::move(origin),std::move(children)};
    }
public:
    CanonicalExpressionFailure(Access &access,GCArgs &&args)noexcept:LeafExpression(access,std::move(args.origin),std::move(args.children)){}
    void Trace(cppgc::Visitor *visitor)const override{LeafExpression::Trace(visitor);}
    bool nullable() const override { return false; }
    d::LogicalType data_type() const override { return d::LogicalType::BOOLEAN; }
    std::string node_name() const override { return "CanonicalExpressionFailure"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr compute_canonicalized() const override { throw std::runtime_error("outer canonical failed"); }
    Ptr copy_with_children(Children) const override { return planning_node<CanonicalExpressionFailure>(); }
    bool same_parameters(const c::Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
using Hint=std::shared_ptr<const c::HintInfo>;
bool same_hint_owner(const Hint &left,const Hint &right) {
    return left.get()==right.get() && !left.owner_before(right) && !right.owner_before(left);
}
template<class Node> void owned_hint_contract(const lemo::execution::PlanningBorrow<const Node> &node,
    const c::LogicalPlan::Ptr &next,const Hint &caller_hint) {
    const Hint owned=node->hint();
    check(owned && *owned==*caller_hint && owned.get()!=caller_hint.get() && same_hint_owner(node->hint(),owned),
        "raw subquery hint input is deeply snapshotted and repeated getter retains the exact owned object");
    auto planned=planning_cast<const Node>(node->with_new_plan(next));
    auto outer=planning_cast<const Node>(node->with_new_outer_attrs({node->join_cond()[0]}));
    auto children=planning_cast<const Node>(node->with_new_children({node->join_cond()[0],node->outer_attrs()[0]}));
    auto cloned=planning_cast<const Node>(node->clone());
    for(const auto &copy:{planned,outer,children,cloned}) {
        check(copy && copy!=node && copy->expr_id()==node->expr_id(),
            "internal subquery copies retain a distinct node and the original ExprId");
        const Hint copy_hint=copy->hint();
        check(same_hint_owner(copy_hint,owned) && same_hint_owner(copy->hint(),copy_hint),
            "internal subquery copies and repeated getters preserve exact owned hint object/control block");
    }
    check(planned->plan()==next && outer->outer_attrs()==c::Expression::Children{node->join_cond()[0]} &&
        outer->join_cond()==node->join_cond() && children->outer_attrs()==outer->outer_attrs() &&
        children->join_cond()==c::Expression::Children{node->outer_attrs()[0]} && cloned->fast_equals(*node),
        "hint identity preservation does not change plan, outer/join partitions or clone value contracts");
    auto external=std::make_shared<const c::HintInfo>(c::HintInfo{c::SHUFFLE_HASH});
    auto replaced=planning_cast<const Node>(node->with_new_hint(external));
    check(replaced->hint() && *replaced->hint()==*external && replaced->hint().get()!=external.get() &&
        replaced->hint().get()!=owned.get() && replaced->plan()==node->plan() && replaced->expr_id()==node->expr_id(),
        "public withNewHint snapshots a new external input while retaining the original plan and identity");
    auto resnapshotted=planning_cast<const Node>(node->with_new_hint(owned));
    check(*resnapshotted->hint()==*owned && resnapshotted->hint().get()!=owned.get(),
        "public withNewHint cannot turn an exposed shared pointer into a certified internal hint token");
    auto canonical=planning_cast<const Node>(node->canonicalized());
    check(canonical && !canonical->hint() && canonical->expr_id()==c::ExprId(0) && canonical->plan()->is_canonicalized_plan(),
        "source subquery canonicalization drops hints and normalizes identity while canonicalizing the plan");
}
struct CallerHintOwner {
    CallerHintOwner(Hint value,lemo::execution::PlanningRoot<const c::Expression> retained)
        : hint(std::move(value)),root(std::move(retained)) {}
    Hint hint;
    lemo::execution::PlanningRoot<const c::Expression> root;
};
void caller_hint_control_block(const c::LogicalPlan::Ptr &plan,const Expr &outer,const Expr &join) {
    auto access=lemo::execution::CurrentAccess::get();
    auto retained=planning_node<c::Literal>(d::Value::INTEGER(37));
    auto source=std::make_shared<const c::HintInfo>(c::HintInfo{c::BROADCAST});
    auto caller=std::make_shared<CallerHintOwner>(source,access.export_root(Expr(retained)));
    std::weak_ptr<CallerHintOwner> lifetime=caller;
    Hint alias(caller,caller->hint.get());
    auto id=c::ExprId::new_expr_id();
    auto list=planning_node<c::ListQuery>(plan,c::Expression::Children{outer},id,1,c::Expression::Children{join},alias);
    auto exists=planning_node<c::Exists>(plan,c::Expression::Children{outer},id,c::Expression::Children{join},alias);
    auto scalar=planning_node<c::ScalarSubquery>(plan,c::Expression::Children{outer},id,c::Expression::Children{join},alias);
    auto lateral=planning_node<c::LateralSubquery>(plan,c::Expression::Children{outer},id,c::Expression::Children{join},alias);
    // The pointee is exact native HintInfo, but its caller control block owns a
    // real external planning Root. Raw entry must sever that unrelated owner.
    alias.reset();caller.reset();
    check(lifetime.expired(),"all four raw hint factories detach an alias control block that owns a real planning Root");
    for(const Hint &hint:{list->hint(),exists->hint(),scalar->hint(),lateral->hint()})
        check(hint && *hint==*source && hint.get()!=source.get(),"detached subquery hints retain their original native value");
    auto update_owner=std::make_shared<CallerHintOwner>(source,access.export_root(Expr(retained)));
    std::weak_ptr<CallerHintOwner> update_lifetime=update_owner;
    Hint update_alias(update_owner,update_owner->hint.get());
    auto list_updated=list->with_new_hint(update_alias);
    auto exists_updated=exists->with_new_hint(update_alias);
    auto scalar_updated=scalar->with_new_hint(update_alias);
    auto lateral_updated=lateral->with_new_hint(update_alias);
    update_alias.reset();update_owner.reset();
    check(update_lifetime.expired(),"all four public hint replacement paths detach the caller Root-owning control block");
    for(const Hint &hint:{list_updated->hint(),exists_updated->hint(),scalar_updated->hint(),lateral_updated->hint()})
        check(hint && *hint==*source && hint.get()!=source.get(),"replacement snapshots preserve native hint values after caller release");
}
void nodes() {
    auto a = planning_node<c::AttributeReference>("a", d::LogicalType::INTEGER, false);
    auto b = planning_node<c::AttributeReference>("b", d::LogicalType::VARCHAR);
    auto extra = planning_node<c::AttributeReference>("decorrelated", d::LogicalType::BOOLEAN);
    auto plan = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{a, b, extra});
    auto hint = std::make_shared<c::HintInfo>(c::HintInfo{c::BROADCAST});
    auto id = c::ExprId::new_expr_id();
    auto query = planning_node<c::ListQuery>(plan, c::Expression::Children{a}, id, 2, c::Expression::Children{b}, hint);
    check(query->resolved() && !query->foldable() && query->children().size() == 2 && query->children()[0] == a && query->children()[1] == b,
        "ListQuery resolved, Unevaluable and source outer/join child ordering");
    check(query->child_outputs() == c::LogicalPlan::Attributes({a, b}) && query->references() == c::AttributeSet(a),
        "original column count and only outer-attribute references");
    check(query->data_type().id() == d::LogicalTypeId::STRUCT && d::StructType::GetChildCount(query->data_type()) == 2 &&
        query->type_annotations()->fields()[0].name == "a" && !query->type_annotations()->fields()[0].nullable,
        "native multi-column type preserves names and field annotations, excluding decorrelated output");
    rejects([&] { query->nullable(); }, "ListQuery nullability is not defined");
    auto copy_query = planning_node<c::ListQuery>(plan, c::Expression::Children{a}, id, 2, c::Expression::Children{b}, hint);
    check(copy_query->fast_equals(*query) && copy_query->hash_code() == query->hash_code(),
        "equivalent ListQuery fields preserve source structural identity");
    check(query->has_own_pattern(c::TreePattern::LIST_SUBQUERY) && query->has_own_pattern(c::TreePattern::PLAN_EXPRESSION), "list and plan patterns compose");
    for (int32_t count : {-2, -1, 0, 1, 2, 99}) {
        auto q = planning_node<c::ListQuery>(plan, c::Expression::Children{}, c::ExprId::new_expr_id(), count);
        check(q->resolved() == (count != -1), "source resolution excludes exactly numCols=-1");
        check(q->child_outputs().size() == (count < 0 ? 0u : std::min(size_t(count), size_t(3))), "source take bounds, without new schema-size validation");
        if (count <= 1) check(q->data_type() == a->data_type(), "zero and negative numCols still use first output scalar type");
    }
    auto empty = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{});
    rejects([&] { planning_node<c::ListQuery>(empty)->data_type(); }, "empty plan output");
    check(planning_node<c::ListQuery>(empty, c::Expression::Children{}, c::ExprId::new_expr_id(), 2)->data_type().id() == d::LogicalTypeId::STRUCT,
        "numCols>1 with empty output produces empty structural type");
    auto duplicate = a->with_name("A");
    auto duplicate_plan = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{a, duplicate});
    auto duplicate_query = planning_node<c::ListQuery>(duplicate_plan, c::Expression::Children{}, c::ExprId::new_expr_id(), 2);
    check(duplicate_query->data_type().id() == d::LogicalTypeId::TUPLE && duplicate_query->type_annotations()->fields()[1].name == "A",
        "existing native positional TUPLE adaptation preserves case-colliding logical field names");
    auto next = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{b});
    auto new_plan = planning_cast<const c::ListQuery>(copy_query->with_new_plan(next));
    check(new_plan && new_plan->plan() == next && new_plan->expr_id() == id && new_plan->num_cols() == 2 && (new_plan->hint() && *new_plan->hint() == *hint),
        "list withNewPlan retains source fields and hint value");
    rejects([&] { new_plan->nullable(); }, "ListQuery nullability is not defined");
    auto new_outer = planning_cast<const c::ListQuery>(query->with_new_outer_attrs({b}));
    check(new_outer->outer_attrs()[0] == b && new_outer->join_cond()[0] == b && (new_outer->hint() && *new_outer->hint() == *hint), "list outer replacement preserves join partition and hint value");
    auto no_hint = planning_cast<const c::ListQuery>(query->with_new_hint({}));
    check(!no_hint->hint() && no_hint->num_cols() == 2, "list hint replacement");
    auto copied = planning_cast<const c::ListQuery>(query->with_new_children({b, a}));
    check(copied->outer_attrs()[0] == b && copied->join_cond()[0] == a && copied->expr_id() == id, "list children copy retains partition sizes and identity");
    auto canonical = planning_cast<const c::ListQuery>(copy_query->canonicalized());
    check(canonical->expr_id() == c::ExprId(0) && !canonical->hint() && canonical->num_cols() == 2 && canonical->plan()->is_canonicalized_plan(),
        "list canonicalizes embedded plan and children, clears source identity/hint and retains numCols");
    rejects([&] { canonical->nullable(); }, "ListQuery nullability is not defined");
    auto bad_plan = planning_node<CanonicalPlanFailure>();
    auto bad_outer = planning_node<CanonicalExpressionFailure>();
    rejects([&] { planning_node<c::ListQuery>(bad_plan, c::Expression::Children{bad_outer})->canonicalized(); }, "plan canonical failed");
    rejects([&] { planning_node<c::Exists>(bad_plan, c::Expression::Children{bad_outer})->canonicalized(); }, "plan canonical failed");
    auto exists = planning_node<c::Exists>(plan, c::Expression::Children{a}, id, c::Expression::Children{b}, hint);
    check(exists->data_type() == d::LogicalType::BOOLEAN && !exists->nullable() && !exists->foldable() && exists->resolved() &&
        exists->references() == c::AttributeSet(a) && exists->has_own_pattern(c::TreePattern::EXISTS_SUBQUERY), "Exists predicate type, nullable, scope and pattern");
    auto exists_copy = planning_cast<const c::Exists>(exists->with_new_children({b, a}));
    check(exists_copy->outer_attrs()[0] == b && exists_copy->join_cond()[0] == a && (exists_copy->hint() && *exists_copy->hint() == *hint), "exists child partition copy preserves hint value");
    auto exists_plan = planning_cast<const c::Exists>(exists->with_new_plan(next));
    auto exists_outer = planning_cast<const c::Exists>(exists->with_new_outer_attrs({b}));
    auto exists_hint = planning_cast<const c::Exists>(exists->with_new_hint({}));
    check(exists_plan->plan() == next && exists_plan->expr_id() == id && exists_outer->outer_attrs()[0] == b && !exists_hint->hint(), "exists independent copy operations");
    auto exists_canonical = planning_cast<const c::Exists>(exists->canonicalized());
    check(exists_canonical->expr_id() == c::ExprId(0) && !exists_canonical->hint() && exists_canonical->plan()->is_canonicalized_plan(), "exists canonicalization");
    check(c::SubqueryExpression<c::LogicalPlan>::has_subquery(*query) && c::SubqueryExpression<c::LogicalPlan>::has_correlated_subquery(*exists), "existing generic subquery companions recognize new nodes");
    owned_hint_contract(query,next,hint);
    owned_hint_contract(exists,next,hint);
    auto scalar_plan=planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{a});
    auto scalar=planning_node<c::ScalarSubquery>(scalar_plan,c::Expression::Children{a},id,c::Expression::Children{b},hint,
        std::optional<bool>{true},std::optional<bool>{false});
    auto lateral=planning_node<c::LateralSubquery>(scalar_plan,c::Expression::Children{a},id,c::Expression::Children{b},hint);
    owned_hint_contract(scalar,next,hint);
    owned_hint_contract(lateral,next,hint);
    auto scalar_clone=planning_cast<const c::ScalarSubquery>(scalar->clone());
    check(scalar_clone->may_have_count_bug()==scalar->may_have_count_bug() && scalar_clone->need_single_join()==scalar->need_single_join(),
        "scalar hint-preserving clone also retains its original count-bug and single-join flags");
    check(same_hint_owner(new_plan->hint(),copy_query->hint()),"ListQuery withNewPlan also preserves the exact original owned hint");
    caller_hint_control_block(scalar_plan,a,b);
}
void join_gate() {
    auto a = planning_node<c::AttributeReference>("a", d::LogicalType::BOOLEAN);
    auto plan = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{a});
    const auto gate = [](const Expr &e) { return Helper::can_evaluate_within_join(e); };
    auto list = planning_node<c::ListQuery>(plan, c::Expression::Children{}, c::ExprId::new_expr_id(), 1);
    auto exists = planning_node<c::Exists>(plan);
    check(!gate(list) && !gate(exists) && !gate(planning_node<c::Not>(exists)), "ListQuery/Exists rejected even uncorrelated; generic recursion rejects nested predicate subquery");
    auto scalar = planning_node<c::ScalarSubquery>(plan);
    auto lateral = planning_node<c::LateralSubquery>(plan);
    check(gate(scalar) && gate(lateral), "other uncorrelated subqueries accepted before Unevaluable branch");
    check(!gate(planning_node<c::ScalarSubquery>(plan, c::Expression::Children{a})) &&
        !gate(planning_node<c::ScalarSubquery>(plan, c::Expression::Children{}, c::ExprId::new_expr_id(), c::Expression::Children{a})),
        "all subquery expression children must be empty, not just outerAttrs");
    auto volatile_plan = planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(planning_node<Opaque>(a, false), "v")}, plan);
    check(!gate(planning_node<c::ScalarSubquery>(volatile_plan)), "embedded nondeterminism rejected before uncorrelated subquery acceptance");
    check(gate(a) && dynamic_cast<const c::detail::UnevaluableMarker *>(a.operator->()), "AttributeReference is accepted before its actual Unevaluable trait");
    check(!gate(planning_node<c::PrettyAttribute>("p")) && !gate(planning_node<c::OuterReference>(a)) &&
        !gate(planning_node<c::UnresolvedAttribute>(std::vector<std::string>{"x"})) &&
        !gate(planning_node<c::UnresolvedNamedLambdaVariable>(std::vector<std::string>{"lambda"})), "manually composed source Unevaluable classes share marker");
    check(!gate(planning_node<c::SortOrder>(a, c::SortDirection::ascending(), c::NullOrdering::nulls_first())), "Unevaluable sort metadata cannot become a join predicate");
    auto t = c::Literal::true_literal();
    check(!gate(planning_node<Opaque>(t, false)), "ordinary nondeterministic expressions cannot become Join conditions");
    check(gate(t) && gate(planning_node<Opaque>(t, true)), "deterministic nonfoldable ordinary expression remains join evaluable");
}
}

TEST(CatalystPredicateSubquery, Nodes) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) { nodes(); });
    host.close();
}

TEST(CatalystPredicateSubquery, JoinGate) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) { join_gate(); });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
