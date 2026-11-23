#include "cspark/catalyst/expressions/list_query.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/lateral_subquery.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/sort_order.hpp"
#include "cspark/catalyst/expressions/lambda_function.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <iostream>
namespace {
namespace c = cspark::catalyst; namespace d = duckdb;
using Expr = c::Expression::Ptr;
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
public:
    Opaque(Expr child, bool stable) : UnaryExpression(std::move(child)), stable_(stable) {}
    bool deterministic() const override { return stable_; }
    bool foldable() const override { return false; }
    d::LogicalType data_type() const override { return d::LogicalType::BOOLEAN; }
    std::string node_name() const override { return "JoinPredicateFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &other) const override { return stable_ == static_cast<const Opaque &>(other).stable_; }
    size_t parameter_hash() const override { return stable_; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<Opaque>(children.at(0), stable_); }
private: const bool stable_;
};
class CanonicalPlanFailure final : public c::LeafNode {
public:
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "CanonicalPlanFailure"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr do_canonicalize() const override { throw std::runtime_error("plan canonical failed"); }
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override { return std::make_shared<CanonicalPlanFailure>(); }
    Ptr copy_with_expressions(Expressions) const override { return copy_with_children({}); }
    bool same_parameters(const c::LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
class CanonicalExpressionFailure final : public c::LeafExpression {
public:
    bool nullable() const override { return false; }
    d::LogicalType data_type() const override { return d::LogicalType::BOOLEAN; }
    std::string node_name() const override { return "CanonicalExpressionFailure"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr compute_canonicalized() const override { throw std::runtime_error("outer canonical failed"); }
    Ptr copy_with_children(Children) const override { return std::make_shared<CanonicalExpressionFailure>(); }
    bool same_parameters(const c::Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
void nodes() {
    auto a = std::make_shared<c::AttributeReference>("a", d::LogicalType::INTEGER, false);
    auto b = std::make_shared<c::AttributeReference>("b", d::LogicalType::VARCHAR);
    auto extra = std::make_shared<c::AttributeReference>("decorrelated", d::LogicalType::BOOLEAN);
    auto plan = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{a, b, extra});
    auto hint = std::make_shared<c::HintInfo>(c::HintInfo{c::BROADCAST});
    auto id = c::ExprId::new_expr_id();
    auto query = std::make_shared<c::ListQuery>(plan, c::Expression::Children{a}, id, 2, c::Expression::Children{b}, hint);
    check(query->resolved() && !query->foldable() && query->children().size() == 2 && query->children()[0] == a && query->children()[1] == b,
        "ListQuery resolved, Unevaluable and source outer/join child ordering");
    check(query->child_outputs() == c::LogicalPlan::Attributes({a, b}) && query->references() == c::AttributeSet(a),
        "original column count and only outer-attribute references");
    check(query->data_type().id() == d::LogicalTypeId::STRUCT && d::StructType::GetChildCount(query->data_type()) == 2 &&
        query->type_annotations()->fields()[0].name == "a" && !query->type_annotations()->fields()[0].nullable,
        "native multi-column type preserves names and field annotations, excluding decorrelated output");
    rejects([&] { query->nullable(); }, "ListQuery nullability is not defined");
    auto legacy = std::make_shared<c::ListQuery>(plan, c::Expression::Children{a}, id, 2, c::Expression::Children{b}, hint, true);
    check(!legacy->nullable() && legacy->fast_equals(*query) && legacy->hash_code() == query->hash_code(),
        "query configuration changes nullable access but is not another source case-class field");
    check(query->has_own_pattern(c::TreePattern::LIST_SUBQUERY) && query->has_own_pattern(c::TreePattern::PLAN_EXPRESSION), "list and plan patterns compose");
    for (int32_t count : {-2, -1, 0, 1, 2, 99}) {
        auto q = std::make_shared<c::ListQuery>(plan, c::Expression::Children{}, c::ExprId::new_expr_id(), count);
        check(q->resolved() == (count != -1), "source resolution excludes exactly numCols=-1");
        check(q->child_outputs().size() == (count < 0 ? 0u : std::min(size_t(count), size_t(3))), "source take bounds, without new schema-size validation");
        if (count <= 1) check(q->data_type() == a->data_type(), "zero and negative numCols still use first output scalar type");
    }
    auto empty = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{});
    rejects([&] { std::make_shared<c::ListQuery>(empty)->data_type(); }, "empty plan output");
    check(std::make_shared<c::ListQuery>(empty, c::Expression::Children{}, c::ExprId::new_expr_id(), 2)->data_type().id() == d::LogicalTypeId::STRUCT,
        "numCols>1 with empty output produces empty structural type");
    auto duplicate = a->with_name("A");
    auto duplicate_plan = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{a, duplicate});
    auto duplicate_query = std::make_shared<c::ListQuery>(duplicate_plan, c::Expression::Children{}, c::ExprId::new_expr_id(), 2);
    check(duplicate_query->data_type().id() == d::LogicalTypeId::TUPLE && duplicate_query->type_annotations()->fields()[1].name == "A",
        "existing native positional TUPLE adaptation preserves case-colliding logical field names");
    auto next = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{b});
    auto new_plan = std::dynamic_pointer_cast<const c::ListQuery>(legacy->with_new_plan(next));
    check(new_plan && new_plan->plan() == next && new_plan->expr_id() == id && new_plan->num_cols() == 2 && new_plan->hint() == hint && !new_plan->nullable(),
        "list withNewPlan retains all source fields and configuration snapshot");
    auto new_outer = std::dynamic_pointer_cast<const c::ListQuery>(query->with_new_outer_attrs({b}));
    check(new_outer->outer_attrs()[0] == b && new_outer->join_cond()[0] == b && new_outer->hint() == hint, "list outer replacement preserves join partition");
    auto no_hint = std::dynamic_pointer_cast<const c::ListQuery>(query->with_new_hint({}));
    check(!no_hint->hint() && no_hint->num_cols() == 2, "list hint replacement");
    auto copied = std::dynamic_pointer_cast<const c::ListQuery>(query->with_new_children({b, a}));
    check(copied->outer_attrs()[0] == b && copied->join_cond()[0] == a && copied->expr_id() == id, "list children copy retains partition sizes and identity");
    auto canonical = std::dynamic_pointer_cast<const c::ListQuery>(legacy->canonicalized());
    check(canonical->expr_id() == c::ExprId(0) && !canonical->hint() && canonical->num_cols() == 2 && canonical->plan()->is_canonicalized_plan() &&
        !canonical->nullable(), "list canonicalizes embedded plan and children, clears source identity/hint, retains numCols and query snapshot");
    auto bad_plan = std::make_shared<CanonicalPlanFailure>();
    auto bad_outer = std::make_shared<CanonicalExpressionFailure>();
    rejects([&] { std::make_shared<c::ListQuery>(bad_plan, c::Expression::Children{bad_outer})->canonicalized(); }, "plan canonical failed");
    rejects([&] { std::make_shared<c::Exists>(bad_plan, c::Expression::Children{bad_outer})->canonicalized(); }, "plan canonical failed");
    auto exists = std::make_shared<c::Exists>(plan, c::Expression::Children{a}, id, c::Expression::Children{b}, hint);
    check(exists->data_type() == d::LogicalType::BOOLEAN && !exists->nullable() && !exists->foldable() && exists->resolved() &&
        exists->references() == c::AttributeSet(a) && exists->has_own_pattern(c::TreePattern::EXISTS_SUBQUERY), "Exists predicate type, nullable, scope and pattern");
    auto exists_copy = std::dynamic_pointer_cast<const c::Exists>(exists->with_new_children({b, a}));
    check(exists_copy->outer_attrs()[0] == b && exists_copy->join_cond()[0] == a && exists_copy->hint() == hint, "exists child partition copy");
    auto exists_plan = std::dynamic_pointer_cast<const c::Exists>(exists->with_new_plan(next));
    auto exists_outer = std::dynamic_pointer_cast<const c::Exists>(exists->with_new_outer_attrs({b}));
    auto exists_hint = std::dynamic_pointer_cast<const c::Exists>(exists->with_new_hint({}));
    check(exists_plan->plan() == next && exists_plan->expr_id() == id && exists_outer->outer_attrs()[0] == b && !exists_hint->hint(), "exists independent copy operations");
    auto exists_canonical = std::dynamic_pointer_cast<const c::Exists>(exists->canonicalized());
    check(exists_canonical->expr_id() == c::ExprId(0) && !exists_canonical->hint() && exists_canonical->plan()->is_canonicalized_plan(), "exists canonicalization");
    check(c::SubqueryExpression<c::LogicalPlan>::has_subquery(*query) && c::SubqueryExpression<c::LogicalPlan>::has_correlated_subquery(*exists), "existing generic subquery companions recognize new nodes");
}
void join_gate() {
    auto a = std::make_shared<c::AttributeReference>("a", d::LogicalType::BOOLEAN);
    auto plan = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{a});
    const auto gate = [](const Expr &e) { return Helper::can_evaluate_within_join(e); };
    auto list = std::make_shared<c::ListQuery>(plan, c::Expression::Children{}, c::ExprId::new_expr_id(), 1);
    auto exists = std::make_shared<c::Exists>(plan);
    check(!gate(list) && !gate(exists) && !gate(std::make_shared<c::Not>(exists)), "ListQuery/Exists rejected even uncorrelated; generic recursion rejects nested predicate subquery");
    auto scalar = std::make_shared<c::ScalarSubquery>(plan);
    auto lateral = std::make_shared<c::LateralSubquery>(plan);
    check(gate(scalar) && gate(lateral), "other uncorrelated subqueries accepted before Unevaluable branch");
    check(!gate(std::make_shared<c::ScalarSubquery>(plan, c::Expression::Children{a})) &&
        !gate(std::make_shared<c::ScalarSubquery>(plan, c::Expression::Children{}, c::ExprId::new_expr_id(), c::Expression::Children{a})),
        "all subquery expression children must be empty, not just outerAttrs");
    auto volatile_plan = std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(std::make_shared<Opaque>(a, false), "v")}, plan);
    check(!gate(std::make_shared<c::ScalarSubquery>(volatile_plan)), "embedded nondeterminism rejected before uncorrelated subquery acceptance");
    check(gate(a) && dynamic_cast<const c::detail::UnevaluableMarker *>(a.get()), "AttributeReference is accepted before its actual Unevaluable trait");
    check(!gate(std::make_shared<c::PrettyAttribute>("p")) && !gate(std::make_shared<c::OuterReference>(a)) &&
        !gate(std::make_shared<c::UnresolvedAttribute>(std::vector<std::string>{"x"})) &&
        !gate(std::make_shared<c::UnresolvedNamedLambdaVariable>(std::vector<std::string>{"lambda"})), "manually composed source Unevaluable classes share marker");
    check(!gate(std::make_shared<c::SortOrder>(a, c::SortDirection::ascending(), c::NullOrdering::nulls_first())), "Unevaluable sort metadata cannot become a join predicate");
    auto t = c::Literal::true_literal();
    check(!gate(std::make_shared<Opaque>(t, false)), "ordinary nondeterministic expressions cannot become Join conditions");
    check(gate(t) && gate(std::make_shared<Opaque>(t, true)), "deterministic nonfoldable ordinary expression remains join evaluable");
}
}
int main() {
    try { nodes(); join_gate(); std::cout << "ListQuery/Exists and source canEvaluateWithinJoin contracts passed\n"; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
