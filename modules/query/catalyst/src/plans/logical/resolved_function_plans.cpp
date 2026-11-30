// Apache Spark 4.0.1 v2ResolutionPlans.scala:213-228, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/plans/logical/resolved_function_plans.hpp"
#include "lemo/catalyst/catalog/functions/v1_function.hpp"
namespace lemo::catalyst {
namespace {
bool same_function(PlanningBorrow<const UnboundFunction> left, PlanningBorrow<const UnboundFunction> right) {
    auto access = CurrentAccess::get();
    const auto a = access.cast<const V1Function>(left), b = access.cast<const V1Function>(right);
    return a && b ? access.same_identity(a->info(), b->info()) : access.same_identity(left, right);
}
size_t function_hash(PlanningBorrow<const UnboundFunction> function) {
    auto access = CurrentAccess::get();
    if (const auto v1 = access.cast<const V1Function>(function)) return access.identity_hash(v1->info());
    return access.identity_hash(function);
}
}
ResolvedPersistentFunc::GCArgs ResolvedPersistentFunc::prepare(PlanningOwnerAccess &access,
        PlanningBorrow<const FunctionCatalog> catalog, std::shared_ptr<const Identifier> identifier,
        PlanningBorrow<const UnboundFunction> function) {
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
    if (!catalog || !identifier || !function) throw std::invalid_argument("null persistent function descriptor");
    return {std::move(origin), std::move(children), Fields({access.member(catalog), qualify_native(std::move(identifier)), access.member(function)})};
}
ResolvedNonPersistentFunc::GCArgs ResolvedNonPersistentFunc::prepare(PlanningOwnerAccess &access,
        std::string name, PlanningBorrow<const UnboundFunction> function) {
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
    if (!function) throw std::invalid_argument("null non-persistent function descriptor");
    return {std::move(origin), std::move(children), Fields({std::move(name), access.member(function)})};
}
std::string ResolvedPersistentFunc::arg_string(int32_t) const { return identifier()->to_string() + ", " + func()->name(); }
AnyTreeNode::JsonFields ResolvedPersistentFunc::json_fields() const { return {{"identifier", quote_json(identifier()->to_string())}, {"func", quote_json(func()->name())}}; }
LogicalPlan::Ptr ResolvedPersistentFunc::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("resolved function has no expressions");
    auto access = CurrentAccess::get();
    return NodeFactory<ResolvedPersistentFunc>::make(access, catalog(), identifier(), func());
}
LogicalPlan::Ptr ResolvedPersistentFunc::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("resolved function is a leaf");
    return copy_with_expressions({});
}
bool ResolvedPersistentFunc::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const ResolvedPersistentFunc &>(plan);
    [[maybe_unused]] auto access = CurrentAccess::get();
    return access.same_identity(catalog(), other.catalog()) && identifier()->equals(*other.identifier()) && same_function(func(), other.func());
}
size_t ResolvedPersistentFunc::parameter_hash() const { return CurrentAccess::get().identity_hash(catalog()) ^ identifier()->hash_code() ^ function_hash(func()); }
std::string ResolvedNonPersistentFunc::arg_string(int32_t) const { return name() + ", " + func()->name(); }
AnyTreeNode::JsonFields ResolvedNonPersistentFunc::json_fields() const { return {{"name", quote_json(name())}, {"func", quote_json(func()->name())}}; }
LogicalPlan::Ptr ResolvedNonPersistentFunc::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("resolved function has no expressions");
    auto access = CurrentAccess::get();
    return NodeFactory<ResolvedNonPersistentFunc>::make(access, name(), func());
}
LogicalPlan::Ptr ResolvedNonPersistentFunc::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("resolved function is a leaf");
    return copy_with_expressions({});
}
bool ResolvedNonPersistentFunc::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const ResolvedNonPersistentFunc &>(plan);
    return name() == other.name() && same_function(func(), other.func());
}
size_t ResolvedNonPersistentFunc::parameter_hash() const { return std::hash<std::string>{}(name()) ^ function_hash(func()); }
} // namespace lemo::catalyst
