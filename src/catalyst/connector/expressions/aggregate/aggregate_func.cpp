// Spark 4.0.1 connector aggregate descriptors and V2ExpressionSQLBuilder diagnostics.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/connector/expressions/aggregate/aggregate_func.hpp"
#include <typeinfo>
namespace lemo::catalyst::connector::aggregate {
namespace {
std::string describe_call(const std::string &name, bool distinct, const connector::Expression::Children &children) {
    std::string text = name + (distinct ? "(DISTINCT " : "(");
    for (size_t i = 0; i < children.size(); ++i) {
        if (i) text += ", ";
        text += children[i]->describe();
    }
    return text + ')';
}
}
std::string Min::describe() const { return describe_call("MIN", false, children()); }
std::string Max::describe() const { return describe_call("MAX", false, children()); }
std::string Count::describe() const { return describe_call("COUNT", is_distinct(), children()); }
std::string Sum::describe() const { return describe_call("SUM", is_distinct(), children()); }
std::string Avg::describe() const { return describe_call("AVG", is_distinct(), children()); }
GeneralAggregateFunc::GCArgs GeneralAggregateFunc::prepare(PlanningOwnerAccess &access, std::string name,
        bool distinct, Children children, std::vector<PlanningBorrow<const connector::SortValue>> ordering) {
    StoredInputs stored;
    StoredOrdering orders;
    for (const auto &child : children) {
        if (!child) throw std::invalid_argument("null general aggregate input");
        stored.push_back(access.member(child));
    }
    for (const auto &order : ordering) {
        if (!order) throw std::invalid_argument("null aggregate ordering");
        orders.push_back(access.member(order));
    }
    return {std::move(name), distinct, std::move(stored), std::move(orders)};
}
std::string GeneralAggregateFunc::describe() const {
    const auto ordering = ordering_within_groups();
    if (ordering.empty()) return describe_call(name(), is_distinct(), children());
    if (is_distinct()) throw std::logic_error("ordered aggregate descriptor cannot render DISTINCT");
    auto result = describe_call(name(), false, children()) + " WITHIN GROUP (ORDER BY ";
    for (size_t i = 0; i < ordering.size(); ++i) {
        if (i) result += ", ";
        result += ordering[i]->describe();
    }
    return result + ')';
}
bool GeneralAggregateFunc::equals(const connector::Expression &other) const {
    const auto *aggregate = dynamic_cast<const GeneralAggregateFunc *>(&other);
    if (!aggregate || name() != aggregate->name() || is_distinct() != aggregate->is_distinct() ||
        !expression_arrays_equal(children(), aggregate->children())) return false;
    const auto orders = ordering_within_groups(), others = aggregate->ordering_within_groups();
    return expression_arrays_equal(Children(orders.begin(), orders.end()), Children(others.begin(), others.end()));
}
size_t GeneralAggregateFunc::hash_code() const {
    size_t hash = std::hash<std::string>{}(name());
    hash = 31 * hash + size_t(is_distinct());
    hash = 31 * hash + expression_array_hash(children());
    const auto orders = ordering_within_groups();
    return 31 * hash + expression_array_hash(Children(orders.begin(), orders.end()));
}
UserDefinedAggregateFunc::GCArgs UserDefinedAggregateFunc::prepare(PlanningOwnerAccess &access, std::string name,
        std::string canonical_name, bool distinct, Children children) {
    StoredInputs stored;
    for (const auto &child : children) {
        if (!child) throw std::invalid_argument("null user-defined aggregate input");
        stored.push_back(access.member(child));
    }
    return {std::move(name), std::move(canonical_name), distinct, std::move(stored)};
}
std::string UserDefinedAggregateFunc::describe() const { return describe_call(name(), is_distinct(), children()); }
bool UserDefinedAggregateFunc::equals(const connector::Expression &other) const {
    if (typeid(*this) != typeid(other)) return false;
    const auto &aggregate = static_cast<const UserDefinedAggregateFunc &>(other);
    return name() == aggregate.name() && canonical_name() == aggregate.canonical_name() &&
        is_distinct() == aggregate.is_distinct() && expression_arrays_equal(children(), aggregate.children());
}
size_t UserDefinedAggregateFunc::hash_code() const {
    size_t hash = std::hash<std::string>{}(name());
    hash = 31 * hash + std::hash<std::string>{}(canonical_name());
    hash = 31 * hash + size_t(is_distinct());
    return 31 * hash + expression_array_hash(children());
}
} // namespace lemo::catalyst::connector::aggregate
