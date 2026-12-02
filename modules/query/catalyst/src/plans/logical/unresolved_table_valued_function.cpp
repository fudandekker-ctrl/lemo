// Apache Spark 4.0.1 unresolved.scala:188-248; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache 2.0.
#include "lemo/catalyst/analysis/unresolved_table_valued_function.hpp"
namespace lemo::catalyst {
namespace {
std::string names_json(const std::vector<std::string> &names) {
    std::string result = "[";
    for (size_t i = 0; i < names.size(); ++i) {
        if (i) result += ',';
        result += AnyTreeNode::quote_json(names[i]);
    }
    return result + ']';
}
size_t names_hash(const std::vector<std::string> &names) {
    size_t hash = 0;
    for (const auto &name : names) hash = hash * 31 + std::hash<std::string>{}(name);
    return hash;
}
}
UnresolvedTableValuedFunction::GCArgs UnresolvedTableValuedFunction::prepare(
        PlanningOwnerAccess &access, std::vector<std::string> name, Expressions arguments, bool streaming) {
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
    std::vector<cppgc::Member<const Expression>> stored;
    for (auto argument : arguments) {
        if (!argument) throw std::invalid_argument("null TVF argument");
        stored.push_back(access.member(argument));
    }
    return {std::move(origin), std::move(children), Fields({std::move(name), std::move(stored), streaming})};
}
std::string UnresolvedTableValuedFunction::arg_string(int32_t fields) const {
    std::string result = names_json(name()) + "(";
    bool first = true;
    for (auto argument : function_args()) {
        if (!first) result += ", ";
        result += argument->simple_string(fields);
        first = false;
    }
    return result + ")";
}
std::string UnresolvedTableValuedFunction::code_arguments() const {
    std::string arguments = "[";
    for (auto argument : function_args()) { if (arguments.size() > 1) arguments += ','; arguments += argument->as_code(); }
    return names_json(name()) + ',' + arguments + "]," + (is_streaming() ? "true" : "false");
}
AnyTreeNode::JsonFields UnresolvedTableValuedFunction::json_fields() const {
    std::string arguments = "[";
    bool first = true;
    for (auto argument : function_args()) {
        if (!first) arguments += ',';
        arguments += argument->to_json();
        first = false;
    }
    return {{"name", names_json(name())}, {"functionArgs", arguments + ']'}, {"isStreaming", is_streaming() ? "true" : "false"}};
}
LogicalPlan::Ptr UnresolvedTableValuedFunction::copy_with_expressions(Expressions arguments) const {
    auto access = CurrentAccess::get();
    return NodeFactory<UnresolvedTableValuedFunction>::make(access, name(), std::move(arguments), is_streaming());
}
LogicalPlan::Ptr UnresolvedTableValuedFunction::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("TVF is a leaf plan");
    return copy_with_expressions(function_args().to_vector());
}
bool UnresolvedTableValuedFunction::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const UnresolvedTableValuedFunction &>(plan);
    if (name() != other.name() || is_streaming() != other.is_streaming() ||
            function_args().size() != other.function_args().size()) return false;
    for (size_t i = 0; i < function_args().size(); ++i)
        if (!function_args()[i]->fast_equals(*other.function_args()[i])) return false;
    return true;
}
size_t UnresolvedTableValuedFunction::parameter_hash() const {
    size_t hash = names_hash(name()) ^ size_t(is_streaming());
    for (auto argument : function_args()) hash = hash * 31 + argument->hash_code();
    return hash;
}
std::string UnresolvedTVFAliases::arg_string(int32_t) const { return names_json(name()) + ',' + names_json(output_names()); }
std::string UnresolvedTVFAliases::code_arguments() const {
    return names_json(name()) + ',' + child()->as_code() + ',' + names_json(output_names());
}
AnyTreeNode::JsonFields UnresolvedTVFAliases::json_fields() const {
    return {{"name", names_json(name())}, {"outputNames", names_json(output_names())}, {"child", child()->to_json()}};
}
LogicalPlan::Ptr UnresolvedTVFAliases::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("TVF aliases has no expressions");
    auto access = CurrentAccess::get();
    return NodeFactory<UnresolvedTVFAliases>::make(access, name(), child(), output_names());
}
LogicalPlan::Ptr UnresolvedTVFAliases::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("TVF aliases requires one child");
    auto access = CurrentAccess::get();
    return NodeFactory<UnresolvedTVFAliases>::make(access, name(), children[0], output_names());
}
bool UnresolvedTVFAliases::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const UnresolvedTVFAliases &>(plan);
    return name() == other.name() && output_names() == other.output_names();
}
size_t UnresolvedTVFAliases::parameter_hash() const { return names_hash(name()) * 31 + names_hash(output_names()); }
} // namespace lemo::catalyst
