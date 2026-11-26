// Apache Spark 4.0.1 UnionResolver.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/analysis/resolver/union_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/resolver.hpp"
#include "lemo/catalyst/analysis/resolver/expression_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/explicitly_unsupported_resolver_feature.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/errors/query_compilation_errors.hpp"
#include <unordered_set>
namespace lemo::catalyst {
UnionResolver::GCArgs UnionResolver::prepare(PlanningOwnerAccess &access, PlanningBorrow<const NameScopeStack> scopes,
        PlanningBorrow<const ExpressionResolver> expressions, FindWiderTypeForTwo wider, CastFactory factory, bool ansi) {
    if (!scopes || !expressions || !access.same_identity(scopes, expressions->get_name_scopes()))
        throw std::invalid_argument("UnionResolver requires the original name scopes and ExpressionResolver");
    return {prepare_cast(access, factory), {access.member(scopes), access.member(expressions),
        access.member(expressions->get_expression_id_assigner()), FieldCodec<FindWiderTypeForTwo>::store(access, wider),
        ansi}};
}
void UnionResolver::Trace(cppgc::Visitor *visitor) const {
    PlanningHeapObject::Trace(visitor); TreeNodeResolver<Union, Union, Resolver>::Trace(visitor);
    CastSupport::Trace(visitor); fields_.Trace(visitor);
}
PlanningBorrow<const NameScopeStack> UnionResolver::scopes() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
PlanningBorrow<const ExpressionResolver> UnionResolver::expressions() const { auto access = CurrentAccess::get(); return access.local(fields_.get<1>()); }
PlanningBorrow<const ExpressionIdAssigner> UnionResolver::assigner() const { auto access = CurrentAccess::get(); return access.local(fields_.get<2>()); }
void UnionResolver::check_owner(PlanningBorrow<const Resolver> owner) const {
    auto access = CurrentAccess::get(); (void)access.member(owner);
    if (!owner || !access.same_identity(owner->get_union_resolver(), local_self<UnionResolver>()) ||
            !access.same_identity(owner->get_name_scopes(), scopes()) || !access.same_identity(owner->get_expression_resolver(), expressions()) ||
            !access.same_identity(expressions()->get_expression_id_assigner(), assigner()))
        throw std::invalid_argument("UnionResolver owner mismatch");
}
PlanningBorrow<const Union> UnionResolver::resolve(PlanningBorrow<const Resolver> owner, const PlanningBorrow<const Union> &plan) const {
    check_owner(owner);
    if (!plan || plan->children().empty()) throw std::invalid_argument("UnionResolver requires nonempty Union children");
    // The source Guard excludes these shapes. Direct component callers must
    // not reinterpret them as positional UNION.
    if (plan->by_name() || plan->allow_missing_col()) throw ExplicitlyUnsupportedResolverFeature("Union by name or missing columns");
    std::optional<LogicalPlan::Attributes> old_output;
    std::optional<Outputs> old_child_outputs;
    if (plan->resolved()) {
        old_output = plan->output(); old_child_outputs.emplace();
        for (const auto &child : plan->children()) old_child_outputs->push_back(child->output());
    }
    LogicalPlan::Children children;
    Outputs outputs;
    for (size_t index = 0; index < plan->children().size(); ++index) {
        const auto resolved = scopes()->with_new_scope([&] {
            return assigner()->with_new_mapping(index == 0, [&] {
                auto child = owner->resolve(plan->children()[index]);
                return std::make_pair(child, scopes()->top()->output());
            });
        });
        children.push_back(resolved.first); outputs.push_back(resolved.second);
    }
    auto projected = perform_projection_based_expression_id_deduplication(children, outputs, old_child_outputs);
    auto deduplicated = perform_individual_output_expression_id_deduplication(projected.first, projected.second);
    auto result = need_to_coerce_child_outputs(deduplicated.second)
        ? coerce_child_outputs(deduplicated.first, deduplicated.second, validate_and_deduce_types(*plan, deduplicated.second))
        : std::move(deduplicated);
    ExpressionIdAssigner::assert_outputs_have_no_conflicting_expression_ids(result.second);
    CurrentOrigin::with_origin(plan->origin(), [&] { scopes()->overwrite_top(Union::merge_child_outputs(result.second)); });
    assigner()->create_mapping(scopes()->top()->output(), old_output);
    auto access = CurrentAccess::get();
    const auto resolved = NodeFactory<Union>::make(access, std::move(result.first), plan->by_name(), plan->allow_missing_col(), plan->options());
    resolved->copy_tags_from(*plan);
    return resolved;
}
UnionResolver::Inputs UnionResolver::perform_projection_based_expression_id_deduplication(
        const LogicalPlan::Children &children, const Outputs &outputs, const std::optional<Outputs> &old_outputs) const {
    if (!old_outputs) return {children, outputs};
    Inputs result;
    std::unordered_set<ExprId, ExprIdHash> old_ids;
    auto access = CurrentAccess::get();
    for (size_t index = 0; index < children.size(); ++index) {
        const auto child = children[index];
        const auto &output = outputs[index];
        if (access.cast<const LeafNode>(child)) {
            result.first.push_back(child); result.second.push_back(output); continue;
        }
        std::unordered_set<ExprId, ExprIdHash> branch;
        bool conflicting = false;
        // Source exists short-circuits. Do not publish a conflicting branch's
        // old IDs, or include leaf outputs in this compatibility-only set.
        for (const auto &old : (*old_outputs)[index]) {
            branch.insert(old->expr_id());
            if (old_ids.count(old->expr_id())) { conflicting = true; break; }
        }
        if (conflicting) {
            Project::ProjectList aliases;
            LogicalPlan::Attributes new_output;
            for (const auto &attribute : output) {
                const auto alias = NodeFactory<Alias>::make(access, attribute, attribute->name());
                aliases.push_back(alias); new_output.push_back(alias->to_attribute());
            }
            result.first.push_back(NodeFactory<Project>::make(access, std::move(aliases), child));
            result.second.push_back(std::move(new_output));
        } else {
            old_ids.insert(branch.begin(), branch.end());
            result.first.push_back(child); result.second.push_back(output);
        }
    }
    return result;
}
UnionResolver::Inputs UnionResolver::perform_individual_output_expression_id_deduplication(
        const LogicalPlan::Children &children, const Outputs &outputs) const {
    Inputs result;
    auto access = CurrentAccess::get();
    for (size_t index = 0; index < children.size(); ++index) {
        bool changed = false;
        std::unordered_set<ExprId, ExprIdHash> ids;
        Project::ProjectList expressions;
        LogicalPlan::Attributes new_output;
        for (const auto &attribute : outputs[index]) {
            if (ids.count(attribute->expr_id())) {
                changed = true;
                auto metadata = MetadataBuilder().with_metadata(attribute->metadata()).put("__is_duplicate", std::monostate{}).build();
                const auto alias = NodeFactory<Alias>::make(access, attribute, attribute->name(), ExprId::new_expr_id(),
                    std::vector<std::string>{}, std::optional<Metadata>{std::move(metadata)});
                expressions.push_back(alias); new_output.push_back(alias->to_attribute());
            } else {
                ids.insert(attribute->expr_id()); expressions.push_back(attribute); new_output.push_back(attribute);
            }
        }
        result.first.push_back(changed ? NodeFactory<Project>::make(access, std::move(expressions), children[index]) : children[index]);
        result.second.push_back(changed ? std::move(new_output) : outputs[index]);
    }
    return result;
}
bool UnionResolver::need_to_coerce_child_outputs(const Outputs &outputs) {
    const auto &first = outputs.at(0);
    for (size_t index = 1; index < outputs.size(); ++index) {
        if (outputs[index].size() != first.size()) return true;
        for (size_t column = 0; column < first.size(); ++column) {
            // Native LogicalType does not encode nested nullability/metadata.
            // Requiring its exact equality also routes differing STRUCT field
            // names through the native alignment boundary before Union merge.
            if (!outputs[index][column]->data_type().EqualsIncludingCollation(first[column]->data_type())) return true;
        }
    }
    return false;
}
std::vector<AnnotatedType> UnionResolver::validate_and_deduce_types(const Union &plan, const Outputs &outputs) const {
    std::vector<AnnotatedType> widened;
    for (const auto &attribute : outputs.at(0)) widened.emplace_back(attribute->data_type(), attribute->type_annotations());
    const auto expected = widened.size();
    for (size_t child = 1; child < outputs.size(); ++child) {
        if (outputs[child].size() != expected)
            throw QueryCompilationErrors::num_columns_mismatch("UNION", expected, child + 1, outputs[child].size(), plan.origin());
        const auto wider = finder();
        if (!wider && expected) throw UnsupportedAnalysisPath("UnionResolver native findWiderTypeForTwo is not configured");
        std::vector<AnnotatedType> next;
        for (size_t column = 0; column < expected; ++column) {
            const AnnotatedType current(outputs[child][column]->data_type(), outputs[child][column]->type_annotations());
            const auto target = wider(widened[column], current, ansi_enabled());
            if (!target) {
                // Keep the source's two increments for the table diagnostic;
                // do not silently repair its index convention during a port.
                throw QueryCompilationErrors::incompatible_column_type_error("UNION", column, child + 2,
                    widened[column].native_type, current.native_type, "", plan.origin());
            }
            if (!target->native_type.IsComplete()) throw std::logic_error("UnionResolver native common type is incomplete");
            next.push_back(*target);
        }
        widened = std::move(next);
    }
    return widened;
}
UnionResolver::Inputs UnionResolver::coerce_child_outputs(const LogicalPlan::Children &children, const Outputs &outputs,
        const std::vector<AnnotatedType> &targets) const {
    Inputs result;
    auto access = CurrentAccess::get();
    for (size_t index = 0; index < children.size(); ++index) {
        bool changed = false;
        Project::ProjectList expressions;
        LogicalPlan::Attributes new_output;
        for (size_t column = 0; column < targets.size(); ++column) {
            const auto attribute = outputs[index][column];
            if (AnnotatedType(attribute->data_type(), attribute->type_annotations()) == targets[column]) {
                expressions.push_back(attribute); new_output.push_back(attribute);
            } else {
                changed = true;
                const auto converted = cast(attribute, targets[column].native_type)->with_target_annotations(targets[column].annotations);
                const auto alias = NodeFactory<Alias>::make(access, converted, attribute->name());
                expressions.push_back(alias); new_output.push_back(alias->to_attribute());
            }
        }
        result.first.push_back(changed ? NodeFactory<Project>::make(access, std::move(expressions), children[index]) : children[index]);
        result.second.push_back(changed ? std::move(new_output) : outputs[index]);
    }
    return result;
}
} // namespace lemo::catalyst
