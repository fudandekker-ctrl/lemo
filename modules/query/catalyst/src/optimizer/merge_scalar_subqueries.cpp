// C++ translation of Spark 4.0.1 MergeScalarSubqueries.scala.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/optimizer/merge_scalar_subqueries.hpp"
#include "lemo/catalyst/expressions/scalar_subquery_reference.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/attribute_map.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <algorithm>
#include <limits>
#include <set>
namespace lemo::catalyst {
// All cache entries and Borrow mappings are local to this rule invocation.
// The final plan retains only ordinary source LP/expressions/CTE definitions.
class MergeScalarSubqueries::State final {
    using Expr = Expression::Ptr;
    using Attrs = LogicalPlan::Attributes;
    using Mapping = AttributeMap<AttributePtr>;
    using Named = std::vector<NamedExpressionPtr>;
    struct Header { Attrs attributes; Ptr plan; bool merged; std::set<int32_t> references; };
    struct Merged { Ptr plan; Mapping output; };
public:
    State(BindStruct binder, ScalarSubqueryAggregateSupport::Ptr support) : binder_(binder), support_(support) {}
    Ptr extract(const Ptr &plan) {
        const auto referenced = insert_references(plan);
        for (size_t i = 0; i < cache_.size(); ++i) {
            // remove_references does not extend the cache. Retain the source
            // index order and the distinct merged flag, even with one member.
            const auto header = cache_[i];
            const auto restored = remove_references(header.plan);
            if (header.merged) {
                auto access = CurrentAccess::get();
                cache_[i].plan = NodeFactory<CTERelationDef>::make(access, create_project(header.attributes, restored),
                    CTERelationDef::new_id(), std::optional<CTERelationDef::OriginalPlanWithPredicates>{}, true);
            } else cache_[i].plan = restored;
        }
        const auto restored = remove_references(referenced);
        WithCTE::Definitions definitions;
        auto access = CurrentAccess::get();
        for (const auto &header : cache_) if (header.merged) {
            const auto definition = access.cast<const CTERelationDef>(header.plan);
            if (!definition) throw std::logic_error("merged scalar cache has no finalized CTE definition");
            definitions.push_back(definition);
        }
        return definitions.empty() ? restored : Ptr(NodeFactory<WithCTE>::make(access, restored, std::move(definitions)));
    }
private:
    // A packed struct field publishes its own nullability as well as the
    // native type. Canonical expression identity alone loses that distinction.
    static bool same_field(const Expression &left, const Expression &right) {
        return left.nullable() == right.nullable() && left.same_annotated_type(right);
    }
    static bool canonical_equals(Expr left, Expr right) { return left->canonicalized()->fast_equals(*right->canonicalized()); }
    static Expr map_attributes(Expr expression, const Mapping &mapping) {
        auto access = CurrentAccess::get();
        return expression->transform([&](const Expr &node) -> std::optional<Expr> {
            if (auto attribute = access.cast<const Attribute>(node)) if (auto value = mapping.get(*attribute)) return *value;
            return {};
        });
    }
    static std::optional<Mapping> check_identical_plans(const Ptr &plan, const Ptr &cached) {
        if (!plan->canonicalized()->fast_equals(*cached->canonicalized())) return {};
        const auto from = plan->output(), to = cached->output();
        if (from.size() != to.size()) throw std::logic_error("canonical-identical scalar plans have different output arity");
        Mapping::Entries mapping;
        for (size_t i = 0; i < from.size(); ++i) {
            if (!same_field(*from[i], *to[i])) return {};
            mapping.emplace_back(from[i], to[i]);
        }
        return Mapping(std::move(mapping));
    }
    static std::optional<std::pair<Named, Mapping>> merge_named_expressions(const Named &expressions, const Mapping &mapping, const Named &cached) {
        Named merged = cached;
        Mapping::Entries output;
        auto access = CurrentAccess::get();
        const auto without_alias = [&](Expr expression) -> Expr {
            const auto alias = access.cast<const Alias>(expression);
            return alias ? alias->child() : expression;
        };
        for (const auto &expression : expressions) {
            const auto mapped = access.cast<const NamedExpression>(map_attributes(expression, mapping));
            if (!mapped) throw std::logic_error("scalar subquery attribute mapping lost a NamedExpression");
            if (!same_field(*mapped, *expression)) return {};
            const auto unwrapped = without_alias(mapped);
            const auto found = std::find_if(merged.begin(), merged.end(), [&](const auto &candidate) {
                return same_field(*candidate, *expression) && without_alias(candidate)->semantic_equals(*unwrapped);
            });
            NamedExpressionPtr result;
            if (found == merged.end()) {
                // Two distinct results cannot share a slot in an ExprId map.
                if (std::any_of(merged.begin(), merged.end(), [&](const auto &prior) {
                        return prior->expr_id() == mapped->expr_id();
                    })) return {};
                merged.push_back(mapped);
                result = mapped;
            } else result = *found;
            output.emplace_back(expression->to_attribute(), result->to_attribute());
        }
        return std::make_pair(std::move(merged), Mapping(std::move(output)));
    }
    bool supported_aggregate_merge(PlanningBorrow<const Aggregate> plan, PlanningBorrow<const Aggregate> cached) const {
        // Spark's UnsafeRow/JVM object capability is not native state evidence.
        // Keep the same implementation-category equality only with real proof.
        if (!support_) return false;
        const auto first = support_->implementation(plan), second = support_->implementation(cached);
        return first && second && *first == *second;
    }
    std::optional<Merged> try_merge_plans(const Ptr &plan, const Ptr &cached) const {
        if (const auto identical = check_identical_plans(plan, cached)) return Merged{cached, *identical};
        auto access = CurrentAccess::get();
        const auto project = access.cast<const Project>(plan), cached_project = access.cast<const Project>(cached);
        if (project || cached_project) {
            const auto child = try_merge_plans(project ? project->child() : plan,
                cached_project ? cached_project->child() : cached);
            if (!child) return {};
            const auto fields = [](const auto &projection, const Ptr &input) -> Named {
                if (projection) return projection->project_list().to_vector();
                const auto output = input->output();
                return Named(output.begin(), output.end());
            };
            auto merged = merge_named_expressions(fields(project, plan), child->output, fields(cached_project, cached));
            if (!merged) return {};
            return Merged{NodeFactory<Project>::make(access, std::move(merged->first), child->plan), std::move(merged->second)};
        }
        const auto aggregate = access.cast<const Aggregate>(plan), cached_aggregate = access.cast<const Aggregate>(cached);
        if (aggregate && cached_aggregate && supported_aggregate_merge(aggregate, cached_aggregate)) {
            if (const auto child = try_merge_plans(aggregate->child(), cached_aggregate->child())) {
                const auto groups = aggregate->grouping_expressions(), cached_groups = cached_aggregate->grouping_expressions();
                if (groups.size() != cached_groups.size()) return {};
                for (size_t i = 0; i < groups.size(); ++i)
                    if (!canonical_equals(map_attributes(groups[i], child->output), cached_groups[i])) return {};
                auto merged = merge_named_expressions(aggregate->aggregate_expressions(), child->output, cached_aggregate->aggregate_expressions());
                if (!merged) return {};
                return Merged{NodeFactory<Aggregate>::make(access, cached_groups, std::move(merged->first), child->plan), std::move(merged->second)};
            }
            return {};
        }
        const auto filter = access.cast<const Filter>(plan), cached_filter = access.cast<const Filter>(cached);
        if (filter && cached_filter) {
            if (const auto child = try_merge_plans(filter->child(), cached_filter->child()))
                if (canonical_equals(map_attributes(filter->condition(), child->output), cached_filter->condition()))
                    return Merged{cached_filter->with_new_children({child->plan}), child->output};
            return {};
        }
        const auto join = access.cast<const Join>(plan), cached_join = access.cast<const Join>(cached);
        if (join && cached_join && *join->join_type() == *cached_join->join_type() && join->hint() == cached_join->hint()) {
            const auto left = try_merge_plans(join->left(), cached_join->left());
            if (!left) return {};
            const auto right = try_merge_plans(join->right(), cached_join->right());
            if (!right) return {};
            auto entries = left->output.iterator();
            const auto right_entries = right->output.iterator();
            entries.insert(entries.end(), right_entries.begin(), right_entries.end());
            const Mapping inputs(std::move(entries));
            const auto condition = join->condition(), cached_condition = cached_join->condition();
            if (condition.has_value() != cached_condition.has_value() ||
                (condition && !canonical_equals(map_attributes(*condition, inputs), *cached_condition))) return {};
            // Conditions see both inputs. Parents see only the output of the
            // join, including null extension on the unmatched side. A merged
            // child may have extra columns, so positions no longer line up.
            const auto joined = cached_join->with_new_children({left->plan, right->plan});
            Mapping::Entries slots;
            for (const auto &slot : joined->output()) slots.emplace_back(slot, slot);
            const Mapping visible(std::move(slots));
            Mapping::Entries output;
            for (const auto &source : join->output()) {
                const auto input = inputs.get(*source);
                if (!input) return {};
                const auto target = visible.get(**input);
                if (!target || !same_field(*source, **target)) return {};
                output.emplace_back(source, *target);
            }
            return Merged{joined, Mapping(std::move(output))};
        }
        return {};
    }
    std::pair<int32_t, int32_t> cache_subquery(const Ptr &plan) {
        const auto outputs = plan->output();
        if (outputs.empty()) throw std::logic_error("scalar subquery cache requires an output attribute");
        const auto output = outputs.front();
        std::set<int32_t> references;
        auto access = CurrentAccess::get();
        plan->transform_all_expressions_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_pattern(TreePattern::SCALAR_SUBQUERY_REFERENCE);
        }, unknown_rule_id, [&](const Expr &expression) -> std::optional<Expr> {
            if (const auto reference = access.cast<const ScalarSubqueryReference>(expression)) {
                const auto index = reference->subquery_index();
                references.insert(index);
                const auto &nested = cache_.at(index).references;
                references.insert(nested.begin(), nested.end());
                return expression;
            }
            return {};
        });
        for (size_t i = 0; i < cache_.size(); ++i) {
            if (references.count(static_cast<int32_t>(i))) continue;
            if (const auto identical = check_identical_plans(plan, cache_[i].plan)) {
                const auto mapped = CurrentAccess::get().cast<const Attribute>(map_attributes(output, *identical));
                return {static_cast<int32_t>(i), header_index(cache_[i].attributes, mapped)};
            }
            if (const auto merged = try_merge_plans(plan, cache_[i].plan)) {
                const auto mapped = access.cast<const Attribute>(map_attributes(output, merged->output));
                if (!mapped) throw std::logic_error("merged scalar output is not an Attribute");
                auto attributes = cache_[i].attributes;
                auto index = header_index(attributes, mapped);
                if (index == -1) { index = checked_index(attributes.size()); attributes.push_back(mapped); }
                auto all_references = cache_[i].references;
                all_references.insert(references.begin(), references.end());
                cache_[i] = Header{std::move(attributes), merged->plan, true, std::move(all_references)};
                return {static_cast<int32_t>(i), index};
            }
        }
        const auto index = checked_index(cache_.size());
        cache_.push_back(Header{{output}, plan, false, std::move(references)});
        return {index, 0};
    }
    static int32_t checked_index(size_t index) {
        if (index > size_t(std::numeric_limits<int32_t>::max())) throw std::length_error("scalar subquery cache exceeds source Int index range");
        return static_cast<int32_t>(index);
    }
    static int32_t header_index(const Attrs &attributes, AttributePtr attribute) {
        if (!attribute) throw std::logic_error("scalar output mapping did not produce an Attribute");
        for (size_t i = 0; i < attributes.size(); ++i) if (attributes[i]->expr_id() == attribute->expr_id()) return checked_index(i);
        return -1;
    }
    Ptr insert_references(const Ptr &plan) {
        auto access = CurrentAccess::get();
        return plan->transform_up_with_subqueries([&](const Ptr &node) -> std::optional<Ptr> {
            return node->transform_expressions_up_with_pruning([](const TreePatternBits &bits) {
                return bits.contains_pattern(TreePattern::SCALAR_SUBQUERY);
            }, unknown_rule_id, [&](const Expr &expression) -> std::optional<Expr> {
                const auto scalar = access.cast<const ScalarSubquery>(expression);
                if (!scalar || scalar->is_correlated() || !scalar->deterministic()) return {};
                const auto indexes = cache_subquery(scalar->plan());
                return NodeFactory<ScalarSubqueryReference>::make(access, indexes.first, indexes.second,
                    AnnotatedType(scalar->data_type(), scalar->type_annotations()), scalar->expr_id());
            });
        });
    }
    Ptr remove_references(const Ptr &plan) const {
        auto access = CurrentAccess::get();
        return plan->transform_up_with_subqueries([&](const Ptr &node) -> std::optional<Ptr> {
            return node->transform_expressions_with_pruning([](const TreePatternBits &bits) {
                return bits.contains_pattern(TreePattern::SCALAR_SUBQUERY_REFERENCE);
            }, unknown_rule_id, [&](const Expr &expression) -> std::optional<Expr> {
                const auto reference = access.cast<const ScalarSubqueryReference>(expression);
                if (!reference) return {};
                const auto &header = cache_.at(reference->subquery_index());
                if (header.merged) {
                    const auto definition = access.cast<const CTERelationDef>(header.plan);
                    if (!definition) throw std::logic_error("scalar subquery reference requires a finalized merged CTE");
                    const auto cte = NodeFactory<CTERelationRef>::make(access, definition->id(), true, definition->output(), definition->is_streaming());
                    const auto scalar = NodeFactory<ScalarSubquery>::make(access, cte, Expression::Children{}, reference->expr_id());
                    return NodeFactory<GetStructField>::make(access, scalar, reference->header_index());
                }
                return NodeFactory<ScalarSubquery>::make(access, header.plan, Expression::Children{}, reference->expr_id());
            });
        });
    }
    Ptr create_project(const Attrs &attributes, const Ptr &plan) const {
        auto access = CurrentAccess::get();
        Expression::Children children;
        for (const auto &attribute : attributes) {
            children.push_back(NodeFactory<Literal>::make(access, duckdb::Value(attribute->name())));
            children.push_back(attribute);
        }
        const auto original = NodeFactory<CreateNamedStruct>::make(access, children);
        const auto bound = binder_(original);
        if (!bound || !bound->binding_matches_input()) throw std::logic_error("merged scalar struct has no valid native binding");
        const auto bound_children = bound->children();
        if (bound_children.size() != children.size()) throw std::logic_error("merged scalar struct binding changed field count");
        for (size_t i = 0; i < children.size(); ++i)
            if (!bound_children[i]->fast_equals(*children[i])) throw std::logic_error("merged scalar struct binding changed field order or identity");
        return NodeFactory<Project>::make(access, Named{NodeFactory<Alias>::make(access, bound, "mergedValue")}, plan);
    }
    BindStruct binder_;
    ScalarSubqueryAggregateSupport::Ptr support_;
    std::vector<Header> cache_;
};
MergeScalarSubqueries::Ptr MergeScalarSubqueries::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null MergeScalarSubqueries input");
    if (!sql::internal::SQLConf::get()->subquery_reuse_enabled()) return plan;
    auto access = CurrentAccess::get();
    if (access.cast<const Subquery>(plan) || access.cast<const WithCTE>(plan)) return plan;
    const auto binder = FieldRead<StoredBinder>::read(access, binder_);
    // Native CreateNamedStruct binding is the only representation adaptation.
    // A missing optional binder must not publish an unresolved synthetic CTE.
    if (!binder) return plan;
    return State(binder, access.local(support_)).extract(plan);
}
} // namespace lemo::catalyst
