// C++ translation of Spark 4.0.1 V2ScanRelationPushDown.scala.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "lemo/execution/datasources/v2/v1_scan_wrapper.hpp"
#include "lemo/execution/datasources/data_source_utils.hpp"
#include "lemo/catalyst/catalog/supports_read.hpp"
#include "lemo/catalyst/connector/read/supports_push_down_aggregates.hpp"
#include "lemo/catalyst/expressions/v2_expression_builder.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/catalyst/expressions/projection_over_schema.hpp"
#include "lemo/catalyst/expressions/schema_pruning.hpp"
#include "lemo/catalyst/util/schema_utils.hpp"
#include <algorithm>
#include <limits>
namespace lemo::execution::datasources::v2 {
namespace c = catalyst;
namespace a = catalyst::connector::aggregate;
namespace {
using Expr = c::Expression::Ptr;
using Exprs = c::Expression::Children;
using Named = std::vector<c::NamedExpressionPtr>;
using Aggs = std::vector<PlanningBorrow<const c::AggregateExpression>>;
using Ordinals = std::vector<Expr>;
std::optional<size_t> find_ordinal(const Ordinals &keys, Expr expression) {
    const auto key = expression->canonicalized();
    for (size_t i = 0; i < keys.size(); ++i) if (keys[i]->fast_equals(*key)) return i;
    return {};
}
Aggs collect_aggregates(const Named &results, Ordinals &ordinals) {
    Aggs aggregates;
    auto access = c::CurrentAccess::get();
    for (auto result : results) {
        const auto collected = result->collect<PlanningBorrow<const c::AggregateExpression>>(
            [&](const Expr &expression) -> std::optional<PlanningBorrow<const c::AggregateExpression>> {
                const auto aggregate = access.cast<const c::AggregateExpression>(expression);
                if (!aggregate || find_ordinal(ordinals, aggregate)) return {};
                ordinals.push_back(aggregate->canonicalized());
                return aggregate;
            });
        aggregates.insert(aggregates.end(), collected.begin(), collected.end());
    }
    return aggregates;
}
Named as_named(const Exprs &expressions) {
    auto access = c::CurrentAccess::get();
    Named result;
    for (auto expression : expressions) {
        auto named = access.cast<const c::NamedExpression>(expression);
        if (!named) throw std::logic_error("scan pushdown lost a NamedExpression");
        result.push_back(named);
    }
    return result;
}
Aggs as_aggregates(const Exprs &expressions) {
    auto access = c::CurrentAccess::get();
    Aggs result;
    for (auto expression : expressions) {
        auto aggregate = access.cast<const c::AggregateExpression>(expression);
        if (!aggregate) throw std::logic_error("scan pushdown lost an AggregateExpression");
        result.push_back(aggregate);
    }
    return result;
}
a::Aggregation::Ptr translate_aggregation(const Aggs &aggregates, const Exprs &groups, c::V2AggregateTranslation::Ptr resolution) {
    auto access = c::CurrentAccess::get();
    std::vector<a::AggregateFunc::Ptr> functions;
    c::connector::Expression::Children grouping;
    for (auto aggregate : aggregates) {
        auto translated = c::V2ExpressionBuilder(aggregate, false, {}, resolution).build();
        if (!translated) return {};
        auto function = access.cast<const a::AggregateFunc>(translated);
        if (!function) throw std::logic_error("aggregate translation returned a non-aggregate descriptor");
        functions.push_back(function);
    }
    for (auto group : groups) {
        auto translated = c::V2ExpressionBuilder(group, false, {}, resolution).build();
        if (!translated) return {};
        grouping.push_back(translated);
    }
    return c::NodeFactory<a::Aggregation>::make(access, std::move(functions), std::move(grouping));
}
bool supports_partial(a::Aggregation::Ptr aggregation) {
    auto access = c::CurrentAccess::get();
    for (auto function : aggregation->aggregate_expressions()) {
        if (auto sum = access.cast<const a::Sum>(function)) { if (sum->is_distinct()) return false; }
        else if (auto count = access.cast<const a::Count>(function)) { if (count->is_distinct()) return false; }
        else if (!access.cast<const a::Min>(function) && !access.cast<const a::Max>(function) &&
                 !access.cast<const a::CountStar>(function)) return false;
    }
    return true;
}
Expr conjunction(const Exprs &predicates) {
    if (predicates.empty()) return {};
    auto access = c::CurrentAccess::get();
    auto expression = predicates.front();
    for (size_t i = 1; i < predicates.size(); ++i) expression = c::NodeFactory<c::And>::make(access, expression, predicates[i]);
    return expression;
}
int32_t add_int32(int32_t left, int32_t right) {
    const uint32_t bits = uint32_t(left) + uint32_t(right);
    return bits <= uint32_t(std::numeric_limits<int32_t>::max()) ? int32_t(bits) : int32_t(int64_t(bits) - (int64_t(1) << 32));
}
}
V2ScanRelationPushDown::GCArgs V2ScanRelationPushDown::prepare(PlanningOwnerAccess &access,
        c::CollapseProjectOptions options, ScanAggregatePushdownResolution::Ptr aggregates, LegacyFilterTranslation::Ptr legacy) {
    return {access.member(c::NodeFactory<c::PhysicalOperation>::make(access, options)),
        access.member(c::NodeFactory<c::ScanOperation>::make(access, options)),
        access.member(c::NodeFactory<c::CollapseProject>::make(access, std::move(options))),
        access.member(aggregates), access.member(legacy)};
}
void V2ScanRelationPushDown::Trace(cppgc::Visitor *visitor) const {
    Rule::Trace(visitor); visitor->Trace(physical_); visitor->Trace(scan_); visitor->Trace(collapse_);
    visitor->Trace(aggregates_); visitor->Trace(legacy_);
}
V2ScanRelationPushDown::Ptr V2ScanRelationPushDown::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null V2ScanRelationPushDown input");
    auto result = create_scan_builder(plan);
    result = push_down_sample(result);
    result = push_down_filters(result);
    result = push_down_aggregates(result);
    result = push_down_limit_and_offset(result);
    result = build_scan_with_pushed_aggregate(result);
    return prune_columns(result);
}
V2ScanRelationPushDown::Ptr V2ScanRelationPushDown::create_scan_builder(const Ptr &plan) const {
    return plan->transform_down([](const Ptr &node) -> std::optional<Ptr> {
        auto access = c::CurrentAccess::get();
        const auto relation = access.cast<const c::DataSourceV2Relation>(node);
        if (!relation) return {};
        const auto readable = access.cast<const c::SupportsRead>(relation->table());
        // Retain the existing native batch execution boundary. The source
        // streaming relation/strategy is not enabled by this optimizer rule.
        if (!readable || !relation->table()->capabilities().count(c::TableCapability::BATCH_READ))
            throw c::UnsupportedScanPath("DataSourceV2Relation requires SupportsRead and BATCH_READ");
        const auto builder = readable->new_scan_builder(relation->options());
        if (!builder) throw std::logic_error("SupportsRead returned no ScanBuilder");
        const auto holder = c::NodeFactory<ScanBuilderHolder>::make(access, relation->output(), relation, builder);
        holder->copy_tags_from(*relation);
        return holder;
    });
}
V2ScanRelationPushDown::Ptr V2ScanRelationPushDown::push_down_filters(const Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    return plan->transform_down([&](const Ptr &node) -> std::optional<Ptr> {
        const auto filter = access.cast<const c::Filter>(node);
        const auto holder = filter ? access.cast<const ScanBuilderHolder>(filter->child()) : ScanBuilderHolder::HolderPtr{};
        if (!holder) return {};
        const auto normalized = DataSourceUtils::normalize_exprs(split_conjunctive_predicates(filter->condition()), holder->relation()->output());
        Exprs with_subqueries, without_subqueries;
        for (auto expression : normalized)
            (c::SubqueryExpression<c::LogicalPlan>::has_subquery(*expression) ? with_subqueries : without_subqueries).push_back(expression);
        auto pushed = PushDownUtils::push_filters(holder->builder(), without_subqueries, access.local(legacy_));
        if (const auto predicates = std::get_if<PushDownUtils::V2Filters>(&pushed.pushed)) holder->set_predicates(*predicates);
        pushed.post_scan.insert(pushed.post_scan.end(), with_subqueries.begin(), with_subqueries.end());
        const auto condition = conjunction(pushed.post_scan);
        return condition ? Ptr(c::NodeFactory<c::Filter>::make(access, condition, holder)) : Ptr(holder);
    });
}
V2ScanRelationPushDown::Ptr V2ScanRelationPushDown::push_down_sample(const Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    return plan->transform_down([&](const Ptr &node) -> std::optional<Ptr> {
        const auto sample = access.cast<const c::Sample>(node);
        if (!sample) return {};
        const auto operation = access.local(physical_)->unapply(sample->child());
        const auto holder = operation && operation->filters.empty() ? access.cast<const ScanBuilderHolder>(operation->child) : ScanBuilderHolder::HolderPtr{};
        if (!holder || !PushDownUtils::push_table_sample(holder->builder(), sample->lower_bound(), sample->upper_bound(), sample->with_replacement(), sample->seed())) return {};
        holder->set_sample({sample->lower_bound(), sample->upper_bound(), sample->with_replacement(), sample->seed()});
        return sample->child();
    });
}
V2ScanRelationPushDown::Ptr V2ScanRelationPushDown::push_down_aggregates(const Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    return plan->transform_down([&](const Ptr &node) -> std::optional<Ptr> {
        const auto aggregate = access.cast<const c::Aggregate>(node);
        return aggregate ? std::optional<Ptr>(rewrite_aggregate(aggregate)) : std::nullopt;
    });
}
Expr V2ScanRelationPushDown::add_cast_if_needed(Expr expression, const c::AnnotatedType &expected) const {
    if (expression->data_type().EqualsIncludingCollation(expected.native_type) &&
        c::same_type_annotations(expression->type_annotations(), expected.annotations)) return expression;
    const auto resolution = c::CurrentAccess::get().local(aggregates_);
    if (!resolution) throw c::UnsupportedScanPath("native cast binding for pushed aggregate output is unavailable");
    const auto cast = resolution->bind_cast(expression, expected);
    if (!cast || !cast->data_type().EqualsIncludingCollation(expected.native_type) ||
        !c::same_type_annotations(cast->type_annotations(), expected.annotations))
        throw std::logic_error("aggregate pushdown cast did not bind the required output type");
    return cast;
}
V2ScanRelationPushDown::Ptr V2ScanRelationPushDown::rewrite_aggregate(PlanningBorrow<const c::Aggregate> aggregate) const {
    auto access = c::CurrentAccess::get();
    const auto operation = access.local(physical_)->unapply(aggregate->child());
    const auto holder = operation && operation->filters.empty() ? access.cast<const ScanBuilderHolder>(operation->child) : ScanBuilderHolder::HolderPtr{};
    const auto provider = holder ? access.cast<const c::SupportsPushDownAggregates>(holder->builder()) : PlanningBorrow<const c::SupportsPushDownAggregates>{};
    const auto results = aggregate->aggregate_expressions();
    if (!provider || !access.local(collapse_)->can_collapse_expressions(Exprs(results.begin(), results.end()), operation->projects, true)) return aggregate;
    const auto aliases = get_alias_map(operation->projects);
    Named actual_results;
    Exprs actual_groups;
    for (auto result : results) actual_results.push_back(replace_alias_but_keep_name(result, aliases));
    for (auto group : aggregate->grouping_expressions()) actual_groups.push_back(replace_alias(group, aliases));
    Ordinals ordinals;
    auto collected = collect_aggregates(actual_results, ordinals);
    auto functions = as_aggregates(DataSourceUtils::normalize_exprs(Exprs(collected.begin(), collected.end()), holder->relation()->output()));
    const auto groups = DataSourceUtils::normalize_exprs(actual_groups, holder->relation()->output());
    const auto resolution = access.local(aggregates_);
    auto translated = translate_aggregation(functions, groups, resolution);
    if (!translated) return aggregate;
    bool complete = provider->support_complete_push_down(translated);
    const auto translated_functions = translated->aggregate_expressions();
    const bool has_average = std::any_of(translated_functions.begin(), translated_functions.end(), [&](const auto &f) { return bool(access.cast<const a::Avg>(f)); });
    if (!complete && has_average) {
        if (!resolution) throw std::logic_error("translated AVG has no native rewrite resolution");
        Exprs rewritten_results;
        for (auto result : actual_results) rewritten_results.push_back(result->transform([&](const Expr &node) -> std::optional<Expr> {
            const auto expression = access.cast<const c::AggregateExpression>(node);
            if (!expression) return {};
            const auto ordinal = find_ordinal(ordinals, expression);
            if (!ordinal || !access.cast<const a::Avg>(translated_functions.at(*ordinal))) return {};
            const auto parts = resolution->average_parts(expression->aggregate_function());
            if (!parts.evaluation || !parts.sum_attribute || !parts.count_attribute || !parts.sum || !parts.count)
                throw std::logic_error("native AVG rewrite is missing its bound SUM/COUNT expression or slots");
            const auto sum = parts.sum->to_aggregate_expression(expression->is_distinct());
            const auto count = parts.count->to_aggregate_expression(expression->is_distinct());
            return parts.evaluation->transform([&](const Expr &value) -> std::optional<Expr> {
                const auto attribute = access.cast<const c::Attribute>(value);
                if (attribute && attribute->semantic_equals(*parts.sum_attribute))
                    return add_cast_if_needed(sum, {parts.sum_attribute->data_type(), parts.sum_attribute->type_annotations()});
                if (attribute && attribute->semantic_equals(*parts.count_attribute))
                    return add_cast_if_needed(count, {parts.count_attribute->data_type(), parts.count_attribute->type_annotations()});
                return {};
            });
        }));
        auto new_results = as_named(rewritten_results);
        ordinals.clear();
        const auto new_collected = collect_aggregates(new_results, ordinals);
        const auto new_functions = as_aggregates(DataSourceUtils::normalize_exprs(Exprs(new_collected.begin(), new_collected.end()), holder->relation()->output()));
        const auto new_translated = translate_aggregation(new_functions, groups, resolution);
        if (new_translated) {
            actual_results = std::move(new_results); functions = new_functions; translated = new_translated;
            complete = provider->support_complete_push_down(translated);
        }
    }
    if ((!complete && !supports_partial(translated)) || !provider->push_aggregation(translated)) return aggregate;
    c::LogicalPlan::Attributes group_output, aggregate_output, output;
    c::AttributeMap<Expr>::Entries mapping;
    Ordinals group_ordinals;
    std::vector<size_t> group_positions;
    for (size_t i = 0; i < groups.size(); ++i) {
        const auto attribute = c::NodeFactory<c::AttributeReference>::make(access, "group_col_" + std::to_string(i), groups[i]->data_type(), true,
            c::Metadata{}, c::ExprId::new_expr_id(), std::vector<std::string>{}, groups[i]->type_annotations());
        group_output.push_back(attribute); mapping.emplace_back(attribute, groups[i]);
        if (!find_ordinal(group_ordinals, groups[i])) { group_ordinals.push_back(groups[i]->canonicalized()); group_positions.push_back(i); }
    }
    for (size_t i = 0; i < functions.size(); ++i) {
        const auto attribute = c::NodeFactory<c::AttributeReference>::make(access, "agg_func_" + std::to_string(i), functions[i]->data_type(), true,
            c::Metadata{}, c::ExprId::new_expr_id(), std::vector<std::string>{}, functions[i]->type_annotations());
        aggregate_output.push_back(attribute); mapping.emplace_back(attribute, functions[i]);
    }
    output = group_output; output.insert(output.end(), aggregate_output.begin(), aggregate_output.end());
    holder->set_aggregate(translated, output, c::AttributeMap<Expr>(std::move(mapping)));
    const auto final_descriptors = translated->aggregate_expressions();
    Exprs rewritten;
    for (auto result : actual_results) rewritten.push_back(result->transform_down([&](const Expr &node) -> std::optional<Expr> {
        if (const auto expression = access.cast<const c::AggregateExpression>(node)) {
            const auto ordinal = find_ordinal(ordinals, expression);
            if (!ordinal) throw std::logic_error("pushed aggregate has no canonical output ordinal");
            const auto attribute = aggregate_output.at(*ordinal);
            if (complete) {
                const auto original = expression->result_attribute();
                return c::NodeFactory<c::Alias>::make(access, attribute, original->name(), original->expr_id());
            }
            if (!resolution) throw std::logic_error("partial aggregate requires native rebinding");
            auto function = expression->aggregate_function();
            const auto descriptor = final_descriptors.at(*ordinal);
            if (access.cast<const a::Count>(descriptor) || access.cast<const a::CountStar>(descriptor)) function = resolution->bind_sum(attribute);
            else if (access.cast<const a::Min>(descriptor) || access.cast<const a::Max>(descriptor) || access.cast<const a::Sum>(descriptor)) {
                Expr child = attribute;
                if (access.cast<const a::Sum>(descriptor) && expression->data_type().id() == duckdb::LogicalTypeId::DECIMAL) {
                    const auto original = function->children().at(0);
                    child = add_cast_if_needed(child, {original->data_type(), original->type_annotations()});
                }
                function = resolution->rebind(function, child);
            }
            if (!function) throw std::logic_error("native aggregate rebind returned no function");
            const auto rebound = c::NodeFactory<c::AggregateExpression>::make(access, function, expression->mode(), expression->is_distinct(), expression->filter(), expression->result_id());
            // DuckDB may widen SUM(BIGINT), including COUNT's merge SUM. Keep
            // the original public aggregate type using an actual native cast.
            return add_cast_if_needed(rebound, {expression->data_type(), expression->type_annotations()});
        }
        const auto ordinal = find_ordinal(group_ordinals, node);
        if (!ordinal) return {};
        const auto attribute = group_output.at(group_positions.at(*ordinal));
        if (const auto named = access.cast<const c::NamedExpression>(node))
            return c::NodeFactory<c::Alias>::make(access, attribute, named->name(), named->expr_id());
        return attribute;
    }));
    if (complete) return c::NodeFactory<c::Project>::make(access, as_named(rewritten), holder);
    return c::NodeFactory<c::Aggregate>::make(access, Exprs(group_output.begin(), group_output.end()), as_named(rewritten), holder);
}
std::pair<V2ScanRelationPushDown::Ptr, bool> V2ScanRelationPushDown::push_down_limit(const Ptr &plan, int32_t limit) const {
    auto access = c::CurrentAccess::get();
    const auto operation = access.local(physical_)->unapply(plan);
    const auto holder = operation && operation->filters.empty() ? access.cast<const ScanBuilderHolder>(operation->child) : ScanBuilderHolder::HolderPtr{};
    if (holder) {
        const auto pushed = PushDownUtils::push_limit(holder->builder(), limit);
        if (pushed.first) holder->set_limit(limit);
        return {plan, pushed.first && !pushed.second};
    }
    if (const auto sort = access.cast<const c::Sort>(plan)) {
        const auto sorted_operation = access.local(physical_)->unapply(sort->child());
        const auto sorted_holder = sorted_operation && sorted_operation->filters.empty() ? access.cast<const ScanBuilderHolder>(sorted_operation->child) : ScanBuilderHolder::HolderPtr{};
        const auto ordering = sort->order();
        if (sorted_holder && access.local(collapse_)->can_collapse_expressions(Exprs(ordering.begin(), ordering.end()), sorted_operation->projects, true)) {
            const auto aliases = get_alias_map(sorted_operation->projects);
            Exprs replaced;
            const auto map = sorted_holder->pushed_aggregate_output_map();
            for (auto order : ordering) {
                auto expression = replace_alias(order, aliases);
                if (sorted_holder->pushed_aggregate()) expression = expression->transform([&](const Expr &node) -> std::optional<Expr> {
                    const auto attribute = access.cast<const c::Attribute>(node);
                    return attribute ? map.get(*attribute) : std::nullopt;
                });
                replaced.push_back(expression);
            }
            const auto normalized = DataSourceUtils::normalize_exprs(replaced, sorted_holder->relation()->output());
            c::SupportsPushDownTopN::Ordering translated;
            for (auto expression : normalized) {
                const auto order = access.cast<const c::SortOrder>(expression);
                if (!order) throw std::logic_error("scan pushdown lost SortOrder");
                const auto child = c::V2ExpressionBuilder(order->child(), false, {}, access.local(aggregates_)).build();
                if (child) translated.push_back(c::NodeFactory<c::connector::SortValue>::make(access, child,
                    order->direction().is_ascending() ? c::connector::SortDirection::Ascending : c::connector::SortDirection::Descending,
                    order->null_ordering().is_nulls_first() ? c::connector::NullOrdering::NullsFirst : c::connector::NullOrdering::NullsLast));
            }
            if (translated.size() == ordering.size()) {
                const auto pushed = PushDownUtils::push_top_n(sorted_holder->builder(), translated, limit);
                if (pushed.first) {
                    sorted_holder->set_limit(limit); sorted_holder->set_ordering(translated);
                    return pushed.second ? std::make_pair(plan, false) : std::make_pair(sort->child(), true);
                }
            }
        }
        return {plan, false};
    }
    if (const auto project = access.cast<const c::Project>(plan)) {
        const auto pushed = push_down_limit(project->child(), limit);
        return {project->with_new_children({pushed.first}), pushed.second};
    }
    return {plan, false};
}
bool V2ScanRelationPushDown::push_down_offset(const Ptr &plan, int32_t offset) const {
    auto access = c::CurrentAccess::get();
    if (const auto holder = access.cast<const ScanBuilderHolder>(plan)) {
        const bool pushed = PushDownUtils::push_offset(holder->builder(), offset);
        if (pushed) holder->set_offset(offset);
        return pushed;
    }
    if (const auto project = access.cast<const c::Project>(plan)) {
        const auto expressions = project->project_list();
        if (std::all_of(expressions.begin(), expressions.end(), [](const auto &expression) { return expression->deterministic(); }))
            return push_down_offset(project->child(), offset);
    }
    return false;
}
V2ScanRelationPushDown::Ptr V2ScanRelationPushDown::push_down_limit_and_offset(const Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    return plan->transform_down([&](const Ptr &node) -> std::optional<Ptr> {
        if (const auto offset = access.cast<const c::Offset>(node)) {
            if (const auto combined = c::LimitAndOffset::unapply(*offset)) {
                const auto [limit, skip, child] = *combined;
                const auto pushed = push_down_limit(child, limit);
                if (!pushed.second) return node;
                if (push_down_offset(pushed.first, skip)) return pushed.first;
                return offset->with_new_children({pushed.first});
            }
        }
        if (const auto global = access.cast<const c::GlobalLimit>(node)) {
            if (const auto combined = c::OffsetAndLimit::unapply(*global)) {
                const auto [offset, limit, child] = *combined;
                const auto pushed = push_down_limit(child, add_int32(limit, offset));
                if (pushed.second) {
                    if (push_down_offset(pushed.first, offset)) return pushed.first;
                    return c::NodeFactory<c::Offset>::make(access, c::NodeFactory<c::Literal>::make(access, duckdb::Value::INTEGER(offset)), pushed.first);
                }
                if (push_down_offset(child, offset))
                    return c::Limit::apply(c::NodeFactory<c::Literal>::make(access, duckdb::Value::INTEGER(limit)), child);
                return node;
            }
            if (const auto combined = c::Limit::unapply(*global)) {
                if (const auto limit = c::IntegerLiteral::unapply(*combined->first)) {
                    const auto pushed = push_down_limit(combined->second, *limit);
                    if (pushed.second) return pushed.first;
                    const auto local = access.cast<const c::LocalLimit>(global->child());
                    if (!local) throw std::logic_error("Limit extractor did not preserve LocalLimit");
                    return global->with_new_children({local->with_new_children({pushed.first})});
                }
            }
        }
        if (const auto offset = access.cast<const c::Offset>(node)) {
            if (const auto count = c::IntegerLiteral::unapply(*offset->offset_expr()))
                if (push_down_offset(offset->child(), *count)) return offset->child();
        }
        return {};
    });
}
c::Scan::Ptr V2ScanRelationPushDown::get_wrapped_scan(c::Scan::Ptr scan, ScanBuilderHolder::HolderPtr holder) const {
    auto access = c::CurrentAccess::get();
    const auto legacy = access.cast<const V1Scan>(scan);
    if (!legacy) return scan;
    PushDownUtils::V1Filters filters;
    if (const auto builder = access.cast<const c::SupportsPushDownFilters>(holder->builder())) filters = builder->pushed_filters();
    return c::NodeFactory<V1ScanWrapper>::make(access, legacy, std::move(filters), holder->pushed_down_operators());
}
V2ScanRelationPushDown::Ptr V2ScanRelationPushDown::build_scan_with_pushed_aggregate(const Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    return plan->transform_down([&](const Ptr &node) -> std::optional<Ptr> {
        const auto holder = access.cast<const ScanBuilderHolder>(node);
        if (!holder || !holder->pushed_aggregate()) return {};
        const auto scan = holder->builder()->build();
        if (!scan) throw std::logic_error("aggregate ScanBuilder returned no Scan");
        const auto schema = scan->read_schema();
        const auto expected = holder->output();
        if (schema.fields.size() != expected.size()) throw std::logic_error("The data source returns unexpected number of columns");
        c::LogicalPlan::Attributes actual;
        for (const auto &field : schema.fields) actual.push_back(c::NodeFactory<c::AttributeReference>::make(access, field.name,
            field.data_type, field.nullable, field.metadata, c::ExprId::new_expr_id(), std::vector<std::string>{}, field.type_annotations));
        const auto relation = c::NodeFactory<c::DataSourceV2ScanRelation>::make(access, holder->relation(), get_wrapped_scan(scan, holder), actual);
        Named project;
        for (size_t i = 0; i < actual.size(); ++i) project.push_back(c::NodeFactory<c::Alias>::make(access,
            add_cast_if_needed(actual[i], {expected[i]->data_type(), expected[i]->type_annotations()}), expected[i]->name(), expected[i]->expr_id()));
        return c::NodeFactory<c::Project>::make(access, std::move(project), relation);
    });
}
V2ScanRelationPushDown::Ptr V2ScanRelationPushDown::prune_columns(const Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    return plan->transform_down([&](const Ptr &node) -> std::optional<Ptr> {
        const auto operation = access.local(scan_)->unapply(node);
        const auto holder = operation ? access.cast<const ScanBuilderHolder>(operation->child) : ScanBuilderHolder::HolderPtr{};
        if (!holder) return {};
        const auto &projects = operation->projects;
        const auto normalized_projects = as_named(DataSourceUtils::normalize_exprs(Exprs(projects.begin(), projects.end()), holder->output()));
        Exprs filters;
        if (const auto bottom = conjunction(operation->filters_to_push_down)) filters.push_back(bottom);
        filters.insert(filters.end(), operation->filters_stay_up.begin(), operation->filters_stay_up.end());
        const auto normalized_filters = DataSourceUtils::normalize_exprs(filters, holder->output());
        const auto pruned = PushDownUtils::prune_columns(holder->builder(), holder->relation(), normalized_projects, normalized_filters);
        Ptr result = c::NodeFactory<c::DataSourceV2ScanRelation>::make(access, holder->relation(), get_wrapped_scan(pruned.scan, holder), pruned.output);
        c::SchemaPruning::Schema fields;
        c::AttributeSet attributes;
        for (auto attribute : pruned.output) {
            fields.push_back({attribute->name(), attribute->data_type(), attribute->nullable(), attribute->metadata(), attribute->type_annotations()});
            attributes = attributes.added(attribute);
        }
        const auto projection = c::NodeFactory<c::ProjectionOverSchema>::make(access, c::SchemaPruning::schema_type(fields), attributes);
        const auto project_expression = [&](Expr expression) {
            return expression->transform_down([&](const Expr &child) { return projection->unapply(child); });
        };
        for (auto filter : normalized_filters) result = c::NodeFactory<c::Filter>::make(access, project_expression(filter), result);
        const auto output = result->output();
        bool same = output.size() == projects.size();
        for (size_t i = 0; same && i < output.size(); ++i) same = output[i]->fast_equals(*projects[i]);
        if (!same) {
            Exprs rewritten;
            std::vector<std::string> names;
            for (auto project : normalized_projects) rewritten.push_back(project_expression(project));
            for (auto project : projects) names.push_back(project->name());
            result = c::NodeFactory<c::Project>::make(access,
                c::schema_utils::restore_original_output_names(as_named(rewritten), names), result);
        }
        return result;
    });
}
} // namespace lemo::execution::datasources::v2
