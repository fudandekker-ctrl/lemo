// C++ translation of Spark 4.0.1 InjectRuntimeFilter.scala.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/optimizer/inject_runtime_filter.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning_subquery.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <functional>
namespace lemo::catalyst {
namespace {
int64_t long_value(const BigInt &value) {
    const BigInt modulus = BigInt(1) << 64;
    BigInt result = value % modulus;
    if (result < 0) result += modulus;
    if (result >= (BigInt(1) << 63)) result -= modulus;
    return result.convert_to<int64_t>();
}
bool produces_key(const LogicalPlan::Ptr &plan, Expression::Ptr key) {
    for (const auto &attribute : plan->output()) if (attribute->semantic_equals(*key)) return true;
    return false;
}
}
InjectRuntimeFilter::GCArgs InjectRuntimeFilter::prepare(PlanningOwnerAccess &access, RuntimeFilterBackend::Ptr backend,
        StatisticsOptions statistics, DefaultLiteralFactory literal, NestedColumnAliasingOptions pruning, ConstantEvaluator folding) {
    return {access.member(backend), access.member(NodeFactory<ColumnPruning>::make(access, std::move(pruning))),
        access.member(NodeFactory<ConstantFolding>::make(access, folding)),
        FieldCodec<StatisticsOptions>::store(access, std::move(statistics)), FieldCodec<DefaultLiteralFactory>::store(access, literal)};
}
void InjectRuntimeFilter::Trace(cppgc::Visitor *visitor) const {
    Rule::Trace(visitor); visitor->Trace(backend_); visitor->Trace(prune_); visitor->Trace(fold_);
    PlanningFieldTraits<Stats>::trace(visitor, statistics_); PlanningFieldTraits<Default>::trace(visitor, default_literal_);
}
bool InjectRuntimeFilter::is_simple_expression(Expression::Ptr expression) {
    return !expression->tree_pattern_bits().contains_any_pattern({TreePattern::PYTHON_UDF, TreePattern::SCALA_UDF,
        TreePattern::INVOKE, TreePattern::JSON_TO_STRUCT, TreePattern::LIKE_FAMLIY,
        TreePattern::REGEXP_EXTRACT_FAMILY, TreePattern::REGEXP_REPLACE});
}
bool InjectRuntimeFilter::is_probably_shuffle_join(const Ptr &left, const Ptr &right, const JoinHint &hint) const {
    const auto conf = sql::internal::SQLConf::get();
    JoinSelectionOptions options;
    options.auto_broadcast_join_threshold = conf->auto_broadcast_join_threshold();
    options.adaptive_auto_broadcast_join_threshold = conf->adaptive_auto_broadcast_join_threshold();
    options.statistics = statistics();
    return !JoinSelectionHelper::hint_to_broadcast_left(hint) && !JoinSelectionHelper::hint_to_broadcast_right(hint) &&
        !JoinSelectionHelper::can_broadcast_by_size(*left, options) && !JoinSelectionHelper::can_broadcast_by_size(*right, options);
}
bool InjectRuntimeFilter::probably_has_shuffle(const Ptr &plan) const {
    auto access = CurrentAccess::get();
    return plan->exists([&](const Ptr &node) {
        if (auto join = access.cast<const Join>(node)) return is_probably_shuffle_join(join->left(), join->right(), join->hint());
        return bool(access.cast<const Aggregate>(node)) || bool(access.cast<const Window>(node));
    });
}
BigInt InjectRuntimeFilter::max_scan_byte_size(const Ptr &plan) const {
    const auto default_size = sql::internal::SQLConf::get()->default_size_in_bytes();
    const auto stats = statistics();
    std::optional<BigInt> maximum;
    plan->foreach([&](const Ptr &node) {
        if (!CurrentAccess::get().cast<const LeafNode>(node)) return;
        const auto size = node->stats(stats).size_in_bytes;
        const BigInt known_size = size == default_size ? BigInt(0) : size;
        if (!maximum || known_size > *maximum) maximum = known_size;
    });
    if (!maximum) throw std::logic_error("runtime filter application plan has no leaf scan");
    return *maximum;
}
std::optional<InjectRuntimeFilter::KeyPlan> InjectRuntimeFilter::extract_selective_filter_over_scan(const Ptr &plan,
        Expression::Ptr creation_key) const {
    if (plan->is_streaming()) return {};
    auto access = CurrentAccess::get();
    const auto defaults = default_literal();
    using Extract = std::function<std::optional<KeyPlan>(Ptr, AttributeSet, bool, bool, Ptr, Expression::Ptr)>;
    Extract extract;
    extract = [&](Ptr node, AttributeSet references, bool hit_filter, bool hit_selective, Ptr current, Expression::Ptr key) -> std::optional<KeyPlan> {
        if (auto project = access.cast<const Project>(node)) {
            if (hit_filter) {
                AttributeSet needed;
                for (auto expression : project->project_list()) if (references.contains(*expression)) {
                    if (!is_simple_expression(expression)) return {};
                    needed = needed.united(expression->references());
                }
                return extract(project->child(), needed, hit_filter, hit_selective, current, key);
            }
            if (!references.empty() || hit_selective) throw std::logic_error("runtime filter project traversal has inconsistent predicate scope");
            return extract(project->child(), references, hit_filter, hit_selective, current, key);
        }
        if (auto filter = access.cast<const Filter>(node); filter && is_simple_expression(filter->condition()))
            return extract(filter->child(), references.united(filter->condition()->references()), true,
                hit_selective || is_likely_selective(filter->condition()), current, key);
        if (auto join = access.cast<const Join>(node)) {
            const auto keys = ExtractEquiJoinKeys::unapply(*join, defaults);
            if (keys) {
                if (produces_key(keys->left, key)) {
                    if (auto left = extract(keys->left, AttributeSet{}, false, false, keys->left, key)) return left;
                    if (JoinSelectionHelper::can_prune_left(keys->join_type))
                        for (size_t i = 0; i < keys->left_keys.size(); ++i) if (keys->left_keys[i]->semantic_equals(*key))
                            return extract(keys->right, AttributeSet{}, false, false, keys->right, keys->right_keys.at(i));
                } else if (produces_key(keys->right, key)) {
                    if (auto right = extract(keys->right, AttributeSet{}, false, false, keys->right, key)) return right;
                    if (JoinSelectionHelper::can_prune_right(keys->join_type))
                        for (size_t i = 0; i < keys->right_keys.size(); ++i) if (keys->right_keys[i]->semantic_equals(*key))
                            return extract(keys->left, AttributeSet{}, false, false, keys->left, keys->left_keys.at(i));
                }
                return {};
            }
        }
        if (access.cast<const LeafNode>(node) && hit_selective) return KeyPlan{key, current};
        return {};
    };
    return extract(plan, AttributeSet{}, false, false, plan, creation_key);
}
std::optional<InjectRuntimeFilter::KeyPlan> InjectRuntimeFilter::extract_beneficial_filter_creation_plan(
        const Ptr &application, const Ptr &creation, Expression::Ptr application_key, Expression::Ptr creation_key) const {
    if (find_expression_and_track_lineage_down(application_key, application) &&
        max_scan_byte_size(application) >= sql::internal::SQLConf::get()->runtime_bloom_filter_application_side_scan_size_threshold())
        return extract_selective_filter_over_scan(creation, creation_key);
    return {};
}
bool InjectRuntimeFilter::has_dynamic_pruning_subquery(Ptr left, Ptr right, Expression::Ptr left_key, Expression::Ptr right_key) {
    auto access = CurrentAccess::get();
    for (;;) {
        const auto left_filter = access.cast<const Filter>(left);
        const auto left_pruning = left_filter ? access.cast<const DynamicPruningSubquery>(left_filter->condition()) : PlanningBorrow<const DynamicPruningSubquery>{};
        if (left_pruning) {
            if (left_pruning->pruning_key()->fast_equals(*left_key)) return true;
            left = left_filter->child();
            continue;
        }
        const auto right_filter = access.cast<const Filter>(right);
        const auto right_pruning = right_filter ? access.cast<const DynamicPruningSubquery>(right_filter->condition()) : PlanningBorrow<const DynamicPruningSubquery>{};
        if (right_pruning) {
            if (right_pruning->pruning_key()->fast_equals(*right_key)) return true;
            right = right_filter->child();
            continue;
        }
        return false;
    }
}
bool InjectRuntimeFilter::has_bloom_filter(const Ptr &plan, Expression::Ptr key) const {
    auto access = CurrentAccess::get();
    const auto backend = access.local(backend_);
    return plan->exists([&](const Ptr &node) {
        if (auto filter = access.cast<const Filter>(node)) {
            for (auto predicate : split_conjunctive_predicates(filter->condition()))
                if (const auto application = backend->application_key(predicate); application && (*application)->fast_equals(*key)) return true;
        }
        return false;
    });
}
InjectRuntimeFilter::Ptr InjectRuntimeFilter::inject_bloom_filter(Expression::Ptr application_key, const Ptr &application,
        Expression::Ptr creation_key, const Ptr &creation) const {
    const auto conf = sql::internal::SQLConf::get();
    const auto stats = creation->stats(statistics());
    if (stats.size_in_bytes > conf->runtime_filter_creation_side_threshold()) return application;
    auto access = CurrentAccess::get();
    const auto backend = access.local(backend_);
    if (!backend->can_bind_pair(application_key, creation_key)) return application;
    std::optional<int64_t> count;
    if (stats.row_count) {
        const auto value = long_value(*stats.row_count);
        if (value > 0) count = value;
    }
    const auto creation_hash = backend->bind_hash64(creation_key);
    if (!creation_hash || creation_hash->data_type() != duckdb::LogicalType::BIGINT)
        throw std::logic_error("runtime filter backend did not bind a BIGINT hash");
    const RuntimeBloomFilterSizing sizing{conf->runtime_bloom_filter_expected_num_items(), conf->runtime_bloom_filter_max_num_items(),
        conf->runtime_bloom_filter_num_bits(), conf->runtime_bloom_filter_max_num_bits()};
    const auto function = backend->bind_bloom_aggregate(creation_hash, count, sizing);
    if (!function || function->data_type() != duckdb::LogicalType::BLOB)
        throw std::logic_error("runtime filter backend did not bind a binary aggregate");
    const auto alias = NodeFactory<Alias>::make(access, function->to_aggregate_expression(), "bloomFilter");
    const auto aggregate = NodeFactory<Aggregate>::make(access, Expression::Children{},
        std::vector<NamedExpressionPtr>{alias}, creation);
    const auto pruned = access.local(prune_)->apply(aggregate);
    const auto folded = access.local(fold_)->apply(pruned);
    const auto subquery = NodeFactory<ScalarSubquery>::make(access, folded, Expression::Children{});
    const auto application_hash = backend->bind_hash64(application_key);
    if (!application_hash || application_hash->data_type() != duckdb::LogicalType::BIGINT)
        throw std::logic_error("runtime filter backend did not bind the application BIGINT hash");
    const auto predicate = backend->bind_might_contain(subquery, application_hash);
    if (!predicate || predicate->data_type() != duckdb::LogicalType::BOOLEAN)
        throw std::logic_error("runtime filter backend did not bind a BOOLEAN membership predicate");
    return NodeFactory<Filter>::make(access, predicate, application);
}
InjectRuntimeFilter::Ptr InjectRuntimeFilter::try_inject_runtime_filter(const Ptr &plan) const {
    auto access = CurrentAccess::get();
    const auto defaults = default_literal();
    const auto threshold = sql::internal::SQLConf::get()->runtime_filter_number_threshold();
    int32_t count = 0;
    return plan->transform_up([&](const Ptr &node) -> std::optional<Ptr> {
        const auto join = access.cast<const Join>(node);
        if (!join) return {};
        const auto keys = ExtractEquiJoinKeys::unapply(*join, defaults);
        if (!keys) return {};
        auto left = keys->left, right = keys->right;
        for (size_t i = 0; i < keys->left_keys.size(); ++i) {
            const auto left_key = keys->left_keys[i], right_key = keys->right_keys.at(i);
            if (count >= threshold || has_dynamic_pruning_subquery(keys->left, keys->right, left_key, right_key) ||
                !is_simple_expression(left_key) || !is_simple_expression(right_key)) continue;
            const auto old_left = left, old_right = right;
            const bool shuffle = is_probably_shuffle_join(keys->left, keys->right, keys->hint);
            if (JoinSelectionHelper::can_prune_left(keys->join_type) && (shuffle || probably_has_shuffle(keys->left)) && !has_bloom_filter(left, left_key)) {
                if (const auto creation = extract_beneficial_filter_creation_plan(keys->left, keys->right, left_key, right_key))
                    left = inject_bloom_filter(left_key, left, creation->first, creation->second);
            }
            if (left->fast_equals(*old_left) && JoinSelectionHelper::can_prune_right(keys->join_type) &&
                (shuffle || probably_has_shuffle(keys->right)) && !has_bloom_filter(right, right_key)) {
                if (const auto creation = extract_beneficial_filter_creation_plan(keys->right, keys->left, right_key, left_key))
                    right = inject_bloom_filter(right_key, right, creation->first, creation->second);
            }
            if (!left->fast_equals(*old_left) || !right->fast_equals(*old_right)) ++count;
        }
        return join->with_new_children({left, right});
    });
}
InjectRuntimeFilter::Ptr InjectRuntimeFilter::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null InjectRuntimeFilter input");
    auto access = CurrentAccess::get();
    if (const auto subquery = access.cast<const Subquery>(plan); subquery && subquery->correlated()) return plan;
    if (!sql::internal::SQLConf::get()->runtime_filter_bloom_filter_enabled()) return plan;
    // The optimization is optional. Absent native kernels cannot be replaced
    // by a fake filter, JVM evaluator, or an independently encoded bloom state.
    if (!access.local(backend_)) return plan;
    return try_inject_runtime_filter(plan);
}
} // namespace lemo::catalyst
