// Spark 4.0.1 V2ScanPartitioningAndOrdering.scala and its resolved
// V2ExpressionUtils.scala conversion dependencies. Apache-2.0.
#include "lemo/execution/datasources/v2/v2_scan_partitioning_and_ordering.hpp"
#include "lemo/catalyst/connector/read/supports_report_partitioning.hpp"
#include "lemo/catalyst/connector/read/supports_report_ordering.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "lemo/catalyst/expressions/transform_expression.hpp"
#include "lemo/catalyst/catalog/catalog_errors.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <duckdb/common/identifier.hpp>

namespace lemo::execution::datasources::v2 {
namespace c = catalyst;
namespace v2 = catalyst::connector;
namespace {

using Expr = c::Expression::Ptr;
using Report = v2::Expression::Ptr;
using Catalog = PlanningBorrow<const c::FunctionCatalog>;
using Query = c::LogicalPlan::Ptr;

[[noreturn]] void unsupported(Report expression) {
    throw c::AnalysisException("_LEGACY_ERROR_TEMP_3054", "0A000",
        {{"expr", expression->describe()}}, c::Origin{},
        expression->describe() + " is not currently supported");
}

Expr resolve_reference(const v2::NamedReference &reference, Query query) {
    const bool sensitive = sql::internal::SQLConf::get()->case_sensitive_analysis();
    c::AttributeSeq::Resolver resolver = [sensitive](const std::string &left, const std::string &right) {
        return sensitive ? left == right : duckdb::Identifier(left) == duckdb::Identifier(right);
    };
    auto resolved = query->resolve(reference.field_names(), resolver);
    if (!resolved) {
        std::string output;
        for (auto attribute : query->output()) {
            if (!output.empty()) output += ',';
            output += attribute->name();
        }
        throw c::AnalysisException("_LEGACY_ERROR_TEMP_1137", "42703",
            {{"name", reference.describe()}, {"outputStr", output}}, c::Origin{},
            "Cannot resolve " + reference.describe() + " among " + output);
    }
    return resolved;
}

PlanningBorrow<const c::BoundFunction> load_function(Catalog catalog, const std::string &name,
        const c::Expression::Children &arguments) {
    c::PlanSchema schema;
    for (size_t i = 0; i < arguments.size(); ++i) {
        auto argument = arguments[i];
        schema.fields.push_back({"_" + std::to_string(i), argument->data_type(),
            argument->nullable(), c::Metadata{}, argument->type_annotations()});
    }
    try {
        auto unbound = catalog->load_function(*c::Identifier::of({}, name));
        if (!unbound) throw std::invalid_argument("FunctionCatalog returned a null function");
        auto bound = unbound->bind(schema);
        if (!bound) throw std::invalid_argument("UnboundFunction returned a null bound function");
        return bound;
    } catch (const c::NoSuchFunctionException &) {
        return {};
    } catch (const c::UnsupportedFunctionOperation &) {
        return {};
    }
}

Expr to_catalyst_opt(Report, Query, Catalog);

Expr to_catalyst(Report expression, Query query, Catalog catalog = {}) {
    auto converted = to_catalyst_opt(expression, query, catalog);
    if (!converted) unsupported(expression);
    return converted;
}

struct BucketArguments {
    int32_t count;
    std::vector<PlanningBorrow<const v2::NamedReference>> references;
    std::vector<PlanningBorrow<const v2::NamedReference>> sorted;
};

// Source BucketTransform.unapply extracts any NamedTransform named bucket or
// sorted_bucket. It does not replace a catalog's bucket policy with DuckDB hash.
std::optional<BucketArguments> extract_bucket(const v2::Transform &transform) {
    if (transform.name() != "bucket" && transform.name() != "sorted_bucket") return {};
    auto access = c::CurrentAccess::get();
    const auto arguments = transform.arguments();
    BucketArguments result{-1, {}, {}};
    if (transform.name() == "bucket") {
        if (arguments.empty()) throw std::invalid_argument("bucket transform requires its integer literal");
        auto count = access.cast<const v2::Literal>(arguments[0]);
        if (!count || count->data_type().native_type.id() != duckdb::LogicalTypeId::INTEGER || count->value().IsNull())
            throw std::invalid_argument("The first argument of bucket transform should be an Integer Literal");
        result.count = count->value().GetValue<int32_t>();
        for (size_t i = 1; i < arguments.size(); ++i) {
            auto reference = access.cast<const v2::NamedReference>(arguments[i]);
            if (!reference) throw std::invalid_argument("bucket transform requires named references");
            result.references.push_back(reference);
        }
    } else {
        std::optional<size_t> literal_position;
        for (size_t i = 0; i < arguments.size(); ++i) {
            auto count = access.cast<const v2::Literal>(arguments[i]);
            if (count && count->data_type().native_type.id() == duckdb::LogicalTypeId::INTEGER && !count->value().IsNull()) {
                result.count = count->value().GetValue<int32_t>();
                literal_position = i;
            }
        }
        // The upstream extractor uses -1 when absent; take(-1) is empty and
        // drop(0) yields the full argument list, preserving fallback semantics.
        for (size_t i = 0; i < arguments.size(); ++i) {
            if (literal_position && i == *literal_position) continue;
            auto reference = access.cast<const v2::NamedReference>(arguments[i]);
            if (!reference) throw std::invalid_argument("sorted_bucket transform requires named references");
            if (literal_position && i < *literal_position) result.references.push_back(reference);
            else result.sorted.push_back(reference);
        }
    }
    return result;
}

Expr convert_transform(const v2::Transform &transform, Query query, Catalog catalog) {
    auto access = c::CurrentAccess::get();
    const auto arguments = transform.arguments();
    if (transform.name() == "identity" && arguments.size() == 1) {
        if (auto reference = access.cast<const v2::NamedReference>(arguments[0]))
            return resolve_reference(*reference, query);
    }
    const auto bucket = extract_bucket(transform);
    if (bucket && bucket->sorted.empty() && bucket->references.size() == 1) {
        c::Expression::Children resolved;
        for (auto reference : bucket->references) resolved.push_back(resolve_reference(*reference, query));
        auto dummy = c::NodeFactory<c::AttributeReference>::make(access, "numBuckets", duckdb::LogicalType::INTEGER, false);
        auto signature = resolved;
        signature.insert(signature.begin(), dummy);
        if (!catalog) return {};
        auto bound = load_function(catalog, "bucket", signature);
        return bound ? c::NodeFactory<c::TransformExpression>::make(access, bound, std::move(resolved), bucket->count) : Expr{};
    }
    c::Expression::Children resolved;
    // Resolve arguments even without a function catalog, as the source's eager
    // args.map(toCatalyst) occurs before its Option.flatMap on that catalog.
    for (auto argument : arguments) resolved.push_back(to_catalyst(argument, query, catalog));
    if (!catalog) return {};
    auto bound = load_function(catalog, transform.name(), resolved);
    return bound ? c::NodeFactory<c::TransformExpression>::make(access, bound, std::move(resolved)) : Expr{};
}

Expr to_catalyst_opt(Report expression, Query query, Catalog catalog) {
    if (!expression) throw std::invalid_argument("null connector expression");
    auto access = c::CurrentAccess::get();
    if (auto literal = access.cast<const v2::Literal>(expression))
        return c::NodeFactory<c::Literal>::make(access, literal->value(), literal->data_type().annotations);
    if (auto transform = access.cast<const v2::Transform>(expression))
        return convert_transform(*transform, query, catalog);
    if (auto sort = access.cast<const v2::SortOrder>(expression)) {
        auto child = to_catalyst_opt(sort->expression(), query, catalog);
        if (!child) return {};
        return c::NodeFactory<c::SortOrder>::make(access, child,
            sort->direction() == v2::SortDirection::Ascending ? c::SortDirection::ascending() : c::SortDirection::descending(),
            sort->null_ordering() == v2::NullOrdering::NullsFirst ? c::NullOrdering::nulls_first() : c::NullOrdering::nulls_last(),
            c::Expression::Children{});
    }
    if (auto reference = access.cast<const v2::FieldReference>(expression))
        return resolve_reference(*reference, query);
    unsupported(expression);
}

} // namespace

V2ScanPartitioningAndOrdering::Ptr V2ScanPartitioningAndOrdering::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null V2ScanPartitioningAndOrdering input");
    auto partitioned = plan->transform_down([](const Ptr &node) -> std::optional<Ptr> {
        auto access = c::CurrentAccess::get();
        auto scan = access.cast<const c::DataSourceV2ScanRelation>(node);
        if (!scan || scan->key_grouped_partitioning()) return {};
        auto report = access.cast<const c::SupportsReportPartitioning>(scan->scan());
        if (!report) return {};
        auto reported = report->output_partitioning();
        if (!reported) throw std::invalid_argument("SupportsReportPartitioning returned null");
        std::optional<c::LogicalPlan::Expressions> keys;
        if (auto grouped = access.cast<const v2::KeyGroupedPartitioning>(reported)) {
            bool complete = true;
            c::LogicalPlan::Expressions converted;
            for (auto key : grouped->keys()) {
                auto expression = to_catalyst_opt(key, scan->relation(), scan->relation()->fun_catalog());
                if (!expression) complete = false;
                converted.push_back(expression);
            }
            if (complete) {
                for (auto expression : converted) {
                    if (!expression->references().subset_of(scan->output_set())) complete = false;
                }
                if (complete) keys = std::move(converted);
            }
        }
        // UnknownPartitioning and other connector partitioning reports are
        // deliberately ignored. A source-reported guarantee is never guessed.
        auto result = c::NodeFactory<c::DataSourceV2ScanRelation>::make(access, scan->relation(), scan->scan(),
            scan->output(), std::move(keys), scan->ordering());
        result->copy_tags_from(*scan);
        return result;
    });
    return partitioned->transform_down([](const Ptr &node) -> std::optional<Ptr> {
        auto access = c::CurrentAccess::get();
        auto scan = access.cast<const c::DataSourceV2ScanRelation>(node);
        if (!scan) return {};
        auto report = access.cast<const c::SupportsReportOrdering>(scan->scan());
        if (!report) return {};
        c::SortOrder::Ordering ordering;
        for (auto sort : report->output_ordering()) {
            // Source ordering intentionally does not pass relation.funCatalog.
            // Unsupported transform orderings therefore fail analysis.
            auto converted = to_catalyst(sort, scan->relation());
            auto order = access.cast<const c::SortOrder>(converted);
            if (!order) throw std::logic_error("connector ordering conversion lost SortOrder");
            ordering.push_back(order);
        }
        auto result = c::NodeFactory<c::DataSourceV2ScanRelation>::make(access, scan->relation(), scan->scan(),
            scan->output(), scan->key_grouped_partitioning(), std::optional<c::SortOrder::Ordering>(std::move(ordering)));
        result->copy_tags_from(*scan);
        return result;
    });
}

} // namespace lemo::execution::datasources::v2
