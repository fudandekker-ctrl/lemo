// Spark 4.0.1 V2ExpressionUtils.scala resolved conversion; Apache-2.0.
#include "lemo/execution/datasources/v2/v2_expression_utils.hpp"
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
    if (!query) throw std::invalid_argument("connector reference requires actual query");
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

Expr convert_opt(Report, Query, Catalog);

Expr convert_required(Report expression, Query query, Catalog catalog = {}) {
    auto converted = convert_opt(expression, query, catalog);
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
    for (auto argument : arguments) resolved.push_back(convert_required(argument, query, catalog));
    if (!catalog) return {};
    auto bound = load_function(catalog, transform.name(), resolved);
    return bound ? c::NodeFactory<c::TransformExpression>::make(access, bound, std::move(resolved)) : Expr{};
}

Expr convert_opt(Report expression, Query query, Catalog catalog) {
    if (!expression) throw std::invalid_argument("null connector expression");
    auto access = c::CurrentAccess::get();
    if (auto literal = access.cast<const v2::Literal>(expression))
        return c::NodeFactory<c::Literal>::make(access, literal->value(), literal->data_type().annotations);
    if (auto transform = access.cast<const v2::Transform>(expression))
        return convert_transform(*transform, query, catalog);
    if (auto sort = access.cast<const v2::SortOrder>(expression)) {
        auto child = convert_opt(sort->expression(), query, catalog);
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
PlanningBorrow<const c::NamedExpression> V2ExpressionUtils::resolve_ref(const v2::NamedReference &ref, c::LogicalPlan::Ptr plan) {
    auto resolved = c::CurrentAccess::get().cast<const c::NamedExpression>(resolve_reference(ref, plan));
    if (!resolved) throw std::logic_error("resolved connector reference is not a NamedExpression");
    return resolved;
}
std::vector<PlanningBorrow<const c::NamedExpression>> V2ExpressionUtils::resolve_refs(const References &refs, c::LogicalPlan::Ptr plan) {
    std::vector<PlanningBorrow<const c::NamedExpression>> result;
    for (auto ref : refs) {
        if (!ref) throw std::invalid_argument("null connector reference");
        result.push_back(resolve_ref(*ref, plan));
    }
    return result;
}
c::Expression::Ptr V2ExpressionUtils::to_catalyst(v2::Expression::Ptr expr, c::LogicalPlan::Ptr plan, Catalog catalog) {
    return convert_required(expr, plan, catalog);
}
c::Expression::Ptr V2ExpressionUtils::to_catalyst_opt(v2::Expression::Ptr expr, c::LogicalPlan::Ptr plan, Catalog catalog) {
    return convert_opt(expr, plan, catalog);
}
c::SortOrder::Ordering V2ExpressionUtils::to_catalyst_ordering(const Ordering &ordering, c::LogicalPlan::Ptr plan, Catalog catalog) {
    c::SortOrder::Ordering result;
    for (auto order : ordering) {
        auto converted = to_catalyst(order, plan, catalog);
        auto value = c::CurrentAccess::get().cast<const c::SortOrder>(converted);
        if (!value) throw std::logic_error("connector ordering conversion lost SortOrder");
        result.push_back(value);
    }
    return result;
}
} // namespace lemo::execution::datasources::v2
