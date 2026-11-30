// Spark 4.0.1 TransformExpression.scala; Apache-2.0.
#include "lemo/catalyst/expressions/transform_expression.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"

namespace lemo::catalyst {

TransformExpression::GCArgs TransformExpression::prepare(PlanningOwnerAccess &access,
        PlanningBorrow<const BoundFunction> function, Children children, std::optional<int32_t> buckets) {
    if (!function) throw std::invalid_argument("TransformExpression requires its bound source function");
    std::vector<cppgc::Member<const Expression>> stored;
    for (auto child : children) {
        if (!child) throw std::invalid_argument("null transform child");
        stored.push_back(access.member(child));
    }
    return {capture_origin(), Fields({access.member(function), std::move(stored), buckets})};
}

bool TransformExpression::is_same_function(const TransformExpression &other) const {
    return function()->canonical_name() == other.function()->canonical_name() &&
        num_buckets_opt() == other.num_buckets_opt();
}

Reducer::Ptr TransformExpression::reducer(const ReducibleFunction &function, std::optional<int32_t> count,
        const ReducibleFunction &other, std::optional<int32_t> other_count) {
    return count && other_count ? function.reducer(*count, other, *other_count) : function.reducer(other);
}

bool TransformExpression::is_compatible(const TransformExpression &other) const {
    if (is_same_function(other)) return true;
    const auto *function_role = dynamic_cast<const ReducibleFunction *>(&*function());
    const auto *other_role = dynamic_cast<const ReducibleFunction *>(&*other.function());
    if (!function_role || !other_role) return false;
    // Source initializes both reducer candidates before combining isDefined.
    auto left = reducer(*function_role, num_buckets_opt(), *other_role, other.num_buckets_opt());
    auto right = reducer(*other_role, other.num_buckets_opt(), *function_role, num_buckets_opt());
    return bool(left) || bool(right);
}

Reducer::Ptr TransformExpression::reducers(const TransformExpression &other) const {
    const auto *function_role = dynamic_cast<const ReducibleFunction *>(&*function());
    const auto *other_role = dynamic_cast<const ReducibleFunction *>(&*other.function());
    return function_role && other_role ?
        reducer(*function_role, num_buckets_opt(), *other_role, other.num_buckets_opt()) : Reducer::Ptr{};
}

Expression::Ptr TransformExpression::resolved_function() const {
    std::lock_guard<std::recursive_mutex> lock(resolved_mutex_);
    auto access = CurrentAccess::get();
    if (!resolved_initialized_) {
        if (auto scalar = dynamic_cast<const ScalarFunction *>(&*function())) {
            auto arguments = children().to_vector();
            if (num_buckets_opt()) {
                arguments.insert(arguments.begin(),
                    NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(*num_buckets_opt())));
            }
            auto definition = scalar->native_definition();
            if (!definition) throw std::logic_error("ScalarFunction has no actual native definition");
            auto resolved = NodeFactory<ApplyFunctionExpression>::make(access, definition, std::move(arguments));
            const auto type = function()->result_type();
            if (!resolved->data_type().EqualsIncludingCollation(type.native_type) ||
                    !same_type_annotations(resolved->type_annotations(), type.annotations)) {
                throw std::invalid_argument("ScalarFunction native result differs from its declared result type");
            }
            const auto check = resolved->check_input_data_types();
            if (check.is_failure()) throw std::invalid_argument(check.message);
            resolved_ = access.member(resolved);
        }
        resolved_initialized_ = true;
    }
    if (!resolved_) {
        throw std::logic_error("Cannot evaluate TransformExpression without a source ScalarFunction provider");
    }
    return access.local(resolved_);
}

Expression::Ptr TransformExpression::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    return NodeFactory<TransformExpression>::make(access, function(), std::move(children), num_buckets_opt());
}

bool TransformExpression::same_parameters(const Expression &other) const {
    auto *transform = dynamic_cast<const TransformExpression *>(&other);
    if (!transform) return false;
    auto access = CurrentAccess::get();
    return access.same_identity(function(), transform->function()) &&
        num_buckets_opt() == transform->num_buckets_opt();
}

size_t TransformExpression::parameter_hash() const {
    auto access = CurrentAccess::get();
    size_t hash = access.identity_hash(function());
    hash = hash * 31 + size_t(num_buckets_opt().has_value());
    if (num_buckets_opt()) hash = hash * 31 + std::hash<int32_t>{}(*num_buckets_opt());
    return hash;
}

std::string TransformExpression::arg_string(int32_t max) const {
    std::string result = function()->name() + "(";
    auto arguments = children();
    for (size_t i = 0; i < arguments.size() && i < lemo::catalyst::diagnostic_field_count(max); ++i) {
        if (i) result += ", ";
        result += arguments[i]->simple_string(max);
    }
    result += ')';
    if (num_buckets_opt()) result += " [numBuckets=" + std::to_string(*num_buckets_opt()) + "]";
    return result;
}

} // namespace lemo::catalyst
