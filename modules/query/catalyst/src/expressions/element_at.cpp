// Spark 4.0.1 collectionOperations.scala:2598-2795 and complexTypeExtractors.scala
// GetArrayItemUtil, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/catalyst/expressions/element_at.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <limits>

namespace lemo::catalyst {
namespace {
bool array_type(const duckdb::LogicalType &type) {
    return type.id() == duckdb::LogicalTypeId::LIST || type.id() == duckdb::LogicalTypeId::ARRAY;
}
TypeCheckResult mismatch(std::string condition, std::map<std::string, std::string> parameters) {
    return {TypeCheckResult::Kind::DataTypeMismatch, std::move(condition), std::move(parameters)};
}
}
ElementAt::GCArgs ElementAt::prepare(PlanningOwnerAccess &access, Ptr left, Ptr right,
        PlanningBorrow<const Literal> fallback, std::optional<bool> fail) {
    const bool ansi = fail ? *fail : sql::internal::SQLConf::get()->ansi_enabled();
    const bool array_context = ansi && left && left->resolved() && array_type(left->data_type());
    return {capture_origin(), prepare_children(access, {left, right}), prepare_query_context(array_context),
        Fields(std::make_tuple(access.member(fallback), ansi))};
}
ElementAt::InputTypes ElementAt::input_types() const {
    const auto collection = left()->data_type(), key = right()->data_type();
    if (array_type(collection) && key.IsIntegral() && key != duckdb::LogicalType::BIGINT)
        return {NativeInputType::exact(collection), NativeInputType::exact(duckdb::LogicalType::INTEGER)};
    if (collection.id() == duckdb::LogicalTypeId::MAP &&
            duckdb::MapType::KeyType(collection).EqualsIncludingCollation(key))
        return {NativeInputType::exact(collection), NativeInputType::exact(key)};
    // Unlike source TypeCoercion.findTightestCommonType, no C++ type lattice is
    // introduced here. Different MAP/key types require native analyzer coercion.
    return {};
}
TypeCheckResult ElementAt::check_input_data_types() const {
    const auto collection = left()->data_type(), key = right()->data_type();
    if (array_type(collection) && key != duckdb::LogicalType::INTEGER)
        return mismatch("UNEXPECTED_INPUT_TYPE", {{"paramIndex", "second"}, {"requiredType", "INTEGER"},
            {"inputSql", right()->sql()}, {"inputType", key.ToString()}});
    if (collection.id() == duckdb::LogicalTypeId::MAP &&
            !duckdb::MapType::KeyType(collection).EqualsIncludingCollation(key))
        return mismatch("MAP_FUNCTION_DIFF_TYPES", {{"functionName", "`element_at`"}, {"dataType", "MAP"},
            {"leftType", collection.ToString()}, {"rightType", key.ToString()}});
    if (array_type(collection) && default_value() && !default_value()->value().IsNull() &&
            !default_value()->data_type().EqualsIncludingCollation(data_type()))
        return mismatch("ELEMENT_AT_DEFAULT_TYPE_MISMATCH", {{"requiredType", data_type().ToString()},
            {"inputType", default_value()->data_type().ToString()}});
    if (!array_type(collection) && collection.id() != duckdb::LogicalTypeId::MAP)
        return mismatch("UNEXPECTED_INPUT_TYPE", {{"paramIndex", "first"}, {"requiredType", "ARRAY OR MAP"},
            {"inputSql", left()->sql()}, {"inputType", collection.ToString()}});
    return {};
}
duckdb::LogicalType ElementAt::data_type() const {
    const auto collection = left()->data_type();
    if (collection.id() == duckdb::LogicalTypeId::LIST) return duckdb::ListType::GetChildType(collection);
    if (collection.id() == duckdb::LogicalTypeId::ARRAY) return duckdb::ArrayType::GetChildType(collection);
    if (collection.id() == duckdb::LogicalTypeId::MAP) return duckdb::MapType::ValueType(collection);
    throw std::invalid_argument("ElementAt requires ARRAY or MAP input");
}
TypeAnnotationsPtr ElementAt::type_annotations() const {
    const auto collection = left()->data_type();
    const auto annotations = left()->type_annotations();
    validate_type_annotations(collection, annotations);
    const auto type = data_type();
    const auto element = annotations ? annotations->children().at(collection.id() == duckdb::LogicalTypeId::MAP ? 1 : 0) : TypeAnnotationsPtr{};
    // A non-NULL fallback may carry weaker nested NULL/metadata facts than
    // in-bounds elements. Preserve only their common, actual output contract.
    if (array_type(collection) && !fail_on_error() && default_value() && !default_value()->value().IsNull())
        return merge_common_type_annotations(type, {{type, element},
            {default_value()->data_type(), default_value()->type_annotations()}});
    return element;
}
bool ElementAt::nullable() const {
    const auto collection = left()->data_type();
    if (collection.id() == duckdb::LogicalTypeId::MAP) return true;
    if (!array_type(collection)) throw std::invalid_argument("ElementAt nullability requires ARRAY or MAP");
    if (left()->nullable() || right()->nullable()) return true;
    const auto annotations = left()->type_annotations();
    validate_type_annotations(collection, annotations);
    if (right()->foldable() && !right()->nullable()) {
        const auto ordinal = IntegerLiteral::unapply(*right());
        // TODO constant-proof policy: arbitrary foldable ordinals need the
        // native ConstantEvaluation service. A nullable getter never evaluates
        // expressions in C++ or stores a new non-Product proof in this AST.
        if (!ordinal) return true;
        auto access = CurrentAccess::get();
        auto created = access.cast<const CreateArray>(left());
        bool field_nullable = false;
        if (!created) {
            if (const auto fields = access.cast<const GetArrayStructFields>(left())) {
                created = access.cast<const CreateArray>(fields->child());
                field_nullable = fields->field().nullable;
            }
        }
        if (!created) return true;
        const auto elements = created->children();
        const int64_t index = *ordinal;
        const uint64_t magnitude = index < 0 ? uint64_t(-index) : uint64_t(index);
        // Source Math.abs(Int.MinValue) overflows, then its element lookup
        // throws. Preserve that failure instead of proving a nullable value.
        if (index == int64_t(std::numeric_limits<int32_t>::min()))
            throw std::out_of_range("ElementAt minimum integer ordinal exceeds array metadata");
        if (index == 0) return field_nullable;
        if (magnitude > elements.size()) return !fail_on_error() || field_nullable;
        const auto position = index < 0 ? int64_t(elements.size()) + index : index - 1;
        return elements[size_t(position)]->nullable() || field_nullable;
    }
    return !fail_on_error() || !annotations || annotations->contains_null().value_or(true);
}
std::shared_ptr<const QueryContext> ElementAt::init_query_context() const {
    return fail_on_error() && left()->resolved() && array_type(left()->data_type()) ? origin().context() : nullptr;
}
Expression::Ptr ElementAt::copy_with_children(Children children) const {
    if (children.size() != 2) throw std::invalid_argument("ElementAt child arity");
    auto access = CurrentAccess::get();
    return NodeFactory<ElementAt>::make(access, children[0], children[1], default_value(), fail_on_error());
}
bool ElementAt::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const ElementAt &>(expression);
    const auto fallback = default_value(), other_fallback = other.default_value();
    return fail_on_error() == other.fail_on_error() && bool(fallback) == bool(other_fallback) &&
        (!fallback || fallback->fast_equals(*other_fallback));
}
size_t ElementAt::parameter_hash() const {
    const auto fallback = default_value();
    return size_t(fail_on_error()) * 31 + (fallback ? fallback->hash_code() : 0);
}
std::string ElementAt::arg_string(int32_t maximum) const {
    return left()->simple_string(maximum) + ", " + right()->simple_string(maximum) + ", " +
        (default_value() ? default_value()->simple_string(maximum) : "None") + ", " + (fail_on_error() ? "true" : "false");
}
std::string ElementAt::code_arguments() const {
    return left()->as_code() + ',' + right()->as_code() + ',' +
        (default_value() ? default_value()->as_code() : "None") + ',' + (fail_on_error() ? "true" : "false");
}
AnyTreeNode::JsonFields ElementAt::json_fields() const {
    return {{"defaultValueOutOfBound", default_value() ? default_value()->to_json() : "null"},
        {"failOnError", fail_on_error() ? "true" : "false"}};
}
} // namespace lemo::catalyst
