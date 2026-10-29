#include "cspark/native_planning/fragment.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/parser/parsed_data/create_table_function_info.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/planner.hpp>
#include <map>
#include <set>
#include <stdexcept>

namespace cspark {
namespace {
namespace d = duckdb;
constexpr size_t max_payload = 8 * 1024 * 1024;

void require(bool condition, const char *message) {
    if (!condition) throw std::invalid_argument(message);
}
void check_version() {
    require(std::string(d::DuckDB::LibraryVersion()) == "v2.0.0", "native planning requires DuckDB v2.0.0");
}
void validate_source(const NativeFragmentSource &source) {
    require(source.port && !source.identity.empty(), "native source requires port and fixed identity");
    require(!source.types.empty() && source.types.size() == source.names.size() && source.types.size() <= 10000,
        "native source schema width mismatch");
    std::set<std::string> names;
    for (const auto &name : source.names)
        require(!name.empty() && names.insert(name).second, "native source names must be unique and nonempty");
}
bool same_types(const std::vector<d::LogicalType> &left, const std::vector<d::LogicalType> &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i)
        if (!left[i].EqualsIncludingCollation(right[i])) return false;
    return true;
}
void check_source(const NativeFragmentSource &actual, const NativeFragmentSource &expected) {
    require(actual.port == expected.port && actual.identity == expected.identity,
        "native fragment source identity mismatch");
    require(actual.names == expected.names && same_types(actual.types, expected.types),
        "native fragment source schema mismatch");
}
struct SourceInfo : d::TableFunctionInfo {
    explicit SourceInfo(NativeFragmentSource source_p) : source(std::move(source_p)) {}
    NativeFragmentSource source;
};
struct SourceData : d::FunctionData {
    explicit SourceData(NativeFragmentSource source_p) : source(std::move(source_p)) {}
    NativeFragmentSource source;
    d::unique_ptr<d::FunctionData> Copy() const override { return d::make_uniq<SourceData>(source); }
    bool Equals(const d::FunctionData &other) const override {
        const auto &rhs = other.Cast<SourceData>().source;
        return source.port == rhs.port && source.identity == rhs.identity && source.names == rhs.names &&
            same_types(source.types, rhs.types);
    }
};
d::unique_ptr<d::FunctionData> bind_source(d::ClientContext &, d::TableFunctionBindInput &input,
    d::vector<d::LogicalType> &types, d::vector<d::Identifier> &names) {
    const auto &source = input.info->Cast<SourceInfo>().source;
    types.assign(source.types.begin(), source.types.end());
    for (const auto &name : source.names) names.emplace_back(name);
    return d::make_uniq<SourceData>(source);
}
void execute_source(d::ClientContext &, d::TableFunctionInput &, d::DataChunk &) {
    throw d::InvalidInputException("native fragment source must be replaced before execution");
}
d::unique_ptr<d::NodeStatistics> source_cardinality(d::ClientContext &, const d::FunctionData *) {
    return d::make_uniq<d::NodeStatistics>(); // Unknown, never an empty proxy table.
}
void serialize_source(d::Serializer &serializer, const d::optional_ptr<d::FunctionData> data,
    const d::BoundTableFunction &) {
    const auto &source = data->Cast<SourceData>().source;
    serializer.WriteProperty(100, "port", source.port);
    serializer.WriteProperty(101, "identity", source.identity);
    serializer.WriteProperty(102, "names", d::vector<d::string>(source.names.begin(), source.names.end()));
    serializer.WriteProperty(103, "types", d::vector<d::LogicalType>(source.types.begin(), source.types.end()));
}
d::unique_ptr<d::FunctionData> deserialize_source(d::Deserializer &deserializer, d::BoundTableFunction &function) {
    NativeFragmentSource source;
    source.port = deserializer.ReadProperty<uint32_t>(100, "port");
    source.identity = deserializer.ReadProperty<d::string>(101, "identity");
    const auto names = deserializer.ReadProperty<d::vector<d::string>>(102, "names");
    const auto types = deserializer.ReadProperty<d::vector<d::LogicalType>>(103, "types");
    source.names.assign(names.begin(), names.end()); source.types.assign(types.begin(), types.end());
    validate_source(source);
    check_source(source, function.function_info->Cast<SourceInfo>().source);
    return d::make_uniq<SourceData>(std::move(source));
}

// Explicit first-slice surface, not a claim to support every native operator/CTE/Delim region.
void validate_fragment(d::LogicalOperator &op, size_t depth = 0) {
    require(depth < 128, "native fragment depth limit");
    using K = d::LogicalOperatorType;
    switch (op.type) {
    case K::LOGICAL_GET: {
        auto &get = op.Cast<d::LogicalGet>();
        require(get.function.bind == bind_source && get.bind_data && get.children.empty(),
            "native fragment requires registered source proxies");
        require(!get.table_filters.HasFilters() && get.projected_input.empty(), "unsupported native scan pushdown");
        break;
    }
    case K::LOGICAL_PROJECTION: case K::LOGICAL_FILTER: case K::LOGICAL_COMPARISON_JOIN:
    case K::LOGICAL_CROSS_PRODUCT: case K::LOGICAL_ORDER_BY: case K::LOGICAL_LIMIT:
    case K::LOGICAL_TOP_N: case K::LOGICAL_EMPTY_RESULT: case K::LOGICAL_DUMMY_SCAN:
        break;
    default: throw std::invalid_argument("unsupported native fragment operator: " + op.GetName());
    }
    for (auto &child : op.children) validate_fragment(*child, depth + 1);
}

void replace_sources(d::unique_ptr<d::LogicalOperator> &op, d::Binder &binder,
    const std::map<uint32_t, const NativeFragmentInput *> &inputs, std::set<uint32_t> &used,
    d::ColumnBindingReplacer &replacer) {
    if (op->type != d::LogicalOperatorType::LOGICAL_GET) {
        for (auto &child : op->children) replace_sources(child, binder, inputs, used, replacer);
        return;
    }
    auto &get = op->Cast<d::LogicalGet>();
    const auto &source = get.bind_data->Cast<SourceData>().source;
    const auto found = inputs.find(source.port);
    require(found != inputs.end(), "missing native fragment input");
    const auto &input = *found->second;
    check_source(input.source, source);
    require(bool(input.query), "missing native fragment input query");
    auto child_binder = d::Binder::CreateBinder(binder.context, &binder);
    auto query = input.query->Copy();
    auto bound = child_binder->Bind(*query);
    require(same_types(std::vector<d::LogicalType>(bound.types.begin(), bound.types.end()), source.types),
        "native fragment input type mismatch");
    bound.plan->ResolveOperatorTypes();
    const auto actual_bindings = bound.plan->GetColumnBindings();
    const auto old_bindings = get.GetColumnBindings();
    d::vector<d::unique_ptr<d::Expression>> expressions;
    for (const auto &binding : old_bindings) {
        const auto &column = get.GetColumnIds().at(binding.column_index.GetIndexUnsafe());
        require(column.HasPrimaryIndex() && !column.IsVirtualColumn() && !column.HasChildren(),
            "unsupported native source column");
        const auto index = column.GetPrimaryIndex();
        require(index < actual_bindings.size(), "native fragment input column mismatch");
        expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(source.types[index], actual_bindings[index]));
    }
    auto projection = d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(), std::move(expressions));
    projection->children.push_back(std::move(bound.plan));
    projection->ResolveOperatorTypes();
    require(same_types(std::vector<d::LogicalType>(projection->types.begin(), projection->types.end()),
        std::vector<d::LogicalType>(get.types.begin(), get.types.end())), "native fragment projected schema mismatch");
    replacer.AddReplacements(old_bindings, projection->GetColumnBindings());
    used.insert(source.port);
    op = std::move(projection);
}
} // namespace

std::string native_source_function(uint32_t port) { return "cspark_fragment_input_" + std::to_string(port); }

void register_native_fragment_source(d::Connection &connection, const NativeFragmentSource &source) {
    check_version(); validate_source(source);
    connection.context->RunFunctionInTransaction([&] {
        d::TableFunction function(d::Identifier(native_source_function(source.port)),
            d::vector<d::LogicalType>{}, execute_source, bind_source);
        function.function_info = d::make_shared_ptr<SourceInfo>(source);
        function.projection_pushdown = true;
        function.cardinality = source_cardinality;
        function.serialize = serialize_source; function.deserialize = deserialize_source;
        d::CreateTableFunctionInfo info(std::move(function));
        d::Catalog::GetSystemCatalog(*connection.context).CreateTableFunction(*connection.context, info);
    });
}

NativeLogicalPlan plan_native_query(d::Connection &connection, d::unique_ptr<d::SQLStatement> statement) {
    check_version();
    require(statement && statement->type == d::StatementType::SELECT_STATEMENT,
        "native planning first slice accepts SELECT only");
    NativeLogicalPlan result;
    connection.context->RunFunctionInTransaction([&] {
        d::Planner planner(*connection.context);
        planner.CreatePlan(std::move(statement));
        require(planner.properties.bound_all_parameters && planner.plan, "native query has unresolved parameters");
        planner.Optimize();
        planner.plan->ResolveOperatorTypes();
        validate_fragment(*planner.plan);
        result.names = std::move(planner.names); result.types = std::move(planner.types);
        result.root = std::move(planner.plan);
    });
    return result;
}

NativeFragment serialize_native_fragment(d::Connection &connection, NativeLogicalPlan &plan) {
    check_version(); require(bool(plan.root), "missing native logical plan");
    NativeFragment result;
    result.engine_version = d::DuckDB::LibraryVersion();
    for (const auto &name : plan.names) result.names.push_back(name.GetIdentifierName());
    result.types.assign(plan.types.begin(), plan.types.end());
    connection.context->RunFunctionInTransaction([&] {
        validate_fragment(*plan.root);
        d::MemoryStream stream;
        d::BinarySerializer::Serialize(*plan.root, stream);
        require(stream.GetPosition() <= max_payload, "native fragment payload limit");
        result.payload.assign(reinterpret_cast<const char *>(stream.GetData()), stream.GetPosition());
    });
    return result;
}

d::unique_ptr<d::LogicalOperator> restore_native_fragment(d::Connection &connection,
    const NativeFragment &fragment, const std::vector<NativeFragmentInput> &inputs) {
    check_version();
    require(fragment.format_version == 1 && fragment.engine_version == d::DuckDB::LibraryVersion(),
        "native fragment version mismatch");
    require(!fragment.payload.empty() && fragment.payload.size() <= max_payload, "invalid native fragment payload size");
    require(fragment.names.size() == fragment.types.size(), "native fragment result signature mismatch");
    std::map<uint32_t, const NativeFragmentInput *> by_port;
    for (const auto &input : inputs) {
        validate_source(input.source);
        require(by_port.emplace(input.source.port, &input).second, "duplicate native fragment input");
    }
    d::unique_ptr<d::LogicalOperator> root;
    connection.context->RunFunctionInTransaction([&] {
        // Payload is internal compiler output, not an arbitrary remote/untrusted plan.
        d::MemoryStream stream(reinterpret_cast<d::data_ptr_t>(const_cast<char *>(fragment.payload.data())),
            fragment.payload.size());
        d::bound_parameter_map_t parameters;
        root = d::BinaryDeserializer::Deserialize<d::LogicalOperator>(stream, *connection.context, parameters);
        require(stream.GetPosition() == fragment.payload.size(), "trailing native fragment payload");
        root->ResolveOperatorTypes(); validate_fragment(*root);
        require(same_types(std::vector<d::LogicalType>(root->types.begin(), root->types.end()), fragment.types),
            "native fragment result type mismatch");
        // Seed the receiver's native Binder above every table index in the incoming graph.
        auto binder = d::Binder::CreateBinder(*connection.context);
        d::LogicalPlanStatement statement(std::move(root));
        auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
        root = std::move(bound.plan);
        d::ColumnBindingReplacer replacer;
        std::set<uint32_t> used;
        replace_sources(root, *binder, by_port, used, replacer);
        require(used.size() == inputs.size(), "unused native fragment input");
        replacer.VisitOperator(*root);
        root->ResolveOperatorTypes();
        d::Planner::VerifyPlan(*connection.context, root);
        require(same_types(std::vector<d::LogicalType>(root->types.begin(), root->types.end()), fragment.types),
            "native fragment rebuilt result type mismatch");
    });
    return root;
}
} // namespace cspark
