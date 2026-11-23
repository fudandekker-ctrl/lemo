#include "cspark/duckdb/expression_definition.hpp"
#include "cspark/common/native_engine_identity.hpp"
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/main/client_context.hpp>
#include <stdexcept>

namespace cspark {
namespace d = duckdb;
namespace {
constexpr size_t maximum_expression_bytes = 32ULL * 1024 * 1024;
void require(bool condition, const char *message) {
    if (!condition) throw std::invalid_argument(message);
}
bool same_properties(const NativeExpressionProperties &a, const NativeExpressionProperties &b) {
    return a.type.EqualsIncludingCollation(b.type) && a.foldable == b.foldable &&
        a.consistent == b.consistent && a.volatile_expression == b.volatile_expression &&
        a.can_throw == b.can_throw;
}
} // namespace
NativeExpressionSnapshot snapshot_native_expression(d::Connection &connection, const d::Expression &expression) {
    NativeExpressionSnapshot result;
    result.build = native_engine_build_id;
    result.dialect_compatibility_mode = native_expression_dialect(connection);
    result.properties = native_expression_properties(expression);
    connection.context->RunFunctionInTransaction([&] {
        d::MemoryStream stream;
        d::BinarySerializer::Serialize(expression, stream);
        require(stream.GetPosition() > 0 && stream.GetPosition() <= maximum_expression_bytes,
            "native semantic expression size limit");
        result.payload.assign(reinterpret_cast<const char *>(stream.GetData()), stream.GetPosition());
    });
    return result;
}
d::unique_ptr<d::Expression> restore_native_expression(d::Connection &connection,
    const NativeExpressionSnapshot &snapshot) {
    require(snapshot.version == 2, "native semantic expression version mismatch");
    require(snapshot.build == native_engine_build_id, "native semantic expression build mismatch");
    require(snapshot.dialect_compatibility_mode == native_expression_dialect(connection), "native semantic expression dialect mismatch");
    require(!snapshot.payload.empty() && snapshot.payload.size() <= maximum_expression_bytes,
        "native semantic expression size limit");
    d::unique_ptr<d::Expression> result;
    connection.context->RunFunctionInTransaction([&] {
        d::MemoryStream stream(reinterpret_cast<d::data_ptr_t>(const_cast<char *>(snapshot.payload.data())),
            snapshot.payload.size());
        d::bound_parameter_map_t parameters;
        result = d::BinaryDeserializer::Deserialize<d::Expression>(stream, *connection.context, parameters);
        require(stream.GetPosition() == snapshot.payload.size(), "trailing native semantic expression bytes");
        require(bool(result) && same_properties(snapshot.properties, native_expression_properties(*result)),
            "native semantic expression properties mismatch");
    });
    return result;
}
} // namespace cspark
