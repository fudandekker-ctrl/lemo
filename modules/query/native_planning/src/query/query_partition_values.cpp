#include "../shared/native_query_expression.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/common/floating_point.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/plan/statement.hpp"
#include <duckdb/common/types/uuid.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/tableref/emptytableref.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/planner.hpp>
#include <stdexcept>

namespace lemo {
namespace d = duckdb;
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(message);
}
}
std::vector<std::optional<std::string>> bind_partition_values(
    const NativeQuery &scope, const d::LogicalType &target, NativePlanningRuntime &runtime) {
    const auto literals = overwrite_scope_literals(scope);
    require(is_duckdb_storage_scalar(target), "invalid partition value type");
    d::Connection connection(runtime.database());
    configure_native_query_dialect(connection, scope);
    std::vector<std::optional<std::string>> result;
    connection.context->RunFunctionInTransaction([&] {
        auto node = d::make_uniq<d::SelectNode>();
        node->from_table = d::make_uniq<d::EmptyTableRef>();
        const native_query_detail::NativeExpressionScope constants;
        for (const auto &literal : literals)
            node->select_list.push_back(constants.parse(literal));
        auto statement = d::make_uniq<d::SelectStatement>();
        statement->node = std::move(node);
        d::Planner planner(*connection.context);
        planner.CreatePlan(std::move(statement));
        require(planner.plan && planner.plan->type == d::LogicalOperatorType::LOGICAL_PROJECTION &&
            planner.plan->expressions.size() == literals.size(), "partition literal binding");
        for (const auto &bound : planner.plan->expressions) {
            auto original = d::ExpressionExecutor::EvaluateScalar(*connection.context, *bound);
            if (original.IsNull()) { result.push_back(std::nullopt); continue; }
            require(original.type() == target || (original.type().IsNumeric() && target.IsNumeric()),
                "partition literal type differs from the partition value type; use an explicit cast");
            const auto value = original.DefaultCastAs(target);
            require(d::Value::NotDistinctFrom(value.DefaultCastAs(original.type()), original),
                "partition literal cannot be converted exactly to the partition value type");
            std::string bytes;
            const auto little = [&](uint64_t bits, size_t width) {
                for (size_t i = 0; i < width; ++i) bytes += static_cast<char>(bits >> (8 * i));
            };
            switch (target.id()) {
            case d::LogicalTypeId::BOOLEAN: little(value.GetValue<bool>(), 1); break;
            case d::LogicalTypeId::INTEGER: little(static_cast<uint32_t>(value.GetValue<int32_t>()), 4); break;
            case d::LogicalTypeId::BIGINT: little(static_cast<uint64_t>(value.GetValue<int64_t>()), 8); break;
            case d::LogicalTypeId::DATE: {
                const auto date = value.GetValue<d::date_t>();
                require(date.IsFinite(), "infinite partition DATE");
                little(static_cast<uint32_t>(date.days), 4); break;
            }
            case d::LogicalTypeId::TIME: {
                const auto micros = value.GetValue<d::dtime_t>().value;
                require(micros >= 0 && micros < 86400000000LL, "partition TIME outside a day");
                little(static_cast<uint64_t>(micros), 8); break;
            }
            case d::LogicalTypeId::TIMESTAMP:
            case d::LogicalTypeId::TIMESTAMP_TZ: {
                const auto timestamp = value.GetValue<d::timestamp_t>();
                require(timestamp.IsFinite(), "infinite partition TIMESTAMP");
                little(static_cast<uint64_t>(timestamp.value), 8); break;
            }
            case d::LogicalTypeId::FLOAT: little(iceberg_float_bits(value.GetValue<float>()), 4); break;
            case d::LogicalTypeId::DOUBLE: little(iceberg_float_bits(value.GetValue<double>()), 8); break;
            case d::LogicalTypeId::VARCHAR:
            case d::LogicalTypeId::BLOB: bytes = d::StringValue::Get(value); break;
            case d::LogicalTypeId::UUID: {
                bytes.resize(16);
                d::UUID::ToBlob(value.GetValueUnsafe<d::hugeint_t>(), reinterpret_cast<d::data_ptr_t>(bytes.data()));
                break;
            }
            case d::LogicalTypeId::DECIMAL: {
                __int128 unscaled;
                switch (value.type().InternalType()) {
                case d::PhysicalType::INT16: unscaled = value.GetValueUnsafe<int16_t>(); break;
                case d::PhysicalType::INT32: unscaled = value.GetValueUnsafe<int32_t>(); break;
                case d::PhysicalType::INT64: unscaled = value.GetValueUnsafe<int64_t>(); break;
                default: {
                    const auto wide = value.GetValueUnsafe<d::hugeint_t>();
                    unscaled = static_cast<__int128>(wide.upper) * (__int128{1} << 64) + wide.lower;
                }
                }
                const auto bits = static_cast<unsigned __int128>(unscaled);
                for (size_t i = 16; i > 0; --i) bytes += static_cast<char>(bits >> (8 * (i - 1)));
                while (bytes.size() > 1 &&
                    ((static_cast<unsigned char>(bytes[0]) == 0 && !(static_cast<unsigned char>(bytes[1]) & 128)) ||
                     (static_cast<unsigned char>(bytes[0]) == 255 && (static_cast<unsigned char>(bytes[1]) & 128))))
                    bytes.erase(bytes.begin());
                break;
            }
            default: throw std::invalid_argument("unsupported partition literal type");
            }
            result.emplace_back(std::move(bytes));
        }
    });
    return result;
}
} // namespace lemo
