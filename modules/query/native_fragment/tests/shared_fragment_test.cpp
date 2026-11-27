#include "lemo/native_planning/runtime.hpp"
#include "lemo/native_planning/hash_contract.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/value_window.hpp"
#include <duckdb.hpp>
#include <iostream>
#include <stdexcept>

namespace {
void check(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(message);
}
}
int main() {
    try {
        // Link only the shared native library: initialization must not reach
        // the complete query/physical planner through an implementation symbol.
        void (*volatile nth)(const duckdb::BoundWindowExpression &) = &lemo::validate_native_nth_value_window;
        void (*volatile last)(const duckdb::BoundWindowExpression &) = &lemo::validate_native_last_value_window;
        void (*volatile navigation)(const duckdb::BoundWindowExpression &) = &lemo::validate_native_lead_lag_window;
        check(nth && last && navigation, "shared window validators must link without Catalyst binding");
        auto runtime = lemo::NativePlanningRuntime::create_native_safe();
        duckdb::Connection connection(runtime->database());
        auto result = connection.Query("SELECT __cspark_public_sum_result(42::HUGEINT), __cspark_bigint_to_text(42::BIGINT)");
        check(result && !result->HasError(), "shared runtime did not register its existing functions");
        check(result->GetTypes().size() == 2 && result->GetTypes()[0] == duckdb::LogicalType::DECIMAL(38, 0) &&
              result->GetTypes()[1] == duckdb::LogicalType::VARCHAR, "shared runtime changed result types");
        auto chunk = result->Fetch();
        check(chunk && chunk->size() == 1 && chunk->GetValue(0, 0).ToString() == "42" &&
              chunk->GetValue(1, 0).GetValue<std::string>() == "42", "shared runtime changed result values");
        auto invalid = connection.Query("SELECT __cspark_bigint_to_text('invalid')");
        check(invalid && invalid->HasError(), "shared runtime lost the original argument rejection");
        lemo::native_physical::NativeHashContract first({duckdb::LogicalType::BIGINT});
        lemo::native_physical::NativeHashContract same({duckdb::LogicalType::BIGINT});
        lemo::native_physical::NativeHashContract other({duckdb::LogicalType::INTEGER});
        check(first.equals(same) && !first.equals(other), "shared hash contract identity changed");
        const auto schema = lemo::native_intermediate_schema({duckdb::LogicalType::BIGINT, duckdb::LogicalType::VARCHAR});
        check(schema.size() == 2 && schema[0].id == 1 && schema[1].id == 2 &&
              schema[0].type.kind == lemo::TypeKind::BigInt && schema[1].type.kind == lemo::TypeKind::Varchar,
              "shared Task schema changed its existing positional contract");
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
