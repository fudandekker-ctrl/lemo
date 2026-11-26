#include "lemo/plan/physical_nodes.hpp"
#include "lemo/native_planning/hash_contract.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/plan/physical_nodes.hpp"
#include <duckdb/main/database.hpp>
#include <utility>

namespace lemo::native_physical {
namespace d = duckdb;
namespace p = physical;
p::ComparisonSemantics comparison(const d::LogicalType &type) {
    p::ComparisonSemantics result;
    result.domain = "duckdb-v2.0.0:" + (native_value_codec_type(type) ? native_value_type_identity(type) : type.ToString());
    if (!type.IsAggregateState() && (type.id() == d::LogicalTypeId::HUGEINT || type.id() == d::LogicalTypeId::UHUGEINT)) result.decoded_type = type;
    if (type.id() == d::LogicalTypeId::VARCHAR) result.collation = d::StringType::GetCollation(type);
    result.nans_equal = type.id() == d::LogicalTypeId::FLOAT || type.id() == d::LogicalTypeId::DOUBLE;
    return result;
}
NativeHashContract::NativeHashContract(std::vector<d::LogicalType> key_types)
    : contract_([&] {
        p::HashContract result{d::DuckDB::LibraryVersion(),"duckdb_hash","unsigned_hash_modulo",std::move(key_types),{}};
        for (const auto &type:result.key_types) result.comparisons.push_back(comparison(type));
        return result;
    }()) {}
bool NativeHashContract::equals(const NativeHashContract &other) const {
    return p::same_hash_contract(contract_,other.contract_);
}
} // namespace lemo::native_physical
