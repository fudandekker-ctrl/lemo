#include <duckdb/common/types/data_chunk.hpp>
#include "lemo/native_planning/catalyst_local_relation_sql.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
namespace lemo {
namespace {
class NativeData final : public catalyst::LocalRelationData {
    using GCArgs = std::tuple<catalyst::QualifiedNative<NativeLocalRelationSnapshot>>;
    friend struct catalyst::NodeFactory<NativeData>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, std::shared_ptr<const NativeLocalRelationData> data) {
        return {catalyst::qualify_native(NativeLocalRelationSnapshot::acquire(std::move(data)))};
    }
public:
    NativeData(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LocalRelationData(access), fields_(std::move(args)) {}
    const std::shared_ptr<const NativeLocalRelationData> &native_data() const { return fields_.get<0>().get().get(); }
    uint64_t row_count() const override { return native_data()->row_count(); }
    const duckdb::vector<duckdb::LogicalType> &types() const override { return native_data()->types(); }
    bool equals(const catalyst::LocalRelationData &other) const override {
        const auto *native = dynamic_cast<const NativeData *>(&other);
        return native && native_data()->equals(*native->native_data());
    }
    execution::PlanningBorrow<const catalyst::LocalRelationData> slice(uint64_t offset, uint64_t count) const override {
        return catalyst_local_relation_data(native_data()->slice(offset, count));
    }
    NativeBatchIteratorPtr to_iterator() const override { return native_data()->to_iterator(); }
    void Trace(cppgc::Visitor *visitor) const override { LocalRelationData::Trace(visitor); fields_.Trace(visitor); }
private:
    catalyst::PlanningFields<catalyst::QualifiedNative<NativeLocalRelationSnapshot>> fields_;
};
}
execution::PlanningBorrow<const catalyst::LocalRelationData> catalyst_local_relation_data(
        std::shared_ptr<const NativeLocalRelationData> data) {
    auto access = execution::CurrentAccess::get();
    return catalyst::NodeFactory<NativeData>::make(access, std::move(data));
}
std::shared_ptr<const NativeLocalRelationData> native_local_relation_data(const catalyst::LocalRelationData &data) {
    const auto *native = dynamic_cast<const NativeData *>(&data);
    if (!native) throw std::invalid_argument("unported LocalRelation data provider");
    return native->native_data();
}
std::string local_relation_to_sql(const catalyst::LocalRelation &relation, const std::string &inline_table_name) {
    if (!relation.data() || !relation.data()->row_count()) throw std::invalid_argument("LocalRelation.toSQL requires nonempty data");
    const auto native = native_local_relation_data(*relation.data());
    std::string sql = "VALUES ";
    bool first = true;
    native->for_each_chunk([&](const duckdb::DataChunk &chunk) {
        for (duckdb::idx_t row = 0; row < chunk.size(); ++row) {
            if (!first) sql += ", ";
            first = false;
            sql += '(';
            for (duckdb::idx_t column = 0; column < chunk.ColumnCount(); ++column) {
                if (column) sql += ", ";
                const auto value = chunk.GetValue(column, row);
                const auto text = value.ToSQLString();
                sql += value.type().id() == duckdb::LogicalTypeId::SQLNULL ? text :
                    "CAST(" + text + " AS " + value.type().ToString() + ')';
            }
            sql += ')';
        }
    });
    sql += " AS " + inline_table_name + '(';
    const auto output = relation.output();
    for (size_t i = 0; i < output.size(); ++i) { if (i) sql += ','; sql += output[i]->name(); }
    return sql + ')';
}
} // namespace lemo
