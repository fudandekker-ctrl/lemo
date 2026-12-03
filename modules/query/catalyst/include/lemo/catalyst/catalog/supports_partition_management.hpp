// Apache Spark 4.0.1 SupportsPartitionManagement.java / SupportsAtomicPartitionManagement.java.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/catalog/table.hpp"
#include "lemo/catalyst/plans/plan_schema.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"

namespace lemo::catalyst {
// Table self-type, following TableCatalog/TruncatableTable: the concrete table
// keeps one planning-heap identity. A partition identity is one immutable native
// record, as in ResolvedPartitionSpec; no InternalRow implementation or codec.
class SupportsPartitionManagement : public cppgc::GarbageCollectedMixin {
public:
    using Ident = PlanningBorrow<const LocalRelationData>;
    using Idents = std::vector<Ident>;
    using Properties = std::map<std::string, std::string>;
    void Trace(cppgc::Visitor *) const override {}
    virtual PlanSchema partition_schema() const = 0;
    virtual void create_partition(Ident, const Properties &) const = 0;
    virtual bool drop_partition(Ident) const = 0;
    virtual bool purge_partition(Ident) const {
        throw std::logic_error("partition purge is not supported");
    }
    virtual void replace_partition_metadata(Ident, const Properties &) const = 0;
    virtual Properties load_partition_metadata(Ident) const = 0;
    virtual Idents list_partition_identifiers(const std::vector<std::string> &, Ident) const = 0;
    static void validate_partition_ident(Ident ident, const PlanSchema &schema) {
        if (!ident || ident->row_count() != 1 || ident->types().size() != schema.fields.size())
            throw std::invalid_argument("partition identifier width differs from partition schema");
        for (size_t i = 0; i < schema.fields.size(); ++i)
            if (!ident->types()[i].EqualsIncludingCollation(schema.fields[i].data_type))
                throw std::invalid_argument("partition identifier native type differs from partition schema");
    }
    virtual bool partition_exists(Ident ident) const {
        const auto schema = partition_schema();
        validate_partition_ident(ident, schema);
        std::vector<std::string> names;
        for (const auto &field : schema.fields) names.push_back(field.name);
        return !list_partition_identifiers(names, ident).empty();
    }
    virtual bool rename_partition(Ident, Ident) const {
        throw std::logic_error("partition rename is not supported");
    }
    virtual bool truncate_partition(Ident) const {
        throw std::logic_error("partition truncate is not supported");
    }
};
class SupportsAtomicPartitionManagement : public SupportsPartitionManagement {
public:
    void create_partition(Ident ident, const Properties &properties) const override {
        create_partitions({ident}, {properties});
    }
    bool drop_partition(Ident ident) const override { return drop_partitions({ident}); }
    // Providers must apply the entire batch atomically or leave it unchanged.
    virtual void create_partitions(const Idents &, const std::vector<Properties> &) const = 0;
    virtual bool drop_partitions(const Idents &) const = 0;
    virtual bool purge_partitions(const Idents &) const {
        throw std::logic_error("atomic partition purge is not supported");
    }
    virtual bool truncate_partitions(const Idents &) const {
        throw std::logic_error("atomic partition truncate is not supported");
    }
};
} // namespace lemo::catalyst
