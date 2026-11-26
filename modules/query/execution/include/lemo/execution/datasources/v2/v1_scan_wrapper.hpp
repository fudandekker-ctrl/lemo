// Spark 4.0.1 V1Scan.java / V1ScanWrapper in V2ScanRelationPushDown.scala.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/execution/datasources/base_relation.hpp"
#include "lemo/execution/datasources/v2/pushed_down_operators.hpp"
#include "lemo/catalyst/connector/read/scan.hpp"
#include "lemo/rdd/rdd_base.hpp"
namespace lemo::execution::datasources::v2 {
// Source BaseRelation & TableScan intersection. The native provider returns an
// existing RDD graph; no JVM Row iterator or generic value codec is imported.
class V1TableScanRelation : public sql::sources::BaseRelation {
public:
    using Ptr = PlanningBorrow<const V1TableScanRelation>;
    virtual rdd::RDDNode::Ptr build_scan() const = 0;
protected:
    explicit V1TableScanRelation(PlanningOwnerAccess &access) noexcept : BaseRelation(access) {}
};
class V1Scan : public catalyst::Scan {
public:
    using Ptr = PlanningBorrow<const V1Scan>;
    virtual V1TableScanRelation::Ptr to_v1_table_scan(QueryExecutionSession::Ptr) const = 0;
protected:
    explicit V1Scan(PlanningOwnerAccess &access) noexcept : Scan(access) {}
};
class V1ScanWrapper final : public catalyst::Scan {
    using Filters = std::vector<sql::sources::Filter::Ptr>;
    using StoredFilters = std::vector<cppgc::Member<const sql::sources::Filter>>;
    struct GCArgs {
        cppgc::Member<const V1Scan> scan;
        StoredFilters filters;
        cppgc::Member<const PushedDownOperators> operators;
    };
    friend struct catalyst::NodeFactory<V1ScanWrapper>;
    static GCArgs prepare(PlanningOwnerAccess &access, V1Scan::Ptr scan, Filters filters, PushedDownOperators::Ptr operators) {
        if (!scan || !operators) throw std::invalid_argument("V1ScanWrapper requires its scan and operators");
        StoredFilters stored;
        for (auto filter : filters) {
            if (!filter) throw std::invalid_argument("null handled V1 filter");
            stored.push_back(access.member(filter));
        }
        return {access.member(scan), std::move(stored), access.member(operators)};
    }
public:
    V1ScanWrapper(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Scan(access), scan_(args.scan), filters_(std::move(args.filters)), operators_(args.operators) {}
    V1Scan::Ptr v1_scan() const { return catalyst::CurrentAccess::get().local(scan_); }
    Filters handled_filters() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredFilters>::read(access, filters_); }
    PushedDownOperators::Ptr pushed_down_operators() const { return catalyst::CurrentAccess::get().local(operators_); }
    catalyst::PlanSchema read_schema() const override { return v1_scan()->read_schema(); }
    void Trace(cppgc::Visitor *visitor) const override {
        Scan::Trace(visitor); visitor->Trace(scan_); visitor->Trace(operators_);
        for (const auto &filter : filters_) visitor->Trace(filter);
    }
private:
    cppgc::Member<const V1Scan> scan_;
    const StoredFilters filters_;
    cppgc::Member<const PushedDownOperators> operators_;
};
} // namespace lemo::execution::datasources::v2
