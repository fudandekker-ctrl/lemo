// Apache Spark 4.0.1 WriteToDataSourceV2Exec.scala:47–57, Apache-2.0.
// Fixed commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "lemo/catalyst/connector/write/batch_write.hpp"
#include "lemo/catalyst/connector/metric/custom_metric.hpp"
namespace lemo::execution::datasources::v2 {
class WriteToDataSourceV2 final : public catalyst::UnaryNode {
    using Relation = PlanningBorrow<const catalyst::DataSourceV2Relation>;
    using Writer = catalyst::connector::BatchWrite::Ptr;
    using Metric = PlanningBorrow<const catalyst::connector::CustomMetric>;
    using Metrics = std::vector<Metric>;
    using StoredMetrics = std::vector<cppgc::Member<const catalyst::connector::CustomMetric>>;
    struct GCArgs {
        PreparedOrigin origin;
        catalyst::UnaryLike<catalyst::LogicalPlan>::PreparedChildren children;
        std::tuple<cppgc::Member<const catalyst::DataSourceV2Relation>, cppgc::Member<const catalyst::connector::BatchWrite>, StoredMetrics> fields;
    };
    friend struct catalyst::NodeFactory<WriteToDataSourceV2>;
    static GCArgs prepare(PlanningOwnerAccess &access, Relation relation, Writer writer, Ptr query, Metrics metrics) {
        auto origin = capture_origin();
        auto children = catalyst::UnaryLike<catalyst::LogicalPlan>::prepare_children(access, {std::move(query)});
        if (!writer) throw std::invalid_argument("WriteToDataSourceV2 requires actual BatchWrite");
        StoredMetrics stored;
        for (auto metric : metrics) {
            if (!metric) throw std::invalid_argument("null WriteToDataSourceV2 metric");
            stored.push_back(access.member(metric));
        }
        return {std::move(origin), std::move(children), {access.member(relation), access.member(writer), std::move(stored)}};
    }
public:
    WriteToDataSourceV2(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Relation relation() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    Writer batch_write() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    Ptr query() const { return child(); }
    Metrics custom_metrics() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredMetrics>::read(access, fields_.get<2>()); }
    Attributes output() const override { return {}; }
    Ptr clone() const override {
        return catalyst::CurrentOrigin::with_origin(origin(), [&]() -> Ptr {
            auto access = catalyst::CurrentAccess::get();
            const auto held = relation() && relation()->fast_equals(*query()) ?
                access.cast<const catalyst::DataSourceV2Relation>(relation()->clone()) : relation();
            const auto result = catalyst::NodeFactory<WriteToDataSourceV2>::make(access, held, batch_write(), query()->clone(), custom_metrics());
            result->copy_tags_from(*this);
            return result;
        });
    }
    std::string node_name() const override { return "WriteToDataSourceV2"; }
    std::string arg_string(int32_t) const override { return provider_json(); }
    std::string code_arguments() const override {
        return (relation() ? relation()->as_code() : "None") + ',' + provider_json() + ',' + query()->as_code() + ',' + metrics_json();
    }
    JsonFields json_fields() const override {
        return {{"relation", relation() ? relation()->to_json() : "null"}, {"batchWrite", provider_json()},
            {"query", query()->to_json()}, {"customMetrics", metrics_json()}};
    }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("WriteToDataSourceV2 requires one query child");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<WriteToDataSourceV2>::make(access, relation(), batch_write(), children.front(), custom_metrics());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("WriteToDataSourceV2 has no expression fields");
        return copy_with_children({query()});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const WriteToDataSourceV2 &>(plan);
        if (bool(relation()) != bool(other.relation()) || (relation() && !relation()->fast_equals(*other.relation())) || batch_write() != other.batch_write()) return false;
        return custom_metrics() == other.custom_metrics();
    }
    size_t parameter_hash() const override {
        auto access = catalyst::CurrentAccess::get();
        size_t hash = relation() ? relation()->hash_code() : 0;
        hash = hash * 31U + access.identity_hash(batch_write());
        for (auto metric : custom_metrics()) hash = hash * 31U + access.identity_hash(metric);
        return hash;
    }
private:
    std::string provider_json() const { return "{\"identity\":" + std::to_string(catalyst::CurrentAccess::get().identity_hash(batch_write())) + '}'; }
    std::string metrics_json() const {
        auto access = catalyst::CurrentAccess::get();
        std::string text = "[";
        for (auto metric : custom_metrics()) { if (text.size() > 1) text += ','; text += "{\"identity\":" + std::to_string(access.identity_hash(metric)) + '}'; }
        return text + ']';
    }
    catalyst::PlanningFields<cppgc::Member<const catalyst::DataSourceV2Relation>, cppgc::Member<const catalyst::connector::BatchWrite>, StoredMetrics> fields_;
};
} // namespace lemo::execution::datasources::v2
