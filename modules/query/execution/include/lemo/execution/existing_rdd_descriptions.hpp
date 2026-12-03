// Spark 4.0.1 ExistingRDD.scala:37–66/100–275; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/catalyst/plans/logical/map_partitions_description.hpp"
#include "lemo/catalyst/plans/logical/stream_source_aware_logical_plan.hpp"
#include "lemo/catalyst/analysis/multi_instance_relation.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
namespace lemo::execution {
namespace c = catalyst;
// Pure managed source references. They neither wrap/export a new native RDD,
// allocate an ID nor own partitions, dependencies, execution or recovery state.
class ExternalObjectRDDDescription : public PlanningHeapObject {
protected:
    explicit ExternalObjectRDDDescription(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual std::optional<std::string> name() const { return {}; }
};
class InternalRowRDDDescription : public PlanningHeapObject {
protected: explicit InternalRowRDDDescription(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual std::optional<std::string> name() const { return {}; }
    virtual bool same_rdd(const InternalRowRDDDescription &other) const { return this == &other; }
    virtual size_t rdd_hash() const { return std::hash<const void *>{}(this); }
};
class LogicalRDDDatasetDescription : public PlanningHeapObject {
protected: explicit LogicalRDDDatasetDescription(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual c::LogicalPlan::Ptr logical_plan() const = 0;
    virtual c::LogicalPlan::Ptr optimized_plan() const = 0;
    virtual SparkPlan::Ptr executed_plan() const = 0;
    virtual QueryExecutionSession::Ptr session() const = 0;
};
namespace existing_rdd_description {
using Assoc = std::vector<std::pair<c::AttributePtr, c::AttributePtr>>;
inline c::AttributePtr mapped(const Assoc &map, c::AttributePtr attribute) {
    for (const auto &entry : map) if (entry.first->fast_equals(*attribute)) return entry.second;
    return attribute;
}
inline void put(Assoc &map, c::AttributePtr from, c::AttributePtr to) {
    for (auto &entry : map) if (entry.first->fast_equals(*from)) { entry.second = to; return; }
    map.emplace_back(from, to);
}
inline c::Expression::Ptr rewrite(const c::Expression::Ptr &expression, const Assoc &map) {
    auto access = c::CurrentAccess::get();
    return expression->transform([&](const c::Expression::Ptr &node) -> std::optional<c::Expression::Ptr> {
        if (const auto attribute = access.cast<const c::Attribute>(node)) return mapped(map, attribute);
        return {};
    });
}
template<class T> std::string identity(PlanningBorrow<const T> ref) { return ref ? "{\"identity\":" + std::to_string(c::CurrentAccess::get().identity_hash(ref)) + '}' : "null"; }
template<class T> std::string list(const std::vector<T> &values, bool json) { std::string text = "["; for (auto value : values) { if (text.size() > 1) text += ','; text += json ? value->to_json() : value->as_code(); } return text + ']'; }
}
class ExternalRDD final : public c::ObjectProducingNode<c::LeafNode>, public c::MultiInstanceRelation {
    using Base = c::ObjectProducingNode<c::LeafNode>;
    using Source = PlanningBorrow<const ExternalObjectRDDDescription>;
    using Fields = c::PlanningFields<cppgc::Member<const c::Attribute>, cppgc::Member<const ExternalObjectRDDDescription>, cppgc::Member<const QueryExecutionSession>>;
    struct GCArgs { PreparedOrigin origin; c::LeafLike<c::LogicalPlan>::PreparedChildren children; Fields fields; };
    friend struct c::NodeFactory<ExternalRDD>;
    static GCArgs prepare(PlanningOwnerAccess &access, c::AttributePtr output, Source rdd, QueryExecutionSession::Ptr session) {
        if (!output || !rdd || !session) throw std::invalid_argument("missing ExternalRDD metadata dependency");
        return {capture_origin(), c::LeafLike<c::LogicalPlan>::prepare_children(access, {}), Fields({access.member(output), access.member(rdd), access.member(session)})};
    }
public:
    ExternalRDD(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    c::AttributePtr output_obj_attr() const override { return c::CurrentAccess::get().local(fields_.get<0>()); }
    Source rdd() const { return c::CurrentAccess::get().local(fields_.get<1>()); }
    QueryExecutionSession::Ptr session() const { return c::CurrentAccess::get().local(fields_.get<2>()); }
    Ptr new_instance() const override { auto access = c::CurrentAccess::get(); return c::NodeFactory<ExternalRDD>::make(access, access.cast<const c::Attribute>(output_obj_attr()->new_instance()), rdd(), session()); }
    static Ptr apply(PlanningOwnerAccess &access, Source rdd, QueryExecutionSession::Ptr session, PlanningBorrow<const c::ObjectEncoderPlan> encoder) {
        const auto external = c::NodeFactory<ExternalRDD>::make(access, c::object_plan_description::generate_object_attribute(access, encoder), rdd, session);
        return c::object_plan_description::serialize(access, external, encoder);
    }
    c::Statistics compute_stats(const c::StatisticsOptions &) const override { const auto conf = session()->sql_conf(); if (!conf) throw std::invalid_argument("ExternalRDD session has no SQLConf"); return c::Statistics(conf->default_size_in_bytes()); }
    std::string node_name() const override { return "ExternalRDD"; }
    std::string arg_string(int32_t limit) const override { return output_obj_attr()->simple_string(limit); }
    std::string code_arguments() const override { return output_obj_attr()->as_code() + ',' + existing_rdd_description::identity(rdd()); }
    JsonFields json_fields() const override { return {{"outputObjAttr", output_obj_attr()->to_json()}, {"rdd", existing_rdd_description::identity(rdd())}}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); c::MultiInstanceRelation::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {output_obj_attr()}; }
    Ptr copy_with_children(Children children) const override { if (!children.empty()) throw std::invalid_argument("ExternalRDD is a leaf"); auto access = c::CurrentAccess::get(); return c::NodeFactory<ExternalRDD>::make(access, output_obj_attr(), rdd(), session()); }
    Ptr copy_with_expressions(Expressions expressions) const override {
        auto access = c::CurrentAccess::get(); if (expressions.size() != 1 || !access.cast<const c::Attribute>(expressions[0])) throw std::invalid_argument("ExternalRDD requires one output Attribute");
        return c::NodeFactory<ExternalRDD>::make(access, access.cast<const c::Attribute>(expressions[0]), rdd(), session());
    }
    bool same_parameters(const c::LogicalPlan &plan) const override { const auto &other = static_cast<const ExternalRDD &>(plan); return rdd() == other.rdd() && output_obj_attr()->fast_equals(*other.output_obj_attr()); }
    size_t parameter_hash() const override { return c::CurrentAccess::get().identity_hash(rdd()) ^ output_obj_attr()->hash_code(); }
private: Fields fields_;
};
class LogicalRDD final : public c::LeafNode, public c::MultiInstanceRelation, public c::StreamSourceAwareLogicalPlan {
    using Source = PlanningBorrow<const InternalRowRDDDescription>;
    using Stream = PlanningBorrow<const c::SparkDataStream>;
    using StoredOutput = std::vector<cppgc::Member<const c::Attribute>>;
    using StoredOrder = std::vector<cppgc::Member<const c::SortOrder>>;
    using Fields = c::PlanningFields<StoredOutput, cppgc::Member<const InternalRowRDDDescription>, cppgc::Member<const c::Partitioning>, StoredOrder,
        bool, cppgc::Member<const c::SparkDataStream>, cppgc::Member<const QueryExecutionSession>, std::optional<c::StatisticsStored>, std::optional<c::ExpressionSetStored>, std::optional<c::ExpressionSetStored>>;
    struct GCArgs { PreparedOrigin origin; c::LeafLike<c::LogicalPlan>::PreparedChildren children; Fields fields; };
    friend struct c::NodeFactory<LogicalRDD>;
    static GCArgs prepare(PlanningOwnerAccess &access, Attributes output, Source rdd, c::PartitioningPtr partitioning, c::SortOrder::Ordering order,
            bool streaming, Stream stream, QueryExecutionSession::Ptr session, std::optional<c::Statistics> stats = {}, std::optional<c::ExpressionSet> constraints = {}) {
        if (!rdd || !session) throw std::invalid_argument("missing LogicalRDD metadata dependency");
        if (!partitioning) partitioning = c::NodeFactory<c::UnknownPartitioning>::make(access, 0);
        StoredOutput attrs; for (auto attr : output) { if (!attr) throw std::invalid_argument("null LogicalRDD output"); attrs.push_back(access.member(attr)); }
        StoredOrder ordering; for (auto value : order) { if (!value) throw std::invalid_argument("null LogicalRDD ordering"); ordering.push_back(access.member(value)); }
        std::optional<c::StatisticsStored> stored_stats; if (stats) stored_stats.emplace(c::FieldCodec<c::Statistics>::store(access, std::move(*stats)));
        std::optional<c::ExpressionSetStored> stored_constraints; if (constraints) stored_constraints.emplace(c::FieldCodec<c::ExpressionSet>::store(access, std::move(*constraints)));
        return {capture_origin(), c::LeafLike<c::LogicalPlan>::prepare_children(access, {}), Fields({std::move(attrs), access.member(rdd), access.member(partitioning), std::move(ordering), streaming,
            access.member(stream), access.member(session), std::move(stored_stats), std::move(stored_constraints), std::nullopt})};
    }
public:
    LogicalRDD(PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::LeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Attributes output() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredOutput>::read(access, fields_.get<0>()); }
    Source rdd() const { return c::CurrentAccess::get().local(fields_.get<1>()); }
    c::PartitioningPtr output_partitioning() const { return c::CurrentAccess::get().local(fields_.get<2>()); }
    c::SortOrder::Ordering output_ordering() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredOrder>::read(access, fields_.get<3>()); }
    bool is_streaming() const override { return fields_.get<4>(); }
    Stream get_stream() const override { return c::CurrentAccess::get().local(fields_.get<5>()); }
    QueryExecutionSession::Ptr session() const { return c::CurrentAccess::get().local(fields_.get<6>()); }
    std::optional<c::Statistics> origin_stats() const { auto access = c::CurrentAccess::get(); return fields_.get<7>() ? std::optional<c::Statistics>(c::FieldRead<c::StatisticsStored>::read(access, *fields_.get<7>())) : std::nullopt; }
    std::optional<c::ExpressionSet> origin_constraints() const { auto access = c::CurrentAccess::get(); return fields_.get<8>() ? std::optional<c::ExpressionSet>(c::FieldRead<c::ExpressionSetStored>::read(access, *fields_.get<8>())) : std::nullopt; }
    Ptr with_stream(Stream stream) const override { auto access = c::CurrentAccess::get(); return c::NodeFactory<LogicalRDD>::make(access, output(), rdd(), output_partitioning(), output_ordering(), is_streaming(), stream, session(), origin_stats(), origin_constraints()); }
    c::Statistics compute_stats(const c::StatisticsOptions &) const override {
        if (const auto stats = origin_stats()) return *stats;
        const auto conf = session()->sql_conf(); if (!conf) throw std::invalid_argument("LogicalRDD session has no SQLConf"); return c::Statistics(conf->default_size_in_bytes());
    }
    c::ExpressionSet constraints(const c::ConstraintOptions &) const override {
        auto access = c::CurrentAccess::get(); auto &slot = fields_.get<9>();
        if (!slot) { const auto value = origin_constraints().value_or(c::ExpressionSet{}).filter([](const c::Expression::Ptr &e) { return !c::SubqueryExpression<c::LogicalPlan>::has_subquery(*e); }); slot.emplace(c::FieldCodec<c::ExpressionSet>::store(access, value)); }
        return c::FieldRead<c::ExpressionSetStored>::read(access, *slot);
    }
    static std::optional<existing_rdd_description::Assoc> build_output_assoc_for_rewrite(const Attributes &source, const Attributes &destination) {
        existing_rdd_description::Assoc result;
        for (size_t i = 0; i < std::min(source.size(), destination.size()); ++i) {
            const auto &a = source[i], &b = destination[i];
            if (a->name() == b->name() && c::AnnotatedType(a->data_type(), a->type_annotations()) == c::AnnotatedType(b->data_type(), b->type_annotations())) existing_rdd_description::put(result, a, b);
        }
        return result.size() == source.size() ? std::optional<existing_rdd_description::Assoc>(std::move(result)) : std::nullopt;
    }
    static c::Statistics rewrite_statistics(const c::Statistics &stats, const existing_rdd_description::Assoc &rewrite) {
        c::AttributeMap<c::ColumnStat>::Entries result;
        for (const auto &entry : stats.attribute_stats.iterator()) result.emplace_back(existing_rdd_description::mapped(rewrite, entry.first), entry.second);
        return c::Statistics(stats.size_in_bytes, stats.row_count, c::AttributeMap<c::ColumnStat>(std::move(result)), stats.is_runtime);
    }
    static c::ExpressionSet rewrite_constraints(const c::ExpressionSet &constraints, const existing_rdd_description::Assoc &rewrite) {
        return constraints.map([&](const c::Expression::Ptr &expression) { return existing_rdd_description::rewrite(expression, rewrite); });
    }
    static std::pair<std::optional<c::Statistics>, std::optional<c::ExpressionSet>> rewrite_stats_and_constraints(c::LogicalPlan::Ptr logical, c::LogicalPlan::Ptr optimized,
            const c::StatisticsOptions &stats_options = {}, const c::ConstraintOptions &constraint_options = {}) {
        if (!logical || !optimized) throw std::invalid_argument("missing LogicalRDD origin plan");
        const auto rewrite = build_output_assoc_for_rewrite(optimized->output(), logical->output());
        if (!rewrite) return {};
        return {rewrite_statistics(optimized->stats(stats_options), *rewrite), rewrite_constraints(optimized->constraints(constraint_options), *rewrite)};
    }
    static Ptr from_dataset(PlanningOwnerAccess &access, Source rdd, PlanningBorrow<const LogicalRDDDatasetDescription> dataset, bool streaming = false,
            const c::StatisticsOptions &stats_options = {}, const c::ConstraintOptions &constraint_options = {}) {
        if (!dataset) throw std::invalid_argument("missing LogicalRDD dataset metadata");
        const auto logical = dataset->logical_plan(), optimized = dataset->optimized_plan(); const auto executed = dataset->executed_plan();
        if (!logical || !optimized || !executed) throw std::invalid_argument("missing LogicalRDD dataset plan");
        auto partitioning = executed->output_partitioning();
        auto current = c::CurrentAccess::get();
        while (const auto collection = current.cast<const c::PartitioningCollection>(partitioning)) {
            const auto values = collection->partitionings(); if (values.empty()) throw std::invalid_argument("empty LogicalRDD PartitioningCollection"); partitioning = values.front();
        }
        const auto facts = rewrite_stats_and_constraints(logical, optimized, stats_options, constraint_options);
        return c::NodeFactory<LogicalRDD>::make(access, logical->output(), rdd, partitioning, executed->output_ordering(), streaming, Stream{}, dataset->session(), facts.first, facts.second);
    }
    Ptr new_instance() const override {
        auto access = c::CurrentAccess::get(); existing_rdd_description::Assoc rewrite;
        const auto old = output(); for (auto attr : old) existing_rdd_description::put(rewrite, attr, access.cast<const c::Attribute>(attr->new_instance()));
        Attributes attrs; for (auto attr : old) attrs.push_back(existing_rdd_description::mapped(rewrite, attr));
        auto partitioning = output_partitioning();
        if (const auto expression = access.cast<const c::Expression>(partitioning)) partitioning = access.cast<const c::Partitioning>(existing_rdd_description::rewrite(expression, rewrite));
        auto ordering = output_ordering(); for (auto &order : ordering) order = access.cast<const c::SortOrder>(existing_rdd_description::rewrite(order, rewrite));
        auto stats = origin_stats(); if (stats) stats = rewrite_statistics(*stats, rewrite);
        auto constraints = origin_constraints(); if (constraints) constraints = rewrite_constraints(*constraints, rewrite);
        return c::NodeFactory<LogicalRDD>::make(access, std::move(attrs), rdd(), partitioning, std::move(ordering), is_streaming(), get_stream(), session(), std::move(stats), std::move(constraints));
    }
    std::string node_name() const override { return "LogicalRDD"; }
    std::string arg_string(int32_t limit) const override { std::string text; const auto values = output(); for (size_t i = 0; i < values.size() && i < c::diagnostic_field_count(limit); ++i) { if (i) text += ','; text += values[i]->simple_string(limit); } return text + ',' + (is_streaming() ? "true" : "false"); }
    std::string code_arguments() const override { return existing_rdd_description::list(output(), false) + ',' + existing_rdd_description::identity(rdd()) + ',' + partitioning_text(false) + ',' + existing_rdd_description::list(output_ordering(), false) + ',' + (is_streaming() ? "true" : "false") + ',' + existing_rdd_description::identity(get_stream()); }
    JsonFields json_fields() const override { return {{"output", existing_rdd_description::list(output(), true)}, {"rdd", existing_rdd_description::identity(rdd())}, {"outputPartitioning", partitioning_text(true)}, {"outputOrdering", existing_rdd_description::list(output_ordering(), true)}, {"isStreaming", is_streaming() ? "true" : "false"}, {"stream", existing_rdd_description::identity(get_stream())}}; }
    void Trace(cppgc::Visitor *visitor) const override { c::LeafNode::Trace(visitor); c::MultiInstanceRelation::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); Expressions result(attrs.begin(), attrs.end()); if (const auto expr = c::CurrentAccess::get().cast<const c::Expression>(output_partitioning())) result.push_back(expr); const auto order = output_ordering(); result.insert(result.end(), order.begin(), order.end()); return result; }
    Ptr copy_with_children(Children children) const override { if (!children.empty()) throw std::invalid_argument("LogicalRDD is a leaf"); auto access = c::CurrentAccess::get(); return c::NodeFactory<LogicalRDD>::make(access, output(), rdd(), output_partitioning(), output_ordering(), is_streaming(), get_stream(), session(), origin_stats(), origin_constraints()); }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("LogicalRDD expression arity");
        auto access = c::CurrentAccess::get(); size_t pos = 0; Attributes attrs;
        for (size_t i = 0, count = output().size(); i < count; ++i) { const auto attr = access.cast<const c::Attribute>(expressions[pos++]); if (!attr) throw std::invalid_argument("LogicalRDD output requires Attribute"); attrs.push_back(attr); }
        auto partitioning = output_partitioning(); if (access.cast<const c::Expression>(partitioning)) { partitioning = access.cast<const c::Partitioning>(expressions[pos++]); if (!partitioning) throw std::invalid_argument("LogicalRDD partitioning expression must remain Partitioning"); }
        c::SortOrder::Ordering ordering; for (; pos < expressions.size(); ++pos) { const auto order = access.cast<const c::SortOrder>(expressions[pos]); if (!order) throw std::invalid_argument("LogicalRDD ordering requires SortOrder"); ordering.push_back(order); }
        return c::NodeFactory<LogicalRDD>::make(access, std::move(attrs), rdd(), partitioning, std::move(ordering), is_streaming(), get_stream(), session(), origin_stats(), origin_constraints());
    }
    bool same_parameters(const c::LogicalPlan &plan) const override {
        const auto &other = static_cast<const LogicalRDD &>(plan);
        if (!rdd()->same_rdd(*other.rdd()) || !(*output_partitioning() == *other.output_partitioning()) || is_streaming() != other.is_streaming() || get_stream() != other.get_stream() || output().size() != other.output().size()) return false;
        const auto lhs = expression_arguments(), rhs = other.expression_arguments(); if (lhs.size() != rhs.size()) return false;
        for (size_t i = 0; i < lhs.size(); ++i) if (!lhs[i]->fast_equals(*rhs[i])) return false; return true;
    }
    size_t parameter_hash() const override {
        auto access = c::CurrentAccess::get(); size_t hash = rdd()->rdd_hash() ^ (get_stream() ? access.identity_hash(get_stream()) : 0) ^ static_cast<size_t>(is_streaming());
        // Non-expression Partitioning has value equality but no generic native
        // value hash; class hash is conservative and permits collisions.
        hash ^= typeid(*output_partitioning()).hash_code(); for (auto expression : expression_arguments()) hash = hash * 31U + expression->hash_code(); return hash;
    }
private:
    std::string partitioning_text(bool json) const { if (const auto expression = c::CurrentAccess::get().cast<const c::Expression>(output_partitioning())) return json ? expression->to_json() : expression->as_code(); return existing_rdd_description::identity(output_partitioning()); }
    mutable Fields fields_;
};
} // namespace lemo::execution
