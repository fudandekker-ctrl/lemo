// Spark 4.0.1 ScanBuilderHolder, fixed 29434ea; Apache 2.0.
#include "lemo/execution/datasources/v2/scan_builder_holder.hpp"
namespace lemo::execution::datasources::v2 {
namespace c = catalyst;
ScanBuilderHolder::GCArgs ScanBuilderHolder::prepare(PlanningOwnerAccess &access, Attributes output,
        PlanningBorrow<const c::DataSourceV2Relation> relation, PlanningBorrow<const c::ScanBuilder> builder) {
    if (!relation || !builder) throw std::invalid_argument("ScanBuilderHolder requires its relation and builder");
    StoredOutput stored;
    for (auto attribute : output) {
        if (!access.cast<const c::AttributeReference>(attribute)) throw std::invalid_argument("ScanBuilderHolder output requires AttributeReference");
        stored.push_back(access.member(attribute));
    }
    return {capture_origin(), c::LeafLike<c::LogicalPlan>::prepare_children(access, {}),
        std::move(stored), access.member(relation), access.member(builder)};
}
void ScanBuilderHolder::set_output(Attributes output) const {
    auto access = c::CurrentAccess::get();
    StoredOutput stored;
    for (auto attribute : output) {
        if (!access.cast<const c::AttributeReference>(attribute)) throw std::invalid_argument("ScanBuilderHolder output requires AttributeReference");
        stored.push_back(access.member(attribute));
    }
    output_ = std::move(stored);
}
std::string ScanBuilderHolder::code_arguments() const {
    std::string attributes = "[";
    for (const auto &attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->as_code(); }
    return attributes + "]," + relation()->as_code() + ",ScanBuilder(identity=" +
        std::to_string(c::CurrentAccess::get().identity_hash(builder())) + ')';
}
ScanBuilderHolder::JsonFields ScanBuilderHolder::json_fields() const {
    std::string attributes = "[";
    for (const auto &attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->to_json(); }
    return {{"output", attributes + ']'}, {"relation", relation()->to_json()},
        {"builder", "{\"identity\":" + std::to_string(c::CurrentAccess::get().identity_hash(builder())) + '}'}};
}
void ScanBuilderHolder::set_aggregate(c::connector::aggregate::Aggregation::Ptr aggregate,
        Attributes output, const c::AttributeMap<c::Expression::Ptr> &mapping) const {
    if (!aggregate) throw std::invalid_argument("missing pushed aggregation");
    auto access = c::CurrentAccess::get();
    StoredOutput stored;
    for (auto attribute : output) {
        if (!access.cast<const c::AttributeReference>(attribute)) throw std::invalid_argument("ScanBuilderHolder output requires AttributeReference");
        stored.push_back(access.member(attribute));
    }
    auto stored_map = c::FieldCodec<c::AttributeMap<c::Expression::Ptr>>::store(access, mapping);
    auto stored_aggregate = access.member(aggregate);
    output_ = std::move(stored);
    aggregate_map_ = std::move(stored_map);
    aggregate_ = stored_aggregate;
}
void ScanBuilderHolder::set_predicates(const c::SupportsPushDownV2Filters::Predicates &predicates) const {
    auto access = c::CurrentAccess::get();
    StoredPredicates stored;
    for (auto predicate : predicates) {
        if (!predicate) throw std::invalid_argument("null pushed predicate");
        stored.push_back(access.member(predicate));
    }
    predicates_ = std::move(stored);
}
void ScanBuilderHolder::set_ordering(const c::SupportsPushDownTopN::Ordering &ordering) const {
    auto access = c::CurrentAccess::get();
    StoredOrdering stored;
    for (auto order : ordering) {
        if (!order) throw std::invalid_argument("null pushed ordering");
        stored.push_back(access.member(order));
    }
    ordering_ = std::move(stored);
}
PushedDownOperators::Ptr ScanBuilderHolder::pushed_down_operators() const {
    auto access = c::CurrentAccess::get();
    const auto sample = sample_ ? std::optional<TableSampleInfo>(sample_->get()) : std::nullopt;
    return c::NodeFactory<PushedDownOperators>::make(access, pushed_aggregate(), sample, limit_, offset_,
        c::FieldRead<StoredOrdering>::read(access, ordering_), c::FieldRead<StoredPredicates>::read(access, predicates_));
}
ScanBuilderHolder::Ptr ScanBuilderHolder::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("ScanBuilderHolder is a leaf");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<ScanBuilderHolder>::make(access, output(), relation(), builder());
}
ScanBuilderHolder::Ptr ScanBuilderHolder::copy_with_expressions(Expressions expressions) const {
    auto access = c::CurrentAccess::get();
    Attributes attributes;
    for (const auto &expression : expressions) {
        const auto attribute = access.cast<const c::Attribute>(expression);
        if (!attribute) throw std::invalid_argument("ScanBuilderHolder output must be attributes");
        attributes.push_back(attribute);
    }
    return c::NodeFactory<ScanBuilderHolder>::make(access, std::move(attributes), relation(), builder());
}
bool ScanBuilderHolder::same_parameters(const c::LogicalPlan &other) const {
    const auto &holder = static_cast<const ScanBuilderHolder &>(other);
    auto access = c::CurrentAccess::get();
    if (!access.same_identity(builder(), holder.builder()) || !relation()->fast_equals(*holder.relation())) return false;
    const auto left = output(), right = holder.output();
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
size_t ScanBuilderHolder::parameter_hash() const {
    size_t hash = c::CurrentAccess::get().identity_hash(builder()) ^ relation()->hash_code();
    for (const auto &attribute : output()) hash = hash * 31U + attribute->hash_code();
    return hash;
}
void ScanBuilderHolder::Trace(cppgc::Visitor *visitor) const {
    LeafNode::Trace(visitor);
    visitor->Trace(relation_); visitor->Trace(builder_); visitor->Trace(aggregate_);
    for (const auto &attribute : output_) visitor->Trace(attribute);
    for (const auto &order : ordering_) visitor->Trace(order);
    for (const auto &predicate : predicates_) visitor->Trace(predicate);
    aggregate_map_.Trace(visitor);
}
} // namespace lemo::execution::datasources::v2
