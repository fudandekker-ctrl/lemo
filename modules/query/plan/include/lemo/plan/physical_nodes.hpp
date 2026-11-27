#pragma once

#include "lemo/plan/physical_types.hpp"
#include <functional>
#include <memory>
#include <string_view>

namespace lemo::physical {

enum class PhysicalNodeKind : uint32_t {
#define LEMO_PHYSICAL_NODE(id, name, spec, shape, low, high) name = id,
#include "physical_node_list.inc"
#undef LEMO_PHYSICAL_NODE
};
struct NodeDescriptor {
    PhysicalNodeKind kind;
    std::string_view name;
    size_t minimum_inputs, maximum_inputs;
};
const std::vector<NodeDescriptor> &physical_node_catalog();
const NodeDescriptor &node_descriptor(PhysicalNodeKind kind);

#define LEMO_PHYSICAL_NODE(id, name, spec, shape, low, high) class name##Node;
#include "physical_node_list.inc"
#undef LEMO_PHYSICAL_NODE

struct VisitContext { virtual ~VisitContext() = default; };
class PhysicalNodeVisitor {
public:
    virtual ~PhysicalNodeVisitor() = default;
#define LEMO_PHYSICAL_NODE(id, name, spec, shape, low, high) \
    virtual void visit(const name##Node &, VisitContext &) = 0;
#include "physical_node_list.inc"
#undef LEMO_PHYSICAL_NODE
};
// Deliberate rejection for every not-yet-connected operation. No successful fallback.
class UnavailablePhysicalNodeVisitor : public PhysicalNodeVisitor {
public:
#define LEMO_PHYSICAL_NODE(id, name, spec, shape, low, high) \
    void visit(const name##Node &, VisitContext &) override { \
        throw PhysicalCapabilityUnavailable(#name " visitor is not connected"); \
    }
#include "physical_node_list.inc"
#undef LEMO_PHYSICAL_NODE
};

struct NodeValidationContext {
    // Empty during local construction; mandatory during whole-graph validation.
    std::function<const PhysicalOutput &(OutputRef)> resolve_output;
    std::optional<SessionId> session;
};
class PhysicalNode;
using PhysicalNodePtr = std::unique_ptr<const PhysicalNode>;
class PhysicalNode {
public:
    virtual ~PhysicalNode() = default;
    PhysicalNode(const PhysicalNode &) = delete;
    PhysicalNode &operator=(const PhysicalNode &) = delete;
    NodeId id() const noexcept { return description_.id; }
    const InputPorts &inputs() const noexcept { return description_.inputs; }
    const PhysicalOutputs &outputs() const noexcept { return description_.outputs; }
    const NodeDescription &description() const noexcept { return description_; }
    virtual PhysicalNodeKind kind() const noexcept = 0;
    virtual InputRequirements required_inputs() const = 0;
    virtual PhysicalOutputProperties derive_output_properties(const ChildProperties &) const = 0;
    virtual void validate(const NodeValidationContext &) const = 0;
    virtual PhysicalNodePtr with_inputs(InputPorts) const = 0;
    virtual void accept(PhysicalNodeVisitor &, VisitContext &) const = 0;
protected:
    PhysicalNode(NodeDescription description, size_t minimum_inputs, size_t maximum_inputs);
    void validate_common(const NodeValidationContext &) const;
    void validate_replacement_inputs(const InputPorts &) const;
private:
    NodeDescription description_;
    size_t minimum_inputs_, maximum_inputs_;
};
class LeafPhysicalNode : public PhysicalNode {
protected:
    using PhysicalNode::PhysicalNode;
};
class UnaryPhysicalNode : public PhysicalNode {
protected:
    using PhysicalNode::PhysicalNode;
};
class BinaryPhysicalNode : public PhysicalNode {
protected:
    using PhysicalNode::PhysicalNode;
};
class VariableInputPhysicalNode : public PhysicalNode {
protected:
    using PhysicalNode::PhysicalNode;
};

// Pure contracts over owned values; no strategy selection or runtime access.
InputRequirements physical_input_requirements(const PhysicalNode &);
PhysicalOutputProperties derive_physical_output_properties(const PhysicalNode &, const ChildProperties &);
// Validate the actual input properties before deriving the prepared outputs.
PhysicalOutputProperties derive_prepared_output_properties(const PhysicalNode &, const ChildProperties &);
bool same_hash_contract(const HashContract &, const HashContract &);
// Frozen region computation equality, normalized through declared input bindings.
// Producer identities and source positions may change; semantic values may not.
// Also proves a HashJoin -> BroadcastJoin distribution-only implementation change.
bool same_region_computation(const PhysicalNode &frozen, const PhysicalNode &selected);
// Scope of optional single-key aggregate output partitioning reuse.
bool single_group_aggregate(const PhysicalNode &);
const PhysicalKey *aggregate_group_keys(const PhysicalNode &);
bool ordinary_group_aggregate(const PhysicalNode &);
bool ordinary_hash_window(const PhysicalNode &);
PhysicalKey aggregate_routing_keys(const AggregateSpec &);
PhysicalKey window_routing_keys(const WindowSpec &);
PhysicalKey distinct_routing_keys(const DistinctSpec &);
PhysicalKey distinct_routing_keys(const OrderedDistinctSpec &);
PhysicalKey set_routing_keys(const SetSpec &,uint32_t side);
bool distribution_satisfies(const OutputProperties &, const DistributionRequirement &);
bool ordering_satisfies(const OrderingGuarantee &, const SortKeys &);

namespace detail {
// Overloads are per typed Spec, not a variant or untyped parameter map.
#define LEMO_PHYSICAL_NODE(id, name, spec, shape, low, high) \
    void validate_parameters(const spec &, const NodeDescription &, PhysicalNodeKind);
#include "physical_node_list.inc"
#undef LEMO_PHYSICAL_NODE

template <class Derived, class Spec, class Shape, PhysicalNodeKind Kind, size_t Low, size_t High>
class TypedPhysicalNode : public Shape {
public:
    TypedPhysicalNode(NodeDescription description, Spec parameters)
        : Shape(std::move(description), Low, High), parameters_(std::move(parameters)) {
        validate_parameters(parameters_, this->description(), Kind);
    }
    const Spec &parameters() const noexcept { return parameters_; }
    PhysicalNodeKind kind() const noexcept final { return Kind; }
    InputRequirements required_inputs() const final {
        return physical_input_requirements(*this);
    }
    PhysicalOutputProperties derive_output_properties(const ChildProperties &children) const final {
        return derive_physical_output_properties(*this, children);
    }
    void validate(const NodeValidationContext &context) const final {
        this->validate_common(context);
        validate_parameters(parameters_, this->description(), Kind);
    }
    PhysicalNodePtr with_inputs(InputPorts inputs) const final {
        this->validate_replacement_inputs(inputs);
        auto replacement = this->description();
        replacement.inputs = std::move(inputs);
        return std::make_unique<Derived>(std::move(replacement), parameters_);
    }
    void accept(PhysicalNodeVisitor &visitor, VisitContext &context) const final {
        visitor.visit(static_cast<const Derived &>(*this), context);
    }
private:
    Spec parameters_;
};
} // namespace detail

// Boilerplate is generated from one catalogue; each final class still has its
// own concrete type and typed constructor/accessor. No NodePayload variant.
#define LEMO_PHYSICAL_NODE(id, name, spec, shape, low, high) \
    class name##Node final : public detail::TypedPhysicalNode< \
        name##Node, spec, shape, PhysicalNodeKind::name, low, high> { \
        using Base = detail::TypedPhysicalNode< \
            name##Node, spec, shape, PhysicalNodeKind::name, low, high>; \
    public: \
        name##Node(NodeDescription description, spec parameters) \
            : Base(std::move(description), std::move(parameters)) {} \
    };
#include "physical_node_list.inc"
#undef LEMO_PHYSICAL_NODE

bool broadcast_join_codec_supported(const NodeDescription &);
std::unique_ptr<BroadcastJoinNode> make_broadcast_join(
    NodeDescription, JoinSpec, uint32_t build_port);
std::unique_ptr<PartitionedNestedLoopJoinNode> make_partitioned_nested_loop_join(
    NodeDescription, JoinType, RegionRef, std::optional<uint32_t> build_port);

} // namespace lemo::physical
