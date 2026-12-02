// Apache Spark 4.0.1 object.scala:127–203/662–751, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/catalyst/plans/logical/object_group_descriptions.hpp"
namespace lemo::catalyst {
// Source Array fields retain reference equality and clone sharing, not vector equality.
class RByteArrayDescription final : public execution::PlanningHeapObject {
    struct GCArgs { std::tuple<std::vector<int8_t>> fields; }; friend struct NodeFactory<RByteArrayDescription>;
    static GCArgs prepare(PlanningOwnerAccess &, std::vector<int8_t> bytes) { return {{std::move(bytes)}}; }
public:
    RByteArrayDescription(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    std::vector<int8_t> bytes() const { return fields_.get<0>(); }
    void set(size_t index, int8_t value) const { fields_.get<0>().at(index) = value; }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private: mutable PlanningFields<std::vector<int8_t>> fields_;
};
class RBroadcastDescription : public execution::PlanningHeapObject {
protected: explicit RBroadcastDescription(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class RBroadcastArrayDescription final : public execution::PlanningHeapObject {
    using Stored = std::vector<cppgc::Member<const RBroadcastDescription>>;
    struct GCArgs { std::tuple<Stored> fields; }; friend struct NodeFactory<RBroadcastArrayDescription>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<PlanningBorrow<const RBroadcastDescription>> values) {
        Stored stored; for (auto value : values) stored.push_back(access.member(value)); return {{std::move(stored)}};
    }
public:
    RBroadcastArrayDescription(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    auto values() const { return member_view(fields_.get<0>()); }
    void set(size_t index, PlanningBorrow<const RBroadcastDescription> value) const { fields_.get<0>().at(index) = CurrentAccess::get().member(value); }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private: mutable PlanningFields<Stored> fields_;
};
class MapPartitionsInR final : public ObjectProducingNode<ObjectConsumer> {
    using Base = ObjectProducingNode<ObjectConsumer>;
    using Fields = PlanningFields<cppgc::Member<const RByteArrayDescription>, cppgc::Member<const RByteArrayDescription>, cppgc::Member<const RBroadcastArrayDescription>, QualifiedNative<PlanSchema>, QualifiedNative<PlanSchema>, cppgc::Member<const Attribute>>;
    struct GCArgs { PreparedOrigin origin; ObjectConsumer::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<MapPartitionsInR>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const RByteArrayDescription> func, PlanningBorrow<const RByteArrayDescription> package_names, PlanningBorrow<const RBroadcastArrayDescription> broadcast_vars, PlanSchema input_schema, PlanSchema output_schema, AttributePtr output_obj_attr, Ptr child) {
        if (!func) throw std::invalid_argument("missing MapPartitionsInR func");
        if (!package_names) throw std::invalid_argument("missing MapPartitionsInR package_names");
        if (!broadcast_vars) throw std::invalid_argument("missing MapPartitionsInR broadcast_vars");
        if (!output_obj_attr) throw std::invalid_argument("missing MapPartitionsInR output_obj_attr");
        return {capture_origin(), ObjectConsumer::prepare_children(access, {std::move(child)}), Fields({access.member(func), access.member(package_names), access.member(broadcast_vars), qualify_native(std::move(input_schema)), qualify_native(std::move(output_schema)), access.member(output_obj_attr)})};
    }
public:
    static Ptr apply(PlanningOwnerAccess &, PlanningBorrow<const RByteArrayDescription>, PlanningBorrow<const RByteArrayDescription>,
        PlanningBorrow<const RBroadcastArrayDescription>, PlanSchema, PlanningBorrow<const ObjectEncoderPlan>, PlanningBorrow<const ObjectEncoderPlan>, Ptr);
    MapPartitionsInR(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const RByteArrayDescription> func() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningBorrow<const RByteArrayDescription> package_names() const { auto access = CurrentAccess::get(); return access.local(fields_.get<1>()); }
    PlanningBorrow<const RBroadcastArrayDescription> broadcast_vars() const { auto access = CurrentAccess::get(); return access.local(fields_.get<2>()); }
    const PlanSchema & input_schema() const { auto access = CurrentAccess::get(); return fields_.get<3>().get(); }
    const PlanSchema & output_schema() const { auto access = CurrentAccess::get(); return fields_.get<4>().get(); }
    AttributePtr output_obj_attr() const override { auto access = CurrentAccess::get(); return access.local(fields_.get<5>()); }
    std::string node_name() const override { return "MapPartitionsInR"; }
    std::string arg_string(int32_t limit) const override { return object_plan_description::schema_fields_text(input_schema().fields) + "," + object_plan_description::schema_fields_text(output_schema().fields) + "," + output_obj_attr()->simple_string(limit) + "," + child()->simple_string(limit); }
    std::string code_arguments() const override { return object_plan_description::reference_identity(func()) + ',' + object_plan_description::reference_identity(package_names()) + ',' + object_plan_description::reference_identity(broadcast_vars()) + ',' + object_plan_description::schema_fields_text(input_schema().fields) + ',' + object_plan_description::schema_fields_text(output_schema().fields) + ',' + output_obj_attr()->as_code() + ',' + child()->as_code(); }
    JsonFields json_fields() const override { return {{"func", object_plan_description::reference_identity(func())}, {"packageNames", object_plan_description::reference_identity(package_names())}, {"broadcastVars", object_plan_description::reference_identity(broadcast_vars())}, {"inputSchema", object_plan_description::schema_fields_text(input_schema().fields)}, {"outputSchema", object_plan_description::schema_fields_text(output_schema().fields)}, {"outputObjAttr", output_obj_attr()->to_json()}, {"child", child()->to_json()}}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
protected:
    PlanSchema compute_schema() const override { return output_schema(); }
    Expressions expression_arguments() const override {
        Expressions result;
        result.push_back(output_obj_attr());
        return result;
    }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("MapPartitionsInR child arity");
        auto access = CurrentAccess::get(); return NodeFactory<MapPartitionsInR>::make(access, func(), package_names(), broadcast_vars(), input_schema(), output_schema(), output_obj_attr(), children.front());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("MapPartitionsInR expression arity");
        auto access = CurrentAccess::get(); size_t position = 0;
        const auto output_obj_attr = access.cast<const Attribute>(expressions[position++]); if (!output_obj_attr) throw std::invalid_argument("MapPartitionsInR requires Attribute");
        return NodeFactory<MapPartitionsInR>::make(access, func(), package_names(), broadcast_vars(), input_schema(), output_schema(), output_obj_attr, child());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const MapPartitionsInR &>(plan);
        if (func() != other.func()) return false;
        if (package_names() != other.package_names()) return false;
        if (broadcast_vars() != other.broadcast_vars()) return false;
        if (input_schema().fields != other.input_schema().fields) return false;
        if (output_schema().fields != other.output_schema().fields) return false;
        const auto lhs = expression_arguments(), rhs = other.expression_arguments(); if (lhs.size() != rhs.size()) return false;
        for (size_t i = 0; i < lhs.size(); ++i) if (!lhs[i]->fast_equals(*rhs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        auto access = CurrentAccess::get(); size_t hash = 0;
        hash = hash * 31U + access.identity_hash(func());
        hash = hash * 31U + access.identity_hash(package_names());
        hash = hash * 31U + access.identity_hash(broadcast_vars());
        for (const auto &field : input_schema().fields) hash = hash * 31U + field.hash_code();
        for (const auto &field : output_schema().fields) hash = hash * 31U + field.hash_code();
        for (auto expression : expression_arguments()) hash = hash * 31U + expression->hash_code();
        return hash;
    }
private:
    template<class T> static std::string expression_list(const std::vector<T> &values, bool json) { std::string text = "["; for (auto value : values) { if (text.size() > 1) text += ','; text += json ? value->to_json() : value->as_code(); } return text + ']'; }
    Fields fields_;
};
class MapPartitionsInRWithArrow final : public UnaryNode {
    using Base = UnaryNode;
    using Fields = PlanningFields<cppgc::Member<const RByteArrayDescription>, cppgc::Member<const RByteArrayDescription>, cppgc::Member<const RBroadcastArrayDescription>, QualifiedNative<PlanSchema>, std::vector<cppgc::Member<const Attribute>>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<LogicalPlan>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<MapPartitionsInRWithArrow>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const RByteArrayDescription> func, PlanningBorrow<const RByteArrayDescription> package_names, PlanningBorrow<const RBroadcastArrayDescription> broadcast_vars, PlanSchema input_schema, Attributes output, Ptr child) {
        if (!func) throw std::invalid_argument("missing MapPartitionsInRWithArrow func");
        if (!package_names) throw std::invalid_argument("missing MapPartitionsInRWithArrow package_names");
        if (!broadcast_vars) throw std::invalid_argument("missing MapPartitionsInRWithArrow broadcast_vars");
        std::vector<cppgc::Member<const Attribute>> stored_output; for (auto value : output) { if (!value) throw std::invalid_argument("null MapPartitionsInRWithArrow output"); stored_output.push_back(access.member(value)); }
        return {capture_origin(), UnaryLike<LogicalPlan>::prepare_children(access, {std::move(child)}), Fields({access.member(func), access.member(package_names), access.member(broadcast_vars), qualify_native(std::move(input_schema)), std::move(stored_output)})};
    }
public:
    MapPartitionsInRWithArrow(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const RByteArrayDescription> func() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningBorrow<const RByteArrayDescription> package_names() const { auto access = CurrentAccess::get(); return access.local(fields_.get<1>()); }
    PlanningBorrow<const RBroadcastArrayDescription> broadcast_vars() const { auto access = CurrentAccess::get(); return access.local(fields_.get<2>()); }
    const PlanSchema & input_schema() const { auto access = CurrentAccess::get(); return fields_.get<3>().get(); }
    Attributes output() const override { auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const Attribute>>>::read(access, fields_.get<4>()); }
    AttributeSet references() const override { return child()->output_set(); }
    AttributeSet produced_attributes() const override { const auto values = output(); return AttributeSet::from_expressions({values.begin(), values.end()}); }
    std::string node_name() const override { return "MapPartitionsInRWithArrow"; }
    std::string arg_string(int32_t limit) const override { return object_plan_description::schema_fields_text(input_schema().fields) + "," + object_plan_description::schema_fields_text(object_plan_description::attributes_schema(output()).fields) + "," + child()->simple_string(limit); }
    std::string code_arguments() const override { return object_plan_description::reference_identity(func()) + ',' + object_plan_description::reference_identity(package_names()) + ',' + object_plan_description::reference_identity(broadcast_vars()) + ',' + object_plan_description::schema_fields_text(input_schema().fields) + ',' + expression_list(output(), false) + ',' + child()->as_code(); }
    JsonFields json_fields() const override { return {{"func", object_plan_description::reference_identity(func())}, {"packageNames", object_plan_description::reference_identity(package_names())}, {"broadcastVars", object_plan_description::reference_identity(broadcast_vars())}, {"inputSchema", object_plan_description::schema_fields_text(input_schema().fields)}, {"output", expression_list(output(), true)}, {"child", child()->to_json()}}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override {
        Expressions result;
        { const auto values = output(); result.insert(result.end(), values.begin(), values.end()); }
        return result;
    }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("MapPartitionsInRWithArrow child arity");
        auto access = CurrentAccess::get(); return NodeFactory<MapPartitionsInRWithArrow>::make(access, func(), package_names(), broadcast_vars(), input_schema(), output(), children.front());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("MapPartitionsInRWithArrow expression arity");
        auto access = CurrentAccess::get(); size_t position = 0;
        Attributes output; for (size_t i = 0, count = this->output().size(); i < count; ++i) { const auto value = access.cast<const Attribute>(expressions[position++]); if (!value) throw std::invalid_argument("MapPartitionsInRWithArrow requires Attribute"); output.push_back(value); }
        return NodeFactory<MapPartitionsInRWithArrow>::make(access, func(), package_names(), broadcast_vars(), input_schema(), output, child());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const MapPartitionsInRWithArrow &>(plan);
        if (func() != other.func()) return false;
        if (package_names() != other.package_names()) return false;
        if (broadcast_vars() != other.broadcast_vars()) return false;
        if (input_schema().fields != other.input_schema().fields) return false;
        if (output().size() != other.output().size()) return false;
        const auto lhs = expression_arguments(), rhs = other.expression_arguments(); if (lhs.size() != rhs.size()) return false;
        for (size_t i = 0; i < lhs.size(); ++i) if (!lhs[i]->fast_equals(*rhs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        auto access = CurrentAccess::get(); size_t hash = 0;
        hash = hash * 31U + access.identity_hash(func());
        hash = hash * 31U + access.identity_hash(package_names());
        hash = hash * 31U + access.identity_hash(broadcast_vars());
        for (const auto &field : input_schema().fields) hash = hash * 31U + field.hash_code();
        for (auto expression : expression_arguments()) hash = hash * 31U + expression->hash_code();
        return hash;
    }
private:
    template<class T> static std::string expression_list(const std::vector<T> &values, bool json) { std::string text = "["; for (auto value : values) { if (text.size() > 1) text += ','; text += json ? value->to_json() : value->as_code(); } return text + ']'; }
    Fields fields_;
};
class FlatMapGroupsInR final : public ObjectProducingNode<UnaryNode> {
    using Base = ObjectProducingNode<UnaryNode>;
    using Fields = PlanningFields<cppgc::Member<const RByteArrayDescription>, cppgc::Member<const RByteArrayDescription>, cppgc::Member<const RBroadcastArrayDescription>, QualifiedNative<PlanSchema>, QualifiedNative<PlanSchema>, cppgc::Member<const Expression>, cppgc::Member<const Expression>, std::vector<cppgc::Member<const Attribute>>, std::vector<cppgc::Member<const Attribute>>, cppgc::Member<const Attribute>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<LogicalPlan>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<FlatMapGroupsInR>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const RByteArrayDescription> func, PlanningBorrow<const RByteArrayDescription> package_names, PlanningBorrow<const RBroadcastArrayDescription> broadcast_vars, PlanSchema input_schema, PlanSchema output_schema, Expression::Ptr key_deserializer, Expression::Ptr value_deserializer, Attributes grouping_attributes, Attributes data_attributes, AttributePtr output_obj_attr, Ptr child) {
        if (!func) throw std::invalid_argument("missing FlatMapGroupsInR func");
        if (!package_names) throw std::invalid_argument("missing FlatMapGroupsInR package_names");
        if (!broadcast_vars) throw std::invalid_argument("missing FlatMapGroupsInR broadcast_vars");
        if (!key_deserializer) throw std::invalid_argument("missing FlatMapGroupsInR key_deserializer");
        if (!value_deserializer) throw std::invalid_argument("missing FlatMapGroupsInR value_deserializer");
        std::vector<cppgc::Member<const Attribute>> stored_grouping_attributes; for (auto value : grouping_attributes) { if (!value) throw std::invalid_argument("null FlatMapGroupsInR grouping_attributes"); stored_grouping_attributes.push_back(access.member(value)); }
        std::vector<cppgc::Member<const Attribute>> stored_data_attributes; for (auto value : data_attributes) { if (!value) throw std::invalid_argument("null FlatMapGroupsInR data_attributes"); stored_data_attributes.push_back(access.member(value)); }
        if (!output_obj_attr) throw std::invalid_argument("missing FlatMapGroupsInR output_obj_attr");
        return {capture_origin(), UnaryLike<LogicalPlan>::prepare_children(access, {std::move(child)}), Fields({access.member(func), access.member(package_names), access.member(broadcast_vars), qualify_native(std::move(input_schema)), qualify_native(std::move(output_schema)), access.member(key_deserializer), access.member(value_deserializer), std::move(stored_grouping_attributes), std::move(stored_data_attributes), access.member(output_obj_attr)})};
    }
public:
    static Ptr apply(PlanningOwnerAccess &, PlanningBorrow<const RByteArrayDescription>, PlanningBorrow<const RByteArrayDescription>,
        PlanningBorrow<const RBroadcastArrayDescription>, PlanSchema, Expression::Ptr, Expression::Ptr, PlanSchema, Attributes, Attributes,
        Ptr, PlanningBorrow<const ObjectEncoderPlan>);
    FlatMapGroupsInR(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const RByteArrayDescription> func() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningBorrow<const RByteArrayDescription> package_names() const { auto access = CurrentAccess::get(); return access.local(fields_.get<1>()); }
    PlanningBorrow<const RBroadcastArrayDescription> broadcast_vars() const { auto access = CurrentAccess::get(); return access.local(fields_.get<2>()); }
    const PlanSchema & input_schema() const { auto access = CurrentAccess::get(); return fields_.get<3>().get(); }
    const PlanSchema & output_schema() const { auto access = CurrentAccess::get(); return fields_.get<4>().get(); }
    Expression::Ptr key_deserializer() const { auto access = CurrentAccess::get(); return access.local(fields_.get<5>()); }
    Expression::Ptr value_deserializer() const { auto access = CurrentAccess::get(); return access.local(fields_.get<6>()); }
    Attributes grouping_attributes() const { auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const Attribute>>>::read(access, fields_.get<7>()); }
    Attributes data_attributes() const { auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const Attribute>>>::read(access, fields_.get<8>()); }
    AttributePtr output_obj_attr() const override { auto access = CurrentAccess::get(); return access.local(fields_.get<9>()); }
    std::string node_name() const override { return "FlatMapGroupsInR"; }
    std::string arg_string(int32_t limit) const override { return object_plan_description::schema_fields_text(input_schema().fields) + "," + object_plan_description::schema_fields_text(output_schema().fields) + "," + key_deserializer()->simple_string(limit) + "," + value_deserializer()->simple_string(limit) + "," + expression_list(grouping_attributes(), false) + "," + expression_list(data_attributes(), false) + "," + output_obj_attr()->simple_string(limit) + "," + child()->simple_string(limit); }
    std::string code_arguments() const override { return object_plan_description::reference_identity(func()) + ',' + object_plan_description::reference_identity(package_names()) + ',' + object_plan_description::reference_identity(broadcast_vars()) + ',' + object_plan_description::schema_fields_text(input_schema().fields) + ',' + object_plan_description::schema_fields_text(output_schema().fields) + ',' + key_deserializer()->as_code() + ',' + value_deserializer()->as_code() + ',' + expression_list(grouping_attributes(), false) + ',' + expression_list(data_attributes(), false) + ',' + output_obj_attr()->as_code() + ',' + child()->as_code(); }
    JsonFields json_fields() const override { return {{"func", object_plan_description::reference_identity(func())}, {"packageNames", object_plan_description::reference_identity(package_names())}, {"broadcastVars", object_plan_description::reference_identity(broadcast_vars())}, {"inputSchema", object_plan_description::schema_fields_text(input_schema().fields)}, {"outputSchema", object_plan_description::schema_fields_text(output_schema().fields)}, {"keyDeserializer", key_deserializer()->to_json()}, {"valueDeserializer", value_deserializer()->to_json()}, {"groupingAttributes", expression_list(grouping_attributes(), true)}, {"dataAttributes", expression_list(data_attributes(), true)}, {"outputObjAttr", output_obj_attr()->to_json()}, {"child", child()->to_json()}}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
protected:
    PlanSchema compute_schema() const override { return output_schema(); }
    Expressions expression_arguments() const override {
        Expressions result;
        result.push_back(key_deserializer());
        result.push_back(value_deserializer());
        { const auto values = grouping_attributes(); result.insert(result.end(), values.begin(), values.end()); }
        { const auto values = data_attributes(); result.insert(result.end(), values.begin(), values.end()); }
        result.push_back(output_obj_attr());
        return result;
    }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("FlatMapGroupsInR child arity");
        auto access = CurrentAccess::get(); return NodeFactory<FlatMapGroupsInR>::make(access, func(), package_names(), broadcast_vars(), input_schema(), output_schema(), key_deserializer(), value_deserializer(), grouping_attributes(), data_attributes(), output_obj_attr(), children.front());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("FlatMapGroupsInR expression arity");
        auto access = CurrentAccess::get(); size_t position = 0;
        const auto key_deserializer = expressions[position++];
        const auto value_deserializer = expressions[position++];
        Attributes grouping_attributes; for (size_t i = 0, count = this->grouping_attributes().size(); i < count; ++i) { const auto value = access.cast<const Attribute>(expressions[position++]); if (!value) throw std::invalid_argument("FlatMapGroupsInR requires Attribute"); grouping_attributes.push_back(value); }
        Attributes data_attributes; for (size_t i = 0, count = this->data_attributes().size(); i < count; ++i) { const auto value = access.cast<const Attribute>(expressions[position++]); if (!value) throw std::invalid_argument("FlatMapGroupsInR requires Attribute"); data_attributes.push_back(value); }
        const auto output_obj_attr = access.cast<const Attribute>(expressions[position++]); if (!output_obj_attr) throw std::invalid_argument("FlatMapGroupsInR requires Attribute");
        return NodeFactory<FlatMapGroupsInR>::make(access, func(), package_names(), broadcast_vars(), input_schema(), output_schema(), key_deserializer, value_deserializer, grouping_attributes, data_attributes, output_obj_attr, child());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const FlatMapGroupsInR &>(plan);
        if (func() != other.func()) return false;
        if (package_names() != other.package_names()) return false;
        if (broadcast_vars() != other.broadcast_vars()) return false;
        if (input_schema().fields != other.input_schema().fields) return false;
        if (output_schema().fields != other.output_schema().fields) return false;
        if (grouping_attributes().size() != other.grouping_attributes().size()) return false;
        if (data_attributes().size() != other.data_attributes().size()) return false;
        const auto lhs = expression_arguments(), rhs = other.expression_arguments(); if (lhs.size() != rhs.size()) return false;
        for (size_t i = 0; i < lhs.size(); ++i) if (!lhs[i]->fast_equals(*rhs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        auto access = CurrentAccess::get(); size_t hash = 0;
        hash = hash * 31U + access.identity_hash(func());
        hash = hash * 31U + access.identity_hash(package_names());
        hash = hash * 31U + access.identity_hash(broadcast_vars());
        for (const auto &field : input_schema().fields) hash = hash * 31U + field.hash_code();
        for (const auto &field : output_schema().fields) hash = hash * 31U + field.hash_code();
        for (auto expression : expression_arguments()) hash = hash * 31U + expression->hash_code();
        return hash;
    }
private:
    template<class T> static std::string expression_list(const std::vector<T> &values, bool json) { std::string text = "["; for (auto value : values) { if (text.size() > 1) text += ','; text += json ? value->to_json() : value->as_code(); } return text + ']'; }
    Fields fields_;
};
class FlatMapGroupsInRWithArrow final : public UnaryNode {
    using Base = UnaryNode;
    using Fields = PlanningFields<cppgc::Member<const RByteArrayDescription>, cppgc::Member<const RByteArrayDescription>, cppgc::Member<const RBroadcastArrayDescription>, QualifiedNative<PlanSchema>, std::vector<cppgc::Member<const Attribute>>, cppgc::Member<const Expression>, std::vector<cppgc::Member<const Attribute>>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<LogicalPlan>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<FlatMapGroupsInRWithArrow>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const RByteArrayDescription> func, PlanningBorrow<const RByteArrayDescription> package_names, PlanningBorrow<const RBroadcastArrayDescription> broadcast_vars, PlanSchema input_schema, Attributes output, Expression::Ptr key_deserializer, Attributes grouping_attributes, Ptr child) {
        if (!func) throw std::invalid_argument("missing FlatMapGroupsInRWithArrow func");
        if (!package_names) throw std::invalid_argument("missing FlatMapGroupsInRWithArrow package_names");
        if (!broadcast_vars) throw std::invalid_argument("missing FlatMapGroupsInRWithArrow broadcast_vars");
        std::vector<cppgc::Member<const Attribute>> stored_output; for (auto value : output) { if (!value) throw std::invalid_argument("null FlatMapGroupsInRWithArrow output"); stored_output.push_back(access.member(value)); }
        if (!key_deserializer) throw std::invalid_argument("missing FlatMapGroupsInRWithArrow key_deserializer");
        std::vector<cppgc::Member<const Attribute>> stored_grouping_attributes; for (auto value : grouping_attributes) { if (!value) throw std::invalid_argument("null FlatMapGroupsInRWithArrow grouping_attributes"); stored_grouping_attributes.push_back(access.member(value)); }
        return {capture_origin(), UnaryLike<LogicalPlan>::prepare_children(access, {std::move(child)}), Fields({access.member(func), access.member(package_names), access.member(broadcast_vars), qualify_native(std::move(input_schema)), std::move(stored_output), access.member(key_deserializer), std::move(stored_grouping_attributes)})};
    }
public:
    FlatMapGroupsInRWithArrow(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const RByteArrayDescription> func() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningBorrow<const RByteArrayDescription> package_names() const { auto access = CurrentAccess::get(); return access.local(fields_.get<1>()); }
    PlanningBorrow<const RBroadcastArrayDescription> broadcast_vars() const { auto access = CurrentAccess::get(); return access.local(fields_.get<2>()); }
    const PlanSchema & input_schema() const { auto access = CurrentAccess::get(); return fields_.get<3>().get(); }
    Attributes output() const override { auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const Attribute>>>::read(access, fields_.get<4>()); }
    Expression::Ptr key_deserializer() const { auto access = CurrentAccess::get(); return access.local(fields_.get<5>()); }
    Attributes grouping_attributes() const { auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const Attribute>>>::read(access, fields_.get<6>()); }
    AttributeSet references() const override { return child()->output_set(); }
    AttributeSet produced_attributes() const override { const auto values = output(); return AttributeSet::from_expressions({values.begin(), values.end()}); }
    std::string node_name() const override { return "FlatMapGroupsInRWithArrow"; }
    std::string arg_string(int32_t limit) const override { return object_plan_description::schema_fields_text(input_schema().fields) + "," + object_plan_description::schema_fields_text(object_plan_description::attributes_schema(output()).fields) + "," + key_deserializer()->simple_string(limit) + "," + expression_list(grouping_attributes(), false) + "," + child()->simple_string(limit); }
    std::string code_arguments() const override { return object_plan_description::reference_identity(func()) + ',' + object_plan_description::reference_identity(package_names()) + ',' + object_plan_description::reference_identity(broadcast_vars()) + ',' + object_plan_description::schema_fields_text(input_schema().fields) + ',' + expression_list(output(), false) + ',' + key_deserializer()->as_code() + ',' + expression_list(grouping_attributes(), false) + ',' + child()->as_code(); }
    JsonFields json_fields() const override { return {{"func", object_plan_description::reference_identity(func())}, {"packageNames", object_plan_description::reference_identity(package_names())}, {"broadcastVars", object_plan_description::reference_identity(broadcast_vars())}, {"inputSchema", object_plan_description::schema_fields_text(input_schema().fields)}, {"output", expression_list(output(), true)}, {"keyDeserializer", key_deserializer()->to_json()}, {"groupingAttributes", expression_list(grouping_attributes(), true)}, {"child", child()->to_json()}}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override {
        Expressions result;
        { const auto values = output(); result.insert(result.end(), values.begin(), values.end()); }
        result.push_back(key_deserializer());
        { const auto values = grouping_attributes(); result.insert(result.end(), values.begin(), values.end()); }
        return result;
    }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("FlatMapGroupsInRWithArrow child arity");
        auto access = CurrentAccess::get(); return NodeFactory<FlatMapGroupsInRWithArrow>::make(access, func(), package_names(), broadcast_vars(), input_schema(), output(), key_deserializer(), grouping_attributes(), children.front());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("FlatMapGroupsInRWithArrow expression arity");
        auto access = CurrentAccess::get(); size_t position = 0;
        Attributes output; for (size_t i = 0, count = this->output().size(); i < count; ++i) { const auto value = access.cast<const Attribute>(expressions[position++]); if (!value) throw std::invalid_argument("FlatMapGroupsInRWithArrow requires Attribute"); output.push_back(value); }
        const auto key_deserializer = expressions[position++];
        Attributes grouping_attributes; for (size_t i = 0, count = this->grouping_attributes().size(); i < count; ++i) { const auto value = access.cast<const Attribute>(expressions[position++]); if (!value) throw std::invalid_argument("FlatMapGroupsInRWithArrow requires Attribute"); grouping_attributes.push_back(value); }
        return NodeFactory<FlatMapGroupsInRWithArrow>::make(access, func(), package_names(), broadcast_vars(), input_schema(), output, key_deserializer, grouping_attributes, child());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const FlatMapGroupsInRWithArrow &>(plan);
        if (func() != other.func()) return false;
        if (package_names() != other.package_names()) return false;
        if (broadcast_vars() != other.broadcast_vars()) return false;
        if (input_schema().fields != other.input_schema().fields) return false;
        if (output().size() != other.output().size()) return false;
        if (grouping_attributes().size() != other.grouping_attributes().size()) return false;
        const auto lhs = expression_arguments(), rhs = other.expression_arguments(); if (lhs.size() != rhs.size()) return false;
        for (size_t i = 0; i < lhs.size(); ++i) if (!lhs[i]->fast_equals(*rhs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        auto access = CurrentAccess::get(); size_t hash = 0;
        hash = hash * 31U + access.identity_hash(func());
        hash = hash * 31U + access.identity_hash(package_names());
        hash = hash * 31U + access.identity_hash(broadcast_vars());
        for (const auto &field : input_schema().fields) hash = hash * 31U + field.hash_code();
        for (auto expression : expression_arguments()) hash = hash * 31U + expression->hash_code();
        return hash;
    }
private:
    template<class T> static std::string expression_list(const std::vector<T> &values, bool json) { std::string text = "["; for (auto value : values) { if (text.size() > 1) text += ','; text += json ? value->to_json() : value->as_code(); } return text + ']'; }
    Fields fields_;
};
namespace object_plan_description {
inline LogicalPlan::Attributes schema_attributes(PlanningOwnerAccess &access, const PlanSchema &schema) {
    LogicalPlan::Attributes result;
    for (const auto &field : schema.fields) result.push_back(NodeFactory<AttributeReference>::make(access, field.name, field.data_type,
        field.nullable, field.metadata, ExprId::new_expr_id(), std::vector<std::string>{}, field.type_annotations));
    return result;
}
inline void require_output_encoder(const PlanSchema &schema, PlanningBorrow<const ObjectEncoderPlan> encoder) {
    if (!encoder || encoder->schema().fields != schema.fields) throw std::invalid_argument("R output encoder AST must match output schema");
}
}
inline LogicalPlan::Ptr MapPartitionsInR::apply(PlanningOwnerAccess &access, PlanningBorrow<const RByteArrayDescription> function,
        PlanningBorrow<const RByteArrayDescription> packages, PlanningBorrow<const RBroadcastArrayDescription> broadcasts, PlanSchema schema,
        PlanningBorrow<const ObjectEncoderPlan> input_encoder, PlanningBorrow<const ObjectEncoderPlan> output_encoder, Ptr child) {
    if (!input_encoder) throw std::invalid_argument("missing R input encoder AST");
    if (sql::internal::SQLConf::get()->arrow_spark_r_enabled()) {
        return NodeFactory<MapPartitionsInRWithArrow>::make(access, function, packages, broadcasts, input_encoder->schema(),
            object_plan_description::schema_attributes(access, schema), std::move(child));
    }
    object_plan_description::require_output_encoder(schema, output_encoder);
    const auto deserialized = object_plan_description::deserialize(access, std::move(child), input_encoder);
    const auto mapped = NodeFactory<MapPartitionsInR>::make(access, function, packages, broadcasts, input_encoder->schema(), std::move(schema),
        object_plan_description::generate_object_attribute(access, output_encoder), deserialized);
    return object_plan_description::serialize(access, mapped, output_encoder);
}
inline LogicalPlan::Ptr FlatMapGroupsInR::apply(PlanningOwnerAccess &access, PlanningBorrow<const RByteArrayDescription> function,
        PlanningBorrow<const RByteArrayDescription> packages, PlanningBorrow<const RBroadcastArrayDescription> broadcasts, PlanSchema schema,
        Expression::Ptr key_deserializer, Expression::Ptr value_deserializer, PlanSchema input_schema, Attributes grouping, Attributes data, Ptr child,
        PlanningBorrow<const ObjectEncoderPlan> output_encoder) {
    const auto key = NodeFactory<UnresolvedDeserializer>::make(access, key_deserializer, grouping);
    if (sql::internal::SQLConf::get()->arrow_spark_r_enabled()) {
        return NodeFactory<FlatMapGroupsInRWithArrow>::make(access, function, packages, broadcasts, std::move(input_schema),
            object_plan_description::schema_attributes(access, schema), key, std::move(grouping), std::move(child));
    }
    object_plan_description::require_output_encoder(schema, output_encoder);
    const auto value = NodeFactory<UnresolvedDeserializer>::make(access, value_deserializer, data);
    const auto mapped = NodeFactory<FlatMapGroupsInR>::make(access, function, packages, broadcasts, std::move(input_schema), std::move(schema),
        key, value, std::move(grouping), std::move(data), object_plan_description::generate_object_attribute(access, output_encoder), std::move(child));
    return object_plan_description::serialize(access, mapped, output_encoder);
}
} // namespace lemo::catalyst
