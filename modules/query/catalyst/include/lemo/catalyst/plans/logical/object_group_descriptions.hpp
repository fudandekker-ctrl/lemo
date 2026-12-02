// Apache Spark 4.0.1 object.scala:438–449/754–807, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/plans/logical/map_partitions_description.hpp"
#include "lemo/catalyst/expressions/sort_order.hpp"
namespace lemo::catalyst {
namespace object_plan_description {
template<class T> std::string reference_identity(PlanningBorrow<const T> ref) { return "{\"identity\":" + std::to_string(CurrentAccess::get().identity_hash(ref)) + '}'; }
inline PlanSchema attributes_schema(const LogicalPlan::Attributes &attributes) {
    PlanSchema result;
    for (auto a : attributes) {
        if (!a) throw std::invalid_argument("null schema attribute");
        result.fields.push_back({a->name(), a->data_type(), a->nullable(), a->metadata(), a->type_annotations()});
    }
    return result;
}
}
class MapGroups final : public ObjectProducingNode<UnaryNode> {
    using Base = ObjectProducingNode<UnaryNode>;
    using Function = PlanningBorrow<const GroupMappingFunctionDescription>;
    using Fields = PlanningFields<cppgc::Member<const GroupMappingFunctionDescription>, cppgc::Member<const Expression>, cppgc::Member<const Expression>, std::vector<cppgc::Member<const Attribute>>, std::vector<cppgc::Member<const Attribute>>, std::vector<cppgc::Member<const SortOrder>>, cppgc::Member<const Attribute>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<LogicalPlan>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<MapGroups>;
    static GCArgs prepare(PlanningOwnerAccess &access, Function function, Expression::Ptr key_deserializer, Expression::Ptr value_deserializer, Attributes grouping_attributes, Attributes data_attributes, SortOrder::Ordering data_order, AttributePtr output_obj_attr, Ptr child) {
        if (!function) throw std::invalid_argument("missing MapGroups function");
        if (!key_deserializer) throw std::invalid_argument("missing MapGroups key_deserializer");
        if (!value_deserializer) throw std::invalid_argument("missing MapGroups value_deserializer");
        std::vector<cppgc::Member<const Attribute>> stored_grouping_attributes;
        for (auto value : grouping_attributes) { if (!value) throw std::invalid_argument("null MapGroups grouping_attributes"); stored_grouping_attributes.push_back(access.member(value)); }
        std::vector<cppgc::Member<const Attribute>> stored_data_attributes;
        for (auto value : data_attributes) { if (!value) throw std::invalid_argument("null MapGroups data_attributes"); stored_data_attributes.push_back(access.member(value)); }
        std::vector<cppgc::Member<const SortOrder>> stored_data_order;
        for (auto value : data_order) { if (!value) throw std::invalid_argument("null MapGroups data_order"); stored_data_order.push_back(access.member(value)); }
        if (!output_obj_attr) throw std::invalid_argument("missing MapGroups output_obj_attr");
        return {capture_origin(), UnaryLike<LogicalPlan>::prepare_children(access, {std::move(child)}), Fields({access.member(function), access.member(key_deserializer), access.member(value_deserializer), std::move(stored_grouping_attributes), std::move(stored_data_attributes), std::move(stored_data_order), access.member(output_obj_attr)})};
    }
public:
    MapGroups(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Function func() const { return CurrentAccess::get().local(fields_.get<0>()); }
    Expression::Ptr key_deserializer() const { auto access = CurrentAccess::get(); return access.local(fields_.get<1>()); }
    Expression::Ptr value_deserializer() const { auto access = CurrentAccess::get(); return access.local(fields_.get<2>()); }
    Attributes grouping_attributes() const { auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const Attribute>>>::read(access, fields_.get<3>()); }
    Attributes data_attributes() const { auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const Attribute>>>::read(access, fields_.get<4>()); }
    SortOrder::Ordering data_order() const { auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const SortOrder>>>::read(access, fields_.get<5>()); }
    AttributePtr output_obj_attr() const override { auto access = CurrentAccess::get(); return access.local(fields_.get<6>()); }
    std::string node_name() const override { return "MapGroups"; }
    std::string arg_string(int32_t limit) const override { return output_obj_attr()->simple_string(limit); }
    std::string code_arguments() const override {
        return object_plan_description::reference_identity(func()) + ',' + key_deserializer()->as_code() + ',' + value_deserializer()->as_code() + ',' + expression_list(grouping_attributes(), false) + ',' + expression_list(data_attributes(), false) + ',' + expression_list(data_order(), false) + ',' + output_obj_attr()->as_code() + ',' + child()->as_code();
    }
    JsonFields json_fields() const override { return {{"func", object_plan_description::reference_identity(func())}, {"keyDeserializer", key_deserializer()->to_json()}, {"valueDeserializer", value_deserializer()->to_json()}, {"groupingAttributes", expression_list(grouping_attributes(), true)}, {"dataAttributes", expression_list(data_attributes(), true)}, {"dataOrder", expression_list(data_order(), true)}, {"outputObjAttr", output_obj_attr()->to_json()}, {"child", child()->to_json()}}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override {
        Expressions result;
        result.push_back(key_deserializer());
        result.push_back(value_deserializer());
        { const auto values = grouping_attributes(); result.insert(result.end(), values.begin(), values.end()); }
        { const auto values = data_attributes(); result.insert(result.end(), values.begin(), values.end()); }
        { const auto values = data_order(); result.insert(result.end(), values.begin(), values.end()); }
        result.push_back(output_obj_attr());
        return result;
    }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("MapGroups child arity");
        auto access = CurrentAccess::get(); return NodeFactory<MapGroups>::make(access, func(), key_deserializer(), value_deserializer(), grouping_attributes(), data_attributes(), data_order(), output_obj_attr(), children[0]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("MapGroups expression arity");
        auto access = CurrentAccess::get(); size_t position = 0;
        const auto key_deserializer = expressions[position++];
        const auto value_deserializer = expressions[position++];
        Attributes grouping_attributes;
        for (size_t i = 0, count = this->grouping_attributes().size(); i < count; ++i) { const auto value = access.cast<const Attribute>(expressions[position++]); if (!value) throw std::invalid_argument("MapGroups requires Attribute"); grouping_attributes.push_back(value); }
        Attributes data_attributes;
        for (size_t i = 0, count = this->data_attributes().size(); i < count; ++i) { const auto value = access.cast<const Attribute>(expressions[position++]); if (!value) throw std::invalid_argument("MapGroups requires Attribute"); data_attributes.push_back(value); }
        SortOrder::Ordering data_order;
        for (size_t i = 0, count = this->data_order().size(); i < count; ++i) { const auto value = access.cast<const SortOrder>(expressions[position++]); if (!value) throw std::invalid_argument("MapGroups requires SortOrder"); data_order.push_back(value); }
        const auto output_obj_attr = access.cast<const Attribute>(expressions[position++]);
        if (!output_obj_attr) throw std::invalid_argument("MapGroups requires Attribute");
        return NodeFactory<MapGroups>::make(access, func(), key_deserializer, value_deserializer, grouping_attributes, data_attributes, data_order, output_obj_attr, child());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const MapGroups &>(plan);
        const auto lhs = expression_arguments(), rhs = other.expression_arguments();
        if (func() != other.func() || lhs.size() != rhs.size()) return false;
        if (grouping_attributes().size() != other.grouping_attributes().size()) return false;
        if (data_attributes().size() != other.data_attributes().size()) return false;
        if (data_order().size() != other.data_order().size()) return false;
        for (size_t i = 0; i < lhs.size(); ++i) if (!lhs[i]->fast_equals(*rhs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { size_t hash = CurrentAccess::get().identity_hash(func()); for (auto expression : expression_arguments()) hash = hash * 31U + expression->hash_code(); return hash; }
private:
    template<class T> static std::string expression_list(const std::vector<T> &values, bool json) { std::string text = "["; for (auto value : values) { if (text.size() > 1) text += ','; text += json ? value->to_json() : value->as_code(); } return text + ']'; }
    Fields fields_;
};
class CoGroup final : public ObjectProducingNode<BinaryNode> {
    using Base = ObjectProducingNode<BinaryNode>;
    using Function = PlanningBorrow<const CoGroupMappingFunctionDescription>;
    using Fields = PlanningFields<cppgc::Member<const CoGroupMappingFunctionDescription>, cppgc::Member<const Expression>, cppgc::Member<const Expression>, cppgc::Member<const Expression>, std::vector<cppgc::Member<const Attribute>>, std::vector<cppgc::Member<const Attribute>>, std::vector<cppgc::Member<const Attribute>>, std::vector<cppgc::Member<const Attribute>>, std::vector<cppgc::Member<const SortOrder>>, std::vector<cppgc::Member<const SortOrder>>, cppgc::Member<const Attribute>>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<LogicalPlan>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<CoGroup>;
    static GCArgs prepare(PlanningOwnerAccess &access, Function function, Expression::Ptr key_deserializer, Expression::Ptr left_deserializer, Expression::Ptr right_deserializer, Attributes left_group, Attributes right_group, Attributes left_attributes, Attributes right_attributes, SortOrder::Ordering left_order, SortOrder::Ordering right_order, AttributePtr output_obj_attr, Ptr left, Ptr right) {
        if (!function) throw std::invalid_argument("missing CoGroup function");
        if (!key_deserializer) throw std::invalid_argument("missing CoGroup key_deserializer");
        if (!left_deserializer) throw std::invalid_argument("missing CoGroup left_deserializer");
        if (!right_deserializer) throw std::invalid_argument("missing CoGroup right_deserializer");
        std::vector<cppgc::Member<const Attribute>> stored_left_group;
        for (auto value : left_group) { if (!value) throw std::invalid_argument("null CoGroup left_group"); stored_left_group.push_back(access.member(value)); }
        std::vector<cppgc::Member<const Attribute>> stored_right_group;
        for (auto value : right_group) { if (!value) throw std::invalid_argument("null CoGroup right_group"); stored_right_group.push_back(access.member(value)); }
        std::vector<cppgc::Member<const Attribute>> stored_left_attributes;
        for (auto value : left_attributes) { if (!value) throw std::invalid_argument("null CoGroup left_attributes"); stored_left_attributes.push_back(access.member(value)); }
        std::vector<cppgc::Member<const Attribute>> stored_right_attributes;
        for (auto value : right_attributes) { if (!value) throw std::invalid_argument("null CoGroup right_attributes"); stored_right_attributes.push_back(access.member(value)); }
        std::vector<cppgc::Member<const SortOrder>> stored_left_order;
        for (auto value : left_order) { if (!value) throw std::invalid_argument("null CoGroup left_order"); stored_left_order.push_back(access.member(value)); }
        std::vector<cppgc::Member<const SortOrder>> stored_right_order;
        for (auto value : right_order) { if (!value) throw std::invalid_argument("null CoGroup right_order"); stored_right_order.push_back(access.member(value)); }
        if (!output_obj_attr) throw std::invalid_argument("missing CoGroup output_obj_attr");
        return {capture_origin(), BinaryLike<LogicalPlan>::prepare_children(access, {std::move(left), std::move(right)}), Fields({access.member(function), access.member(key_deserializer), access.member(left_deserializer), access.member(right_deserializer), std::move(stored_left_group), std::move(stored_right_group), std::move(stored_left_attributes), std::move(stored_right_attributes), std::move(stored_left_order), std::move(stored_right_order), access.member(output_obj_attr)})};
    }
public:
    CoGroup(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Function func() const { return CurrentAccess::get().local(fields_.get<0>()); }
    Expression::Ptr key_deserializer() const { auto access = CurrentAccess::get(); return access.local(fields_.get<1>()); }
    Expression::Ptr left_deserializer() const { auto access = CurrentAccess::get(); return access.local(fields_.get<2>()); }
    Expression::Ptr right_deserializer() const { auto access = CurrentAccess::get(); return access.local(fields_.get<3>()); }
    Attributes left_group() const { auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const Attribute>>>::read(access, fields_.get<4>()); }
    Attributes right_group() const { auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const Attribute>>>::read(access, fields_.get<5>()); }
    Attributes left_attributes() const { auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const Attribute>>>::read(access, fields_.get<6>()); }
    Attributes right_attributes() const { auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const Attribute>>>::read(access, fields_.get<7>()); }
    SortOrder::Ordering left_order() const { auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const SortOrder>>>::read(access, fields_.get<8>()); }
    SortOrder::Ordering right_order() const { auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const SortOrder>>>::read(access, fields_.get<9>()); }
    AttributePtr output_obj_attr() const override { auto access = CurrentAccess::get(); return access.local(fields_.get<10>()); }
    std::string node_name() const override { return "CoGroup"; }
    std::string arg_string(int32_t limit) const override { return output_obj_attr()->simple_string(limit); }
    std::string code_arguments() const override {
        return object_plan_description::reference_identity(func()) + ',' + key_deserializer()->as_code() + ',' + left_deserializer()->as_code() + ',' + right_deserializer()->as_code() + ',' + expression_list(left_group(), false) + ',' + expression_list(right_group(), false) + ',' + expression_list(left_attributes(), false) + ',' + expression_list(right_attributes(), false) + ',' + expression_list(left_order(), false) + ',' + expression_list(right_order(), false) + ',' + output_obj_attr()->as_code() + ',' + left()->as_code() + ',' + right()->as_code();
    }
    JsonFields json_fields() const override { return {{"func", object_plan_description::reference_identity(func())}, {"keyDeserializer", key_deserializer()->to_json()}, {"leftDeserializer", left_deserializer()->to_json()}, {"rightDeserializer", right_deserializer()->to_json()}, {"leftGroup", expression_list(left_group(), true)}, {"rightGroup", expression_list(right_group(), true)}, {"leftAttr", expression_list(left_attributes(), true)}, {"rightAttr", expression_list(right_attributes(), true)}, {"leftOrder", expression_list(left_order(), true)}, {"rightOrder", expression_list(right_order(), true)}, {"outputObjAttr", output_obj_attr()->to_json()}, {"left", left()->to_json()}, {"right", right()->to_json()}}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
    static Ptr apply(PlanningOwnerAccess &access, Function function, Attributes left_group, Attributes right_group, Attributes left_attributes, Attributes right_attributes,
            SortOrder::Ordering left_order, SortOrder::Ordering right_order, Ptr left, Ptr right,
            PlanningBorrow<const ObjectEncoderPlan> key_encoder, PlanningBorrow<const ObjectEncoderPlan> left_encoder,
            PlanningBorrow<const ObjectEncoderPlan> right_encoder, PlanningBorrow<const ObjectEncoderPlan> output_encoder) {
        if (object_plan_description::attributes_schema(left_group).fields != object_plan_description::attributes_schema(right_group).fields)
            throw std::invalid_argument("CoGroup grouping schemas must match");
        if (!key_encoder || !left_encoder || !right_encoder) throw std::invalid_argument("missing CoGroup encoder plan");
        const auto key = NodeFactory<UnresolvedDeserializer>::make(access, key_encoder->deserializer(), left_group);
        const auto l = NodeFactory<UnresolvedDeserializer>::make(access, left_encoder->deserializer(), left_attributes);
        const auto r = NodeFactory<UnresolvedDeserializer>::make(access, right_encoder->deserializer(), right_attributes);
        const auto output = object_plan_description::generate_object_attribute(access, output_encoder);
        const auto grouped = NodeFactory<CoGroup>::make(access, function, key, l, r, std::move(left_group), std::move(right_group),
            std::move(left_attributes), std::move(right_attributes), std::move(left_order), std::move(right_order), output, std::move(left), std::move(right));
        return object_plan_description::serialize(access, grouped, output_encoder);
    }
protected:
    Expressions expression_arguments() const override {
        Expressions result;
        result.push_back(key_deserializer());
        result.push_back(left_deserializer());
        result.push_back(right_deserializer());
        { const auto values = left_group(); result.insert(result.end(), values.begin(), values.end()); }
        { const auto values = right_group(); result.insert(result.end(), values.begin(), values.end()); }
        { const auto values = left_attributes(); result.insert(result.end(), values.begin(), values.end()); }
        { const auto values = right_attributes(); result.insert(result.end(), values.begin(), values.end()); }
        { const auto values = left_order(); result.insert(result.end(), values.begin(), values.end()); }
        { const auto values = right_order(); result.insert(result.end(), values.begin(), values.end()); }
        result.push_back(output_obj_attr());
        return result;
    }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 2) throw std::invalid_argument("CoGroup child arity");
        auto access = CurrentAccess::get(); return NodeFactory<CoGroup>::make(access, func(), key_deserializer(), left_deserializer(), right_deserializer(), left_group(), right_group(), left_attributes(), right_attributes(), left_order(), right_order(), output_obj_attr(), children[0], children[1]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("CoGroup expression arity");
        auto access = CurrentAccess::get(); size_t position = 0;
        const auto key_deserializer = expressions[position++];
        const auto left_deserializer = expressions[position++];
        const auto right_deserializer = expressions[position++];
        Attributes left_group;
        for (size_t i = 0, count = this->left_group().size(); i < count; ++i) { const auto value = access.cast<const Attribute>(expressions[position++]); if (!value) throw std::invalid_argument("CoGroup requires Attribute"); left_group.push_back(value); }
        Attributes right_group;
        for (size_t i = 0, count = this->right_group().size(); i < count; ++i) { const auto value = access.cast<const Attribute>(expressions[position++]); if (!value) throw std::invalid_argument("CoGroup requires Attribute"); right_group.push_back(value); }
        Attributes left_attributes;
        for (size_t i = 0, count = this->left_attributes().size(); i < count; ++i) { const auto value = access.cast<const Attribute>(expressions[position++]); if (!value) throw std::invalid_argument("CoGroup requires Attribute"); left_attributes.push_back(value); }
        Attributes right_attributes;
        for (size_t i = 0, count = this->right_attributes().size(); i < count; ++i) { const auto value = access.cast<const Attribute>(expressions[position++]); if (!value) throw std::invalid_argument("CoGroup requires Attribute"); right_attributes.push_back(value); }
        SortOrder::Ordering left_order;
        for (size_t i = 0, count = this->left_order().size(); i < count; ++i) { const auto value = access.cast<const SortOrder>(expressions[position++]); if (!value) throw std::invalid_argument("CoGroup requires SortOrder"); left_order.push_back(value); }
        SortOrder::Ordering right_order;
        for (size_t i = 0, count = this->right_order().size(); i < count; ++i) { const auto value = access.cast<const SortOrder>(expressions[position++]); if (!value) throw std::invalid_argument("CoGroup requires SortOrder"); right_order.push_back(value); }
        const auto output_obj_attr = access.cast<const Attribute>(expressions[position++]);
        if (!output_obj_attr) throw std::invalid_argument("CoGroup requires Attribute");
        return NodeFactory<CoGroup>::make(access, func(), key_deserializer, left_deserializer, right_deserializer, left_group, right_group, left_attributes, right_attributes, left_order, right_order, output_obj_attr, left(), right());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const CoGroup &>(plan);
        const auto lhs = expression_arguments(), rhs = other.expression_arguments();
        if (func() != other.func() || lhs.size() != rhs.size()) return false;
        if (left_group().size() != other.left_group().size()) return false;
        if (right_group().size() != other.right_group().size()) return false;
        if (left_attributes().size() != other.left_attributes().size()) return false;
        if (right_attributes().size() != other.right_attributes().size()) return false;
        if (left_order().size() != other.left_order().size()) return false;
        if (right_order().size() != other.right_order().size()) return false;
        for (size_t i = 0; i < lhs.size(); ++i) if (!lhs[i]->fast_equals(*rhs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { size_t hash = CurrentAccess::get().identity_hash(func()); for (auto expression : expression_arguments()) hash = hash * 31U + expression->hash_code(); return hash; }
private:
    template<class T> static std::string expression_list(const std::vector<T> &values, bool json) { std::string text = "["; for (auto value : values) { if (text.size() > 1) text += ','; text += json ? value->to_json() : value->as_code(); } return text + ']'; }
    Fields fields_;
};
} // namespace lemo::catalyst
