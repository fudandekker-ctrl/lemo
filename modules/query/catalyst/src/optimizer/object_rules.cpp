// Apache Spark 4.0.1 optimizer/objects.scala (Apache-2.0),
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/catalyst/plans/logical/object.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/optimizer/object_rules.hpp"
#include "lemo/catalyst/expressions/objects/optimizer_objects.hpp"
#include "lemo/catalyst/expressions/projection_over_schema.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <duckdb/common/string_util.hpp>
#include <unordered_map>
#include <limits>
namespace lemo::catalyst {
LogicalPlan::Ptr CombineTypedFilters::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null CombineTypedFilters plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::TYPED_FILTER);
    }, rule_id(), [](const Ptr &node) -> std::optional<Ptr> {
        auto access = CurrentAccess::get();
        const auto outer = access.cast<const TypedFilter>(node);
        if (!outer) return {};
        const auto inner = access.cast<const TypedFilter>(outer->child());
        if (!inner) return {};
        const auto inner_function = access.cast<const NativeScalarCallable>(inner->func());
        const auto outer_function = access.cast<const NativeScalarCallable>(outer->func());
        if (!inner_function || !outer_function || !inner->deserializer()->resolved() || !outer->deserializer()->resolved() ||
                !outer->deserializer()->data_type().EqualsIncludingCollation(inner->deserializer()->data_type())) return {};
        if (inner_function->result_type().native_type != duckdb::LogicalType::BOOLEAN || outer_function->result_type().native_type != duckdb::LogicalType::BOOLEAN ||
                !(inner_function->argument_type() == outer_function->argument_type()) ||
                !(inner_function->argument_type() == AnnotatedType(inner->deserializer()->data_type(), inner->deserializer()->type_annotations())) ||
                !(outer_function->argument_type() == AnnotatedType(outer->deserializer()->data_type(), outer->deserializer()->type_annotations()))) return {};
        // Native composition is optional; opaque source function descriptions
        // keep their conservative two-filter plan until a consumer is ported.
        const auto function = NodeFactory<OrderedFilterCallable>::make(access, inner_function, outer_function);
        return NodeFactory<TypedFilter>::make(access, function, outer->argument_class(),
            outer->argument_schema(), outer->deserializer(), inner->child());
    });
}
LogicalPlan::Ptr EliminateMapObjects::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null EliminateMapObjects plan");
    return plan->transform_all_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::MAP_OBJECTS) && bits.contains_pattern(TreePattern::LAMBDA_VARIABLE);
    }, rule_id(), [](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
        auto access = CurrentAccess::get();
        if (const auto map = access.cast<const MapObjects>(e)) {
            const auto variable = access.cast<const LambdaVariable>(map->lambda_function());
            if (variable && !variable->nullable() && !map->has_custom_collection()) return map->input_data();
        }
        return {};
    });
}
LogicalPlan::Ptr ReassignLambdaVariableID::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ReassignLambdaVariableID plan");
    int64_t new_id = 0;
    std::unordered_map<int64_t, int64_t> ids;
    bool has_negative = false, has_positive = false;
    return plan->transform_all_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::LAMBDA_VARIABLE);
    }, rule_id(), [&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
        const auto variable = CurrentAccess::get().cast<const LambdaVariable>(e);
        if (!variable) return {};
        const auto id = variable->id();
        if (id == 0) throw CatalystInternalError("LambdaVariable should never has 0 as its ID.", e->origin());
        if (id < 0) {
            has_negative = true;
            if (has_positive) throw CatalystInternalError("LambdaVariable IDs in a query should be all positive or negative.", e->origin());
            return e;
        }
        has_positive = true;
        if (has_negative) throw CatalystInternalError("LambdaVariable IDs in a query should be all positive or negative.", e->origin());
        auto found = ids.find(id);
        if (found == ids.end()) {
            if (new_id == std::numeric_limits<int64_t>::min()) throw std::overflow_error("LambdaVariable query ID exhausted");
            found = ids.emplace(id, --new_id).first;
        }
        return variable->with_id(found->second);
    });
}
namespace {
bool object_names_equal(const std::string &a, const std::string &b, bool sensitive) {
    return sensitive ? a == b : duckdb::StringUtil::Lower(a) == duckdb::StringUtil::Lower(b);
}
TypeAnnotationsPtr object_facts(const AnnotatedType &type) {
    return type.annotations ? type.annotations : TypeAnnotations::native_empty(type.native_type);
}
std::vector<StructField> object_fields(const AnnotatedType &type) {
    if (!duckdb::StructType::IsStruct(type.native_type)) throw std::invalid_argument("serializer pruning expected struct");
    return object_facts(type)->fields();
}
bool object_same_type(const AnnotatedType &a, const AnnotatedType &b) {
    const auto sensitive = sql::internal::SQLConf::get()->case_sensitive_analysis();
    return same_type_ignoring_nullability_and_metadata(a.native_type, a.annotations, b.native_type, b.annotations,
        [sensitive](const std::string &x, const std::string &y) { return object_names_equal(x,y,sensitive); });
}
}
void ObjectSerializerPruning::collect_struct_type(const AnnotatedType &type, std::vector<AnnotatedType> &structs) {
    const auto &native = type.native_type;
    const auto facts = object_facts(type);
    if (duckdb::StructType::IsStruct(native)) {
        structs.push_back(type);
        for (const auto &field : object_fields(type)) collect_struct_type({field.data_type, field.type_annotations}, structs);
    } else if (native.id() == duckdb::LogicalTypeId::LIST || native.id() == duckdb::LogicalTypeId::ARRAY) {
        collect_struct_type({native.id() == duckdb::LogicalTypeId::LIST ? duckdb::ListType::GetChildType(native) :
            duckdb::ArrayType::GetChildType(native), facts->children().at(0)}, structs);
    } else if (native.id() == duckdb::LogicalTypeId::MAP) {
        collect_struct_type({duckdb::MapType::KeyType(native), facts->children().at(0)}, structs);
        collect_struct_type({duckdb::MapType::ValueType(native), facts->children().at(1)}, structs);
    }
    // User-defined JVM objects are not traversed as their storage SQL type.
    // No JVM UDT representation is admitted by these native planning forms.
}
bool ObjectSerializerPruning::is_null_condition(Expression::Ptr e) {
    if (CurrentAccess::get().cast<const IsNull>(e)) return true;
    const auto *invoke = dynamic_cast<const Invoke *>(&*e);
    return invoke && invoke->function_name() == "isNullAt";
}
PlanningBorrow<const CreateNamedStruct> ObjectSerializerPruning::bind_struct(PlanningBorrow<const CreateNamedStruct> request) const {
    if (request->binding_matches_input() && request->resolved()) return request;
    auto access = CurrentAccess::get();
    const auto bind = FieldRead<StoredBind>::read(access, fields_.get<0>());
    if (!bind) throw std::logic_error("ObjectSerializerPruning requires native named-struct rebinding");
    const auto result = bind(request);
    if (!result || !result->binding_matches_input() || !result->resolved() || result->children().size() != request->children().size())
        throw std::logic_error("ObjectSerializerPruning invalid native named-struct binding");
    for (size_t i = 0; i < result->children().size(); ++i) if (result->children()[i] != request->children()[i])
        throw std::logic_error("ObjectSerializerPruning native binder changed children");
    result->copy_tags_from(*request);
    return result;
}
Expression::Ptr ObjectSerializerPruning::prune_named_struct(PlanningBorrow<const CreateNamedStruct> original, const AnnotatedType &pruned) const {
    const auto structure = bind_struct(original);
    const auto fields = object_fields(pruned);
    const auto names = structure->names();
    const auto values = structure->val_exprs(), name_exprs = structure->name_exprs();
    const bool sensitive = sql::internal::SQLConf::get()->case_sensitive_analysis();
    Expression::Children pairs;
    for (size_t i = 0; i < names.size(); ++i) {
        // The existing native binding evaluates the actual foldable name
        // expression; do not use its SQL rendering or invent a JVM evaluator.
        if (!names[i]) throw std::logic_error("serializer struct name is null");
        bool keep = false;
        for (const auto &field : fields) if (object_names_equal(field.name, *names[i], sensitive)) { keep = true; break; }
        if (keep) { pairs.push_back(name_exprs[i]); pairs.push_back(values[i]); }
    }
    if (pairs == structure->children().to_vector()) return structure;
    auto access = CurrentAccess::get();
    return bind_struct(NodeFactory<CreateNamedStruct>::make(access, std::move(pairs)));
}
Expression::Ptr ObjectSerializerPruning::align_null_type_in_if(Expression::Ptr e) const {
    return e->transform_up([&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
        auto access = CurrentAccess::get();
        // Source types are structural. A changed native struct needs a new
        // binding after its children have been pruned, before inspecting types.
        if (const auto structure = access.cast<const CreateNamedStruct>(node)) return bind_struct(structure);
        const auto branch = access.cast<const If>(node);
        if (!branch || !is_null_condition(branch->predicate())) return {};
        const auto literal = access.cast<const Literal>(branch->true_value());
        if (literal && literal->value().IsNull() && !object_same_type(
                {literal->data_type(), literal->type_annotations()}, {branch->false_value()->data_type(), branch->false_value()->type_annotations()})) {
            const auto serializer = branch->false_value();
            const auto null = NodeFactory<Literal>::make(access, duckdb::Value(serializer->data_type()), serializer->type_annotations());
            return NodeFactory<If>::make(access, branch->predicate(), null, serializer);
        }
        return {};
    });
}
NamedExpressionPtr ObjectSerializerPruning::prune_serializer(NamedExpressionPtr serializer, const AnnotatedType &pruned_type) const {
    std::vector<AnnotatedType> structs;
    collect_struct_type(pruned_type, structs);
    size_t next = 0;
    Expression::Rule transform;
    transform = [&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
        auto access = CurrentAccess::get();
        if (const auto map = access.cast<const ExternalMapToCatalyst>(node)) {
            const auto key = align_null_type_in_if(map->key_converter()->transform_down(transform));
            const auto value = align_null_type_in_if(map->value_converter()->transform_down(transform));
            auto children = map->children().to_vector(); children[1] = key; children[3] = value;
            return map->with_new_children(std::move(children));
        }
        if (const auto structure = access.cast<const CreateNamedStruct>(node); structure && next < structs.size())
            return prune_named_struct(structure, structs[next++]);
        return {};
    };
    const auto result = CurrentAccess::get().cast<const NamedExpression>(align_null_type_in_if(serializer->transform_down(transform)));
    if (!result) throw CatalystInternalError("serializer pruning lost NamedExpression", serializer->origin());
    return object_same_type({result->data_type(), result->type_annotations()}, pruned_type) ? result : serializer;
}
LogicalPlan::Ptr ObjectSerializerPruning::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ObjectSerializerPruning plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::SERIALIZE_FROM_OBJECT) && bits.contains_pattern(TreePattern::PROJECT);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        auto access = CurrentAccess::get();
        const auto project = access.cast<const Project>(node);
        if (!project) return {};
        const auto serialize = access.cast<const SerializeFromObject>(project->child());
        if (!serialize) return {};
        SerializeFromObject::Serializer pruned;
        const auto references = project->references();
        for (const auto &s : serialize->serializer()) if (references.contains(*s)) pruned.push_back(s);
        const Project::ProjectList projects(project->project_list().begin(), project->project_list().end());
        const bool sensitive = sql::internal::SQLConf::get()->case_sensitive_analysis();
        const auto roots = SchemaPruning::identify_root_fields(projects, {}, sensitive);
        if (sql::internal::SQLConf::get()->serializer_nested_schema_pruning_enabled() && !roots.empty()) {
            SchemaPruning::Schema schema;
            for (const auto &s : pruned) {
                const auto a = s->to_attribute();
                schema.push_back({a->name(), a->data_type(), a->nullable(), a->metadata(), a->type_annotations()});
            }
            const auto pruned_schema = SchemaPruning::prune_schema(schema, roots, sensitive);
            if (pruned_schema.size() != pruned.size()) throw CatalystInternalError("serializer pruning changed root arity", node->origin());
            for (size_t i = 0; i < pruned.size(); ++i)
                pruned[i] = prune_serializer(pruned[i], {pruned_schema[i].data_type, pruned_schema[i].type_annotations});
            const auto output = serialize->output();
            const auto projection = NodeFactory<ProjectionOverSchema>::make(access, SchemaPruning::schema_type(pruned_schema),
                AttributeSet::from_expressions(Expression::Children(output.begin(), output.end())));
            Project::ProjectList rewritten;
            for (const auto &p : projects) {
                auto expression = access.cast<const NamedExpression>(p->transform_down([&](const Expression::Ptr &e) { return projection->unapply(e); }));
                if (!expression) throw CatalystInternalError("serializer projection lost NamedExpression", p->origin());
                rewritten.push_back(expression);
            }
            return NodeFactory<Project>::make(access, std::move(rewritten),
                NodeFactory<SerializeFromObject>::make(access, std::move(pruned), serialize->child()));
        }
        return NodeFactory<Project>::make(access, projects,
            NodeFactory<SerializeFromObject>::make(access, std::move(pruned), serialize->child()));
    });
}
} // namespace lemo::catalyst
