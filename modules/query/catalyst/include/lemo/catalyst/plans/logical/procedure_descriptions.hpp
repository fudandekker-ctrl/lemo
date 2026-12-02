// Spark 4.0.1 v2ResolutionPlans.scala:202–207/v2Commands.scala:1620–1683.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/catalyst/plans/logical/v2_resolution_plans.hpp"
#include "lemo/catalyst/plans/logical/executable_during_analysis.hpp"
#include "lemo/catalyst/analysis/unresolved_catalog_relations.hpp"
#include "lemo/catalyst/catalog/catalog_plugin.hpp"
namespace lemo::catalyst {
// Only the provider metadata consumed by these two LPs; no bind/call/row API.
class ProcedureCatalogDescription : public CatalogPlugin {
protected: explicit ProcedureCatalogDescription(PlanningOwnerAccess &access) noexcept : CatalogPlugin(access) {}
};
class ProcedureDescription : public execution::PlanningHeapObject {
protected: explicit ProcedureDescription(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class BoundProcedureDescription : public ProcedureDescription {
protected: explicit BoundProcedureDescription(PlanningOwnerAccess &access) noexcept : ProcedureDescription(access) {}
public: virtual std::vector<AnnotatedType> parameter_types() const = 0;
};
namespace procedure_description {
template<class T> std::string identity(PlanningBorrow<const T> ref) { return "{\"identity\":" + std::to_string(CurrentAccess::get().identity_hash(ref)) + '}'; }
inline std::string quote_if_needed(const std::string &part) {
    const auto letter = [](unsigned char c) { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'; };
    bool valid = !part.empty() && letter(part[0]);
    for (unsigned char c : part) valid = valid && (letter(c) || (c >= '0' && c <= '9'));
    if (valid) return part;
    std::string text = "`"; for (char c : part) { text += c; if (c == '`') text += c; } return text + '`';
}
inline std::string identifier_json(const Identifier &identifier) {
    std::string names = "[";
    for (const auto &part : identifier.name_space()) { if (names.size() > 1) names += ','; names += AnyTreeNode::quote_json(part); }
    return "{\"namespace\":" + names + "],\"name\":" + AnyTreeNode::quote_json(identifier.name()) + '}';
}
// Spark DataType.equalsIgnoreCompatibleNullability, on existing native types
// and their compiler annotations. No coercion or independent type algebra.
inline bool compatible_nullability(const AnnotatedType &from, const AnnotatedType &to) {
    const auto &f = from.native_type, &t = to.native_type;
    if (!same_type_ignoring_nullability_and_metadata(f, from.annotations, t, to.annotations)) return false;
    const auto a = from.annotations ? from.annotations : TypeAnnotations::native_empty(f);
    const auto b = to.annotations ? to.annotations : TypeAnnotations::native_empty(t);
    using Id = duckdb::LogicalTypeId;
    if (duckdb::StructType::IsStruct(f)) {
        for (size_t i = 0; i < a->fields().size(); ++i) {
            const auto &l = a->fields()[i], &r = b->fields()[i];
            if ((!r.nullable && l.nullable) || !compatible_nullability(AnnotatedType(l.data_type, l.type_annotations), AnnotatedType(r.data_type, r.type_annotations))) return false;
        }
    } else if (f.id() == Id::LIST || f.id() == Id::ARRAY) {
        if (!*b->contains_null() && *a->contains_null()) return false;
        const auto &l = f.id() == Id::LIST ? duckdb::ListType::GetChildType(f) : duckdb::ArrayType::GetChildType(f);
        const auto &r = t.id() == Id::LIST ? duckdb::ListType::GetChildType(t) : duckdb::ArrayType::GetChildType(t);
        return compatible_nullability(AnnotatedType(l, a->children()[0]), AnnotatedType(r, b->children()[0]));
    } else if (f.id() == Id::MAP) {
        if (!*b->contains_null() && *a->contains_null()) return false;
        return compatible_nullability(AnnotatedType(duckdb::MapType::KeyType(f), a->children()[0]), AnnotatedType(duckdb::MapType::KeyType(t), b->children()[0])) &&
            compatible_nullability(AnnotatedType(duckdb::MapType::ValueType(f), a->children()[1]), AnnotatedType(duckdb::MapType::ValueType(t), b->children()[1]));
    }
    return true;
}
}
class ResolvedProcedure final : public LeafNodeWithoutStats {
    using Fields = PlanningFields<cppgc::Member<const ProcedureCatalogDescription>, QualifiedNative<std::shared_ptr<const Identifier>>, cppgc::Member<const ProcedureDescription>>;
    struct GCArgs { PreparedOrigin origin; LeafLike<LogicalPlan>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<ResolvedProcedure>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const ProcedureCatalogDescription> catalog, std::shared_ptr<const Identifier> identifier, PlanningBorrow<const ProcedureDescription> procedure) {
        if (!catalog || !identifier || !procedure) throw std::invalid_argument("missing resolved procedure dependency");
        return {capture_origin(), LeafLike<LogicalPlan>::prepare_children(access, {}), Fields({access.member(catalog), qualify_native(std::move(identifier)), access.member(procedure)})};
    }
public:
    ResolvedProcedure(PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafNodeWithoutStats(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    auto catalog() const { return CurrentAccess::get().local(fields_.get<0>()); }
    const std::shared_ptr<const Identifier> &identifier() const { return fields_.get<1>().get(); }
    auto procedure() const { return CurrentAccess::get().local(fields_.get<2>()); }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "ResolvedProcedure"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return procedure_description::identity(catalog()) + ',' + procedure_description::identifier_json(*identifier()) + ',' + procedure_description::identity(procedure()); }
    JsonFields json_fields() const override { return {{"catalog", procedure_description::identity(catalog())}, {"ident", procedure_description::identifier_json(*identifier())}, {"procedure", procedure_description::identity(procedure())}}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafNodeWithoutStats::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ResolvedProcedure is a leaf");
        auto access = CurrentAccess::get(); return NodeFactory<ResolvedProcedure>::make(access, catalog(), identifier(), procedure());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("ResolvedProcedure has no expression fields"); return copy_with_children({});
    }
    bool same_parameters(const LogicalPlan &plan) const override { const auto &other = static_cast<const ResolvedProcedure &>(plan); return catalog() == other.catalog() && identifier()->equals(*other.identifier()) && procedure() == other.procedure(); }
    size_t parameter_hash() const override { auto access = CurrentAccess::get(); return access.identity_hash(catalog()) ^ identifier()->hash_code() ^ access.identity_hash(procedure()); }
private: Fields fields_;
};
class Call final : public UnaryNode, public ExecutableDuringAnalysisRole {
    using Stored = std::vector<cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<LogicalPlan>::PreparedChildren children; std::tuple<Stored, bool> fields; };
    friend struct NodeFactory<Call>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr procedure, Expressions args, bool execute = true) {
        Stored stored; for (auto arg : args) { if (!arg) throw std::invalid_argument("null CALL argument"); stored.push_back(access.member(arg)); }
        return {capture_origin(), UnaryLike<LogicalPlan>::prepare_children(access, {std::move(procedure)}), {std::move(stored), execute}};
    }
public:
    Call(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr procedure() const { return child(); }
    Expressions args() const { auto access = CurrentAccess::get(); return FieldRead<Stored>::read(access, fields_.get<0>()); }
    bool execute() const { return fields_.get<1>(); }
    bool bound() const {
        auto access = CurrentAccess::get(); const auto resolved = access.cast<const ResolvedProcedure>(procedure());
        return resolved && bool(access.cast<const BoundProcedureDescription>(resolved->procedure()));
    }
    TypeCheckResult check_arg_types() const {
        if (!resolved() || !bound()) throw std::invalid_argument("can check arg types only after resolution and binding");
        auto access = CurrentAccess::get(); const auto resolved_procedure = access.cast<const ResolvedProcedure>(procedure());
        const auto provider = access.cast<const BoundProcedureDescription>(resolved_procedure->procedure());
        const auto params = provider->parameter_types(); const auto values = args();
        if (values.size() != params.size()) throw std::invalid_argument("number of args and params must match after binding");
        for (size_t i = 0; i < values.size(); ++i) {
            const AnnotatedType actual(values[i]->data_type(), values[i]->type_annotations());
            if (!procedure_description::compatible_nullability(actual, params[i])) {
                const auto ordinal = i == 0 ? "first" : i == 1 ? "second" : i == 2 ? "third" : std::to_string(i + 1) + "th";
                return {TypeCheckResult::Kind::DataTypeMismatch, "UNEXPECTED_INPUT_TYPE", {{"paramIndex", ordinal}, {"requiredType", quote_json(params[i].native_type.ToString())},
                    {"inputSql", quote_json(values[i]->sql())}, {"inputType", quote_json(actual.native_type.ToString())}}};
            }
        }
        return {};
    }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "Call"; }
    std::string simple_string(int32_t limit = 25) const override {
        auto access = CurrentAccess::get(); std::string name;
        if (const auto resolved = access.cast<const ResolvedProcedure>(procedure())) {
            name = procedure_description::quote_if_needed(resolved->catalog()->name());
            for (const auto &part : resolved->identifier()->name_space()) name += '.' + procedure_description::quote_if_needed(part);
            name += '.' + procedure_description::quote_if_needed(resolved->identifier()->name());
        } else if (const auto unresolved = access.cast<const UnresolvedProcedure>(procedure())) {
            for (const auto &part : unresolved->name_parts()) { if (!name.empty()) name += '.'; name += procedure_description::quote_if_needed(part); }
        } else throw std::invalid_argument("CALL procedure name requires resolved or unresolved procedure");
        std::string arguments; const auto values = args();
        for (size_t i = 0; i < values.size(); ++i) { if (i == diagnostic_field_count(limit)) { if (i) arguments += ", "; arguments += "..."; break; } if (i) arguments += ", "; arguments += values[i]->simple_string(sql::internal::SQLConf::get()->max_to_string_fields()); }
        return "Call " + name + '(' + arguments + ')';
    }
    std::string arg_string(int32_t limit) const override { return simple_string(limit); }
    std::string code_arguments() const override { return procedure()->as_code() + ',' + args_text(false) + ',' + (execute() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"procedure", procedure()->to_json()}, {"args", args_text(true)}, {"execute", execute() ? "true" : "false"}}; }
    Ptr stage_for_explain() const override { auto access = CurrentAccess::get(); return NodeFactory<Call>::make(access, procedure(), args(), false); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return args(); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("CALL requires one procedure child"); auto access = CurrentAccess::get(); return NodeFactory<Call>::make(access, children.front(), args(), execute());
    }
    Ptr copy_with_expressions(Expressions expressions) const override { auto access = CurrentAccess::get(); return NodeFactory<Call>::make(access, procedure(), std::move(expressions), execute()); }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const Call &>(plan); const auto lhs = args(), rhs = other.args();
        if (execute() != other.execute() || lhs.size() != rhs.size()) return false;
        for (size_t i = 0; i < lhs.size(); ++i) if (!lhs[i]->fast_equals(*rhs[i])) return false; return true;
    }
    size_t parameter_hash() const override { size_t hash = execute(); for (auto arg : args()) hash = hash * 31U + arg->hash_code(); return hash; }
private:
    std::string args_text(bool json) const { std::string text = "["; for (auto arg : args()) { if (text.size() > 1) text += ','; text += json ? arg->to_json() : arg->as_code(); } return text + ']'; }
    PlanningFields<Stored, bool> fields_;
};
} // namespace lemo::catalyst
