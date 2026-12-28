#include "lemo/frontend/pg_bridge.h"
#include "pg_plan_handle.hpp"
#include "lemo/plan/statement.hpp"
#include "lemo/plan/native_aggregate.hpp"
#include "lemo/plan/native_range.hpp"
#include "lemo/plan/native_analysis.hpp"
#include <charconv>
#include <algorithm>
#include <cstring>
#include <optional>
#include <set>
#include <sstream>
#include <functional>

namespace lemo {
namespace {
void require(bool ok,const char *message){if(!ok)throw std::invalid_argument(message);}
std::string text(const char *s){require(s && std::strlen(s)<=16384,"invalid PG adapter text");return s;}
// PG supplies a type family even when NUMERIC has no typmod. Keep that
// absence distinct from an explicit NUMERIC(38,0) until composition export.
std::optional<LogicalType> pg_declaration(uint32_t kind, uint32_t precision, uint32_t scale) {
    require(kind <= unsigned(LogicalTypeId::Last), "unsupported PG adapter type");
    const auto id = static_cast<LogicalTypeId>(kind);
    require(scalar_mapping(id) != nullptr, "unsupported PG adapter type");
    if (id != LogicalTypeId::Decimal) return LogicalType{id};
    if (!precision) {
        require(!scale, "PG numeric scale without precision");
        return std::nullopt;
    }
    const LogicalType declared{id, precision, scale};
    validate_table_scalar(declared);
    return declared;
}

LogicalType composition_type(const std::optional<LogicalType> &declaration) {
    // Concrete execution and unconstrained numeric conversion boundaries.
    return declaration.value_or(LogicalType{LogicalTypeId::Decimal, 38, 0});
}

LogicalType result_descriptor(const std::optional<LogicalType> &declaration, bool analysis) {
    return analysis ? declaration.value_or(pg_numeric_family) : composition_type(declaration);
}

// A single PG node under construction. Children have already been exported.
// No second expression tree or local arithmetic inference is needed.
struct PgScalar {
    ExpressionKind kind;
    std::optional<LogicalType> declaration;
    std::string name{};
    int64_t integer = 0;
    std::vector<Expression> children{};

    Expression into_composition(bool analysis) && {
        const bool computation = kind != ExpressionKind::Cast && kind != ExpressionKind::Null &&
            kind != ExpressionKind::Integer && kind != ExpressionKind::BooleanLiteral && kind != ExpressionKind::DoubleLiteral;
        const auto type = result_descriptor(declaration, analysis && computation);
        if (!analysis && kind == ExpressionKind::Subtract && children.size() == 1) {
            // The synthetic zero belongs to the composition encoding only.
            children.insert(children.begin(), std::make_shared<const BoundExpression>(
                BoundExpression{ExpressionKind::Integer, type, false, 0, 0, {}, {}, 0, {}}));
        }
        return std::make_shared<const BoundExpression>(BoundExpression{
            kind, type, true, 0, 0, {}, std::move(name), integer, std::move(children)});
    }
};

Expression observed_expression(const LemoPgExpr &observer, Expression child) {
    const auto declared = pg_declaration(observer.type, observer.precision, observer.scale);
    require(observer.type == unsigned(child->type.kind) && (!declared || *declared == child->type),
            "native analysis observer signature/context");
    // An observer names a child, never a new conversion or result type.
    return std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Scalar, child->type, true, 0, 0, {}, observer.value, observer.slot, {child}});
}
ExpressionKind arithmetic_kind(const LemoPgExpr &e) {
    const auto op = text(e.value);
    require(op == "+" || op == "-" || op == "*" || op == "/", "unsupported native arithmetic operator");
    require(e.children == 2 || ((op == "+" || op == "-") && e.children == 1), "native arithmetic arity");
    return op == "+" ? ExpressionKind::Add : op == "-" ? ExpressionKind::Subtract :
           op == "*" ? ExpressionKind::Multiply : ExpressionKind::Divide;
}

// Typed inputs can include a concrete conversion from the PG storage domain.
AnalysisExpression declared_input(const Expression &e) {
    AnalysisExpression input{e->kind, e->type, e->name, e->integer, e->relation_id, e->column_id};
    for (const auto &child : e->children) input.children.push_back(declared_input(child));
    return input;
}

struct Adapter {
    const LemoPgQuery &q;
    std::vector<SourceBinding> seeds;
    unsigned entries=0;
    bool analysis_only=false;
    std::vector<LogicalSchema> native_schemas;
    uint32_t native_block_index=0,native_subquery_rhs=0;
    explicit Adapter(const LemoPgQuery &query,bool analysis=false):q(query),analysis_only(analysis){
        require(q.native_blocks && q.sources<=128 && (!q.sources || q.bindings) && q.native_block,"invalid PG query dimensions");
        for(uint32_t i=0;i<q.sources;++i){auto seed=decode_source_binding(text_wire(q.bindings[i]));seeds.push_back(std::move(seed));}
    }
    static std::string text_wire(const char *wire){require(wire && std::strlen(wire)<=512*1024,"invalid binding wire size");return wire;}
    void visit(const LemoPgExpr *e,unsigned depth){require(e && depth<64 && ++entries<=100000 && e->children<=10000 && (!e->children || e->args),"PG expression limits");}
    // The field is already resolved by position against the validated scope.
    // A derived slot may still have only a PG family during analysis.
    BoundExpression scoped_column(uint32_t relation, const LogicalField &field) const {
        return {ExpressionKind::Column, field.type, true, relation, field.id,
                "s" + std::to_string(relation), field.name, 0, {}};
    }
    Expression native_expression(const LemoPgExpr *e,unsigned depth=0){
        visit(e,depth);
        return visited_expression(e, depth);
    }
    Expression visited_expression(const LemoPgExpr *e, unsigned depth) {
        if(e->kind==LEMO_PG_SCALAR && e->value && !std::strcmp(e->value,"__lemo_native_series_value")){
            require(q.native_blocks && native_block_index && e->slot && !e->relation && !e->children,"native ProjectSet marker ABI");
            const auto &block=q.native_block[native_block_index-1];
            require(block.project_set && block.additional_project_sets<=31 && (!block.additional_project_sets || block.additional_project_set),"native ProjectSet layer ABI");
            uint32_t slot=e->slot;const LemoPgNativeProjectSet *owner=nullptr;
            for(uint32_t layer=0;layer<=block.additional_project_sets;++layer){const auto &set=layer?block.additional_project_set[layer-1]:*block.project_set;
                require(set.additional_generators<=31,"native ProjectSet width ABI");
                if(slot<=1+set.additional_generators){owner=&set;break;}slot-=1+set.additional_generators;
            }
            require(owner,"native ProjectSet marker slot ABI");
            const auto declared = pg_declaration(e->type, e->precision, e->scale);
            return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Scalar,
                composition_type(declared), owner->additional_generators != 0, 0, 0, {}, e->value, e->slot, {}});
        }
        if(e->kind==LEMO_PG_SCALAR && e->value &&
            (!std::strcmp(e->value,"__lemo_native_outer_ref") || !std::strcmp(e->value,"__lemo_native_subquery") || !std::strcmp(e->value,"__lemo_native_subquery_column"))) {
            require(q.native_blocks && e->slot && !e->relation,"native scoped subquery ABI identity");
            PgScalar value{ExpressionKind::Scalar, pg_declaration(e->type, e->precision, e->scale), e->value, e->slot};
            if(value.name=="__lemo_native_outer_ref") {
                require(e->children==1 && e->args[0] && e->args[0]->kind==LEMO_PG_COLUMN && e->slot<=64,"native outer reference ABI shape");
                auto owner=native_block_index;for(uint32_t level=0;level<e->slot;++level){require(owner && owner<=q.native_blocks,"native outer reference ABI depth");owner=q.native_block[owner-1].parent;}require(owner && owner<=q.native_blocks,"native outer reference ABI owner");
                const auto &block=q.native_block[owner-1];const auto &column=*e->args[0];require(column.relation && column.relation<=block.inputs && block.input,"native outer reference ABI input");
                const auto &input=block.input[column.relation-1];auto schema=composition_schema(input.schema,input.fields);
                require(column.slot && column.slot<=schema.size() && unsigned(schema[column.slot-1].type.kind)==column.type && column.type==e->type,"native outer reference ABI column");
                auto bound = scoped_column(column.relation, schema[column.slot-1]);
                value.declaration=bound.type;value.children={std::make_shared<const BoundExpression>(std::move(bound))};
            } else {
                require(!e->children,"native subquery reference ABI arity");
                if(value.name=="__lemo_native_subquery_column") {
                    require(native_subquery_rhs && native_subquery_rhs<=q.native_blocks,"native quantified column ABI context");const auto &rhs=q.native_block[native_subquery_rhs-1];
                    auto schema=composition_schema(rhs.schema,rhs.outputs);require(e->slot<=schema.size() && unsigned(schema[e->slot-1].type.kind)==e->type,"native quantified column ABI type");value.declaration=schema[e->slot-1].type;
                }
            }
            return std::move(value).into_composition(analysis_only);
        }
        if(e->kind==LEMO_PG_COLUMN) {
            require(e->relation && e->relation<=native_schemas.size() && e->slot && e->slot<=native_schemas[e->relation-1].size(),"native scoped column position");
            const auto &schema=native_schemas[e->relation-1];const auto &field=schema[e->slot-1];
            const auto widened=widened_integer_type(field.type);
            if(unsigned(field.type.kind)!=e->type && unsigned(widened.kind)!=e->type)
                throw std::invalid_argument("native scoped column type: source="+type_sql(field.type)+" reference="+
                    type_sql(composition_type(pg_declaration(e->type,e->precision,e->scale))));
            auto value = scoped_column(e->relation, field);
            auto result=std::make_shared<const BoundExpression>(std::move(value));
            // PG carries compact/unsigned sources in its existing lossless
            // signed domain; keep the fixed source Schema and cast the value.
            return unsigned(field.type.kind)==e->type?result:cast_expression(std::move(result),widened);
        }
        if (e->kind == LEMO_PG_WINDOW || e->kind == LEMO_PG_NATIVE_AGGREGATE) {
            const bool window = e->kind == LEMO_PG_WINDOW;
            require(!e->children && e->slot, window ? "native window reference" : "native aggregate reference");
            return PgScalar{ExpressionKind::Scalar, pg_declaration(e->type, e->precision, e->scale),
                window ? "__lemo_native_window" : "__lemo_native_aggregate", e->slot}.into_composition(analysis_only);
        }
        if(e->kind==LEMO_PG_SCALAR && e->value && std::strcmp(e->value,"__lemo_native_analysis_numeric")==0){
            require(e->type==1 && e->precision==(analysis_only ? 0u : 38u) && !e->scale && e->children==1 && e->args[0] && e->args[0]->kind==LEMO_PG_TEXT && e->args[0]->type==3 && !e->args[0]->children,"native analysis numeric ABI signature");
            auto lexeme = text(e->args[0]->value);
            validate_native_analysis_numeric(lexeme);
            BoundExpression value{ExpressionKind::Scalar, result_descriptor(std::nullopt, analysis_only),
                                  true, 0, 0, {}, "__lemo_native_analysis_numeric", 0, {}};
            value.children.push_back(std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false,0,0,{},lexeme,0,{}}));return std::make_shared<const BoundExpression>(std::move(value));
        }
        if(e->kind==LEMO_PG_SCALAR && e->value && std::strcmp(e->value,"__lemo_native_analysis_expression")==0){
            require(analysis_only && e->children == 1 && e->slot, "native analysis observer ABI signature/context");
            return observed_expression(*e, native_expression(e->args[0], depth + 1));
        }
        if(e->kind==LEMO_PG_SCALAR && e->value && std::strcmp(e->value,"__lemo_native_range_numeric")==0){
            require(e->type==1 && e->precision==38 && !e->scale && e->children==1 && e->args[0] && e->args[0]->kind==LEMO_PG_TEXT && e->args[0]->type==3 && !e->args[0]->children,"native RANGE numeric ABI signature");
            BoundExpression value{ExpressionKind::Scalar,{LogicalTypeId::Decimal,38,0},true};value.name="__lemo_native_range_numeric";
            value.children.push_back(std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false,0,0,{},canonical_native_range_numeric(text(e->args[0]->value)),0,{}}));
            return std::make_shared<const BoundExpression>(std::move(value));
        }
        if(e->kind==LEMO_PG_GROUPING){
            require(e->children>=1 && e->children<=31 && e->type==unsigned(LogicalTypeId::Integer),"native GROUPING signature");
            BoundExpression value{ExpressionKind::Scalar,{LogicalTypeId::Integer},false};value.name="__lemo_native_grouping";
            for(uint32_t i=0;i<e->children;++i)value.children.push_back(native_expression(e->args[i],depth+1));
            return std::make_shared<const BoundExpression>(std::move(value));
        }
        if(e->kind==LEMO_PG_NUMERIC_WIDEN){require(e->children==1,"native numeric cast arity");return native_expression(e->args[0],depth+1);}
        PgScalar value{ExpressionKind::Null, pg_declaration(e->type, e->precision, e->scale)};
        if(e->kind==LEMO_PG_CAST && e->type==unsigned(LogicalTypeId::Decimal) && e->children==1 &&
            e->args[0] && e->args[0]->kind==LEMO_PG_DECIMAL) {
            // Export the existing CAST directly from canonical text. A Portal's
            // particular value must not narrow an explicit numeric target.
            BoundExpression source{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false,0,0,{},text(e->args[0]->value),0,{}};
            return cast_expression(std::make_shared<const BoundExpression>(std::move(source)),composition_type(value.declaration));
        }
        for(uint32_t i=0;i<e->children;++i)value.children.push_back(native_expression(e->args[i],depth+1));
        switch(e->kind){
        case LEMO_PG_INTEGER:{value.kind=ExpressionKind::Integer;const auto literal=text(e->value);const auto parsed=std::from_chars(literal.data(),literal.data()+literal.size(),value.integer);require(parsed.ec==std::errc{} && parsed.ptr==literal.data()+literal.size(),"native integer literal");break;}
        case LEMO_PG_NULL:break;
        case LEMO_PG_BOOLEAN:value.kind=ExpressionKind::BooleanLiteral;require(text(e->value)=="t" || text(e->value)=="f","native boolean literal");value.integer=text(e->value)=="t";break;
        case LEMO_PG_DATE:
        case LEMO_PG_TEXT: {
            const auto literal=text(e->value);
            require(value.declaration.has_value(), "native text literal type");
            const auto target=*value.declaration;
            require(e->kind!=LEMO_PG_DATE || target.kind==LogicalTypeId::Date,"native date literal type");
            require(target.kind==LogicalTypeId::Varchar || target.kind==LogicalTypeId::Date || target.kind==LogicalTypeId::Uuid ||
                target.kind==LogicalTypeId::Blob || target.kind==LogicalTypeId::Timestamp || target.kind==LogicalTypeId::Time ||
                target.kind==LogicalTypeId::TimestampTz,"native text literal type");
            BoundExpression source{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false,0,0,{},literal,0,std::move(value.children)};
            return cast_expression(std::make_shared<const BoundExpression>(std::move(source)),target);
        }
        case LEMO_PG_DOUBLE:value.kind=ExpressionKind::DoubleLiteral;value.name=text(e->value);break;
        case LEMO_PG_DECIMAL: {
            const auto literal=text(e->value);
            require(e->type == unsigned(LogicalTypeId::Decimal), "native decimal literal type");
            if(value.declaration) {
                BoundExpression source{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false,0,0,{},literal,0,{}};
                return cast_expression(std::make_shared<const BoundExpression>(std::move(source)),*value.declaration);
            }
            if(literal.find('.')!=std::string::npos)return decimal_expression(literal);
            // The admitted unconstrained integral NUMERIC parameter domain is
            // DECIMAL(38,0), including values without a decimal point.
            BoundExpression source{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false,0,0,{},literal,0,{}};
            return cast_expression(std::make_shared<const BoundExpression>(std::move(source)),{LogicalTypeId::Decimal,38,0});
        }
        case LEMO_PG_COMPARE:value.kind=ExpressionKind::Compare;value.name=text(e->value);break;
        case LEMO_PG_AND:value.kind=ExpressionKind::And;break;
        case LEMO_PG_OR:value.kind=ExpressionKind::Or;break;
        case LEMO_PG_IS_NULL:value.kind=ExpressionKind::IsNull;break;
        case LEMO_PG_IS_NOT_NULL:value.kind=ExpressionKind::IsNotNull;break;
        case LEMO_PG_CAST:
            value.kind=ExpressionKind::Cast;
            if(e->value) value.name=text(e->value);
            break;
        case LEMO_PG_COALESCE:value.kind=ExpressionKind::Coalesce;break;
        case LEMO_PG_CASE:value.kind=ExpressionKind::Case;break;
        case LEMO_PG_SCALAR:value.kind=ExpressionKind::Scalar;value.name=text(e->value);break;
        case LEMO_PG_ARITHMETIC:
            value.kind = arithmetic_kind(*e);
            if (value.children.size() == 1 && value.kind == ExpressionKind::Add) return value.children.front();
            break;
        default:throw std::invalid_argument("unsupported native Query value expression");
        }
        return std::move(value).into_composition(analysis_only);
    }
    // Pick the descriptor before binding. Unsupported shapes stay in the
    // complete relational request. Invalid declarations never trigger a retry.
    std::optional<AnalysisExpression> projection_node(const LemoPgExpr *e, unsigned depth = 0) {
        visit(e, depth);
        using E = ExpressionKind;
        const auto declared = pg_declaration(e->type, e->precision, e->scale);
        AnalysisExpression node{E::Null};
        switch (e->kind) {
        case LEMO_PG_COLUMN: case LEMO_PG_NULL: case LEMO_PG_INTEGER: case LEMO_PG_DECIMAL:
        case LEMO_PG_DOUBLE: case LEMO_PG_BOOLEAN: case LEMO_PG_TEXT: case LEMO_PG_DATE:
            require(!e->children, "native projection leaf arity");
            if (!declared && e->kind != LEMO_PG_COLUMN && e->kind != LEMO_PG_DECIMAL) return {};
            return declared_input(visited_expression(e, depth));
        case LEMO_PG_CAST:
            if (!declared || (e->value && *e->value)) return {};
            require(e->children == 1 && e->args[0], "native projection CAST operand");
            if (declared->kind == LogicalTypeId::Decimal && e->args[0]->kind == LEMO_PG_DECIMAL) {
                return declared_input(visited_expression(e, depth));
            }
            node.kind = E::Cast;
            node.declaration = declared;
            break;
        case LEMO_PG_NUMERIC_WIDEN:
            require(e->children == 1, "native numeric cast arity");
            return projection_node(e->args[0], depth + 1);
        case LEMO_PG_COMPARE:
            require(e->children == 2, "native projection comparison arity");
            node.kind = E::Compare;
            node.name = text(e->value);
            break;
        case LEMO_PG_CASE: node.kind = E::Case; break;
        case LEMO_PG_COALESCE: node.kind = E::Coalesce; break;
        case LEMO_PG_ARITHMETIC:
            node.kind = arithmetic_kind(*e);
            if (e->children == 1 && node.kind == E::Add) return projection_node(e->args[0], depth + 1);
            break;
        case LEMO_PG_SCALAR:
            node.kind = E::Scalar;
            node.name = text(e->value);
            if (node.name == "__lemo_native_analysis_expression") {
                require(e->slot && e->children == 1 && e->args[0], "native projection observer signature");
                const auto &raw = *e->args[0];
                auto child = projection_node(&raw, depth + 1);
                if (!child) return {};
                const auto hint = child->declaration ? child->declaration :
                    pg_declaration(raw.type, raw.precision, raw.scale);
                require(e->type == (hint ? unsigned(hint->kind) : raw.type) && (!declared || declared == hint),
                        "native analysis observer signature/context");
                node.integer = e->slot;
                node.children.push_back(std::move(*child));
                return node;
            } else if (node.name == "__lemo_native_analysis_numeric") {
                require(e->type == 1 && !e->precision && !e->scale && e->children == 1 && e->args[0] &&
                        e->args[0]->kind == LEMO_PG_TEXT && e->args[0]->type == 3, "native analysis numeric ABI signature");
            } else if (!analysis_projection_function(node.name, e->children)) return {};
            break;
        default: return {};
        }
        for (uint32_t i = 0; i < e->children; ++i) {
            auto child = projection_node(e->args[i], depth + 1);
            if (!child) return {};
            node.children.push_back(std::move(*child));
        }
        return node;
    }

    bool projection_batch(const LemoPgNativeBlock &b, std::vector<AnalysisProjection> &batch) {
        require(b.schema, "missing analysis projection schema");
        const auto start = entries;
        for (uint32_t i = 0; i < b.outputs; ++i) {
            const auto &field = b.schema[i];
            (void)pg_declaration(field.type, field.precision, field.scale);
            auto name = text(b.target[i].name);
            require(name == text(field.name), "analysis projection name");
            auto root = projection_node(b.target[i].expression);
            if (!root) {
                entries = start;
                batch.clear();
                return false;
            }
            batch.push_back({field.id, std::move(name), std::move(*root)});
        }
        return true;
    }

    LogicalSchema composition_schema(const LemoPgField *fields, uint32_t count, bool allow_empty = false,
                                     const std::vector<BoundProjection> *projections = nullptr) {
        require((allow_empty || count) && count<=10000 && (!count || fields),"native scoped Schema dimensions");LogicalSchema schema;
        require(!projections || (analysis_only && projections->size() == count), "native analysis projection count");
        for (uint32_t i = 0; i < count; ++i) {
            const auto &f = fields[i];
            const auto declared = pg_declaration(f.type, f.precision, f.scale);
            require(analysis_only || declared, "invalid DECIMAL precision/scale");
            // A PG output declaration is also the signature seen by derived
            // inputs and subqueries. Its typmod can differ in presence from
            // the expression's (implicit relabel or unconstrained CAST).
            auto type = result_descriptor(declared, analysis_only);
            if (projections) {
                // Preserve existing domain changes (e.g. wide integer SUM).
                const auto projected = (*projections)[i].expression->type;
                if (type.kind != projected.kind) type = projected;
            }
            schema.push_back({f.id, text(f.name), type, bool(f.nullable)});
        }
        if (!schema.empty()) {
            if (analysis_only) validate_analysis_fields(schema);
            else validate_schema(schema);
        }
        return schema;
    }
    NativeQueryGenerator native_generator(const LemoPgNativeGenerator &g){
        require((g.type==0 || g.type==5) && g.ordinality<=1 && g.start && g.end && g.step,"native generator ABI dimensions");
        return {LogicalType{static_cast<LogicalTypeId>(g.type)},native_expression(g.start),native_expression(g.end),native_expression(g.step),bool(g.ordinality)};
    }
    NativeQuery composition_build(std::vector<AnalysisProjection> *batch = nullptr) {
        require(q.native_binder_values<=1 && q.native_binder_types<=1,"native relation/VALUES/Binder marker");
        require(q.native_block && q.native_blocks<=128 && q.native_root==q.native_blocks,"native block dimensions");
        NativeQuery result;
        result.dialect = NativeQueryDialect::Postgres174V1;
        result.native_analysis_only=analysis_only;result.native_root=q.native_root;result.relational=LogicalPlan{};
        for(uint32_t i=0;i<q.sources;++i){TableDefinition source;source.schema=seeds[i].source_schema;source.snapshot=seeds[i].snapshot;result.relational->relations.push_back({i+1,seeds[i].source_name,"s"+std::to_string(i+1),source});}
        for(uint32_t n=0;n<q.native_blocks;++n){native_block_index=n+1;const auto &b=q.native_block[n];NativeQueryBlock out;require(b.recursive<=1,"native recursive UNION ABI");out.recursive=b.recursive;require(b.with_ties<=1,"native WITH TIES marker ABI");out.with_ties=b.with_ties;
            require(b.kind<=6 && b.inputs<=32 && b.joins<=63 && b.outputs<=10000 && b.groups<=10000 && b.orders<=10000,"native block ABI limits");
            require((!b.inputs || b.input) && (!b.joins || b.join) && (!b.groups || b.group) && (!b.orders || b.order) && (b.kind || !b.outputs || b.target),"native block ABI arrays");
            out.kind=static_cast<NativeQueryKind>(b.kind);out.left=b.left;out.right=b.right;out.aggregation=b.aggregation;out.distinct=b.distinct;require(b.cte_mode>=LEMO_PG_CTE_NONE && b.cte_mode<=LEMO_PG_CTE_ORDINARY,"native CTE classification ABI");out.materialized=b.cte_mode==LEMO_PG_CTE_MATERIALIZED;out.ordinary_cte=b.cte_mode==LEMO_PG_CTE_ORDINARY;out.join_root=b.join_root;
            const bool analyze_projections = analysis_only && !b.kind;
            if (!analyze_projections) out.output_schema = composition_schema(b.schema, b.outputs, true);
            native_schemas.clear();
            for(uint32_t i=0;i<b.inputs;++i){const auto &input=b.input[i];auto schema=composition_schema(input.schema,input.fields,input.query!=0);native_schemas.push_back(schema);NativeQueryInput value{input.source,input.query,text(input.alias),std::move(schema)};
                require(input.kind<=3 && input.rows<=10000 && (!input.rows || input.values) && input.infer_numeric_columns<=10000 && (!input.infer_numeric_columns || input.infer_numeric_column),"native input ABI dimensions");value.kind=static_cast<NativeQueryInputKind>(input.kind);
                require(input.lateral<=1,"native input lateral ABI");value.lateral=input.lateral;value.loop=input.loop;
                if(input.sample){require(input.sample->method==1 && input.sample->percentage,"native BERNOULLI sample ABI");value.sample=NativeQuerySample{native_expression(input.sample->percentage),input.sample->repeatable?native_expression(input.sample->repeatable):Expression{}};}
                if(input.generator){value.generator=native_generator(*input.generator);}
                require(input.additional_generators<=31 && (!input.additional_generators || input.additional_generator),"input generator array ABI dimensions");for(uint32_t slot=0;slot<input.additional_generators;++slot)value.additional_generators.push_back(native_generator(input.additional_generator[slot]));
                require(uint64_t(input.rows)*input.fields<=10000,"native VALUES ABI cell budget");

                for(uint32_t row=0;row<input.rows;++row){std::vector<Expression> cells;for(uint32_t col=0;col<input.fields;++col)cells.push_back(native_expression(input.values[row*input.fields+col]));value.rows.push_back(std::move(cells));}
                for(uint32_t col=0;col<input.infer_numeric_columns;++col)value.infer_numeric_columns.push_back(input.infer_numeric_column[col]);out.inputs.push_back(std::move(value));}
            const auto project_set=[&](const LemoPgNativeProjectSet &value){
                require(value.phase<=3 && value.additional_generators<=31 && (!value.additional_generators || value.additional_generator),"native ProjectSet layer ABI dimensions");
                NativeQueryProjectSet set{native_generator(value.generator),static_cast<NativeQueryProjectSetPhase>(value.phase)};
                for(uint32_t i=0;i<value.additional_generators;++i)set.additional_generators.push_back(native_generator(value.additional_generator[i]));return set;
            };
            require(b.additional_project_sets<=31 && (!b.additional_project_sets || (b.project_set && b.additional_project_set)),"native ProjectSet layers ABI dimensions");
            if(b.project_set)out.project_set=project_set(*b.project_set);
            for(uint32_t layer=0;layer<b.additional_project_sets;++layer)out.additional_project_sets.push_back(project_set(b.additional_project_set[layer]));
            if(b.kind)native_schemas.push_back(out.output_schema);
            for(uint32_t i=0;i<b.joins;++i){const auto &j=b.join[i];out.joins.push_back({j.source,j.left,j.right,static_cast<NativeJoinKind>(j.kind),j.condition?native_expression(j.condition):Expression{}});}
            if(b.filter)out.filter=native_expression(b.filter);if(b.having)out.having=native_expression(b.having);
            for(uint32_t i=0;i<b.groups;++i)out.groups.push_back(native_expression(b.group[i]));
            for(uint32_t i=0;i<b.orders;++i)out.order.push_back({native_expression(b.order[i].expression),bool(b.order[i].descending),bool(b.order[i].nulls_first)});
            require(b.windows<=10000 && (!b.windows || b.window),"native window ABI dimensions");
            for(uint32_t i=0;i<b.windows;++i){const auto &w=b.window[i];NativeQueryWindow window;
                require(w.arguments<=100 && w.partitions<=10000 && w.orders<=10000 && (!w.arguments || w.argument) && (!w.partitions || w.partition) && (!w.orders || w.order),"native window ABI arrays");
                window.function=text(w.function);
                window.type = result_descriptor(pg_declaration(w.type, w.precision, w.scale), analysis_only);
                for(uint32_t j=0;j<w.arguments;++j)window.arguments.push_back(native_expression(w.argument[j]));
                for(uint32_t j=0;j<w.partitions;++j)window.partitions.push_back(native_expression(w.partition[j]));
                for(uint32_t j=0;j<w.orders;++j)window.order.push_back({native_expression(w.order[j].expression),bool(w.order[j].descending),bool(w.order[j].nulls_first)});
                window.start=static_cast<NativeWindowBoundary>(w.start);window.end=static_cast<NativeWindowBoundary>(w.end);window.start_offset=w.start_offset;window.end_offset=w.end_offset;
                window.frame_unit=static_cast<NativeWindowFrameUnit>(w.frame_unit);window.exclusion=static_cast<NativeWindowExclusion>(w.exclusion);
                if(w.filter)window.filter=native_expression(w.filter);
                if(w.start_expression)window.start_expression=native_expression(w.start_expression);
                if(w.end_expression)window.end_expression=native_expression(w.end_expression);
                std::function<CalendarOffset(const LemoPgCalendarOffset *,unsigned)> calendar=[&](const LemoPgCalendarOffset *v,unsigned depth){
                    require(v && depth<64 && v->operation<=6 && v->arguments<=2 && (!v->arguments || v->args),"native calendar ABI dimensions");CalendarOffset out{v->months,v->days,v->micros,v->infinity};out.operation=v->operation;if(v->factor)out.factor=native_expression(v->factor);for(uint32_t j=0;j<v->arguments;++j)out.arguments.push_back(calendar(v->args[j],depth+1));return out;
                };
                if(w.start_calendar)window.start_calendar=calendar(w.start_calendar,0);if(w.end_calendar)window.end_calendar=calendar(w.end_calendar,0);

                out.windows.push_back(std::move(window));
            }
            require(b.aggregates<=10000 && (!b.aggregates || b.aggregate),"native aggregate ABI dimensions");
            for(uint32_t i=0;i<b.aggregates;++i){const auto &a=b.aggregate[i];NativeQueryAggregate aggregate;
                require(a.arguments<=100 && (!a.arguments || a.argument),"native aggregate ABI arrays");
                aggregate.function=text(a.function);
                aggregate.type = result_descriptor(pg_declaration(a.type, a.precision, a.scale), analysis_only);
                aggregate.distinct=bool(a.distinct);
                for(uint32_t j=0;j<a.arguments;++j)aggregate.arguments.push_back(native_expression(a.argument[j]));
                if(a.filter)aggregate.filter=native_expression(a.filter);
                out.aggregates.push_back(std::move(aggregate));
            }
            require(b.grouping_sets<=4096 && (!b.grouping_sets || (b.grouping_set_sizes && b.grouping_set)),"native grouping sets ABI dimensions");
            for(uint32_t i=0;i<b.grouping_sets;++i){require(b.grouping_set_sizes[i]<=b.groups && (!b.grouping_set_sizes[i] || b.grouping_set[i]),"native grouping set ABI array");std::vector<uint32_t> set;for(uint32_t j=0;j<b.grouping_set_sizes[i];++j)set.push_back(b.grouping_set[i][j]);out.grouping_sets.push_back(std::move(set));}
            require(b.distinct_on<=10000 && (!b.distinct_on || b.distinct_on_expression),"native DISTINCT ON ABI dimensions");
            for(uint32_t i=0;i<b.distinct_on;++i)out.distinct_on.push_back(native_expression(b.distinct_on_expression[i]));

            require(b.parent<=128 && b.subqueries<=10000 && (!b.subqueries || b.subquery),"native subquery ABI dimensions");out.parent=b.parent;
            for(uint32_t i=0;i<b.subqueries;++i){const auto &s=b.subquery[i];require(s.kind<=3,"native subquery ABI kind");native_subquery_rhs=s.query;out.subqueries.push_back({static_cast<NativeQuerySubqueryKind>(s.kind),s.query,s.test?native_expression(s.test):Expression{}});native_subquery_rhs=0;}

            if(b.limit_expression)out.limit_expression=native_expression(b.limit_expression);if(b.offset_expression)out.offset_expression=native_expression(b.offset_expression);
            out.has_slice=b.has_slice;if(b.has_limit)out.limit=b.limit;out.offset=b.offset;result.native_blocks.push_back(std::move(out));
            if (!b.kind) {
                if (batch && q.native_blocks == 1 && b.outputs && analysis_projection_scope(result) &&
                    projection_batch(b, *batch)) continue;
                auto &block = result.native_blocks.back();
                for (uint32_t i = 0; i < b.outputs; ++i)
                    block.projections.push_back({text(b.target[i].name), native_expression(b.target[i].expression)});
                if (analyze_projections)
                    block.output_schema = composition_schema(b.schema, b.outputs, true, &block.projections);
            }
        }
        if (!analysis_only) validate_native_query(result);
        return result;
    }


};
void error(LemoPgError *out,const char *state,const char *message) noexcept {
    if(!out)return;std::strncpy(out->sqlstate,state,5);out->sqlstate[5]=0;std::strncpy(out->message,message,4096);out->message[4096]=0;
}
template<class F> void *guard(LemoPgError *out,F action) noexcept {
    try{return action();}catch(const std::bad_alloc &){error(out,"53200","frontend allocation failed");}
    catch(const std::invalid_argument &e){error(out,"0A000",e.what());}catch(const std::exception &e){error(out,"XX000",e.what());}catch(...){error(out,"XX000","unknown frontend exception");}return nullptr;
}
PlanHandle *handle(NativeQuery plan){
    auto result=std::make_unique<PlanHandle>();result->wire=encode_native_query(plan);
    result->schema=statement_query_schema(plan);
    result->plan=std::move(plan);return result.release();
}
}
} // namespace lemo
extern "C" {
void *lemo_pg_decode_plan(const char *wire,LemoPgError *error){return lemo::guard(error,[&]()->void *{
    auto statement=lemo::decode_statement(lemo::Adapter::text_wire(wire));
    auto p=std::unique_ptr<lemo::PlanHandle>(lemo::handle(std::move(statement.query)));
    if(statement.insert_target){p->schema.clear();p->wire=wire;}
    return p.release();
});}
void *lemo_pg_delete_plan(const char *query,const char *target,const char *field,int64_t value,int updating,LemoPgError *error) {
    return lemo::guard(error,[&]()->void * {
        lemo::StatementPlan statement{lemo::decode_native_query(lemo::Adapter::text_wire(query)),
            lemo::decode_source_binding(lemo::Adapter::text_wire(target))};
        const auto &schema = statement.insert_target->source_schema;
        const auto column = std::find_if(schema.begin(), schema.end(), [&](const auto &f) { return f.name == field; });
        lemo::require(column != schema.end(), "DELETE field missing");
        statement.cow_delete = lemo::StatementPlan::DeleteEquality{column->id,value};
        statement.cow_update = updating;
        const auto wire = lemo::encode_statement(statement);
        auto plan = std::unique_ptr<lemo::PlanHandle>(lemo::handle(std::move(statement.query)));
        plan->schema.clear();
        plan->wire = wire;
        return plan.release();
    });
}
void *lemo_pg_insert_plan(const char *query,const char *target,const char *partitions,LemoPgError *error){return lemo::guard(error,[&]()->void *{
    lemo::StatementPlan statement{lemo::decode_native_query(lemo::Adapter::text_wire(query)),
                                  lemo::decode_source_binding(lemo::Adapter::text_wire(target))};
    constexpr char overwrite_query_prefix[] = "LEMO_NATIVE_QUERY ";
    if (partitions && std::strncmp(partitions, overwrite_query_prefix, sizeof(overwrite_query_prefix) - 1) == 0) {
        statement.overwrite_scope = lemo::decode_native_query(partitions);
    } else if (partitions) {
        std::istringstream keys(partitions);
        int64_t key;
        while (keys >> key) statement.overwrite_partitions.push_back(key);
        lemo::require(keys.eof() && !statement.overwrite_partitions.empty(), "invalid overwrite partition list");
    }
    const auto wire=lemo::encode_statement(statement);
    auto p=std::unique_ptr<lemo::PlanHandle>(lemo::handle(std::move(statement.query)));
    p->schema.clear();p->wire=wire;return p.release();
});}
void *lemo_pg_binding(const char *wire,LemoPgError *error){return lemo::guard(error,[&]()->void *{
    auto binding=lemo::decode_source_binding(lemo::Adapter::text_wire(wire));
    auto p=std::make_unique<lemo::PlanHandle>();p->schema=binding.source_schema;
    p->wire=lemo::encode_source_binding(binding);p->binding=std::move(binding);return p.release();
});}
void *lemo_pg_adapt_native_query(const LemoPgQuery *q,LemoPgError *error){return lemo::guard(error,[&]()->void *{
    lemo::require(q && q->native_blocks && q->sources<=128,"native Query requires scoped blocks");
    return lemo::handle(lemo::Adapter(*q).composition_build());
});}
void *lemo_pg_adapt_native_analysis(const LemoPgQuery *q,LemoPgError *error){return lemo::guard(error,[&]()->void *{
    lemo::require(q && q->native_blocks, "native analysis requires scoped query");
    lemo::NativeAnalysisRequest request;
    request.query = lemo::Adapter(*q, true).composition_build(&request.projections);
    auto result = std::make_unique<lemo::PlanHandle>();
    result->wire = lemo::encode_native_analysis(request);
    result->plan = std::move(request.query);
    return result.release();
});}
void *lemo_pg_native_analysis_result(const char *wire,LemoPgError *error){return lemo::guard(error,[&]()->void *{
    lemo::require(wire && std::strlen(wire)<=512*1024,"native analysis result wire limit");return new lemo::NativeAnalysisResult(lemo::decode_native_analysis_result(wire));
});}
uint32_t lemo_pg_native_analysis_field_count(const void *p){return p?static_cast<const lemo::NativeAnalysisResult *>(p)->fields.size():0;}
uint32_t lemo_pg_native_analysis_expression_count(const void *p){return p?static_cast<const lemo::NativeAnalysisResult *>(p)->expressions.size():0;}
int lemo_pg_native_analysis_field(const void *p,uint32_t index,LemoPgField *out,const char **kernel_type,int *has_public_type){
    if(!p || !out || !kernel_type || !has_public_type)return 0;const auto &fields=static_cast<const lemo::NativeAnalysisResult *>(p)->fields;if(index>=fields.size())return 0;const auto &f=fields[index];*out={};out->id=index+1;out->name=f.name.c_str();out->nullable=1;*kernel_type=f.type.kernel_type.c_str();*has_public_type=bool(f.type.public_type);if(f.type.public_type){out->type=unsigned(f.type.public_type->kind);out->precision=f.type.public_type->precision;out->scale=f.type.public_type->scale;}return 1;
}
int lemo_pg_native_analysis_expression(const void *p,uint32_t index,LemoPgField *out,const char **kernel_type,int *has_public_type){
    if(!p || !out || !kernel_type || !has_public_type)return 0;const auto &types=static_cast<const lemo::NativeAnalysisResult *>(p)->expressions;if(index>=types.size())return 0;const auto &f=types[index];*out={};out->id=f.id;out->name="";out->nullable=1;*kernel_type=f.kernel_type.c_str();*has_public_type=bool(f.public_type);if(f.public_type){out->type=unsigned(f.public_type->kind);out->precision=f.public_type->precision;out->scale=f.public_type->scale;}return 1;
}
void lemo_pg_native_analysis_result_free(void *p){delete static_cast<lemo::NativeAnalysisResult *>(p);}
int lemo_pg_native_signature(const char *cached,const void *bound,LemoPgError *error){return lemo::guard(error,[&]()->void *{
    lemo::require(bound && cached && !static_cast<const lemo::PlanHandle *>(bound)->plan.native_analysis_only,"missing native signature or analysis template");
    const auto expected=lemo::decode_native_query(cached);
    const auto &actual=static_cast<const lemo::PlanHandle *>(bound)->plan;
    lemo::require(expected.dialect == actual.dialect, "parameter binding changed native query dialect");
    lemo::require(expected.relational && actual.relational &&
        expected.relational->relations.size()==actual.relational->relations.size(),
        "parameter binding changed native query/source signature");
    std::function<bool(const lemo::Expression &,const lemo::Expression &)> range_signature;
    range_signature=[&](const lemo::Expression &a,const lemo::Expression &b){
        if(!a || !b)return bool(a)==bool(b);
        // Fixed NUMERIC parameters use a typed NULL in the cached template,
        // and a text-to-DECIMAL literal carrier in this Portal. Both represent
        // one value at the same declared boundary, not a computation change.
        const auto fixed_numeric_value=[](const lemo::Expression &value){
            using E=lemo::ExpressionKind;
            if(value->type.kind!=lemo::LogicalTypeId::Decimal)return false;
            if((value->kind==E::Null || value->kind==E::DecimalLiteral) && value->children.empty())return true;
            if(value->kind!=E::Cast || value->children.size()!=1)return false;
            const auto &child=value->children[0];
            return child && child->children.empty() &&
                ((child->kind==E::TextLiteral && child->type.kind==lemo::LogicalTypeId::Varchar) ||
                 ((child->kind==E::Null || child->kind==E::DecimalLiteral) && child->type==value->type));
        };
        if(a->type==b->type && fixed_numeric_value(a) && fixed_numeric_value(b))return true;
        const auto typed_text_value = [](const lemo::Expression &value) {
            using E = lemo::ExpressionKind;
            using T = lemo::LogicalTypeId;
            const auto type = value->type.kind;
            if (type != T::Date && type != T::Uuid && type != T::Blob &&
                    type != T::Timestamp && type != T::Time && type != T::TimestampTz) return false;
            if (value->kind == E::Null) return value->children.empty();
            if (value->kind != E::Cast || value->children.size() != 1) return false;
            const auto &child = value->children.front();
            return child && child->kind == E::TextLiteral && child->type == lemo::LogicalType{T::Varchar} &&
                child->children.empty();
        };
        if (a->type == b->type && typed_text_value(a) && typed_text_value(b)) return true;
        if(a->type!=b->type || a->children.size()!=b->children.size() || a->relation_id!=b->relation_id || a->column_id!=b->column_id || a->qualifier!=b->qualifier)return false;
        const auto literal=[](lemo::ExpressionKind k){using E=lemo::ExpressionKind;return k==E::Null || k==E::Integer || k==E::BooleanLiteral || k==E::TextLiteral || k==E::DecimalLiteral || k==E::DoubleLiteral;};
        if(literal(a->kind) && literal(b->kind))return a->children.empty() && b->children.empty();
        if(a->kind!=b->kind || a->name!=b->name || a->integer!=b->integer)return false;
        if (a->kind == lemo::ExpressionKind::Scalar && (a->name == "like" || a->name == "not_like") &&
                a->children.size() == 3) {
            const auto &expected_escape = a->children[2];
            const auto &actual_escape = b->children[2];
            // A known escape is part of the prepared LIKE semantics. A typed
            // NULL placeholder can still receive the current Portal's value.
            if (expected_escape && expected_escape->kind == lemo::ExpressionKind::TextLiteral &&
                    (!actual_escape || actual_escape->kind != expected_escape->kind ||
                     actual_escape->name != expected_escape->name)) return false;
        }
        for(size_t j=0;j<a->children.size();++j)if(!range_signature(a->children[j],b->children[j]))return false;return true;
    };
    std::function<bool(const lemo::CalendarOffset &,const lemo::CalendarOffset &)> calendar_signature;
    calendar_signature=[&](const lemo::CalendarOffset &a,const lemo::CalendarOffset &b){
        if((a.operation<=1?0:a.operation)!=(b.operation<=1?0:b.operation) || a.arguments.size()!=b.arguments.size() || bool(a.factor)!=bool(b.factor))return false;
        if(a.factor && !range_signature(*a.factor,*b.factor))return false;
        for(size_t j=0;j<a.arguments.size();++j)if(!calendar_signature(a.arguments[j],b.arguments[j]))return false;return true;
    };
    const auto generator_signature=[&](const lemo::NativeQueryGenerator &a,const lemo::NativeQueryGenerator &b){return a.type==b.type && a.ordinality==b.ordinality && range_signature(a.start,b.start) && range_signature(a.end,b.end) && range_signature(a.step,b.step);};
    lemo::require(expected.native_root==actual.native_root && expected.native_blocks.size()==actual.native_blocks.size(),"parameter binding changed native scoped query count");
    for(size_t i=0;i<expected.native_blocks.size();++i){const auto &a=expected.native_blocks[i],&b=actual.native_blocks[i];
        lemo::require(a.kind==b.kind && a.left==b.left && a.right==b.right && a.materialized==b.materialized && a.ordinary_cte==b.ordinary_cte && a.distinct==b.distinct && a.aggregation==b.aggregation && a.inputs.size()==b.inputs.size() && a.joins.size()==b.joins.size() && a.join_root==b.join_root && a.output_schema==b.output_schema && a.groups.size()==b.groups.size() && a.grouping_sets==b.grouping_sets && a.order.size()==b.order.size() && a.has_slice==b.has_slice && bool(a.filter)==bool(b.filter) && bool(a.having)==bool(b.having),"parameter binding changed native block signature");
        lemo::require(a.projections.size() == b.projections.size(), "parameter binding changed native projection count");
        for (size_t j = 0; j < a.projections.size(); ++j) {
            lemo::require(a.projections[j].name == b.projections[j].name &&
                range_signature(a.projections[j].expression, b.projections[j].expression),
                "parameter binding changed native projection signature");
        }
        lemo::require(a.recursive==b.recursive,"parameter binding changed native recursive UNION signature");
        lemo::require(a.with_ties==b.with_ties,"parameter binding changed native WITH TIES signature");
        lemo::require(range_signature(a.limit_expression,b.limit_expression) && range_signature(a.offset_expression,b.offset_expression),"parameter binding changed native slice expression signature");
        lemo::require(a.project_set_size()==b.project_set_size(),"parameter binding changed ProjectSet layers");
        for(size_t layer=0;layer<a.project_set_size();++layer){const auto &left=a.project_set_at(layer),&right=b.project_set_at(layer);
            lemo::require(left.phase==right.phase && left.size()==right.size(),"parameter binding changed ProjectSet phase/width");
            for(size_t slot=0;slot<left.size();++slot)lemo::require(generator_signature(left.at(slot),right.at(slot)),"parameter binding changed ProjectSet generator");
        }
        lemo::require(a.parent==b.parent && a.subqueries.size()==b.subqueries.size(),"parameter binding changed native lexical subquery signature");
        for(size_t j=0;j<a.subqueries.size();++j){const auto &x=a.subqueries[j],&y=b.subqueries[j];lemo::require(x.kind==y.kind && x.query==y.query && range_signature(x.test,y.test),"parameter binding changed native subquery predicate signature");}
        lemo::require(a.distinct_on.size()==b.distinct_on.size(),"parameter binding changed native DISTINCT ON count");
        for(size_t j=0;j<a.distinct_on.size();++j)
            lemo::require(range_signature(a.distinct_on[j],b.distinct_on[j]),"parameter binding changed native DISTINCT ON key signature");
        lemo::require(a.aggregates.size()==b.aggregates.size(),"parameter binding changed native aggregate count");
        for(size_t j=0;j<a.aggregates.size();++j){const auto &x=a.aggregates[j],&y=b.aggregates[j];
            lemo::require(x.function==y.function && x.type==y.type && x.arguments.size()==y.arguments.size() &&
                x.distinct==y.distinct && bool(x.filter)==bool(y.filter),"parameter binding changed native aggregate signature");}
        lemo::require(a.windows.size()==b.windows.size(),"parameter binding changed native window count");
        for(size_t j=0;j<a.windows.size();++j){const auto &x=a.windows[j],&y=b.windows[j];lemo::require(x.function==y.function && x.type==y.type && x.arguments.size()==y.arguments.size() && x.partitions.size()==y.partitions.size() && x.order.size()==y.order.size() && x.start==y.start && x.end==y.end && x.frame_unit==y.frame_unit && x.exclusion==y.exclusion && bool(x.filter)==bool(y.filter),"parameter binding changed native window signature");lemo::require(range_signature(x.start_expression,y.start_expression) && range_signature(x.end_expression,y.end_expression) && bool(x.start_calendar)==bool(y.start_calendar) && bool(x.end_calendar)==bool(y.end_calendar) && (!x.start_calendar || calendar_signature(*x.start_calendar,*y.start_calendar)) && (!x.end_calendar || calendar_signature(*x.end_calendar,*y.end_calendar)),"parameter binding changed native RANGE declaration");for(size_t k=0;k<x.order.size();++k)lemo::require(x.order[k].descending==y.order[k].descending && x.order[k].nulls_first==y.order[k].nulls_first,"parameter binding changed native window order");}
        for(size_t j=0;j<a.inputs.size();++j){const auto &x=a.inputs[j],&y=b.inputs[j];
            lemo::require(x.source==y.source && x.query==y.query && x.alias==y.alias && x.schema==y.schema && x.lateral==y.lateral && x.loop==y.loop &&
                x.kind==y.kind && bool(x.generator)==bool(y.generator) && (!x.generator || generator_signature(*x.generator,*y.generator)) && x.rows.size()==y.rows.size() && x.infer_numeric_columns==y.infer_numeric_columns,
                "parameter binding changed native input signature");
            lemo::require(x.additional_generators.size()==y.additional_generators.size(),"parameter binding changed input generator count");
            for(size_t slot=0;slot<x.additional_generators.size();++slot)lemo::require(generator_signature(x.additional_generators[slot],y.additional_generators[slot]),"parameter binding changed input generator signature");
            lemo::require(bool(x.sample)==bool(y.sample) && (!x.sample ||
                (range_signature(x.sample->percentage,y.sample->percentage) && range_signature(x.sample->repeatable,y.sample->repeatable))),
                "parameter binding changed native sampling signature");
            for(size_t row=0;row<x.rows.size();++row){
                lemo::require(x.rows[row].size()==y.rows[row].size(),"parameter binding changed native VALUES row width");
                for(size_t column=0;column<x.rows[row].size();++column)
                    lemo::require(range_signature(x.rows[row][column],y.rows[row][column]),"parameter binding changed native VALUES cell signature");
            }
        }
        for(size_t j=0;j<a.joins.size();++j)lemo::require(a.joins[j].source==b.joins[j].source && a.joins[j].left==b.joins[j].left && a.joins[j].right==b.joins[j].right && a.joins[j].kind==b.joins[j].kind,"parameter binding changed native scoped Join signature");
        for(size_t j=0;j<a.order.size();++j)lemo::require(a.order[j].descending==b.order[j].descending && a.order[j].nulls_first==b.order[j].nulls_first,"parameter binding changed native scoped order signature");
    }
    for(size_t i=0;i<expected.relational->relations.size();++i) {
        const auto &a=expected.relational->relations[i],&b=actual.relational->relations[i];
        lemo::require(a.id==b.id && a.table==b.table && a.alias==b.alias && a.definition.schema==b.definition.schema,
            "parameter binding changed native source signature");
    }
    lemo::require(lemo::statement_query_schema(expected)==static_cast<const lemo::PlanHandle *>(bound)->schema,"parameter binding changed native result signature");
    return const_cast<void *>(bound);
})?1:0;}
const char *lemo_pg_plan_wire(const void *p){return p?static_cast<const lemo::PlanHandle *>(p)->wire.c_str():nullptr;}
const char *lemo_pg_source_name(const void *p){return p && static_cast<const lemo::PlanHandle *>(p)->binding?static_cast<const lemo::PlanHandle *>(p)->binding->source_name.c_str():nullptr;}
const char *lemo_pg_source_table_id(const void *p){
    if(!p)return "";const auto &binding=static_cast<const lemo::PlanHandle *>(p)->binding;
    return binding && binding->snapshot?binding->snapshot->table_id.c_str():"";
}
uint32_t lemo_pg_field_count(const void *p){return p && !static_cast<const lemo::PlanHandle *>(p)->plan.native_analysis_only?static_cast<const lemo::PlanHandle *>(p)->schema.size():0;}
int lemo_pg_field(const void *p,uint32_t index,LemoPgField *out){
    if(!p || !out || static_cast<const lemo::PlanHandle *>(p)->plan.native_analysis_only)return 0;const auto &schema=static_cast<const lemo::PlanHandle *>(p)->schema;if(index>=schema.size())return 0;
    const auto &f=schema[index];*out={f.id,unsigned(f.type.kind),f.type.precision,f.type.scale,f.nullable,f.name.c_str()};return 1;
}
void lemo_pg_plan_free(void *p){delete static_cast<lemo::PlanHandle *>(p);}
}
