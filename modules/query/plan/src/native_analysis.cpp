#include "lemo/plan/native_analysis.hpp"
#include "lemo/common/wire_text.hpp"
#include "lemo/plan/native_scalar.hpp"
#include <map>
#include <set>
#include <sstream>
#include <iomanip>

namespace lemo {
namespace {
void require(bool value,const char *message){if(!value)throw std::invalid_argument(std::string("native analysis: ")+message);}
void validate_analysis_purpose(const NativeAnalysisRequest &request) {
    require(request.query.native_analysis_only,"expected analysis-only template");
}
void text(const std::string &value,size_t limit,bool empty=false){
    require((empty || !value.empty()) && value.size()<=limit && value.find('\0')==std::string::npos,"invalid text");
    for(unsigned char c:value)require(c>=32 && c!=127,"control character in text");
}
void inferred(const NativeInferredType &type){
    text(type.kernel_type,4096);
    if (type.public_type) {
        const auto expected = type_sql(*type.public_type);
        require(type.kernel_type == expected, "public type differs from kernel type");
    }
}
void write_type(std::ostream &out,const NativeInferredType &type){
    out<<type.id<<' '<<std::quoted(type.kernel_type)<<' '<<bool(type.public_type);
    if(type.public_type)out<<' '<<unsigned(type.public_type->kind)<<' '<<type.public_type->precision<<' '<<type.public_type->scale;
    out<<'\n';
}
struct Reader {
    std::istringstream in;
    explicit Reader(const std::string &wire):in(wire){require(wire.size()<=512*1024 && wire.find('\0')==std::string::npos,"wire limit/NUL");}
    std::string token(){std::string value;require(bool(in>>value),"truncated input");return value;}
    void tag(const char *value){require(token()==value,"unexpected field");}
    uint32_t number(uint32_t max=UINT32_MAX){return wire_text::integer(token(),max);}
    std::string quoted(size_t limit){auto value=wire_text::quoted(in);require(value.size()<=limit && value.find('\0')==std::string::npos,"text limit/NUL");return value;}
    NativeInferredType type(){NativeInferredType value;value.id=number();value.kernel_type=quoted(4096);if(number(1)){LogicalType type{static_cast<LogicalTypeId>(number(unsigned(LogicalTypeId::Last))),number(38),number(38)};validate_table_scalar(type);value.public_type=type;}return value;}
    size_t entries = 0;
    AnalysisExpression expression(unsigned depth = 0) {
        require(depth < 64 && ++entries <= 100000, "projection limits");
        tag("node");
        AnalysisExpression e{static_cast<ExpressionKind>(number(unsigned(ExpressionKind::Last)))};
        if (number(1)) {
            e.declaration = LogicalType{static_cast<LogicalTypeId>(number(unsigned(LogicalTypeId::Last))),
                                        number(38), number(38)};
            validate_table_scalar(*e.declaration);
        }
        e.name = quoted(16384);
        const auto literal = token();
        const auto end = literal.data() + literal.size();
        const auto parsed = std::from_chars(literal.data(), end, e.integer);
        require(parsed.ec == std::errc{} && parsed.ptr == end, "invalid literal or observation ID");
        e.relation_id = number();
        e.column_id = number();
        const auto count = number(10000);
        for (uint32_t i = 0; i < count; ++i) e.children.push_back(expression(depth + 1));
        return e;
    }
};

using E = ExpressionKind;
void write_node(std::ostream &out, const AnalysisExpression &e) {
    out << "node " << unsigned(e.kind) << ' ' << bool(e.declaration);
    if (e.declaration)
        out << ' ' << unsigned(e.declaration->kind) << ' ' << e.declaration->precision << ' ' << e.declaration->scale;
    out << ' ' << std::quoted(e.name) << ' ' << e.integer << ' ' << e.relation_id << ' ' << e.column_id
        << ' ' << e.children.size() << '\n';
}
void write_tree(std::ostream &out, const AnalysisExpression &e) {
    write_node(out, e);
    for (const auto &child : e.children) write_tree(out, child);
}

struct ProjectionValidator {
    std::map<uint32_t, const LogicalField *> fields;
    std::map<std::string, size_t> semantics;
    std::map<uint32_t, size_t> observations;
    std::map<size_t, uint32_t> ids;
    size_t entries = 0;

    // Intern bottom-up, eliding observation wrappers from identity.
    size_t check(const AnalysisExpression &e, unsigned depth = 0) {
        const auto n = e.children.size();
        require(depth < 64 && ++entries <= 100000 && n <= 10000, "projection limits");
        require(e.name.size() <= 16384 && e.name.find('\0') == std::string::npos, "projection text");
        const bool observer = e.kind == E::Scalar && e.name == "__lemo_native_analysis_expression";
        const bool numeric = e.kind == E::Scalar && e.name == "__lemo_native_analysis_numeric";
        const bool typed = e.kind == E::Column || e.kind == E::Cast || e.kind == E::Null || e.kind == E::Integer ||
            e.kind == E::DecimalLiteral || e.kind == E::DoubleLiteral || e.kind == E::BooleanLiteral || e.kind == E::TextLiteral;
        require(typed == bool(e.declaration), "missing declaration or pretyped computation");
        if (typed) validate_table_scalar(*e.declaration);
        require(e.kind == E::Column || (!e.relation_id && !e.column_id), "unexpected field reference");
        require(observer || e.kind == E::Integer || e.kind == E::BooleanLiteral || !e.integer, "unexpected integer");
        require(e.name.empty() || e.kind == E::Column || e.kind == E::Scalar || e.kind == E::Compare ||
                e.kind == E::DecimalLiteral || e.kind == E::DoubleLiteral || e.kind == E::TextLiteral, "unexpected name");
        switch (e.kind) {
        case E::Column: {
            const auto field = fields.find(e.column_id);
            require(!n && e.relation_id == 1 && field != fields.end() && field->second->name == e.name &&
                    field->second->type == *e.declaration, "column signature");
            break;
        }
        case E::Integer: {
            using T = LogicalTypeId;
            const auto k = e.declaration->kind;
            require(!n && (k == T::TinyInt || k == T::SmallInt || k == T::Integer || k == T::BigInt ||
                    k == T::UTinyInt || k == T::USmallInt || k == T::UInteger || k == T::UBigInt), "integer signature");
            break;
        }
        case E::DecimalLiteral: require(!n && e.declaration->kind == LogicalTypeId::Decimal, "decimal signature"); break;
        case E::DoubleLiteral:
            require(!n && (e.declaration->kind == LogicalTypeId::Double || e.declaration->kind == LogicalTypeId::Float),
                    "floating literal signature");
            break;
        case E::BooleanLiteral:
            require(!n && e.declaration->kind == LogicalTypeId::Boolean && (e.integer == 0 || e.integer == 1),
                    "boolean signature");
            break;
        case E::TextLiteral: require(!n && e.declaration->kind == LogicalTypeId::Varchar, "text signature"); break;
        case E::Null: require(!n, "NULL arity"); break;
        case E::Cast: require(n == 1, "cast arity"); break;
        case E::Compare:
            require(n == 2 && (e.name == "=" || e.name == "<>" || e.name == "<" || e.name == ">" ||
                    e.name == "<=" || e.name == ">="), "comparison signature");
            break;
        case E::Subtract: require(n == 1 || n == 2, "minus arity"); break;
        case E::Add: case E::Multiply: case E::Divide: require(n == 2, "binary arity"); break;
        case E::Coalesce: require(n, "coalesce arity"); break;
        case E::Case: require(n >= 3 && n % 2, "case arity"); break;
        case E::Scalar:
            if (observer) {
                require(n == 1 && e.integer > 0 && e.integer <= UINT32_MAX, "observation signature");
                const auto child = check(e.children.front(), depth + 1);
                const auto id = uint32_t(e.integer);
                require(observations.emplace(id, child).first->second == child &&
                        ids.emplace(child, id).first->second == id, "conflicting observation identity");
                return child;
            }
            if (numeric) {
                require(n == 1 && e.children.front().kind == E::TextLiteral, "numeric literal signature");
                validate_native_analysis_numeric(e.children.front().name);
            } else require(analysis_projection_function(e.name, n), "invalid projection function");
            break;
        default: throw std::invalid_argument("unsupported analysis projection");
        }
        std::ostringstream key;
        write_node(key, e);
        for (const auto &child : e.children) key << check(child, depth + 1) << ' ';
        return semantics.emplace(key.str(), semantics.size()).first->second;
    }
};

void validate_projections(const NativeAnalysisRequest &request) {
    if (request.projections.empty()) return;
    require(analysis_projection_scope(request.query) && request.projections.size() <= 10000, "projection scope");
    const auto &block = request.query.native_blocks.front();
    require(block.projections.empty() && block.output_schema.empty(), "duplicate projection lists");
    ProjectionValidator validator;
    if (!block.inputs.empty())
        for (const auto &field : block.inputs.front().schema) validator.fields.emplace(field.id, &field);
    std::set<uint32_t> ids;
    std::set<std::string> names;
    for (const auto &p : request.projections) {
        require(p.id && ids.insert(p.id).second && !p.name.empty() && p.name.size() <= 16384 &&
                p.name.find('\0') == std::string::npos && names.insert(p.name).second, "invalid projection identity");
        validator.check(p.expression);
    }
}
}

void validate_analysis_fields(const LogicalSchema &fields) {
    require(!fields.empty() && fields.size() <= 10000, "analysis schema width");
    std::set<uint32_t> ids;
    std::set<std::string> names;
    for (const auto &field : fields) {
        if (field.type != pg_numeric_family) validate_table_scalar(field.type);
        require(field.id && ids.insert(field.id).second && !field.name.empty() &&
                field.name.find('\0') == std::string::npos && names.insert(field.name).second,
                "invalid analysis field identity");
    }
}

bool analysis_projection_scope(const NativeQuery &query) {
    if (!query.native_analysis_only || query.dialect != NativeQueryDialect::Postgres174V1 ||
        query.native_blocks.size() != 1 || !query.relational) return false;
    const auto &b = query.native_blocks.front();
    if (b.kind != NativeQueryKind::Select || b.inputs.size() > 1 || b.filter || b.having || b.aggregation ||
        !b.groups.empty() || !b.grouping_sets.empty() || !b.aggregates.empty() || !b.windows.empty() ||
        b.distinct || !b.distinct_on.empty() || !b.order.empty() || b.has_slice || b.project_set ||
        !b.subqueries.empty() || b.is_cte_definition() || b.recursive || b.parent ||
        b.inputs.size() != query.relational->relations.size()) return false;
    if (b.inputs.empty()) return b.joins.empty();
    const auto &input = b.inputs.front();
    return input.kind == NativeQueryInputKind::Existing && input.source == 1 && !input.query && !input.sample &&
        !input.lateral && b.joins.size() == 1 && b.joins.front().source == 1 && !b.joins.front().condition;
}

bool analysis_projection_function(const std::string &name, size_t arity) {
    if (name.rfind("__lemo_", 0) == 0) return false;
    switch (native_scalar_contract(name, arity).family) {
    case ScalarFamily::Absolute: case ScalarFamily::NumericIntegral: case ScalarFamily::Round:
    case ScalarFamily::Truncate: case ScalarFamily::Modulo: return true;
    default: return false;
    }
}

void validate_native_analysis(const NativeAnalysisRequest &request) {
    validate_analysis_purpose(request);
    validate_native_composition(request.query);
    validate_projections(request);
}
std::string encode_native_analysis(const NativeAnalysisRequest &request) {
    validate_analysis_purpose(request);
    const auto context = encode_native_composition(request.query);
    validate_projections(request);
    std::ostringstream out;
    out << "LEMO_NATIVE_ANALYSIS 2 " << std::quoted(context) << "\nprojections " << request.projections.size() << '\n';
    for (const auto &p : request.projections) {
        out << "projection " << p.id << ' ' << std::quoted(p.name) << '\n';
        write_tree(out, p.expression);
    }
    auto result = out.str();
    require(result.size() <= 512*1024, "request wire limit");
    return result;
}
NativeAnalysisRequest decode_native_analysis(const std::string &wire) {
    Reader reader(wire);
    reader.tag("LEMO_NATIVE_ANALYSIS");
    require(reader.number(2) == 2, "unsupported request version");
    NativeAnalysisRequest request{decode_native_composition(reader.quoted(512*1024), true)};
    reader.tag("projections");
    const auto count = reader.number(10000);
    for (uint32_t i = 0; i < count; ++i) {
        reader.tag("projection");
        request.projections.push_back({reader.number(), reader.quoted(16384), reader.expression()});
    }
    wire_text::finish(reader.in);
    validate_projections(request);
    return request;
}
void validate_native_analysis_result(const NativeAnalysisResult &result){
    require(result.fields.size()<=10000 && result.expressions.size()<=100000,"result dimensions");
    for(const auto &field:result.fields){text(field.name,16384);require(!field.type.id,"result field must not carry observer identity");inferred(field.type);}
    uint32_t previous=0;for(const auto &type:result.expressions){require(type.id>previous,"observer result IDs must be sorted and unique");previous=type.id;inferred(type);}
}
std::string encode_native_analysis_result(const NativeAnalysisResult &result){
    validate_native_analysis_result(result);std::ostringstream out;out<<"LEMO_NATIVE_ANALYSIS_RESULT 1\nfields "<<result.fields.size()<<'\n';
    for(const auto &field:result.fields){out<<"field "<<std::quoted(field.name)<<' ';write_type(out,field.type);}
    out<<"expressions "<<result.expressions.size()<<'\n';for(const auto &type:result.expressions){out<<"expression ";write_type(out,type);}out<<"end\n";auto wire=out.str();require(wire.size()<=512*1024,"result wire limit");return wire;
}
NativeAnalysisResult decode_native_analysis_result(const std::string &wire){
    require(wire.size()<=512*1024,"result wire limit");Reader reader(wire);reader.tag("LEMO_NATIVE_ANALYSIS_RESULT");require(reader.number(1)==1,"unsupported result version");reader.tag("fields");auto count=reader.number(10000);NativeAnalysisResult result;
    for(uint32_t i=0;i<count;++i){reader.tag("field");auto name=reader.quoted(16384);result.fields.push_back({std::move(name),reader.type()});}
    reader.tag("expressions");count=reader.number(100000);for(uint32_t i=0;i<count;++i){reader.tag("expression");result.expressions.push_back(reader.type());}reader.tag("end");wire_text::finish(reader.in);validate_native_analysis_result(result);return result;
}
} // namespace lemo
