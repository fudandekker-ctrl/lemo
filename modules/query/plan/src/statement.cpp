#include "lemo/plan/statement.hpp"
#include "lemo/common/wire_text.hpp"
#include "lemo/plan/native_analysis.hpp"
#include "lemo/plan/native_subquery.hpp"
#include <algorithm>
#include <iomanip>
#include <sstream>
#include <set>
namespace lemo {
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(std::string("statement: ") + message);
}
}
NativeQuery rewrite_files_query(const SourceBinding &target) {
    validate_source_binding(target);
    TableDefinition definition;
    definition.schema = target.source_schema;
    definition.snapshot = target.snapshot;
    NativeQuery query;
    query.relational = LogicalPlan{{{1, target.source_name, "rewrite_input", std::move(definition)}}};
    NativeQueryBlock block;
    NativeQueryInput input;
    input.source = 1;
    input.alias = "rewrite_input";
    input.schema = query.relational->relations.front().definition.schema;
    block.inputs.push_back(std::move(input));
    block.joins.push_back({1});
    block.join_root = 1;
    block.output_schema = block.inputs.front().schema;
    for (const auto &field : target.source_schema)
        block.projections.push_back({field.name, bind_column(1, "rewrite_input", block.output_schema, field.name)});
    query.native_root = 1;
    query.native_blocks.push_back(std::move(block));
    return query;
}
NativeQuery import_files_query(const SourceBinding &target) {
    auto input = target;
    input.source_name = "__lemo_file_import";
    input.snapshot.reset();
    return rewrite_files_query(input);
}
LogicalSchema statement_query_schema(const NativeQuery &p) {
    validate_native_query(p);
    return p.native_blocks.at(p.native_root-1).output_schema;
}
std::vector<Expression> overwrite_scope_literals(const NativeQuery &query) {
    validate_native_query(query);
    require((!query.relational || query.relational->relations.empty()) &&
        query.native_blocks.size() == 1 && query.native_root == 1, "overwrite scope cannot read sources");
    const auto &block = query.native_blocks.front();
    require(block.kind == NativeQueryKind::Select && block.inputs.size() == 1 &&
        !block.filter && !block.having && !block.aggregation && !block.distinct &&
        !block.has_slice && block.order.empty() && block.windows.empty() &&
        block.groups.empty() && block.grouping_sets.empty() && block.distinct_on.empty() &&
        block.subqueries.empty() && !block.project_set && block.projections.size() == 1 &&
        block.aggregates.empty(), "overwrite scope must be an unfiltered VALUES declaration");
    const auto &input = block.inputs.front();
    const auto projection = native_transparent_analysis_expression(block.projections.front().expression);
    require(input.kind == NativeQueryInputKind::Values && input.schema.size() == 1 &&
        !input.query && !input.generator && !input.rows.empty() && input.rows.size() <= 10000 &&
        projection && projection->kind == ExpressionKind::Column &&
        projection->column_id == input.schema.front().id, "overwrite requires one VALUES column");
    std::vector<Expression> result;
    for (const auto &row : input.rows) {
        require(row.size() == 1, "overwrite scope row width");
        auto value = native_transparent_analysis_expression(row.front());
        while (value && value->kind == ExpressionKind::Cast && value->children.size() == 1)
            value = native_transparent_analysis_expression(value->children.front());
        if (value && value->kind == ExpressionKind::Scalar && value->name == "__lemo_native_analysis_numeric") {
            require(value->children.size() == 1 && value->children.front()->kind == ExpressionKind::TextLiteral &&
                value->children.front()->children.empty(), "overwrite numeric literal signature");
            validate_native_analysis_numeric(value->children.front()->name);
            value = value->children.front();
        }
        require(value && value->children.empty() &&
            (value->kind == ExpressionKind::Integer || value->kind == ExpressionKind::Null ||
             value->kind == ExpressionKind::BooleanLiteral || value->kind == ExpressionKind::TextLiteral ||
             value->kind == ExpressionKind::DateLiteral || value->kind == ExpressionKind::DecimalLiteral ||
             value->kind == ExpressionKind::DoubleLiteral), "overwrite scope requires literals and casts");
        result.push_back(row.front());
    }
    return result;
}
namespace {
void validate_statement_body(const StatementPlan &s, const LogicalSchema &output) {
    require(!s.preserve_import_file || s.import_files.size()==1,"preserved import requires exactly one file");
    if (!s.import_files.empty()) {
        require(s.insert_target && !s.cow_delete && !s.cow_update && !s.overwrite_scope &&
            s.overwrite_partitions.empty() && s.rewrite_files.empty() && !s.rewrite_partition,
            "file import cannot combine write modes");
        require(s.import_files.size() <= 10000, "file import input occurrence limit");
        for (const auto &file : s.import_files)
            require(!file.empty() && file.size() <= 4096 && file.find('\0') == file.npos &&
                (file.front() == '/' || file.rfind("file:///",0) == 0 || file.rfind("hdfs://",0) == 0 || file.rfind("s3://",0) == 0),
                "file import requires absolute local or HDFS paths");
        require(encode_native_query(s.query) == encode_native_query(import_files_query(*s.insert_target)),
            "file import must copy the complete declared input");
    }
    if (s.overwrite_scope) {
        require(s.insert_target && s.overwrite_partitions.empty() && !s.cow_delete &&
            s.rewrite_files.empty(), "typed overwrite cannot combine write modes");
        (void)overwrite_scope_literals(*s.overwrite_scope);
    }
    require(!s.rewrite_partition || !s.rewrite_files.empty(), "rewrite partition requires fixed files");
    require(!s.cow_update || s.cow_delete.has_value(), "UPDATE requires equality");
    require(s.overwrite_partitions.size() <= 10000 &&
            std::set<int64_t>(s.overwrite_partitions.begin(), s.overwrite_partitions.end()).size() == s.overwrite_partitions.size(),
            "overwrite requires distinct BIGINT partition values");
    if (!s.insert_target) {
        require(!s.cow_delete && s.overwrite_partitions.empty() && s.rewrite_files.empty(), "overwrite requires an INSERT target");
        return;
    }
    const auto &target = *s.insert_target;
    if (!s.rewrite_files.empty()) {
        require(!s.cow_delete && s.overwrite_partitions.empty(), "rewrite cannot combine write modes");
        require(s.rewrite_files.size() >= 2 && s.rewrite_files.size() <= 32 &&
            std::set<std::string>(s.rewrite_files.begin(), s.rewrite_files.end()).size() == s.rewrite_files.size(),
            "rewrite requires 2 to 32 distinct files");
        for (const auto &file : s.rewrite_files)
            require(!file.empty() && file.size() <= 4096 && file.find('\0') == file.npos, "invalid rewrite file path");
        require(encode_native_query(s.query) == encode_native_query(rewrite_files_query(target)),
            "rewrite must copy the complete fixed source");
    }
    if (s.cow_delete) {
        require(s.overwrite_partitions.empty(), "DELETE cannot overwrite partitions");
        require(std::any_of(target.source_schema.begin(), target.source_schema.end(), [&](const auto &f) {
            return f.id == s.cow_delete->field_id && f.type.kind == LogicalTypeId::BigInt;
        }), "DELETE requires BIGINT field");
        require(s.query.native_blocks.size() == 1 && s.query.native_root == 1,
            "DELETE retained-row query must have one SELECT");
        const auto &block = s.query.native_blocks.front();
        require(block.kind == NativeQueryKind::Select && block.inputs.size() == 1 &&
            block.inputs.front().kind == NativeQueryInputKind::Existing &&
            block.inputs.front().source == 1 && !block.inputs.front().query &&
            block.joins.size() == 1 && block.join_root == 1 && block.joins.front().source == 1 &&
            !block.aggregation && !block.distinct && !block.has_slice && block.windows.empty() &&
            block.groups.empty() && block.grouping_sets.empty() && block.distinct_on.empty() &&
            block.subqueries.empty() && !block.project_set && !block.having &&
            block.projections.size() == target.source_schema.size()+s.cow_update, "invalid DELETE retained-row SELECT");
        const auto is_column = [](const Expression &e, uint32_t id) {
            return e && e->kind == ExpressionKind::Column && e->relation_id == 1 && e->column_id == id;
        };
        const auto is_match = [&](const Expression &match) {
            return match && match->kind == ExpressionKind::Compare && match->name == "=" &&
                match->children.size() == 2 && is_column(match->children[0], s.cow_delete->field_id) &&
                match->children[1]->kind == ExpressionKind::Integer &&
                match->children[1]->integer == s.cow_delete->value;
        };
        if (s.cow_update) {
            require(!block.filter && is_match(block.projections.back().expression), "invalid UPDATE match marker");
            unsigned assignments = 0;
            for (size_t i = 0; i < target.source_schema.size(); ++i) {
                const auto &column = target.source_schema[i];
                auto expression = block.projections[i].expression;
                if (is_column(expression,column.id)) continue;
                if (expression->kind == ExpressionKind::Cast && expression->children.size() == 1 &&
                    expression->type == column.type)
                    expression = expression->children.front();
                require(++assignments == 1 && column.id != s.cow_delete->field_id &&
                    expression->kind == ExpressionKind::Case && expression->children.size() == 3 &&
                    is_match(expression->children[0]) && is_column(expression->children[2],column.id),
                    "invalid UPDATE assignment");
                auto constant = expression->children[1];
                if (constant->kind == ExpressionKind::Cast && constant->children.size() == 1 &&
                    constant->type == column.type)
                    constant = constant->children.front();
                require(constant->kind == ExpressionKind::Integer || constant->kind == ExpressionKind::Null ||
                    constant->kind == ExpressionKind::BooleanLiteral || constant->kind == ExpressionKind::TextLiteral ||
                    constant->kind == ExpressionKind::DecimalLiteral || constant->kind == ExpressionKind::DoubleLiteral,
                    "UPDATE assignment must be constant");
            }
            require(assignments == 1, "missing UPDATE assignment");
        } else {
            for (size_t i = 0; i < block.projections.size(); ++i)
                require(is_column(block.projections[i].expression, target.source_schema[i].id),
                    "DELETE must preserve the complete row");
            const auto &keep = block.filter;
            require(keep && keep->kind == ExpressionKind::Scalar && keep->name == "distinct_from" &&
                keep->children.size() == 2, "DELETE requires a NULL-preserving filter");
            const auto &yes = keep->children[1];
            require(yes->kind == ExpressionKind::BooleanLiteral && yes->integer == 1 &&
                is_match(keep->children[0]), "DELETE filter differs from the write predicate");
        }
    }
    validate_source_binding(target);
    require(target.snapshot && target.snapshot->catalog_revision < INT64_MAX,
            "INSERT requires fixed target binding");
    if (s.cow_update) require(output.back().type.kind == LogicalTypeId::Boolean, "UPDATE marker must be BOOLEAN");
    require(output.size() == target.source_schema.size()+s.cow_update, "INSERT output width mismatch");
    for (size_t i = 0; i < target.source_schema.size(); ++i)
        require(output[i].type == target.source_schema[i].type, "INSERT output type mismatch");
}
} // namespace
void validate_statement(const StatementPlan &s) {
    validate_statement_body(s, statement_query_schema(s.query));
}
std::string encode_statement(const StatementPlan &s) {
    validate_statement(s);
    if (!s.insert_target) return encode_native_query(s.query); // Preserve the SELECT wire contract.
    std::ostringstream out;
    out << "LEMO_STATEMENT " << (s.preserve_import_file ? 10 : !s.import_files.empty() ? 9 : s.overwrite_scope ? 8 : s.rewrite_partition ? 7 : !s.rewrite_files.empty() ? 6 : s.cow_update ? 5 : s.cow_delete ? 4 : s.overwrite_partitions.empty() ? 2 : 3) << (!s.import_files.empty() ? " IMPORT " : !s.rewrite_files.empty() ? " REWRITE " : s.cow_update ? " UPDATE " : s.cow_delete ? " DELETE " : " INSERT ") << std::quoted(encode_native_query(s.query)) << ' '
        << std::quoted(encode_source_binding(*s.insert_target));
    if (!s.import_files.empty()) {
        out << ' ' << s.import_files.size();
        for (const auto &file : s.import_files) out << ' ' << std::quoted(file);
    }
    if (s.overwrite_scope) out << ' ' << std::quoted(encode_native_query(*s.overwrite_scope));
    if (s.rewrite_partition) out << ' ' << *s.rewrite_partition;
    if (!s.rewrite_files.empty()) {
        out << ' ' << s.rewrite_files.size();
        for (const auto &file : s.rewrite_files) out << ' ' << std::quoted(file);
    }
    if (!s.overwrite_partitions.empty()) {
        out << ' ' << s.overwrite_partitions.size();
        for (const auto key : s.overwrite_partitions) out << ' ' << key;
    }
    if (s.cow_delete) out << ' ' << s.cow_delete->field_id << ' ' << s.cow_delete->value;
    const auto wire = out.str();
    require(wire.size() <= 512 * 1024, "statement size limit");
    return wire;
}
StatementPlan decode_statement(const std::string &wire) {
    if (wire.rfind("LEMO_STATEMENT", 0) != 0) return {decode_native_query(wire), {}};
    require(wire.size() <= 512 * 1024, "statement size limit");
    std::istringstream in(wire); std::string magic, version, command;
    in >> magic >> version >> command;
    require(magic == "LEMO_STATEMENT" && (((version == "2" || version == "3" || version == "8") && command == "INSERT") || (version == "4" && command == "DELETE") || (version == "5" && command == "UPDATE") || ((version == "6" || version == "7") && command == "REWRITE") || ((version == "9" || version == "10") && command == "IMPORT")), "statement version/command");
    StatementPlan s{decode_native_query(wire_text::quoted(in)), decode_source_binding(wire_text::quoted(in))};
    s.preserve_import_file = version == "10";
    if (version == "9" || version == "10") {
        size_t count = 0;
        require(bool(in >> count) && count > 0 && count <= 10000, "import file count");
        for (size_t i = 0; i < count; ++i) s.import_files.push_back(wire_text::quoted(in));
    }
    if (version == "8") s.overwrite_scope = decode_native_query(wire_text::quoted(in));
    if (version == "7") require(bool(in >> s.rewrite_partition.emplace()), "missing rewrite partition");
    if (version == "6" || version == "7") {
        size_t count = 0;
        require(bool(in >> count) && count >= 2 && count <= 32, "rewrite file count");
        for (size_t i = 0; i < count; ++i) s.rewrite_files.push_back(wire_text::quoted(in));
    }
    if (version == "3") {
        size_t count = 0;
        require(bool(in >> count) && count > 0 && count <= 10000, "overwrite partition count");
        s.overwrite_partitions.resize(count);
        for (auto &key : s.overwrite_partitions) require(bool(in >> key), "overwrite partition value");
    }
    s.cow_update = version == "5";
    if (version == "4" || s.cow_update) {
        auto &predicate = s.cow_delete.emplace();
        require(bool(in >> predicate.field_id >> predicate.value), "invalid DELETE equality");
    }
    wire_text::finish(in);
    // The query decoder has already validated the root and output schema.
    validate_statement_body(s, s.query.native_blocks.at(s.query.native_root - 1).output_schema);
    return s;
}
} // namespace lemo
