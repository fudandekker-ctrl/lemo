#include "cspark/protocol/local_plan.hpp"
#include <algorithm>
#include <functional>
#include <map>
#include <set>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(std::string("local plan: ") + message);
}
bool numeric(DataType type) {
    return type.kind == TypeKind::Integer || type.kind == TypeKind::BigInt || type.kind == TypeKind::Decimal;
}
void expression(const Expression &e, const std::vector<const Schema *> &inputs, unsigned depth = 0) {
    require(e && depth < 64, "missing/deep expression");
    type_sql(e->type);
    require(e->qualifier.empty(), "SQL qualifier in local expression");
    for (const auto &child : e->children) expression(child, inputs, depth + 1);
    const auto arity = [&](size_t n) { require(e->children.size() == n, "expression arity"); };
    const auto boolean = [&] { require(e->type == DataType{TypeKind::Boolean}, "expected boolean result"); };
    if (e->kind == ExpressionKind::Column) {
        arity(0);
        require(e->relation_id < inputs.size(), "unknown child ordinal");
        const auto &schema = *inputs[e->relation_id];
        auto found = std::find_if(schema.begin(), schema.end(), [&](const auto &f) { return f.id == e->column_id; });
        require(found != schema.end(), "unknown stable field ID");
        require(found->type == e->type && found->nullable == e->nullable && found->name == e->name,
            "stale column schema");
        return;
    }
    require(!e->relation_id && !e->column_id, "field identity on non-column");
    switch (e->kind) {
    case ExpressionKind::Integer:
        arity(0); require((e->type.kind == TypeKind::Integer || e->type.kind == TypeKind::BigInt) && !e->nullable,
            "invalid integer literal");
        require(e->type.kind != TypeKind::Integer || (e->integer >= INT32_MIN && e->integer <= INT32_MAX), "integer overflow");
        break;
    case ExpressionKind::Null: arity(0); require(e->nullable, "non-null NULL literal"); break;
    case ExpressionKind::BooleanLiteral:
        arity(0); boolean(); require(!e->nullable && (e->integer==0 || e->integer==1) && e->name.empty(), "invalid boolean literal"); break;
    case ExpressionKind::TextLiteral:
        arity(0); require(e->type==DataType{TypeKind::Varchar} && !e->nullable && e->name.size()<=16384 && e->name.find('\0')==std::string::npos, "invalid text literal"); break;
    case ExpressionKind::DateLiteral:
        arity(0); require(date_expression(e->name)->type == e->type && !e->nullable, "date literal type"); break;
    case ExpressionKind::DecimalLiteral: {
        arity(0); require(e->type.kind == TypeKind::Decimal && !e->nullable && !e->name.empty() && e->name.size() <= 80, "decimal literal type");
        const auto start = e->name.front() == '-' ? 1u : 0u;
        auto dot = e->name.find('.'); const auto end = dot == std::string::npos ? e->name.size() : dot;
        require(end > start && (dot == std::string::npos || dot + 1 < e->name.size()), "decimal literal syntax");
        for (size_t i = start; i < e->name.size(); ++i)
            require(i == dot || (e->name[i] >= '0' && e->name[i] <= '9'), "decimal literal digits");
        auto first = start; while (first < end && e->name[first] == '0') ++first;
        require(end - first <= e->type.precision - e->type.scale &&
            (dot == std::string::npos || e->name.size() - dot - 1 <= e->type.scale), "decimal literal range");
        break;
    }
    case ExpressionKind::Compare:
        arity(2); boolean();
        require(e->children[0]->type == e->children[1]->type &&
            (e->name == "=" || e->name == "<>" || e->name == "<" || e->name == ">" || e->name == "<=" || e->name == ">="),
            "invalid comparison");
        require(e->nullable == (e->children[0]->nullable || e->children[1]->nullable), "comparison nullability");
        break;
    case ExpressionKind::And: case ExpressionKind::Or: {
        boolean(); require(e->children.size() >= 2, "boolean arity"); bool nullable = false;
        for (const auto &child : e->children) {
            require(child->type == DataType{TypeKind::Boolean}, "non-boolean child"); nullable |= child->nullable;
        }
        require(e->nullable == nullable, "boolean nullability"); break;
    }
    case ExpressionKind::IsNull: case ExpressionKind::IsNotNull:
        arity(1); boolean(); require(!e->nullable, "nullable null test"); break;
    case ExpressionKind::Coalesce: {
        require(e->children.size() >= 2, "coalesce arity"); bool nullable = true;
        for (const auto &child : e->children) {
            require(child->type == e->type, "coalesce requires explicit common type"); nullable &= child->nullable;
        }
        require(e->nullable == nullable, "coalesce nullability"); break;
    }
    case ExpressionKind::Cast:
        arity(1); require(numeric(e->type) && numeric(e->children[0]->type) && e->nullable == e->children[0]->nullable,
            "unsupported cast"); break;
    case ExpressionKind::Add: case ExpressionKind::Subtract: case ExpressionKind::Multiply:
        arity(2); require(numeric(e->type) && numeric(e->children[0]->type) && numeric(e->children[1]->type) &&
            (e->kind == ExpressionKind::Multiply || (e->children[0]->type == e->type && e->children[1]->type == e->type)),
            "arithmetic requires explicit calculation types");
        require(e->nullable == (e->children[0]->nullable || e->children[1]->nullable), "arithmetic nullability"); break;
    default: require(false, "unknown expression");
    }
}
void output_expression(const ColumnField &field, const Expression &e) {
    require(field.type == e->type && (field.nullable || !e->nullable), "output expression schema mismatch");
}
}
void validate_local_expression(const Expression &e, const std::vector<const Schema *> &inputs) {
    expression(e, inputs);
}
std::vector<uint32_t> validate_local_plan(const LocalPlan &plan) {
    require(plan.version == 1, "unsupported version");
    require(!plan.inputs.empty() && plan.inputs.size() <= 10000 && !plan.nodes.empty() && plan.nodes.size() <= 10000 &&
        !plan.outputs.empty() && plan.outputs.size() <= 10000, "invalid graph size");
    std::map<uint32_t, const Schema *> ports;
    for (const auto &port : plan.inputs) {
        validate_schema(port.schema); require(ports.emplace(port.id, &port.schema).second, "duplicate input port");
    }
    std::map<uint32_t, const LocalPlanNode *> nodes;
    for (const auto &node : plan.nodes) {
        validate_schema(node.schema); require(nodes.emplace(node.id, &node).second, "duplicate node");
    }
    std::map<uint32_t, unsigned> state;
    std::set<uint32_t> used_ports;
    std::vector<uint32_t> order;
    std::function<void(uint32_t, unsigned)> visit = [&](uint32_t id, unsigned depth) {
        require(depth < 256, "graph too deep");
        auto found = nodes.find(id); require(found != nodes.end(), "missing node");
        require(state[id] != 1, "cycle"); if (state[id] == 2) return;
        state[id] = 1; const auto &node = *found->second;
        std::vector<const Schema *> inputs;
        for (auto child : node.children) { visit(child, depth + 1); inputs.push_back(&nodes.at(child)->schema); }
        if (node.kind == LocalNodeKind::Input) {
            require(inputs.empty() && ports.count(node.input_port) && node.schema == *ports.at(node.input_port), "input port schema");
            require(!node.predicate && node.expressions.empty() && node.aggregates.empty(), "input has computation");
            used_ports.insert(node.input_port);
        } else {
            require(!node.input_port, "port on non-input node");
            if (node.predicate) {
                expression(*node.predicate, inputs);
                require((*node.predicate)->type == DataType{TypeKind::Boolean}, "predicate type");
            }
            for (const auto &e : node.expressions) expression(e, inputs);
            if (node.kind != LocalNodeKind::Aggregate) require(node.aggregates.empty(), "aggregates on non-aggregate node");
            switch (node.kind) {
            case LocalNodeKind::Filter:
                require(inputs.size() == 1 && node.predicate && node.schema == *inputs[0] && node.expressions.empty(), "filter contract"); break;
            case LocalNodeKind::Project: case LocalNodeKind::InnerJoin:
                require(inputs.size() == (node.kind == LocalNodeKind::Project ? 1 : 2) &&
                    bool(node.predicate) == (node.kind == LocalNodeKind::InnerJoin) &&
                    node.schema.size() == node.expressions.size(), "project/join contract");
                for (size_t i = 0; i < node.schema.size(); ++i) output_expression(node.schema[i], node.expressions[i]);
                break;
            case LocalNodeKind::UnionAll:
                require(inputs.size() >= 2 && !node.predicate && node.expressions.empty(), "union contract");
                for (const auto *schema : inputs) require(*schema == node.schema, "union schema");
                break;
            case LocalNodeKind::Aggregate:
                require(inputs.size() == 1 && !node.predicate && !node.aggregates.empty() &&
                    node.schema.size() == node.expressions.size() + node.aggregates.size(), "aggregate contract");
                for (size_t i = 0; i < node.expressions.size(); ++i) output_expression(node.schema[i], node.expressions[i]);
                for (size_t i = 0; i < node.aggregates.size(); ++i) {
                    const auto &a = node.aggregates[i]; const auto &field = node.schema[node.expressions.size() + i];
                    require(bool(a.argument) == (a.kind != LocalAggregateKind::CountStar), "aggregate argument arity");
                    if (a.argument) expression(*a.argument, inputs);
                    if (a.kind == LocalAggregateKind::Count || a.kind == LocalAggregateKind::CountStar)
                        require(field.type == DataType{} && !field.nullable, "COUNT result schema");
                    else if (a.kind == LocalAggregateKind::Sum)
                        require(field.type == sum_type((*a.argument)->type) && field.nullable, "SUM result schema");
                    else {
                        require(a.kind == LocalAggregateKind::Min || a.kind == LocalAggregateKind::Max, "unknown aggregate");
                        require(field.type == (*a.argument)->type && field.nullable, "MIN/MAX result schema");
                    }
                }
                break;
            default: require(false, "unknown node kind");
            }
        }
        state[id] = 2; order.push_back(id);
    };
    for (const auto &node : plan.nodes) {
        bool boundary = node.kind == LocalNodeKind::Aggregate;
        if (node.predicate) boundary |= expression_requires_acceptance(*node.predicate);
        for (const auto &e : node.expressions) boundary |= expression_requires_acceptance(e);
        if (boundary) for (const auto &consumer : plan.nodes)
            require(std::find(consumer.children.begin(), consumer.children.end(), node.id) == consumer.children.end(),
                "checked computation needs an output acceptance boundary before downstream operators");
    }
    std::set<uint32_t> outputs; bool required_output = false;
    for (const auto &port : plan.outputs) {
        require(outputs.insert(port.id).second, "duplicate output port");
        required_output |= port.required; visit(port.node, 0);
    }
    require(required_output && order.size() == nodes.size() && used_ports.size() == ports.size(), "unused node/port or no required output");
    return order;
}
} // namespace cspark
