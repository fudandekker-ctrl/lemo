#pragma once

#include "cspark/native_planning/fragment.hpp"
#include "cspark/plan/native_query.hpp"
#include <variant>

namespace cspark::logical {
// Query-local identity, independent of column names, source ordinals and native
// ColumnBinding. The scope prevents mixing attributes from different analyses.
struct ExprId {
    uint64_t scope = 0, value = 0;
    bool operator==(const ExprId &other) const { return scope == other.scope && value == other.value; }
};
struct Attribute {
    ExprId id;
    std::string name;
    duckdb::LogicalType type;
    bool nullable = true;
};
struct Scalar {
    // BoundReference indices address these logical identities, not a Task's
    // physical input. Lowering resolves them against the current child output.
    std::vector<Attribute> inputs;
    duckdb::unique_ptr<duckdb::Expression> expression;
};
struct Scan { uint32_t source = 0; };
struct Filter { Scalar condition; };
struct Project { std::vector<Scalar> expressions; };
struct Aggregate { std::vector<Scalar> groups, calls; };
struct Node;
struct Join {
    Scalar condition;
    std::unique_ptr<Node> right;
};
struct Node {
    std::variant<Scan, Filter, Project, Join, Aggregate> operation;
    std::vector<Attribute> output;
    std::unique_ptr<Node> child;
};
struct Plan {
    uint64_t scope = 0;
    std::unique_ptr<Node> root;
};
// Fixed scans, row-local WHERE/SELECT, equi Inner Join trees and ordinary
// aggregates with explicit occurrence references.
// Unsupported relational shapes are rejected, never sent to the old planner.
Plan analyze(duckdb::Connection &, const NativeQuery &);
// Source-only native binding and operator construction; no whole-query Binder,
// DuckDB Optimizer or source data execution. Registered source contracts required.
NativeLogicalPlan lower(duckdb::Connection &, const Plan &);
} // namespace cspark::logical
