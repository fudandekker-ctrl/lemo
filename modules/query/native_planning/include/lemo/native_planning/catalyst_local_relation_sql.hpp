// Spark 4.0.1 LocalRelation.scala:110–121; native DuckDB SQL diagnostic adaptation.
#pragma once
#include "lemo/catalyst/plans/logical/local_relation.hpp"
namespace lemo {
// Source toSQL helper belongs to the existing native consumer, keeping the
// pure LP library free of engine scans and literal formatting dependencies.
std::string local_relation_to_sql(const catalyst::LocalRelation &, const std::string &inline_table_name);
}
