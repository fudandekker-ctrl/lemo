#include "gtest_runner.hpp"
#include "../src/adapter.hpp"

namespace lemo::duckdb_frontend {
namespace {
SourceBinding table(const std::string &name) {
    return {name, {{11, "k", {LogicalTypeId::BigInt}, true}, {29, "v", {LogicalTypeId::BigInt}, true}},
            SourceSnapshot{"table-id", 7, "/v7", 31}};
}

std::vector<SourceBinding> orders(const std::vector<std::string> &names) {
    EXPECT_EQ(names, std::vector<std::string>{"orders"});
    return {table("orders")};
}

TEST(DuckDBFrontend, BoundProjectionPublishesOriginalFieldTypesAndDeduplicatedAliases) {
    auto source = table("orders");
    source.source_schema.back().nullable = false;
    source.source_schema.back().type = {LogicalTypeId::Integer};
    unsigned resolutions = 0, offers = 0;
    const auto resolve = [&](const auto &names) {
        ++resolutions;
        EXPECT_EQ(names, std::vector<std::string>{"orders"});
        return std::vector<SourceBinding>{source};
    };
    const LogicalSchema expected{{1, "k", {LogicalTypeId::Integer}, false},
                                 {2, "k_1", {LogicalTypeId::BigInt}, true},
                                 {3, "v", {LogicalTypeId::Integer}, false}};
    const std::string sql = "SELECT o.v AS k, o.k, o.v FROM orders o WHERE o.k IS NOT NULL";
    for (const bool explain : {false, true}) {
        const auto text = (explain ? "EXPLAIN " : "") + sql;
        for (const bool accepted : {false, true}) {
            const auto read = bind_read(text, resolve, [&](const ProjectionBinding &binding) {
                ++offers;
                EXPECT_EQ(binding.output, expected);
                EXPECT_EQ(binding.source.alias, "o");
                EXPECT_EQ(binding.source.definition.schema, source.source_schema);
                EXPECT_EQ(binding.explain, explain);
                return accepted;
            });
            ASSERT_EQ(bool(read), !accepted);
            if (!read) continue;
            EXPECT_EQ(read->output(), expected);
            EXPECT_EQ(read->explain, explain);
            const auto ordinary = prepare_read(text, [&](const auto &) { return std::vector<SourceBinding>{source}; });
            EXPECT_EQ(encode_native_query(read->query), encode_native_query(ordinary.query));
            const auto query = decode_native_query(encode_native_query(read->query));
            const auto &root = query.native_blocks.at(0);
            EXPECT_EQ(root.output_schema, expected);
            ASSERT_TRUE(root.filter);
            ASSERT_EQ(root.projections.size(), 3u);
            EXPECT_EQ(root.projections[0].expression->column_id, 29u);
            EXPECT_EQ(root.projections[1].expression->column_id, 11u);
            EXPECT_EQ(root.projections[2].expression->column_id, 29u);
        }
    }
    EXPECT_EQ(resolutions, 4u);
    EXPECT_EQ(offers, 4u);
}

TEST(DuckDBFrontend, DeclinedJoinReusesBoundPositionsAcrossUnequalInputs) {
    const auto resolve = [](const std::vector<std::string> &names) {
        EXPECT_EQ(names, (std::vector<std::string>{"orders", "items"}));
        auto items = table("items");
        items.snapshot->table_id = "item-id";
        items.source_schema.push_back({47, "qty", {LogicalTypeId::Integer}, false});
        return std::vector<SourceBinding>{table("orders"), items};
    };
    const std::string sql = "SELECT b.qty AS x, a.v AS x, b.v, b.qty FROM orders a "
                            "JOIN items b ON b.k = a.k WHERE b.v IS NOT NULL";
    const auto control = prepare_read(sql, resolve);
    unsigned offers = 0;
    const auto read = bind_read(sql, resolve, [&](const ProjectionBinding &binding) {
        ++offers;
        EXPECT_TRUE(binding.right);
        EXPECT_EQ(binding.output, control.output());
        return false;
    });
    ASSERT_EQ(offers, 1u);
    ASSERT_TRUE(read);
    EXPECT_EQ(encode_native_query(read->query), encode_native_query(control.query));
    const auto &block = read->query.native_blocks.front();
    ASSERT_TRUE(block.filter);
    ASSERT_EQ(block.projections.size(), 4u);
    EXPECT_EQ(read->output()[1].name, "x_1");
    EXPECT_FALSE(read->output()[0].nullable);
    EXPECT_TRUE(read->output()[1].nullable);
    const std::vector<uint32_t> sides{2, 1, 2, 2}, fields{47, 29, 29, 47};
    for (size_t i = 0; i < sides.size(); ++i) {
        const auto &column = block.projections[i].expression;
        ASSERT_TRUE(column);
        EXPECT_EQ(column->relation_id, sides[i]);
        EXPECT_EQ(column->column_id, fields[i]);
    }
}

TEST(DuckDBFrontend, DeclinedGroupedJoinKeepsAggregateBindingsWithIdenticalOutputTypes) {
    const auto resolve = [](const std::vector<std::string> &names) {
        EXPECT_EQ(names, (std::vector<std::string>{"orders", "items"}));
        auto items = table("items");
        items.snapshot->table_id = "items-id";
        return std::vector<SourceBinding>{table("orders"), items};
    };
    const auto sql = "SELECT MAX(a.v) AS x, b.v AS g, MIN(a.v) AS x, COUNT(b.k) AS n, MAX(a.v) AS again "
                     "FROM orders a JOIN items b ON b.k = a.k WHERE b.v IS NOT NULL GROUP BY b.v";
    const LogicalSchema expected{{1, "x", {LogicalTypeId::BigInt}, true},
                                 {2, "g", {LogicalTypeId::BigInt}, true},
                                 {3, "x_1", {LogicalTypeId::BigInt}, true},
                                 {4, "n", {LogicalTypeId::BigInt}, false},
                                 {5, "again", {LogicalTypeId::BigInt}, true}};
    unsigned offers = 0;
    const auto read = bind_read(sql, resolve, [&](const ProjectionBinding &binding) {
        ++offers;
        EXPECT_EQ(binding.output, expected);
        return false;
    });
    ASSERT_EQ(offers, 1u);
    ASSERT_TRUE(read);
    EXPECT_EQ(read->output(), expected);
    EXPECT_EQ(encode_native_query(read->query), encode_native_query(prepare_read(sql, resolve).query));
    const auto &block = read->query.native_blocks.front();
    ASSERT_EQ(block.projections.size(), expected.size());
    const auto &key = block.projections[1].expression;
    ASSERT_TRUE(key);
    EXPECT_EQ(key->relation_id, 2u);
    EXPECT_EQ(key->column_id, 29u);
    const auto function = [&](size_t i) {
        const auto &ref = block.projections.at(i).expression;
        return block.aggregates.at(ref->integer - 1).function;
    };
    EXPECT_EQ(function(0), "max");
    EXPECT_EQ(function(2), "min");
    EXPECT_EQ(function(3), "count");
    EXPECT_EQ(function(4), "max");
}

TEST(DuckDBFrontend, SharedJoinKeepsBothReaderAliasesWhenTheGrantDeclines) {
    const std::string sql = "WITH q(x,y) AS (SELECT v,k FROM orders o) "
        "SELECT b.x AS value_b, a.y, a.x AS value_a FROM q a JOIN q b ON b.y = a.y";
    const auto control = prepare_read(sql, orders);
    for (bool accept : {false, true}) {
        unsigned offers = 0, resolutions = 0;
        const auto result = bind_read(sql, [&](const auto &names) {
            ++resolutions;
            return orders(names);
        }, [&](const ProjectionBinding &offer) {
            ++offers;
            EXPECT_FALSE(offer.right);
            EXPECT_EQ(offer.source.alias, "o");
            EXPECT_EQ(offer.output, control.output());
            return accept;
        });
        EXPECT_EQ(offers, 1u);
        EXPECT_EQ(resolutions, 1u);
        ASSERT_EQ(bool(result), !accept);
        if (result) EXPECT_EQ(encode_native_query(result->query), encode_native_query(control.query));
    }
}

TEST(DuckDBFrontend, SharedJoinNeedsOneDefinitionAndOneIdenticalKeySlot) {
    for (const std::string sql : {
        "WITH q AS (SELECT v,k FROM orders) SELECT a.k FROM q a JOIN q b ON a.k=b.v",
        "WITH q(x,y) AS (SELECT k,k FROM orders) SELECT a.x FROM q a JOIN q b ON a.x=b.y",
        "WITH q AS (SELECT v,k FROM orders) SELECT a.k FROM q a JOIN orders b ON a.k=b.k",
        "WITH q AS (SELECT v,k FROM orders) SELECT a.k FROM q a LEFT JOIN q b ON a.k=b.k",
        "WITH q AS (SELECT v,k FROM orders) SELECT a.k FROM q a JOIN q b ON a.k=b.k AND a.v=b.v",
        "WITH q AS (SELECT v,k FROM orders) SELECT a.k FROM q a JOIN q b ON a.k=b.k WHERE a.v>0",
        "WITH q AS (SELECT v,k FROM orders) SELECT COUNT(*) FROM q a JOIN q b ON a.k=b.k GROUP BY a.k"}) {
        SCOPED_TRACE(sql);
        const auto read = bind_read(sql, orders, [](const ProjectionBinding &) {
            ADD_FAILURE() << "unexpected shared join";
            return true;
        });
        ASSERT_TRUE(read);
        EXPECT_EQ(encode_native_query(read->query), encode_native_query(prepare_read(sql, orders).query));
    }
}

TEST(DuckDBFrontend, SharedGroupsKeepOneSourceAndBothReaderBindingsOnDecline) {
    const std::string sql = "WITH q(x,y) AS (SELECT v,k FROM orders o) "
        "SELECT a.x AS g, COUNT(a.y) AS n, MIN(a.y) AS m FROM q a GROUP BY a.x "
        "UNION ALL SELECT b.x AS h, COUNT(*) AS total, MAX(b.y) AS hi FROM q b GROUP BY b.x";
    const LogicalSchema expected{{1, "g", {LogicalTypeId::BigInt}, true},
                                 {2, "n", {LogicalTypeId::BigInt}, false},
                                 {3, "m", {LogicalTypeId::BigInt}, true}};
    const auto control = prepare_read(sql, orders);
    for (const bool accept : {true, false}) {
        unsigned resolutions = 0, offers = 0;
        const auto read = bind_read("EXPLAIN " + sql, [&](const auto &names) {
            ++resolutions;
            return orders(names);
        }, [&](const ProjectionBinding &binding) {
            ++offers;
            EXPECT_TRUE(binding.explain);
            EXPECT_FALSE(binding.right);
            EXPECT_EQ(binding.source.alias, "o");
            EXPECT_EQ(binding.output, expected);
            return accept;
        });
        EXPECT_EQ(resolutions, 1u);
        EXPECT_EQ(offers, 1u);
        ASSERT_EQ(bool(read), !accept);
        if (!read) continue;
        EXPECT_EQ(read->output(), expected);
        EXPECT_EQ(encode_native_query(read->query), encode_native_query(control.query));
    }
}

TEST(DuckDBFrontend, SharedGroupsRequireTwoMatchingReaderKeysAndUnionAll) {
    for (const std::string sql : {
        "WITH q AS (SELECT k,v FROM orders) SELECT k FROM q GROUP BY k UNION ALL SELECT v FROM q GROUP BY v",
        "WITH q(x,y) AS (SELECT k,k FROM orders) SELECT x FROM q GROUP BY x UNION ALL SELECT y FROM q GROUP BY y",
        "WITH q AS (SELECT k FROM orders) SELECT k FROM q GROUP BY k UNION SELECT k FROM q GROUP BY k",
        "WITH q AS (SELECT k FROM orders) SELECT k FROM q GROUP BY k UNION ALL SELECT k FROM q",
        "WITH q AS (SELECT k FROM orders) SELECT k FROM q GROUP BY k UNION ALL SELECT k FROM orders GROUP BY k",
        "WITH q AS (SELECT k FROM orders) SELECT SUM(k) FROM q GROUP BY k UNION ALL SELECT SUM(k) FROM q GROUP BY k"}) {
        SCOPED_TRACE(sql);
        const auto read = bind_read(sql, orders, [](const ProjectionBinding &) {
            ADD_FAILURE() << "offered an incompatible shared plan";
            return true;
        });
        ASSERT_TRUE(read);
        EXPECT_EQ(encode_native_query(read->query), encode_native_query(prepare_read(sql, orders).query));
    }
}

TEST(DuckDBFrontend, GroupedOfferPreservesRepeatedAliasesAndDeclinesIntoOriginalBinding) {
    const std::string sql = "SELECT SUM(k) AS s, v AS g, COUNT(*) AS n, SUM(k) AS s FROM orders GROUP BY v";
    const LogicalSchema expected{{1, "s", {LogicalTypeId::Decimal, 38, 0}, true},
                                 {2, "g", {LogicalTypeId::BigInt}, true},
                                 {3, "n", {LogicalTypeId::BigInt}, false},
                                 {4, "s_1", {LogicalTypeId::Decimal, 38, 0}, true}};
    const auto control = prepare_read(sql, orders);
    for (const bool accept : {true, false}) {
        unsigned calls = 0;
        const auto result = bind_read(sql, orders, [&](const ProjectionBinding &binding) {
            ++calls;
            EXPECT_EQ(binding.output, expected);
            return accept;
        });
        EXPECT_EQ(calls, 1u);
        ASSERT_EQ(bool(result), !accept);
        if (!result) continue;
        EXPECT_EQ(result->output(), expected);
        EXPECT_EQ(encode_native_query(result->query), encode_native_query(control.query));
    }
}

TEST(DuckDBFrontend, FilteredGroupingKeepsThePredicateOnItsOriginalInput) {
    const auto sql = "SELECT k, SUM(v) FROM orders WHERE k IS NOT NULL GROUP BY k";
    const auto read = bind_read(sql, orders, [](const ProjectionBinding &binding) {
        EXPECT_EQ(binding.output.size(), 2u);
        EXPECT_EQ(binding.source.table, "orders");
        return true;
    });
    EXPECT_FALSE(read);
}

TEST(DuckDBFrontend, GroupedColumnAggregatesKeepNullabilityAndAliasesWhenExportIsDeclined) {
    const auto sql = "SELECT MAX(v) AS x, COUNT(v) AS n, MIN(v) AS x, COUNT(*) AS rows_seen, "
                     "COUNT(v) AS n FROM orders WHERE k >= 1 GROUP BY k";
    const auto control = prepare_read(sql, orders);
    const LogicalSchema expected{{1, "x", {LogicalTypeId::BigInt}, true},
                                 {2, "n", {LogicalTypeId::BigInt}, false},
                                 {3, "x_1", {LogicalTypeId::BigInt}, true},
                                 {4, "rows_seen", {LogicalTypeId::BigInt}, false},
                                 {5, "n_1", {LogicalTypeId::BigInt}, false}};
    unsigned offers = 0;
    const auto read = bind_read(sql, orders, [&](const ProjectionBinding &binding) {
        ++offers;
        EXPECT_EQ(binding.output, expected);
        return false;
    });
    ASSERT_TRUE(read);
    EXPECT_EQ(offers, 1u);
    EXPECT_EQ(read->output(), expected);
    EXPECT_EQ(encode_native_query(read->query), encode_native_query(control.query));
}

TEST(DuckDBFrontend, GroupKeyAlonePreservesRepeatedAliasesOnOfferAndDecline) {
    const auto sql = "SELECT v AS g, v AS g FROM orders GROUP BY v";
    const auto control = prepare_read(sql, orders);
    const LogicalSchema expected{{1, "g", {LogicalTypeId::BigInt}, true},
                                 {2, "g_1", {LogicalTypeId::BigInt}, true}};
    unsigned offers = 0;
    const auto read = bind_read(sql, orders, [&](const ProjectionBinding &binding) {
        ++offers;
        EXPECT_EQ(binding.output, expected);
        return false;
    });
    ASSERT_TRUE(read);
    EXPECT_EQ(offers, 1u);
    EXPECT_EQ(read->output(), expected);
    EXPECT_EQ(encode_native_query(read->query), encode_native_query(control.query));
}

TEST(DuckDBFrontend, OtherAggregateShapesRetainTheOrdinaryAdapter) {
    for (const auto sql : {"SELECT COUNT(*) FROM orders",
                           "SELECT k, v FROM orders GROUP BY k, v",
                           "SELECT k FROM orders GROUP BY GROUPING SETS ((k), ())",
                           "SELECT k, v, COUNT(*) FROM orders GROUP BY k, v",
                           "SELECT k, COUNT(DISTINCT v) FROM orders GROUP BY k",
                           "SELECT k, COUNT(v + k) FROM orders GROUP BY k",
                           "SELECT k, MAX(v) FILTER (WHERE v IS NOT NULL) FROM orders GROUP BY k",
                           "SELECT k, SUM(v) FROM orders WHERE abs(v) > k GROUP BY k",
                           "SELECT k, COUNT(*) FROM orders GROUP BY k HAVING COUNT(*) > 1",
                           "SELECT k, COUNT(*) FROM orders GROUP BY GROUPING SETS ((k), ())"}) {
        SCOPED_TRACE(sql);
        const auto result = bind_read(sql, orders, [](const ProjectionBinding &) {
            ADD_FAILURE() << "unexpected grouped offer";
            return true;
        });
        ASSERT_TRUE(result);
        EXPECT_EQ(encode_native_query(result->query), encode_native_query(prepare_read(sql, orders).query));
    }
}

TEST(DuckDBFrontend, OversizedProjectionFailsBeforeConsumption) {
    std::string sql = "SELECT ";
    for (size_t i = 0; i < 10000; ++i) sql += "k,";
    sql += "k FROM orders";
    unsigned calls = 0;
    EXPECT_THROW(bind_read(sql, orders, [&](const ProjectionBinding &) {
        ++calls;
        return true;
    }), std::invalid_argument);
    EXPECT_EQ(calls, 0u);
}

TEST(DuckDBFrontend, UnsupportedPredicateCannotBypassTheAdapterThroughConsumption) {
    unsigned calls = 0;
    const auto consume = [&](const ProjectionBinding &) {
        ++calls;
        return true;
    };
    const std::string sql = "SELECT k FROM orders WHERE CAST(NULL AS INTERVAL) IS NULL";
    EXPECT_THROW(prepare_read(sql, orders), std::invalid_argument);
    EXPECT_THROW(bind_read(sql, orders, consume), std::invalid_argument);
    EXPECT_TRUE(bind_read("SELECT k FROM orders WHERE CAST(v AS INTEGER) = 5", orders, consume));
    EXPECT_TRUE(bind_read("SELECT k FROM orders WHERE v = CAST(5.5 AS BIGINT)", orders, consume));
    EXPECT_EQ(calls, 0u);
    EXPECT_FALSE(bind_read("SELECT k FROM orders WHERE CAST(NULL AS BIGINT) IS NULL", orders, consume));
    EXPECT_EQ(calls, 1u);
}

TEST(DuckDBFrontend, BindingFailureAndConsumerFailureNeverRetry) {
    unsigned calls = 0;
    const auto fail = [&](const ProjectionBinding &) -> bool {
        ++calls;
        throw std::runtime_error("projection consumer failed");
    };
    EXPECT_ANY_THROW(bind_read("SELECT missing FROM orders", orders, fail));
    EXPECT_EQ(calls, 0u);
    EXPECT_THROW(bind_read("SELECT k FROM orders", orders, fail), std::runtime_error);
    EXPECT_EQ(calls, 1u);
}

TEST(DuckDBFrontend, BigIntComparisonPreservesBoundLiteralCast) {
    const std::string sql = "SELECT k FROM orders WHERE v = 5";
    EXPECT_FALSE(bind_read(sql, orders, [](const ProjectionBinding &) { return true; }));
    auto read = prepare_read(sql, orders);
    auto query = decode_native_query(encode_native_query(read.query));
    const auto &filter = query.native_blocks.at(0).filter;
    ASSERT_TRUE(filter);
    ASSERT_EQ(filter->kind, ExpressionKind::Compare);
    ASSERT_EQ(filter->children.size(), 2U);
    ASSERT_TRUE(filter->children[1]);
    EXPECT_EQ(filter->children[1]->kind, ExpressionKind::Cast);
}

TEST(DuckDBFrontend, FixedFieldIdentityAndOrderSurviveWire) {
    auto read = prepare_read("SELECT v AS x, k FROM orders o WHERE k > 1 ORDER BY x DESC LIMIT 4 OFFSET 2", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    ASSERT_EQ(query.relational->relations.size(), 1U);
    EXPECT_EQ(query.relational->relations[0].definition.snapshot->snapshot_id, 31);
    EXPECT_EQ(query.dialect, NativeQueryDialect::Unspecified);
    const auto &block = query.native_blocks.at(0);
    EXPECT_EQ(block.projections.at(0).expression->column_id, 29U);
    EXPECT_EQ(block.projections.at(1).expression->column_id, 11U);
    EXPECT_EQ(block.order.at(0).expression->column_id, 29U);
    EXPECT_TRUE(block.order[0].descending);
    EXPECT_FALSE(block.order[0].nulls_first);
    EXPECT_EQ(block.limit, 4U);
    EXPECT_EQ(block.offset, 2U);
    ASSERT_TRUE(block.filter);
    EXPECT_EQ(block.filter->name, ">");
}
TEST(DuckDBFrontend, ManagedSchemaUsesMasterIdentityAndPreservesSqlAlias) {
    auto resolve = [](const std::vector<std::string> &names) {
        EXPECT_EQ(names, std::vector<std::string>{"managed:business:orders"});
        return std::vector<SourceBinding>{table(names.at(0))};
    };
    const std::pair<const char *, const char *> cases[] = {
        {"SELECT orders.k FROM orders", "orders"}, {"SELECT orders.k FROM business.orders", "orders"},
        {"SELECT o.k FROM business.orders AS o", "o"}};
    for (const auto &[sql, alias] : cases) {
        SCOPED_TRACE(sql);
        auto read = prepare_read(sql, resolve, "business");
        const auto &block = read.query.native_blocks.front();
        EXPECT_EQ(block.inputs.front().alias, alias);
        EXPECT_EQ(block.projections.front().expression->column_id, 11U);
        EXPECT_EQ(read.query.relational->relations.front().definition.snapshot->snapshot_id, 31);
    }
    for (auto sql : {"SELECT * FROM private.orders", "SELECT * FROM local.business.orders",
                     "SELECT * FROM \"managed:private:orders\"", "SELECT * FROM \"private.orders\""}) {
        SCOPED_TRACE(sql);
        EXPECT_THROW(prepare_read(sql, {}, "business"), std::invalid_argument);
    }
    EXPECT_THROW(prepare_read("SELECT * FROM business.orders", {}), std::invalid_argument);
    EXPECT_THROW(prepare_read("SELECT * FROM orders a JOIN (SELECT k FROM private.orders) b ON a.k = b.k",
                              {}, "business"), std::invalid_argument);
    auto read = prepare_read("SELECT a.k, b.v FROM business.orders a JOIN orders b ON a.k = b.k", resolve, "business");
    EXPECT_EQ(read.query.relational->relations.size(), 2U);
}
TEST(DuckDBFrontend, ExplainUsesRealBoundAggregateSignature) {
    auto read = prepare_read("EXPLAIN SELECT k, count(*) AS n, sum(v) AS total FROM orders GROUP BY k", orders);
    EXPECT_TRUE(read.explain);
    const auto &block = read.query.native_blocks.at(0);
    EXPECT_EQ(block.groups.at(0)->column_id, 11U);
    EXPECT_EQ(block.aggregates.at(0).function, "count_star");
    EXPECT_EQ(block.aggregates.at(1).arguments.at(0)->column_id, 29U);
    EXPECT_FALSE(block.output_schema.at(1).nullable);
    EXPECT_TRUE(block.output_schema.at(2).nullable);
    EXPECT_EQ(block.output_schema.at(2).type, (LogicalType{LogicalTypeId::Decimal, 38, 0}));
}
TEST(DuckDBFrontend, LiteralAndTypedNullNeedNoSource) {
    auto read = prepare_read("SELECT 42 AS n, NULL::BIGINT AS v, 'a;b' AS t", {});
    const auto &block = read.query.native_blocks.at(0);
    EXPECT_TRUE(block.inputs.empty());
    EXPECT_EQ(block.output_schema.at(0).type.kind, LogicalTypeId::Integer);
    EXPECT_EQ(block.output_schema.at(1).type.kind, LogicalTypeId::BigInt);
    EXPECT_TRUE(block.output_schema.at(1).nullable);
    EXPECT_EQ(block.projections.at(2).expression->name, "a;b");
}
TEST(DuckDBFrontend, JoinUsesOneCatalogRequestAndPreservesRightJoinBindings) {
    unsigned calls = 0;
    auto read = prepare_read("SELECT a.v AS x, b.k AS y FROM orders a RIGHT JOIN items b ON a.k = b.v",
                             [&](const auto &names) {
        ++calls;
        EXPECT_EQ(names, (std::vector<std::string>{"items", "orders"}));
        auto items = table("items"), left = table("orders");
        items.source_schema[0].id = 71;
        items.source_schema[0].nullable = left.source_schema[1].nullable = false;
        items.snapshot->snapshot_id = 52;
        return std::vector<SourceBinding>{left, items};
    });
    EXPECT_EQ(calls, 1U);
    auto query = decode_native_query(encode_native_query(read.query));
    const auto &block = query.native_blocks.back();
    EXPECT_EQ(query.relational->relations.at(1).definition.snapshot->snapshot_id, 52);
    EXPECT_FALSE(block.inputs.at(0).schema.at(1).nullable);
    EXPECT_TRUE(block.output_schema.at(0).nullable);
    EXPECT_FALSE(block.output_schema.at(1).nullable);
    EXPECT_EQ(block.projections.at(0).expression->column_id, 29U);
    EXPECT_EQ(block.projections.at(1).expression->column_id, 71U);
    EXPECT_EQ(block.projections.at(1).expression->relation_id, 2U);
    EXPECT_EQ(block.join_root, 3U);
    EXPECT_EQ(block.joins.back().condition->name, "=");
}

TEST(DuckDBFrontend, DerivedSelfJoinPreservesScopesAndOnFilter) {
    unsigned calls = 0;
    auto read = prepare_read("SELECT a.k, d.n FROM orders a LEFT JOIN "
                             "(SELECT k, COUNT(*) AS n FROM orders GROUP BY k) d "
                             "ON a.k = d.k AND d.n > 1 WHERE a.v IS NOT NULL", [&](const auto &names) {
        ++calls;
        return orders(names);
    });
    EXPECT_EQ(calls, 1U);
    auto query = decode_native_query(encode_native_query(read.query));
    ASSERT_EQ(query.native_root, 2U);
    const auto &child = query.native_blocks.front();
    const auto &root = query.native_blocks.back();
    EXPECT_EQ(child.parent, 2U);
    EXPECT_TRUE(child.aggregation);
    EXPECT_EQ(root.inputs.at(1).query, 1U);
    EXPECT_EQ(root.inputs.at(1).schema, child.output_schema);
    EXPECT_FALSE(child.output_schema.at(1).nullable);
    EXPECT_TRUE(root.output_schema.at(1).nullable);
    EXPECT_EQ(root.joins.back().kind, NativeJoinKind::Left);
    EXPECT_EQ(root.joins.back().condition->kind, ExpressionKind::And);
    ASSERT_TRUE(root.filter);
    EXPECT_EQ(root.filter->kind, ExpressionKind::IsNotNull);
}

TEST(DuckDBFrontend, CrossProductsPreserveWhereAndInputIdentity) {
    auto read = prepare_read("SELECT c.v, b.k FROM orders a, orders b CROSS JOIN orders c "
                             "WHERE a.k = b.k AND b.v = c.v", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    const auto &block = query.native_blocks.back();
    ASSERT_EQ(block.joins.size(), 5U);
    EXPECT_EQ(block.join_root, 5U);
    for (const auto &join : block.joins) {
        EXPECT_EQ(join.kind, NativeJoinKind::Inner);
        if (join.source) {
            EXPECT_FALSE(join.condition);
        } else {
            ASSERT_TRUE(join.condition);
            EXPECT_EQ(join.condition->kind, ExpressionKind::BooleanLiteral);
            EXPECT_EQ(join.condition->integer, 1);
        }
    }
    ASSERT_TRUE(block.filter);
    EXPECT_EQ(block.filter->kind, ExpressionKind::And);
    EXPECT_EQ(block.projections.at(0).expression->relation_id, 3U);
    EXPECT_EQ(block.projections.at(1).expression->relation_id, 2U);
    EXPECT_THROW(prepare_read("SELECT k FROM orders a, orders b", orders), std::exception);
}

TEST(DuckDBFrontend, BetweenAndConstantListsRetainThreeValuedLogic) {
    auto read = prepare_read("SELECT k BETWEEN 1 AND 3, k IN (1, NULL, 2), v NOT IN (4, 5) "
                             "FROM orders WHERE k NOT BETWEEN 4 AND 6", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    const auto &block = query.native_blocks.back();
    const auto &range = block.projections.at(0).expression;
    EXPECT_EQ(range->kind, ExpressionKind::And);
    EXPECT_EQ(range->children.at(0)->name, ">=");
    EXPECT_EQ(range->children.at(1)->name, "<=");
    const auto &list = block.projections.at(1).expression;
    EXPECT_EQ(list->name, "in");
    EXPECT_TRUE(list->nullable);
    EXPECT_EQ(list->children.size(), 4U);
    EXPECT_TRUE(block.subqueries.empty());
    EXPECT_THROW(prepare_read("SELECT k IN (1, v) FROM orders", orders), std::invalid_argument);
}

TEST(DuckDBFrontend, NumericAndTextFunctionsUseBoundSignatures) {
    auto read = prepare_read("SELECT abs(k), round(v::DOUBLE, 2), substring('abc', 1, 2), "
                             "concat(NULL, upper('a'), lower('B')) FROM orders", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    const auto &items = query.native_blocks.back().projections;
    EXPECT_EQ(items.at(0).expression->name, "abs");
    EXPECT_EQ(items.at(1).expression->name, "round");
    EXPECT_EQ(items.at(2).expression->name, "substring");
    EXPECT_EQ(items.at(3).expression->name, "concat");
    EXPECT_FALSE(items.at(3).expression->nullable);
}

TEST(DuckDBFrontend, LikeHasNoImplicitEscapeAndSampleDeviationReturnsDouble) {
    auto read = prepare_read("SELECT stddev_samp(v) FROM orders WHERE k::VARCHAR LIKE '1%'", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    const auto &block = query.native_blocks.back();
    EXPECT_EQ(block.aggregates.at(0).function, "stddev_samp");
    EXPECT_EQ(block.output_schema.at(0).type.kind, LogicalTypeId::Double);
    ASSERT_TRUE(block.filter);
    EXPECT_EQ(block.filter->name, "like");
    const auto &escape = block.filter->children.at(2);
    EXPECT_EQ(escape->kind, ExpressionKind::TextLiteral);
    EXPECT_TRUE(escape->name.empty());
}

TEST(DuckDBFrontend, RejectsAmbiguityCorrelationAndIncompleteCatalog) {
    EXPECT_THROW(prepare_read("SELECT k FROM orders a JOIN orders b ON a.k = b.k", orders), std::exception);
    EXPECT_THROW(prepare_read("SELECT * FROM orders a JOIN (SELECT a.k AS x) d ON a.k = d.x", orders),
                 std::exception);
    EXPECT_THROW(prepare_read("SELECT a.k FROM orders a JOIN items b ON a.k = b.k",
                              [](const auto &) { return std::vector<SourceBinding>{table("orders")}; }),
                 std::invalid_argument);
}

TEST(DuckDBFrontend, DeduplicatesJoinOutputsWithoutChangingFieldIdentity) {
    auto read = prepare_read("SELECT a.k, b.k, a.k FROM orders a JOIN orders b ON a.k = b.k", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    const auto &block = query.native_blocks.back();
    EXPECT_EQ(block.output_schema.at(0).name, "k");
    EXPECT_EQ(block.output_schema.at(1).name, "k_1");
    EXPECT_EQ(block.output_schema.at(2).name, "k_2");
    EXPECT_EQ(block.projections.at(1).expression->relation_id, 2U);
    EXPECT_EQ(block.projections.at(1).expression->column_id, 11U);
}

TEST(DuckDBFrontend, ScalarAndExistsKeepChildScopesAndTypes) {
    auto read = prepare_read("SELECT (SELECT max(v) FROM orders) AS x, EXISTS (SELECT * FROM orders) AS ok "
                             "FROM orders WHERE k = (SELECT min(k) FROM orders)", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    ASSERT_EQ(query.native_root, 4U);
    const auto &block = query.native_blocks.back();
    ASSERT_EQ(block.subqueries.size(), 3U);
    for (auto &sub : block.subqueries) EXPECT_EQ(query.native_blocks.at(sub.query - 1).parent, 4U);
    EXPECT_EQ(block.subqueries.at(0).kind, NativeQuerySubqueryKind::Scalar);
    EXPECT_EQ(block.subqueries.at(1).kind, NativeQuerySubqueryKind::Exists);
    EXPECT_EQ(block.output_schema.at(0).type.kind, LogicalTypeId::BigInt);
    EXPECT_EQ(block.output_schema.at(0).name, "x");
    EXPECT_TRUE(block.output_schema.at(0).nullable);
    EXPECT_FALSE(block.output_schema.at(1).nullable);
    EXPECT_EQ(block.output_schema.at(1).type.kind, LogicalTypeId::Boolean);
    EXPECT_EQ(block.filter->children.at(1)->integer, 3);
    EXPECT_THROW(prepare_read("SELECT (SELECT k, v FROM orders)", orders), std::invalid_argument);
    EXPECT_THROW(prepare_read("SELECT k IN (SELECT k, v FROM orders) FROM orders", orders), std::invalid_argument);
}

TEST(DuckDBFrontend, CteReferencesShareDefinitionAndPreserveLexicalOwner) {
    auto read = prepare_read("WITH seed(x) AS (SELECT k FROM orders), q AS (SELECT x FROM seed) "
                             "SELECT a.x, b.x FROM q a JOIN seed b ON a.x = b.x", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    ASSERT_EQ(query.native_root, 3U);
    EXPECT_EQ(query.relational->relations.size(), 1U);
    EXPECT_TRUE(query.native_blocks.at(0).ordinary_cte);
    EXPECT_EQ(query.native_blocks.at(0).parent, 3U);
    EXPECT_EQ(query.native_blocks.at(1).inputs.at(0).query, 1U);
    EXPECT_EQ(query.native_blocks.at(2).inputs.at(1).query, 1U);
    EXPECT_EQ(query.native_blocks.at(0).output_schema.front().name, "x");
    auto nested = prepare_read("WITH orders AS (SELECT 1 AS k) SELECT k, "
                               "(WITH orders AS (SELECT 2 AS k) SELECT k FROM orders) AS x FROM orders", {});
    EXPECT_TRUE(nested.query.relational->relations.empty());
    EXPECT_EQ(nested.query.native_blocks.back().inputs.front().query, 1U);
    EXPECT_EQ(nested.query.native_blocks.at(2).inputs.front().query, 2U);
}

TEST(DuckDBFrontend, MembershipKeepsPredicateAndNullSemantics) {
    auto read = prepare_read("SELECT a.k NOT IN (SELECT b.v FROM orders b WHERE b.k = a.k) AS missing "
                             "FROM orders a", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    const auto &root = query.native_blocks.back();
    ASSERT_EQ(root.subqueries.size(), 1U);
    auto &sub = root.subqueries.front();
    EXPECT_EQ(sub.kind, NativeQuerySubqueryKind::Any);
    ASSERT_TRUE(sub.test);
    EXPECT_EQ(sub.test->children.front()->column_id, 11U);
    EXPECT_EQ(sub.test->children.back()->name, "__lemo_native_subquery_column");
    EXPECT_TRUE(root.output_schema.front().nullable);
    EXPECT_EQ(root.projections.front().expression->name, "not");
    auto filter = query.native_blocks.front().filter;
    ASSERT_TRUE(filter);
    EXPECT_EQ(filter->children.at(1)->name, "__lemo_native_outer_ref");
    EXPECT_EQ(filter->children.at(1)->integer, 1);
    EXPECT_EQ(filter->children.at(1)->children.front()->column_id, 11U);
}

TEST(DuckDBFrontend, CorrelationResolvesNearestScopeAndRejectsAmbiguousCaptures) {
    auto read = prepare_read("SELECT (SELECT (SELECT a.v)) AS x FROM orders a", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    auto captured = query.native_blocks.at(0).projections.front().expression;
    EXPECT_EQ(captured->name, "__lemo_native_outer_ref");
    EXPECT_EQ(captured->integer, 2);
    EXPECT_EQ(captured->children.at(0)->column_id, 29U);
    auto shadow = prepare_read("SELECT (SELECT max(a.v) FROM orders a) FROM orders a", orders);
    EXPECT_EQ(shadow.query.native_blocks.front().aggregates.front().arguments.front()->kind, ExpressionKind::Column);
    EXPECT_THROW(prepare_read("SELECT (SELECT k) FROM orders a JOIN orders b ON a.k=b.k", orders),
                 std::invalid_argument);
    EXPECT_THROW(prepare_read("SELECT (SELECT a.v FROM (SELECT k FROM orders) a) FROM orders a", orders),
                 std::exception);
}

TEST(DuckDBFrontend, MembershipChecksCoercionAndCteAuthorization) {
    EXPECT_THROW(prepare_read("SELECT CAST(k AS VARCHAR) IN (SELECT v FROM orders) FROM orders", orders),
                 std::invalid_argument);
    auto read = prepare_read("SELECT 1 IN (SELECT v FROM orders) AS hit", orders);
    EXPECT_EQ(read.query.native_blocks.back().subqueries.front().test->children.front()->type.kind, LogicalTypeId::BigInt);
    EXPECT_THROW(prepare_read("WITH orders AS (SELECT 1 AS k) SELECT * FROM private.orders", {}, "business"),
                 std::invalid_argument);
    EXPECT_THROW(prepare_read("WITH RECURSIVE r(k) AS (SELECT 1 UNION ALL SELECT k + 1 FROM r) SELECT * FROM r", {}),
                 std::invalid_argument);
}

TEST(DuckDBFrontend, HavingAndDistinctPreserveComputationPhases) {
    auto read = prepare_read("SELECT k, count(DISTINCT v) AS n FROM orders WHERE v > 0 GROUP BY k "
                             "HAVING count(DISTINCT v) > 1 ORDER BY n", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    const auto &block = query.native_blocks.back();
    ASSERT_TRUE(block.filter);
    ASSERT_TRUE(block.having);
    EXPECT_TRUE(block.aggregates.at(0).distinct);
    EXPECT_EQ(block.filter->children.at(0)->column_id, 29U);
    EXPECT_EQ(block.having->children.at(0)->name, "__lemo_native_aggregate");
    auto distinct = prepare_read("SELECT DISTINCT k FROM orders ORDER BY k", orders);
    EXPECT_TRUE(distinct.query.native_blocks.front().distinct);
}

TEST(DuckDBFrontend, CaseAndCoalesceUseValueBranchNullability) {
    auto read = prepare_read("SELECT CASE WHEN k > 0 THEN 1 WHEN k IS NULL THEN 2 ELSE 3 END AS x, "
                             "coalesce(v, 0) AS y, CASE WHEN k > 0 THEN v END AS z FROM orders", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    const auto &block = query.native_blocks.back();
    EXPECT_FALSE(block.output_schema.at(0).nullable);
    EXPECT_FALSE(block.output_schema.at(1).nullable);
    EXPECT_TRUE(block.output_schema.at(2).nullable);
    EXPECT_EQ(block.projections.at(0).expression->children.size(), 5U);
    EXPECT_EQ(block.projections.at(1).expression->kind, ExpressionKind::Coalesce);
}

TEST(DuckDBFrontend, WindowRetainsSortFrameAndArgumentBindings) {
    auto read = prepare_read("SELECT k, row_number() OVER (PARTITION BY k ORDER BY v DESC NULLS LAST) AS rn, "
                             "sum(v) OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS total, "
                             "lag(k) OVER (ORDER BY v) AS prev FROM orders", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    const auto &block = query.native_blocks.back();
    ASSERT_EQ(block.windows.size(), 3U);
    const auto &rank = block.windows.at(0);
    EXPECT_EQ(rank.function, "row_number");
    EXPECT_EQ(rank.partitions.at(0)->column_id, 11U);
    EXPECT_TRUE(rank.order.at(0).descending);
    EXPECT_FALSE(rank.order.at(0).nulls_first);
    EXPECT_EQ(rank.frame_unit, NativeWindowFrameUnit::Range);
    EXPECT_EQ(block.windows.at(1).start, NativeWindowBoundary::Preceding);
    EXPECT_EQ(block.windows.at(1).frame_unit, NativeWindowFrameUnit::Rows);
    EXPECT_TRUE(block.windows.at(1).start_expression);
    EXPECT_FALSE(block.output_schema.at(1).nullable);
    EXPECT_TRUE(block.output_schema.at(3).nullable);
    EXPECT_EQ(block.windows.at(2).function, "lag");
    EXPECT_EQ(block.windows.at(2).arguments.at(1)->type.kind, LogicalTypeId::Integer);
    EXPECT_EQ(block.windows.at(2).arguments.at(1)->integer, 1);
    EXPECT_THROW(prepare_read("SELECT lead(v, 2147483648) OVER (ORDER BY k) FROM orders", orders),
                 std::invalid_argument);
}

TEST(DuckDBFrontend, RollupRetainsEmptyDuplicateSetsAndGroupingBitOrder) {
    auto read = prepare_read("SELECT k, v, grouping(v,k) AS flags, count(*) FROM orders "
                             "GROUP BY GROUPING SETS ((k,v),(k),(k),())", [](const auto &names) {
        auto input = orders(names);
        input.front().source_schema.front().nullable = false;
        return input;
    });
    auto query = decode_native_query(encode_native_query(read.query));
    const auto &block = query.native_blocks.back();
    EXPECT_EQ(block.grouping_sets, (std::vector<std::vector<uint32_t>>{{0,1},{0},{0},{}}));
    EXPECT_TRUE(block.output_schema.at(0).nullable);
    EXPECT_FALSE(block.inputs.at(0).schema.at(0).nullable);
    const auto &flags = block.projections.at(2).expression;
    EXPECT_EQ(flags->type.kind, LogicalTypeId::BigInt);
    EXPECT_FALSE(flags->nullable);
    const auto &marker = flags->children.at(0);
    EXPECT_EQ(marker->name, "__lemo_native_grouping");
    EXPECT_EQ(marker->children.at(0)->column_id, 29U);
    EXPECT_EQ(marker->children.at(1)->column_id, 11U);
    EXPECT_THROW(prepare_read("SELECT grouping(v) FROM orders GROUP BY k", orders), std::exception);
}

TEST(DuckDBFrontend, DecimalOperandsKeepSqlWidthsAndExplicitCasts) {
    auto read = prepare_read("SELECT k::DECIMAL(7,2) + v::DECIMAL(9,2), "
                             "k::DECIMAL(7,0) * v::DECIMAL(19,2) FROM orders", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    const auto &columns = query.native_blocks.back().projections;
    const auto &sum = columns.at(0).expression;
    EXPECT_EQ(sum->type, (LogicalType{LogicalTypeId::Decimal, 10, 2}));
    EXPECT_EQ(sum->children.at(0)->type, (LogicalType{LogicalTypeId::Decimal, 7, 2}));
    EXPECT_EQ(sum->children.at(1)->type, (LogicalType{LogicalTypeId::Decimal, 9, 2}));
    const auto &product = columns.at(1).expression;
    EXPECT_EQ(product->type, (LogicalType{LogicalTypeId::Decimal, 26, 2}));
    EXPECT_EQ(product->children.at(0)->type, (LogicalType{LogicalTypeId::Decimal, 7, 0}));
    EXPECT_EQ(product->children.at(1)->type, (LogicalType{LogicalTypeId::Decimal, 19, 2}));
}

TEST(DuckDBFrontend, BareNullTakesPeerTypeAcrossNestedSetBranches) {
    auto read = prepare_read("SELECT NULL AS a, 'x' AS b UNION ALL SELECT NULL, NULL "
                             "UNION ALL SELECT 'y', NULL ORDER BY 1", {});
    auto query = decode_native_query(encode_native_query(read.query));
    for (const auto &block : query.native_blocks) {
        for (const auto &field : block.output_schema) EXPECT_EQ(field.type.kind, LogicalTypeId::Varchar);
    }
    auto all_null = prepare_read("SELECT NULL AS x UNION SELECT NULL", {});
    EXPECT_EQ(all_null.query.native_blocks.back().output_schema.at(0).type.kind, LogicalTypeId::Integer);
    auto typed = prepare_read("SELECT NULL::BIGINT AS x UNION ALL SELECT 1", {});
    EXPECT_EQ(typed.query.native_blocks.back().output_schema.at(0).type.kind, LogicalTypeId::BigInt);
}

TEST(DuckDBFrontend, SetBranchesKeepWidthTypesAndOrdering) {
    auto read = prepare_read("SELECT 1 AS x UNION ALL SELECT k FROM orders UNION ALL SELECT NULL::BIGINT "
                             "ORDER BY x DESC NULLS FIRST LIMIT 4", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    const auto &root = query.native_blocks.back();
    EXPECT_EQ(root.kind, NativeQueryKind::UnionAll);
    EXPECT_EQ(query.native_blocks.at(root.left - 1).kind, NativeQueryKind::UnionAll);
    EXPECT_TRUE(query.native_blocks.at(root.left - 1).order.empty());
    EXPECT_TRUE(root.output_schema.at(0).nullable);
    EXPECT_EQ(root.output_schema.at(0).type.kind, LogicalTypeId::BigInt);
    EXPECT_EQ(root.order.at(0).expression->name, "x");
    EXPECT_TRUE(root.order.at(0).nulls_first);
    EXPECT_EQ(root.limit, 4U);
    const std::pair<const char *, NativeQueryKind> kinds[] = {
        {"UNION", NativeQueryKind::UnionDistinct}, {"INTERSECT", NativeQueryKind::IntersectDistinct},
        {"EXCEPT", NativeQueryKind::ExceptDistinct}, {"INTERSECT ALL", NativeQueryKind::IntersectAll},
        {"EXCEPT ALL", NativeQueryKind::ExceptAll}};
    for (const auto &[op, kind] : kinds) {
        SCOPED_TRACE(op);
        auto set = prepare_read(std::string("SELECT 1 AS k ") + op + " SELECT 1 AS k", {});
        EXPECT_EQ(set.query.native_blocks.back().kind, kind);
    }
    EXPECT_THROW(prepare_read("SELECT 1 UNION SELECT 1, 2", {}), std::exception);
    EXPECT_THROW(prepare_read("SELECT 1 AS x UNION BY NAME SELECT 2 AS y", {}), std::invalid_argument);
}

TEST(DuckDBFrontend, NtilePreservesPublicBigintAndRejectsLossyControls) {
    auto read = prepare_read("SELECT ntile(3) OVER (ORDER BY k) AS bucket FROM orders", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    const auto &block = query.native_blocks.back();
    const auto &tile = block.windows.at(0);
    EXPECT_EQ(tile.function, "ntile");
    EXPECT_EQ(tile.arguments.at(0)->type.kind, LogicalTypeId::Integer);
    EXPECT_EQ(tile.arguments.at(0)->integer, 3);
    EXPECT_EQ(tile.type.kind, LogicalTypeId::Integer);
    EXPECT_EQ(block.projections.at(0).expression->kind, ExpressionKind::Cast);
    EXPECT_EQ(block.output_schema.at(0).type.kind, LogicalTypeId::BigInt);
    EXPECT_THROW(prepare_read("SELECT ntile(2147483648) OVER (ORDER BY k) FROM orders", orders),
                 std::invalid_argument);
}

TEST(DuckDBFrontend, AdvancedFramesRetainOffsetDirectionExclusionAndFilter) {
    auto read = prepare_read("SELECT count(*) FILTER (WHERE v > 0) OVER "
                             "(ORDER BY k DESC RANGE BETWEEN 2 PRECEDING AND 1 FOLLOWING EXCLUDE TIES) AS n, "
                             "sum(v) OVER (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW "
                             "EXCLUDE GROUP) AS s FROM orders", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    const auto &windows = query.native_blocks.back().windows;
    ASSERT_EQ(windows.size(), 2U);
    const auto &range = windows.front();
    EXPECT_EQ(range.frame_unit, NativeWindowFrameUnit::Range);
    EXPECT_TRUE(range.order.front().descending);
    EXPECT_EQ(range.exclusion, NativeWindowExclusion::Ties);
    EXPECT_EQ(range.start, NativeWindowBoundary::Preceding);
    EXPECT_EQ(range.end, NativeWindowBoundary::Following);
    ASSERT_TRUE(range.start_expression && range.end_expression && range.filter);
    EXPECT_EQ(range.filter->children.at(0)->column_id, 29U);
    EXPECT_EQ(windows.back().frame_unit, NativeWindowFrameUnit::Groups);
    EXPECT_EQ(windows.back().exclusion, NativeWindowExclusion::Group);
    EXPECT_THROW(prepare_read("SELECT count(*) OVER (ORDER BY k RANGE BETWEEN v PRECEDING AND CURRENT ROW) "
                              "FROM orders", orders), std::exception);
}

TEST(DuckDBFrontend, QualifyKeepsWindowBelowFinalProjectionAndSlice) {
    auto read = prepare_read("SELECT DISTINCT k + 1 AS x FROM orders WHERE k > 0 "
                             "QUALIFY row_number() OVER (PARTITION BY k ORDER BY v) = 1 "
                             "ORDER BY x DESC LIMIT 2", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    ASSERT_EQ(query.native_root, 2U);
    const auto &inner = query.native_blocks.front();
    const auto &outer = query.native_blocks.back();
    EXPECT_EQ(inner.parent, 2U);
    ASSERT_EQ(inner.windows.size(), 1U);
    EXPECT_TRUE(inner.filter);
    EXPECT_FALSE(inner.distinct || inner.has_slice);
    ASSERT_TRUE(outer.filter);
    EXPECT_EQ(outer.filter->kind, ExpressionKind::Column);
    EXPECT_EQ(outer.inputs.front().query, 1U);
    EXPECT_TRUE(outer.windows.empty());
    EXPECT_EQ(outer.projections.at(0).expression->kind, ExpressionKind::Add);
    EXPECT_EQ(outer.output_schema.size(), 1U);
    EXPECT_TRUE(outer.distinct && outer.order.at(0).descending);
    EXPECT_EQ(outer.limit, 2U);
    EXPECT_THROW(prepare_read("SELECT k FROM orders QUALIFY k > 0", orders), std::exception);
}

TEST(DuckDBFrontend, DistinctOnAndMergedJoinKeysKeepTheirOwners) {
    auto read = prepare_read("SELECT DISTINCT ON (k) k, a.v FROM orders a FULL JOIN orders b USING(k) "
                             "ORDER BY k, a.v DESC", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    auto &block = query.native_blocks.back();
    EXPECT_EQ(block.distinct_on.size(), 1U);
    EXPECT_FALSE(block.distinct);
    EXPECT_EQ(block.order.size(), 2U);
    EXPECT_EQ(block.projections.at(0).expression->kind, ExpressionKind::Coalesce);
    EXPECT_EQ(block.projections.at(1).expression->relation_id, 1U);
    EXPECT_THROW(prepare_read("SELECT * FROM orders a JOIN orders b USING (absent)", orders), std::exception);
    EXPECT_THROW(prepare_read("SELECT * FROM orders NATURAL JOIN (SELECT 1 AS x) b", orders), std::exception);
}

TEST(DuckDBFrontend, RejectsExternalAccessBeforeResolution) {
    unsigned calls = 0;
    for (const auto *sql : {"SELECT * FROM read_parquet('file.parquet')", "ATTACH 'data.db'", "LOAD json",
                            "SELECT * FROM orders; SELECT 2", "SELECT (SELECT read_blob('secret')) FROM orders",
                            "SELECT $1 FROM orders", "SELECT $__lemo_subquery_1, (SELECT 1) FROM orders",
                            "SELECT * FROM orders WHERE k IN (SELECT k FROM read_csv('secret'))",
                            "SELECT read_blob('secret') IN (SELECT k FROM orders)",
                            "SELECT k IN (1, read_blob('secret')) FROM orders",
                            "SELECT k BETWEEN 0 AND read_blob('secret') FROM orders",
                            "SELECT concat('x', read_blob('secret')) FROM orders",
                            "SELECT * FROM orders CROSS JOIN read_csv('secret')",
                            "WITH secret AS (SELECT * FROM read_csv('secret')) SELECT * FROM orders",
                            "WITH q AS (SELECT read_blob('secret')) SELECT * FROM q",
                            "SELECT k FROM orders UNION ALL SELECT * FROM read_parquet('secret')",
                            "SELECT k FROM orders EXCEPT SELECT read_blob('secret')",
                            "SELECT row_number() OVER (ORDER BY read_blob('secret')) FROM orders",
                            "SELECT CASE WHEN k > 1 THEN v ELSE read_blob('secret') END FROM orders",
                            "SELECT k FROM orders GROUP BY k HAVING read_blob('secret') IS NULL",
                            "SELECT count(*) FILTER (WHERE read_blob('secret') IS NULL) FROM orders",
                            "SELECT sum(k) FILTER (WHERE read_blob('secret') IS NULL) OVER () FROM orders",
                            "SELECT k FROM orders QUALIFY row_number() OVER () > read_blob('secret')",
                            "SELECT DISTINCT ON (read_blob('secret')) k FROM orders",
                            "SELECT * FROM orders a JOIN read_parquet('secret') b ON a.k = b.k",
                            "SELECT * FROM orders a JOIN orders b ON read_blob('secret') IS NULL",
                            "SELECT * FROM (SELECT * FROM read_csv('secret')) d",
                            "SELECT * FROM orders a JOIN (SELECT read_blob('secret') AS k) d ON a.k = d.k",
                            "SELECT read_blob('secret') FROM orders", "EXPLAIN ANALYZE SELECT 1",
                            "EXPLAIN (FORMAT JSON) SELECT 1"}) {
        SCOPED_TRACE(sql);
        EXPECT_THROW(prepare_read(sql, [&](const auto &name) { ++calls; return orders(name); }), std::invalid_argument);
    }
    EXPECT_EQ(calls, 0U);
}
TEST(DuckDBFrontend, RejectsMissingOrWrongSnapshotAndUnknownField) {
    EXPECT_THROW(prepare_read("FROM orders", [](const auto &name) {
        auto source = orders(name);
        source.at(0).snapshot.reset();
        return source;
    }), std::invalid_argument);
    EXPECT_THROW(prepare_read("FROM orders", [](const auto &name) {
        auto source = orders(name);
        source.at(0).source_name = "another";
        return source;
    }), std::invalid_argument);
    try {
        prepare_read("SELECT absent FROM orders", orders);
        FAIL() << "unknown field accepted";
    } catch (const std::exception &error) {
        EXPECT_NE(std::string(error.what()).find("absent"), std::string::npos);
    }
    EXPECT_EQ(prepare_read("SELECT * FROM orders", orders).query.native_blocks.at(0).output_schema.size(), 2U);
}
} // namespace
} // namespace lemo::duckdb_frontend

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
