#include "gtest_runner.hpp"
#include "lemo/common/async_log.hpp"
#include "lemo/common/query_trace.h"
#include "lemo/executor/executor.hpp"
#include "lemo/executor/native_plan.hpp"
#include "duckdb/main/relation.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/bound_statement.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include <duckdb/main/client_context.hpp>
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/common/exception/conversion_exception.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/function/function_binder.hpp"
#include <filesystem>
#include <future>
#include <iostream>
#include <sstream>
#include <unistd.h>
#include <optional>
#include <algorithm>
#include <cmath>
#include <cstdlib>
#include <exception>
#include <duckdb/common/types/data_chunk.hpp>

namespace {
void require(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
struct NativePlanDirectory {
    std::filesystem::path path;
    NativePlanDirectory() {
        auto pattern=(std::filesystem::temp_directory_path()/"lemo-native-plan-XXXXXX").string();
        std::vector<char> name(pattern.begin(),pattern.end());name.push_back('\0');
        const auto *created=::mkdtemp(name.data());
        if(!created)throw std::runtime_error("cannot create native plan fixture");
        path=created;
    }
    ~NativePlanDirectory() {
        if(std::uncaught_exceptions() || ::testing::Test::HasFailure()) {
            std::cerr<<"retained native plan fixture: "<<path<<'\n';return;
        }
        std::error_code error;std::filesystem::remove_all(path,error);
        if(error)ADD_FAILURE()<<"cannot remove native plan fixture "<<path<<": "<<error.message();
    }
};
// Fail during physical planning, after the adapter's bind/ResolveTypes phase.
class FailingPhysicalPlan : public duckdb::LogicalExtensionOperator {
public:
    duckdb::PhysicalOperator &CreatePlan(duckdb::ClientContext &, duckdb::PhysicalPlanGenerator &) override {
        throw duckdb::IOException("native pending diagnostic");
    }
    duckdb::vector<duckdb::ColumnBinding> GetColumnBindings() override {
        return {{duckdb::TableIndex(100), duckdb::ProjectionIndex(0)}};
    }
    duckdb::vector<duckdb::TableIndex> GetTableIndex() const override { return {duckdb::TableIndex(100)}; }
    void ResolveTypes() override { types = {duckdb::LogicalType::BIGINT}; }
};

void native_error_contract(lemo::DuckDBExecutor &executor) {
    const std::string message = "native prepare diagnostic";
    const duckdb::ConversionException original(message);
    bool failed = false;
    try {
        executor.query(lemo::DuckDBPlan{[&](duckdb::Connection &) -> duckdb::unique_ptr<duckdb::LogicalOperator> {
            throw original;
        }});
    } catch (const lemo::DuckDBQueryError &error) {
        failed = error.phase() == lemo::DuckDBQueryPhase::Prepare &&
            error.type() == DUCKDB_ERROR_CONVERSION && error.what() == std::string(original.what());
    }
    require(failed && executor.query("SELECT 42").rows == 1, "native Prepare lost error type/message or connection");
    failed = false;
    try {
        executor.query(lemo::DuckDBPlan{[](duckdb::Connection &) -> duckdb::unique_ptr<duckdb::LogicalOperator> {
            return duckdb::make_uniq<FailingPhysicalPlan>();
        }});
    } catch (const lemo::DuckDBQueryError &error) {
        failed = error.phase() == lemo::DuckDBQueryPhase::Pending && error.type() == DUCKDB_ERROR_IO &&
            std::string(error.what()).find("native pending diagnostic") != std::string::npos;
    }
    require(failed && executor.query("SELECT 42").rows == 1, "native Pending lost error type/message or connection");
    bool cancelled = false;
    try {
        executor.query(lemo::DuckDBPlan{[&](duckdb::Connection &) -> duckdb::unique_ptr<duckdb::LogicalOperator> {
            executor.request_cancel();
            throw original;
        }});
    } catch (const lemo::Cancelled &) { cancelled = true; }
    require(cancelled && executor.query("SELECT 42").rows == 1, "native typed error overrode cancellation");
}

lemo::DuckDBPlan scan(const std::string &path, int64_t threshold, bool aggregate = false) {
    return {[=](duckdb::Connection &connection) {
        using namespace duckdb;
        // TableFunction binds scan metadata with the connection's transaction
        // helper. Do not call it while holding another ClientContext lock.
        auto relation = path.empty() ? connection.TableFunction("range", {Value::BIGINT(1000000000000LL)}) :
            connection.TableFunction("read_parquet", {Value(path)});
        unique_ptr<LogicalOperator> root;
        connection.context->RunFunctionInTransaction([&] {
            auto binder = Binder::CreateBinder(*connection.context);
            auto node = relation->GetQueryNode();
            auto bound = binder->Bind(*node);
            root = std::move(bound.plan);
        });
        root->ResolveOperatorTypes();
        if (root->types.size() != 1 || root->types[0] != LogicalType::BIGINT)
            throw std::invalid_argument("expected BIGINT input schema");
        const auto bindings = root->GetColumnBindings();
        auto column = [&] { return make_uniq<BoundColumnRefExpression>(root->types[0], bindings[0]); };
        auto filter = make_uniq<LogicalFilter>(BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
            column(), make_uniq<BoundConstantExpression>(Value::BIGINT(threshold))));
        filter->children.push_back(std::move(root));
        vector<unique_ptr<Expression>> expressions;
        expressions.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT, bindings[0]));
        root = make_uniq<LogicalProjection>(TableIndex(100), std::move(expressions));
        root->children.push_back(std::move(filter));
        root->ResolveOperatorTypes();
        if (aggregate) {
            vector<unique_ptr<Expression>> aggregates;
            connection.context->RunFunctionInTransaction([&] {
                auto &entry = Catalog::GetEntry<AggregateFunctionCatalogEntry>(*connection.context, "system", "main", "sum");
                auto function = entry.functions.GetFunctionByArguments(*connection.context, {LogicalType::BIGINT});
                vector<unique_ptr<Expression>> args;
                args.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT, ColumnBinding(TableIndex(100), ProjectionIndex(0))));
                aggregates.push_back(FunctionBinder(*connection.context).BindAggregateFunction(function, std::move(args)));
            });
            auto next = make_uniq<LogicalAggregate>(TableIndex(101), TableIndex(102), std::move(aggregates));
            next->children.push_back(std::move(root)); root = std::move(next);
        }
        return root;
    }};
}
lemo::DuckDBPlan window_root(const std::string &path) {
    return {[=](duckdb::Connection &connection) {
        using namespace duckdb;
        unique_ptr<LogicalOperator> root;
        auto statements = connection.ExtractStatements("SELECT k, avg(k) OVER (PARTITION BY k % 3) FROM read_parquet(" +
            lemo::sql_string(path) + ")");
        connection.context->RunFunctionInTransaction([&] {
            auto binder = Binder::CreateBinder(*connection.context);
            auto bound = binder->Bind(*statements.front());
            root = std::move(bound.plan);
        });
        require(root->type == LogicalOperatorType::LOGICAL_PROJECTION && root->children.size() == 1,
                "window fixture final projection");
        auto window = std::move(root->children.front());
        window->ResolveOperatorTypes();
        require(window->type == LogicalOperatorType::LOGICAL_WINDOW && window->types.size() == 2,
                "window fixture must expose raw Task root");
        return window;
    }};
}
// shape: balanced, right-deep, left-deep. The projection above the Union also
// checks that the externally referenced table binding is preserved.
lemo::DuckDBPlan union_plan(std::vector<std::string> paths, unsigned shape, bool distinct_right = false,
                             bool enormous_tail = false, bool failing_tail = false, bool ordered = false) {
    return {[=](duckdb::Connection &connection) {
        using namespace duckdb;
        auto binder = Binder::CreateBinder(*connection.context);
        std::function<unique_ptr<LogicalOperator>(size_t,size_t)> build = [&](size_t begin,size_t end) -> unique_ptr<LogicalOperator> {
            if (end-begin == 1) {
                auto relation = (enormous_tail || failing_tail) && end == paths.size() ?
                    connection.TableFunction("range", {Value::BIGINT(enormous_tail ? 1000000000000LL : 3)}) :
                    connection.TableFunction("read_parquet", {Value(paths[begin])});
                if (failing_tail && end == paths.size())
                    relation = relation->Project("CAST(CASE WHEN range=1 THEN 'invalid' ELSE '3' END AS BIGINT)");
                unique_ptr<LogicalOperator> root;
                connection.context->RunFunctionInTransaction([&] {
                    auto child = Binder::CreateBinder(*connection.context,binder.get());
                    auto query = relation->GetQueryNode();root = std::move(child->Bind(*query).plan);
                });
                return root;
            }
            const auto mid = shape == 1 ? begin+1 : shape == 2 ? end-1 : begin+(end-begin)/2;
            auto left = build(begin,mid), right = build(mid,end);
            return make_uniq<LogicalSetOperation>(binder->GenerateTableIndex(),1,std::move(left),std::move(right),
                LogicalOperatorType::LOGICAL_UNION,!(distinct_right && begin > 0));
        };
        auto root = build(0,paths.size());root->ResolveOperatorTypes();
        vector<unique_ptr<Expression>> columns;
        columns.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT,root->GetColumnBindings()[0]));
        auto projected = make_uniq<LogicalProjection>(binder->GenerateTableIndex(),std::move(columns));
        projected->children.push_back(std::move(root));
        if (!ordered) return unique_ptr<LogicalOperator>(std::move(projected));
        vector<BoundOrderByNode> orders;
        orders.emplace_back(OrderType::DESCENDING,OrderByNullType::NULLS_LAST,
            make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT,projected->GetColumnBindings()[0]));
        auto sorted = make_uniq<LogicalOrder>(std::move(orders));sorted->children.push_back(std::move(projected));
        return unique_ptr<LogicalOperator>(std::move(sorted));
    }};
}
void ordered_scan_slice_contract(const std::filesystem::path &directory) {
    auto instance=std::make_shared<lemo::DuckDBInstance>((directory/"slice-spill").string(),lemo::ExecutorResources{});
    lemo::DuckDBExecutor executor(instance),observer(instance);
    std::string paths="[";
    for(int part=0;part<2;++part) {
        const auto file=(directory/("slice-"+std::to_string(part)+".parquet")).string();
        executor.query("COPY (SELECT (90000-i-"+std::to_string(part*12000)+")::BIGINT k FROM range(12000) t(i) ORDER BY i) TO "+
            lemo::sql_string(file)+" (FORMAT PARQUET, ROW_GROUP_SIZE 2048)");
        if(part)paths+=",";paths+=lemo::sql_string(file);
    }
    paths+="]";
    const auto preserves_order=[](lemo::DuckDBExecutor &owner) {
        bool result=false;owner.query("SELECT current_setting('preserve_insertion_order')",[&](duckdb_data_chunk chunk) {
            result=reinterpret_cast<duckdb::DataChunk *>(chunk)->GetValue(0,0).GetValue<bool>();return true;
        });return result;
    };
    executor.query("SET SESSION preserve_insertion_order=false");
    observer.query("SET SESSION preserve_insertion_order=false");
    duckdb::Connection *active = nullptr;
    const auto bind_scan = [&](duckdb::Connection &connection, const std::string &suffix) {
        active = &connection;
        auto statements = connection.ExtractStatements("SELECT k FROM read_parquet(" + paths + ")" + suffix);
        duckdb::unique_ptr<duckdb::LogicalOperator> root;
        connection.context->RunFunctionInTransaction([&] {
            auto binder = duckdb::Binder::CreateBinder(*connection.context);
            root = binder->Bind(*statements.front()).plan;
        });
        return root;
    };
    lemo::DuckDBPlan declared_order{[&](duckdb::Connection &connection) {
        return bind_scan(connection, "");
    }};
    declared_order.preserve_input_order=true;
    size_t declared_rows=0;
    executor.query(declared_order,[&](duckdb_data_chunk chunk) {
        duckdb::Value setting;active->context->TryGetCurrentSetting("preserve_insertion_order",setting);
        require(setting.GetValue<bool>() && !preserves_order(observer),"authenticated input-order requirement must survive without a LIMIT");
        auto &batch=*reinterpret_cast<duckdb::DataChunk *>(chunk);
        for(idx_t i=0;i<batch.size();++i)require(batch.GetValue(0,i).GetValue<int64_t>()==90000-int64_t(declared_rows++),
            "explicit input-order requirement changed the original file sequence");
        return true;
    });
    require(declared_rows==24000 && !preserves_order(executor),"explicit input-order override lost rows or leaked settings");
    // Cross a physical file boundary and several row groups. The independent
    // expected sequence comes from the fixture's explicit COPY ordering.
    lemo::DuckDBPlan sliced{[&](duckdb::Connection &connection) {
        return bind_scan(connection, " LIMIT 3000 OFFSET 11000");
    }};
    std::vector<int64_t> actual;
    executor.query(sliced,[&](duckdb_data_chunk chunk) {
        duckdb::Value setting;active->context->TryGetCurrentSetting("preserve_insertion_order",setting);
        require(setting.GetValue<bool>() && !preserves_order(observer),"native slice must preserve only its own connection's iterator order");
        auto &batch=*reinterpret_cast<duckdb::DataChunk *>(chunk);
        for(idx_t i=0;i<batch.size();++i)actual.push_back(batch.GetValue(0,i).GetValue<int64_t>());
        return true;
    });
    require(actual.size()==3000,"ordered native slice changed cardinality");
    for(size_t i=0;i<actual.size();++i)require(actual[i]==90000-11000-int64_t(i),"native slice changed file/row-group iterator order");
    require(!preserves_order(executor) && !preserves_order(observer),"native slice did not restore the explicit false setting");
    bool failed=false;
    try {executor.query(sliced,[](duckdb_data_chunk)->bool {throw std::runtime_error("slice consumer failure");});}
    catch(const std::runtime_error &error){failed=std::string(error.what())=="slice consumer failure";}
    require(failed && !preserves_order(executor),"native slice failure leaked connection order settings");
    bool cancelled=false;
    try {executor.query(sliced,[&](duckdb_data_chunk){executor.request_cancel();return true;});}
    catch(const lemo::Cancelled &){cancelled=true;}
    require(cancelled && !preserves_order(executor),"native slice cancellation leaked connection order settings");
    executor.query("RESET SESSION preserve_insertion_order");
    require(executor.query(sliced).rows==3000 && preserves_order(executor),"native slice failed to restore the inherited default setting");
}
void streaming_union_contract(const std::filesystem::path &directory) {
    auto instance = std::make_shared<lemo::DuckDBInstance>((directory/"union-spill").string(),lemo::ExecutorResources{});
    lemo::DuckDBExecutor executor(instance), observer(instance);
    const auto preserves_order = [](lemo::DuckDBExecutor &query) {
        bool setting = false;
        query.query("SELECT current_setting('preserve_insertion_order')",[&](duckdb_data_chunk chunk) {
            setting = reinterpret_cast<duckdb::DataChunk *>(chunk)->GetValue(0,0).GetValue<bool>();return true;
        });
        return setting;
    };
    require(preserves_order(executor) && preserves_order(observer),"unexpected insertion order default");
    executor.query("SET SESSION preserve_insertion_order=true");
    const auto a = (directory/"union-a.parquet").string(), b = (directory/"union-b.parquet").string(),
        empty = (directory/"union-empty.parquet").string();
    executor.query("COPY (SELECT k::BIGINT k FROM (VALUES (1),(1),(NULL)) t(k)) TO "+lemo::sql_string(a)+" (FORMAT PARQUET)");
    executor.query("COPY (SELECT k::BIGINT k FROM (VALUES (2),(NULL)) t(k)) TO "+lemo::sql_string(b)+" (FORMAT PARQUET)");
    executor.query("COPY (SELECT 0::BIGINT k WHERE false) TO "+lemo::sql_string(empty)+" (FORMAT PARQUET)");
    for (unsigned shape = 0;shape < 3;++shape) {
        std::vector<std::optional<int64_t>> actual;
        const auto stats = executor.query(union_plan({a,b,empty,a,empty,b,a,empty},shape),[&](duckdb_data_chunk chunk) {
            auto &native = *reinterpret_cast<duckdb::DataChunk *>(chunk);
            for (idx_t i=0;i<native.size();++i) {
                auto value = native.GetValue(0,i);
                actual.push_back(value.IsNull() ? std::optional<int64_t>{} : value.GetValue<int64_t>());
            }
            require(preserves_order(observer),"native Union changed the shared database or another connection");
            return true;
        });
        std::vector<std::optional<int64_t>> expected{1,1,{},2,{},1,1,{},2,{},1,1,{}};
        std::sort(expected.begin(),expected.end());std::sort(actual.begin(),actual.end());
        require(stats.rows == expected.size() && actual == expected,"nested streaming Union lost rows, NULLs or duplicates");
        require(preserves_order(executor),"native Union did not restore the connection setting");
        require(executor.query(union_plan({empty,empty,empty,empty},shape)).rows == 0,"empty streaming Union produced rows");
    }
    require(executor.query(union_plan({a,a,b},1,true)).rows == 6,"streaming Union changed a DISTINCT boundary");
    const auto large = (directory/"union-large.parquet").string();
    executor.query("COPY (SELECT CASE WHEN i%1000=0 THEN NULL ELSE i%97 END::BIGINT k FROM range(250000) t(i)) TO "+
        lemo::sql_string(large)+" (FORMAT PARQUET)");
    int64_t expected_sum = 0, actual_sum = 0;uint64_t nulls = 0;
    for (int64_t i=0;i<250000;++i) if (i%1000) expected_sum += i%97;
    const auto large_stats = executor.query(union_plan({large,empty,large,large,large,large,empty,large},0),[&](duckdb_data_chunk chunk) {
        auto &native = *reinterpret_cast<duckdb::DataChunk *>(chunk);
        for (idx_t i=0;i<native.size();++i) {
            auto value = native.GetValue(0,i);
            if (value.IsNull()) ++nulls;else actual_sum += value.GetValue<int64_t>();
        }
        return true;
    });
    require(large_stats.rows == 1500000 && large_stats.batches > 1 && nulls == 1500 && actual_sum == expected_sum*6,
        "streaming Union lost rows across buffer replenishment");
    std::vector<std::optional<int64_t>> ordered;
    executor.query(union_plan({a,b,a,b},0,false,false,false,true),[&](duckdb_data_chunk chunk) {
        auto &native = *reinterpret_cast<duckdb::DataChunk *>(chunk);
        for (idx_t i=0;i<native.size();++i) {
            auto value = native.GetValue(0,i);
            ordered.push_back(value.IsNull() ? std::optional<int64_t>{} : value.GetValue<int64_t>());
        }
        return true;
    });
    require(ordered == std::vector<std::optional<int64_t>>({2,2,1,1,1,1,{},{},{},{}}),"native Union changed explicit ORDER BY");
    bool failed = false;
    try {executor.query(union_plan({a,b,a,b},0,false,false,true));}
    catch (const lemo::DuckDBQueryError &error) {
        failed = error.phase() == lemo::DuckDBQueryPhase::Fetch && error.type() == DUCKDB_ERROR_CONVERSION;
    }
    require(failed && preserves_order(executor),"late Union error was lost or did not restore the connection setting");
    executor.query("SET SESSION preserve_insertion_order=false");
    require(executor.query(union_plan({a,b,a,b},0)).rows == 10 && !preserves_order(executor),"Union overwrote an existing false setting");
    executor.query("RESET SESSION preserve_insertion_order");

    // A full-result workaround must fail this test: the final branch has a
    // trillion rows. A streaming consumer can cancel after the first batch.
    bool callback = false;
    auto running = std::async(std::launch::async,[&] {
        try {
            executor.query(union_plan({a,b,empty,a},0,false,true),[&](duckdb_data_chunk) {callback = true;return false;});
        } catch (const lemo::Cancelled &) {return true;}
        return false;
    });
    const auto deadline = std::chrono::steady_clock::now()+std::chrono::seconds(5);
    bool timed_out = false;
    while (running.wait_for(std::chrono::milliseconds(2)) != std::future_status::ready) {
        if (std::chrono::steady_clock::now() > deadline) {timed_out = true;executor.request_cancel();}
        if (std::chrono::steady_clock::now() > deadline+std::chrono::seconds(5)) std::_Exit(2);
    }
    require(running.get() && callback && !timed_out,"Union did not deliver a cancellable batch before materializing the tail");
    require(executor.query("SELECT 42").rows == 1 && preserves_order(executor) && preserves_order(observer),
        "streaming Union cancellation did not release the connection or restore settings");
}
}

static int run_contract() {
    namespace fs = std::filesystem;
    try {
        NativePlanDirectory fixture;const auto &directory=fixture.path;
        lemo::DuckDBExecutor executor((directory / "spill").string());
        const auto input = (directory / "input.parquet").string();
        // Auxiliary SQL creates input only; tested compute uses native operators.
        executor.query("COPY (SELECT CASE WHEN i % 100 = 0 THEN NULL ELSE i END::BIGINT AS k FROM range(10000) t(i)) TO " +
            lemo::sql_string(input) + " (FORMAT PARQUET)");
        {
            using namespace lemo;
            using namespace duckdb;
            DataChunk chunk;chunk.Initialize(Allocator::DefaultAllocator(),{duckdb::LogicalType::BIGINT});
            chunk.SetCardinality(3);
            chunk.SetValue(0,0,Value::BIGINT(1));chunk.SetValue(0,1,Value(duckdb::LogicalType::BIGINT));chunk.SetValue(0,2,Value::BIGINT(3));
            LogicalSchema schema{{1,"k",{lemo::LogicalTypeId::BigInt},true}};
            validate_chunk(reinterpret_cast<duckdb_data_chunk>(&chunk),schema);
            schema[0].nullable=false;bool rejected=false;
            try{validate_chunk(reinterpret_cast<duckdb_data_chunk>(&chunk),schema);}catch(const std::exception &){rejected=true;}
            require(rejected,"NOT NULL output accepted a NULL");
            SelectionVector selection(2);selection.set_index(0,2);selection.set_index(1,0);
            chunk.Slice(selection,2);
            validate_chunk(reinterpret_cast<duckdb_data_chunk>(&chunk),schema);
            schema[0].type={lemo::LogicalTypeId::Integer};rejected=false;
            try{validate_chunk(reinterpret_cast<duckdb_data_chunk>(&chunk),schema);}catch(const std::exception &){rejected=true;}
            require(rejected,"output schema type mismatch accepted");
        }
        int64_t sum = 0;
        {
            lemo::LogicalSchema output{{1,"k",{lemo::LogicalTypeId::BigInt},true},
                                  {2,"average",{lemo::LogicalTypeId::Double},true}};
            size_t rows = 0,null_rows=0;
            std::vector<bool> seen(10000,false);
            executor.query(window_root(input), [&](duckdb_data_chunk chunk) {
                lemo::validate_chunk(chunk, output);
                auto &batch = *reinterpret_cast<duckdb::DataChunk *>(chunk);
                for (duckdb::idx_t row = 0; row < batch.size(); ++row) {
                    if (batch.GetValue(0,row).IsNull()) {
                        ++null_rows;
                        require(batch.GetValue(1,row).IsNull(), "NULL Window partition result");
                    } else {
                        const auto key = batch.GetValue(0,row).GetValue<int64_t>();
                        require(key>=0 && key<10000 && key%100!=0 && !seen[size_t(key)],"Window input row identity");
                        seen[size_t(key)]=true;
                        // Each remainder has 3300 non-NULL input values.
                        const double expected[] = {5000.01,4999.99,5000.0};
                        require(std::abs(batch.GetValue(1,row).GetValue<double>() - expected[key % 3]) < 1e-8,
                                "Window partition average value");
                    }
                    ++rows;
                }
                return true;
            });
            require(rows == 10000 && null_rows==100 &&
                std::count(seen.begin(),seen.end(),true)==9900, "Window root row multiplicity");
        }
        auto stats = executor.query(scan(input, 10), [&](duckdb_data_chunk chunk) {
            auto values = static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0)));
            for (idx_t i = 0; i < duckdb_data_chunk_get_size(chunk); ++i) sum += values[i];
            return true;
        });
        require(stats.rows == 9890 && stats.batches > 1 && sum == 49499945, "native scan/filter/project NULL or batches");
        require(executor.query(scan(input, 10000)).rows == 0, "native empty filter");
        std::string aggregate;
        stats = executor.query(scan(input, 10, true), [&](duckdb_data_chunk chunk) {
            auto &native = *reinterpret_cast<duckdb::DataChunk *>(chunk);
            aggregate = native.GetValue(0, 0).ToString(); return true;
        });
        require(stats.rows == 1 && aggregate == "49499945", "native aggregate function binding");
        bool null_sum = false;
        executor.query(scan(input, 10000, true), [&](duckdb_data_chunk chunk) {
            null_sum = reinterpret_cast<duckdb::DataChunk *>(chunk)->GetValue(0, 0).IsNull(); return true;
        });
        require(null_sum, "empty native aggregate must return NULL");
        bool cancelled = false;
        try { executor.query(scan(input, 0), [](duckdb_data_chunk) { return false; }); }
        catch (const lemo::Cancelled &) { cancelled = true; }
        require(cancelled && executor.query(scan(input, 10000)).rows == 0, "native callback cancellation cleanup");
        bool failed = false;
        try { executor.query(lemo::DuckDBPlan{[](duckdb::Connection &) -> duckdb::unique_ptr<duckdb::LogicalOperator> {
            throw std::invalid_argument("invalid typed input");
        }}); } catch (const lemo::DuckDBQueryError &e) {
            failed = e.phase() == lemo::DuckDBQueryPhase::Prepare && !e.type() &&
                std::string(e.what()) == "invalid typed input";
        }
        require(failed && executor.query("SELECT 42").rows == 1, "native bind failure cleanup");
        // Aggregate produces no batch before completion; this exercises compute
        // interruption on the same task connection, followed by a healthy query.
        auto running = std::async(std::launch::async, [&] {
            try { executor.query(scan("", 0, true)); return false; }
            catch (const lemo::Cancelled &) { return true; }
        });
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (running.wait_for(std::chrono::milliseconds(2)) != std::future_status::ready) {
            executor.request_cancel();
            if (std::chrono::steady_clock::now() > deadline) std::_Exit(2);
        }
        require(running.get() && executor.query(scan(input, 10000)).rows == 0, "native compute cancel cleanup");
        const auto wrong = (directory / "wrong.parquet").string();
        executor.query("COPY (SELECT 'text' AS k) TO " + lemo::sql_string(wrong) + " (FORMAT PARQUET)");
        failed = false;
        try { executor.query(scan(wrong, 0)); }
        catch (const lemo::DuckDBQueryError &e) {
            failed = e.phase() == lemo::DuckDBQueryPhase::Prepare &&
                std::string(e.what()).find("expected BIGINT") != std::string::npos;
        }
        require(failed && executor.query(scan(input, 10000)).rows == 0, "native wrong input type cleanup");
        executor.request_stop(); cancelled = false;
        try { executor.query(scan(input, 0)); } catch (const lemo::Cancelled &) { cancelled = true; }
        require(cancelled, "native permanent stop");
        std::cout << "PASS native scan/filter/project/aggregate, NULL, empty, batches, cancel, cleanup\n";
    } catch (const std::exception &e) { ADD_FAILURE() << e.what() << '\n'; return 1; }
    return 0;
}

TEST(NativePlan, ErrorPhaseAndCancellationIdentity) {
    NativePlanDirectory directory;
    lemo::DuckDBExecutor executor((directory.path/"spill").string());
    native_error_contract(executor);
}

TEST(NativePlan, OrderedFileAndRowGroupSlice) {
    NativePlanDirectory directory;
    ordered_scan_slice_contract(directory.path);
}

TEST(NativePlan, StreamingUnionAndCancellation) {
    NativePlanDirectory directory;
    streaming_union_contract(directory.path);
}

TEST(NativePlan, NativePlanExecutionAndInterruption) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(NativePlan, SynchronousFetchTraceRequiresCompleteDrain) {
    NativePlanDirectory directory;
    lemo::DuckDBExecutor executor((directory.path / "spill").string());
    const auto path = (directory.path / "input.parquet").string();
    executor.query("COPY (SELECT i::BIGINT k FROM range(10000) t(i)) TO " +
        lemo::sql_string(path) + " (FORMAT PARQUET)");
    lemo::drain_logging();
    std::ostringstream log;
    struct Restore {
        int trace;
        std::streambuf *sink;
        ~Restore() {
            lemo_query_trace_exchange(trace);
            lemo::drain_logging();
            std::cerr.rdbuf(sink);
        }
    } restore{lemo_query_trace_exchange(0), std::cerr.rdbuf(log.rdbuf())};
    EXPECT_EQ(executor.query(scan(path, 10)).rows, 9989u);
    lemo_query_trace_exchange(1);
    EXPECT_THROW(executor.query(scan(path, 10), [](duckdb_data_chunk) { return false; }), lemo::Cancelled);
    const auto full = executor.query(scan(path, 10));
    EXPECT_GT(full.batches, 1u);
    EXPECT_EQ(executor.query(scan(path, 10000)).rows, 0u);
    lemo::drain_logging();
    std::istringstream records(log.str());
    std::vector<std::string> summaries;
    for (std::string line; std::getline(records, line);)
        if (line.find("\"event\":\"native_fetch_timing\"") != std::string::npos) summaries.push_back(line);
    ASSERT_EQ(summaries.size(), 2u);
    EXPECT_NE(summaries[0].find("\"fetch_calls\":" + std::to_string(full.batches + 1) + ","), std::string::npos);
    EXPECT_NE(summaries[1].find("\"fetch_calls\":1,"), std::string::npos);
    EXPECT_NE(summaries[1].find("\"longest_fetch_call\":1,"), std::string::npos);
    for (const auto &summary : summaries) {
        const auto field = [&](const std::string &name) {
            const auto token = "\"" + name + "\":";
            const auto start = summary.find(token);
            if (start == std::string::npos) throw std::runtime_error("missing " + name);
            return std::stoull(summary.substr(start + token.size()));
        };
        EXPECT_GE(field("longest_fetch_call"), 1u);
        EXPECT_LE(field("longest_fetch_call"), field("fetch_calls"));
        EXPECT_LE(field("longest_fetch_ns"), field("fetch_ns"));
        if (field("fetch_calls") == 1) EXPECT_EQ(field("longest_fetch_ns"), field("fetch_ns"));
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
