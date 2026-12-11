#pragma once

#include "lemo/plan/native_query.hpp"
#include "lemo/plan/statement.hpp"
#include "lemo/plan/source_binding.hpp"
#include <map>
#include <set>
#include <string_view>
#include <variant>

namespace lemo::spark_sql {
inline constexpr std::string_view default_namespace = "default";
inline constexpr std::string_view session_catalog = "spark_catalog";

std::string spark_type_name(const DataType &type);

enum class Aggregate { CountStar, Count, CountIf, Sum, TrySum, Avg, TryAvg, Min, Max, BoolAnd, BoolOr, BitAnd, BitOr, BitXor, First, Last,
                       StddevSample, StddevPopulation, VarianceSample, VariancePopulation,
                       Correlation, CovarianceSample, CovariancePopulation, Skewness, Kurtosis,
                       RegrCount, RegrAvgX, RegrAvgY, RegrSlope, RegrIntercept, RegrR2, RegrSxx, RegrSyy, RegrSxy };

struct Column {
    std::string name;
    std::string qualifier;
};

struct Relation {
    std::string source;
    std::string alias;
    uint32_t query = 0;
};

struct Subquery {
    NativeQuerySubqueryKind kind;
    uint32_t query;
};

struct Projection;

struct WindowOrder {
    std::shared_ptr<const Projection> expression;
    bool descending;
    bool nulls_first;
};

struct WindowCalendarOffset {
    enum class Unit { Day, DayTime, YearMonth };
    CalendarOffset value;
    Unit unit = Unit::Day;
};

struct WindowSpecification {
    std::vector<std::shared_ptr<const Projection>> partitions;
    std::vector<WindowOrder> order;
    NativeWindowFrameUnit unit = NativeWindowFrameUnit::Rows;
    NativeWindowBoundary start = NativeWindowBoundary::UnboundedPreceding;
    NativeWindowBoundary end = NativeWindowBoundary::UnboundedFollowing;
    uint64_t start_offset = 0, end_offset = 0;
    Expression start_range, end_range;
    std::optional<WindowCalendarOffset> start_calendar, end_calendar;
    bool explicit_frame = false;
};
using WindowReference = std::variant<WindowSpecification, std::string>;
struct RankingWindow {
    std::string function;
    WindowReference specification;
    Expression buckets;
};

struct GroupingIndicator {
    bool all_keys;
    std::vector<Projection> keys;
};

struct CaseExpression;
struct Predicate;

enum class Arithmetic {
    Add, Subtract, Multiply, Divide, IntegralDivide, Remainder, PositiveModulo,
    TryAdd, TrySubtract, TryMultiply, TryDivide, TryRemainder
};
enum class NullFunction { Coalesce, NullIf };

struct Projection {
    std::string name;
    Expression literal;
    std::shared_ptr<const CaseExpression> conditional;
    std::shared_ptr<const Predicate> predicate;
    std::optional<DataType> cast_target;
    bool try_cast = false;
    std::optional<Arithmetic> arithmetic;
    std::optional<Subquery> subquery;
    std::optional<Aggregate> aggregate;
    std::shared_ptr<const Predicate> aggregate_filter;
    std::optional<WindowReference> aggregate_window;
    std::string_view window_value_function;
    std::optional<RankingWindow> window;
    std::optional<GroupingIndicator> grouping;
    std::vector<Projection> arguments;
    bool distinct = false;
    bool untyped_null = false;
    std::optional<NullFunction> null_function;
    std::string_view scalar_function;
    bool case_insensitive_like = false;
    bool binary_as_string = false;
    std::optional<std::string> alias;
    std::optional<std::string> star_qualifier;
    std::vector<Column> star_exclusions;
    std::string qualifier;
};

struct Comparison {
    Projection left;
    std::string operation;
    Projection right;
};

struct Membership {
    Projection operand;
    std::variant<Subquery, std::vector<Projection>> candidates;
    bool negated;
};

struct Between {
    Projection operand, lower, upper;
    bool negated;
};

struct IsTest {
    enum class Kind { Null, True, False, Unknown };
    Kind kind;
    bool negated;
};

enum class BooleanOperator { And, Or, Not };

struct Predicate {
    std::variant<Comparison, IsTest, BooleanOperator, Projection, Membership, Between> value;
    std::vector<Predicate> children;
};

struct CaseExpression {
    struct Branch {
        std::variant<Predicate, Projection> test;
        std::optional<Projection> result;
    };
    std::optional<Projection> operand;
    std::vector<Branch> branches;
    std::optional<Projection> fallback;
    bool null_safe_match = false;
};

enum class JoinCriteria { Natural, Unconditional };

struct Join {
    NativeJoinKind kind;
    Relation right;
    std::variant<Predicate, std::vector<std::string>, JoinCriteria> condition;
};

struct Order {
    std::variant<Column, int32_t, Projection, std::monostate> output;
    bool descending;
    bool nulls_first;
};

struct Select {
    std::optional<Relation> from;
    std::vector<Join> joins;
    std::vector<Projection> projections;
    bool distinct = false;
    std::optional<Predicate> filter;
    std::optional<Predicate> having;
    std::vector<std::variant<Column, uint32_t, Projection>> groups;
    std::vector<Projection> grouping_keys;
    std::vector<std::vector<Projection>> grouping_sets;
    bool group_by_ordinal = true;
    bool group_by_aliases = true;
    bool integer_grouping_id = false;
    bool legacy_statistical_aggregate = false;
    bool allow_qualified_count_star = false;
    std::map<std::string, WindowSpecification> windows;
    std::vector<Order> order;
    std::optional<uint64_t> limit;
    uint64_t offset = 0;
};

struct QueryTerm {
    NativeQueryKind kind = NativeQueryKind::Select;
    uint32_t left = 0, right = 0;
    Select statement;
    uint32_t cte_owner = 0;
    std::vector<std::string> column_aliases;
    std::vector<std::vector<Projection>> rows;
    std::optional<NativeQueryGenerator> generator;
};

using Query = std::vector<QueryTerm>;

struct SessionOptions {
    std::optional<bool> use_nulls_for_missing_insert_columns;
    std::optional<std::string> store_assignment_policy;
    std::optional<std::string> time_zone;
    std::string current_namespace{default_namespace};
    std::optional<bool> variable_substitute;
    std::optional<bool> double_quoted_identifiers;
    std::optional<bool> order_by_ordinal;
    std::optional<bool> group_by_ordinal;
    std::optional<bool> group_by_aliases;
    std::optional<bool> integer_grouping_id;
    std::optional<bool> legacy_statistical_aggregate;
    std::optional<bool> allow_parameterless_count;
    std::optional<bool> allow_qualified_count_star;
    std::optional<bool> append_user_group_by_for_grouping_id;
    std::optional<bool> legacy_set_precedence;
    std::optional<bool> cte_precedence_exception;
    std::optional<bool> chunk_base64_string;
    std::optional<bool> legacy_pad_binary_as_string;
    std::optional<bool> concat_binary_as_string;
    std::optional<bool> timestamp_ntz;
    std::optional<std::string_view> binary_output_style;
    std::map<std::string, std::string> custom_settings;
};
using SettingRows = std::vector<std::pair<std::string, std::string>>;
struct DescribeSource {
    std::string source;
    bool names_only;
    std::optional<std::string> expected_namespace;
    std::optional<std::string> column;
};
struct ExplainQuery {
    Query query;
};
struct DescribeQuery {
    Query query;
    bool names_only = false;
    std::optional<std::string> column;
    std::vector<std::optional<std::string>> column_comments;
};
struct UseNamespace {
    std::string name;
};
struct ShowNamespaces {
    std::optional<std::string> parent;
    std::optional<std::string> pattern;
};
struct ShowCurrentNamespace {};
struct ShowCatalogs {
    std::optional<std::string> pattern;
};
struct ShowTables {
    std::string schema;
    std::optional<std::string> pattern;
};
struct ShowViews {
    std::string schema;
    std::optional<std::string> pattern;
};
enum class StoreAssignmentPolicy { Ansi, Strict, Legacy };
struct InsertQuery {
    std::string target;
    Query query;
    std::vector<std::string> columns;
    bool by_name = false;
    bool use_nulls_for_missing_columns = true;
    StoreAssignmentPolicy store_assignment_policy = StoreAssignmentPolicy::Ansi;
};

struct TempView {
    std::string sql;
    SessionOptions options;
    std::vector<std::string> columns;
    std::set<std::string> dependencies;
    std::vector<std::optional<std::string>> column_comments;
};
using SessionViews = std::map<std::string, TempView>;

struct CreateTempView {
    std::string name;
    std::string display_name;
    bool replace;
    TempView view;
    Query query;
};
struct RenameTempView {
    std::string name;
    std::string target;
};
struct DropTempView {
    std::string name;
    bool if_exists = false;
};
using Statement = std::variant<Query, SettingRows, DescribeSource, ExplainQuery, DescribeQuery, InsertQuery,
                               CreateTempView, DropTempView, RenameTempView, ShowViews, ShowCatalogs, ShowTables, UseNamespace,
                               ShowNamespaces, ShowCurrentNamespace>;

std::optional<Statement> parse_next(std::string_view &sql, SessionOptions &options, const SessionViews &views);
void skip_failed_statement(std::string_view &sql, const SessionOptions &options);
struct BoundQuery {
    NativeQuery query;
    std::vector<std::string> output_labels;
    std::vector<bool> void_output_columns;
};

BoundQuery bind_query(const Query &statement, const std::vector<SourceBinding> &bindings);
StatementPlan bind_insert(BoundQuery input, SourceBinding target, const InsertQuery &insert);
}
