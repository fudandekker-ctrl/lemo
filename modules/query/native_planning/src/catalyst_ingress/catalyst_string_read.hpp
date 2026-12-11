#pragma once
#include "lemo/native_planning/catalyst_like.hpp"
#include "lemo/native_planning/catalyst_string_predicate.hpp"
#include "lemo/native_planning/catalyst_string_unary.hpp"
#include "lemo/native_planning/catalyst_concat.hpp"
#include "lemo/native_planning/catalyst_case_conversion.hpp"
#include "lemo/native_planning/catalyst_collation.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include <typeinfo>

namespace lemo::native_read_detail {
// Both read boundaries authenticate the same private native providers, even
// when an aggregate, subquery or lambda defers compilation of the real inputs.
inline bool validate_native_read_string(const catalyst::Expression::Ptr &expression,
        duckdb::Connection &connection) {
    namespace c = catalyst;
    auto access = c::CurrentAccess::get();
    const auto &kind = typeid(*expression);
    if (kind == typeid(c::Like)) {
        (void)restore_native_like(connection, *access.cast<const c::Like>(expression));
    } else if (kind == typeid(c::LikeAll) || kind == typeid(c::NotLikeAll) ||
            kind == typeid(c::LikeAny) || kind == typeid(c::NotLikeAny)) {
        (void)restore_native_multi_like(connection, *access.cast<const c::MultiLikeBase>(expression));
    } else if (kind == typeid(c::StartsWith) || kind == typeid(c::EndsWith) || kind == typeid(c::Contains)) {
        (void)restore_native_string_predicate(connection, *access.cast<const c::StringPredicate>(expression));
    } else if (kind == typeid(c::Length)) {
        (void)restore_native_string_unary(connection, *access.cast<const c::Length>(expression));
    } else if (kind == typeid(c::BitLength)) {
        (void)restore_native_string_unary(connection, *access.cast<const c::BitLength>(expression));
    } else if (kind == typeid(c::OctetLength)) {
        (void)restore_native_string_unary(connection, *access.cast<const c::OctetLength>(expression));
    } else if (kind == typeid(c::Ascii)) {
        (void)restore_native_string_unary(connection, *access.cast<const c::Ascii>(expression));
    } else if (kind == typeid(c::Chr)) {
        (void)restore_native_string_unary(connection, *access.cast<const c::Chr>(expression));
    } else if (kind == typeid(c::CollationKey)) {
        (void)restore_native_collation_key(connection, *access.cast<const c::CollationKey>(expression));
    } else if (kind == typeid(c::Concat)) {
        (void)restore_native_concat(connection, *access.cast<const c::Concat>(expression));
    } else if (kind == typeid(c::StringRepeat)) {
        const auto repeat=access.cast<const c::StringRepeat>(expression);
        if(!repeat->binding_matches_input() || !is_native_repeat_function(*repeat->function()))
            throw std::invalid_argument("StringRepeat requires its qualified native definition");
        (void)restore_native_scalar_function(connection,*repeat->function());
    } else if (kind == typeid(c::StringInstr)) {
        const auto instr=access.cast<const c::StringInstr>(expression);
        if(!instr->binding_matches_input() || !is_native_instr_function(*instr->function()))
            throw std::invalid_argument("StringInstr requires its qualified native definition");
        (void)restore_native_scalar_function(connection,*instr->function());
    } else if (kind == typeid(c::StringReplace)) {
        const auto replace=access.cast<const c::StringReplace>(expression);
        if(!replace->binding_matches_input() || !is_native_replace_function(*replace->function()))
            throw std::invalid_argument("StringReplace requires its qualified native definition");
        (void)restore_native_scalar_function(connection,*replace->function());
    } else if (kind == typeid(c::StringTrim)) {
        const auto trim=access.cast<const c::StringTrim>(expression);
        if(!trim->binding_matches_input() || !is_native_trim_function(*trim->function()))
            throw std::invalid_argument("StringTrim requires its qualified native definition");
        (void)restore_native_scalar_function(connection,*trim->function());
    } else if (kind == typeid(c::StringTrimLeft)) {
        const auto ltrim=access.cast<const c::StringTrimLeft>(expression);
        if(!ltrim->binding_matches_input() || !is_native_ltrim_function(*ltrim->function()))
            throw std::invalid_argument("StringTrimLeft requires its qualified native definition");
        (void)restore_native_scalar_function(connection,*ltrim->function());
    } else if (kind == typeid(c::StringTrimRight)) {
        const auto rtrim=access.cast<const c::StringTrimRight>(expression);
        if(!rtrim->binding_matches_input() || !is_native_rtrim_function(*rtrim->function()))
            throw std::invalid_argument("StringTrimRight requires its qualified native definition");
        (void)restore_native_scalar_function(connection,*rtrim->function());
    } else if (kind == typeid(c::StringLPad)) {
        const auto lpad=access.cast<const c::StringLPad>(expression);
        if(!lpad->binding_matches_input() || !is_native_lpad_function(*lpad->function()))
            throw std::invalid_argument("StringLPad requires its qualified native definition");
        (void)restore_native_scalar_function(connection,*lpad->function());
    } else if (kind == typeid(c::StringRPad)) {
        const auto rpad=access.cast<const c::StringRPad>(expression);
        if(!rpad->binding_matches_input() || !is_native_rpad_function(*rpad->function()))
            throw std::invalid_argument("StringRPad requires its qualified native definition");
        (void)restore_native_scalar_function(connection,*rpad->function());
    } else if (kind == typeid(c::Left)) {
        const auto left=access.cast<const c::Left>(expression);
        if(!left->binding_matches_input() || !is_native_left_function(*left->function()))
            throw std::invalid_argument("Left requires its qualified native definition");
        (void)restore_native_scalar_function(connection,*left->function());
    } else if (kind == typeid(c::Extract)) {
        // Source primary constructor stores display parameters separately.
        // Only replacement is analyzed, and its ordinary child gate owns qualification.
        if(!expression->resolved())throw std::invalid_argument("Extract requires analyzed replacement");
    } else if (kind == typeid(c::ConcatWs)) {
        const auto concat=access.cast<const c::ConcatWs>(expression);
        if(!concat->binding_matches_input() || !is_native_concat_ws_function(*concat->function()))
            throw std::invalid_argument("ConcatWs requires its qualified native definition");
        (void)restore_native_scalar_function(connection,*concat->function());
    } else if (kind == typeid(c::Right)) {
        const auto right=access.cast<const c::Right>(expression);
        if(!right->binding_matches_input() || !is_native_right_function(*right->function()))
            throw std::invalid_argument("Right requires its qualified native definition");
        (void)restore_native_scalar_function(connection,*right->function());
    } else if (kind == typeid(c::Substring)) {
        const auto substring=access.cast<const c::Substring>(expression);
        if(!substring->binding_matches_input() || !is_native_substring_function(*substring->function()))
            throw std::invalid_argument("Substring requires its qualified native definition");
        (void)restore_native_scalar_function(connection,*substring->function());
    } else if (kind == typeid(c::ApplyFunctionExpression)) {
        const auto apply=access.cast<const c::ApplyFunctionExpression>(expression);const auto function=apply->function();
        if(function && is_native_trunc_function(*function)) { qualify_native_trunc_application(connection,*apply);return true; }
        if(!function || (!is_native_like_function(*function) && !is_native_left_function(*function) &&
            !is_native_right_function(*function) && !is_native_extract_function(*function) &&
            !is_native_utf8_encoding_function(*function) && !is_native_utf8_decoding_function(*function) &&
            !is_native_hex_function(*function) &&
            !is_native_bin_function(*function) && !is_native_codepoint_reverse(*function) &&
            !is_native_date_text_normalization(*function) &&
            !is_native_spark_date_format(*function) &&
            !is_native_make_date_function(*function) &&
            !is_native_unhex_function(*function) && !is_native_full_match_function(*function)))return false;
        (void)restore_native_scalar_function(connection,*function);
    } else if (kind == typeid(c::Upper) || kind == typeid(c::Lower)) {
        (void)restore_native_case_conversion(connection, *access.cast<const c::CaseConversionExpression>(expression));
    } else {
        return false;
    }
    if (!expression->resolved() || expression->check_input_data_types().is_failure())
        throw std::invalid_argument("native read string expression requires its resolved bound input types");
    return true;
}
} // namespace lemo::native_read_detail
