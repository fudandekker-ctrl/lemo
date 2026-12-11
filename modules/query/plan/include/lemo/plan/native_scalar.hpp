#pragma once
#include "lemo/common/expression.hpp"
#include <stdexcept>

namespace lemo {
// The native builder accepts public value functions only; private markers are
// handled by their owning NativeQuery contracts.
inline ScalarContract native_scalar_contract(const std::string &name, size_t arguments) {
    if(name.rfind("__lemo_",0)==0)throw std::invalid_argument("private scalar in native Query");
    const auto contract=name=="round_even"?
        ScalarContract{"round_even","round_even",1,1,ScalarFamily::Round}:
        name=="encode_utf8"?ScalarContract{"encode_utf8","encode",1,1,ScalarFamily::TextTransform}:
        name=="decode_utf8"?ScalarContract{"decode_utf8","decode",1,1,ScalarFamily::TextTransform}:
        name=="hex"?ScalarContract{"hex","hex",1,1,ScalarFamily::TextTransform}:
        name=="bin"?ScalarContract{"bin","bin",1,1,ScalarFamily::TextTransform}:
        name=="last_day"?ScalarContract{"last_day","last_day",1,1,ScalarFamily::TextTransform}:
        name=="make_date"?ScalarContract{"make_date","make_date",3,3,ScalarFamily::TextTransform}:
        name=="reverse_codepoints"?ScalarContract{"reverse_codepoints","reverse_codepoints",1,1,ScalarFamily::TextTransform}:
        name=="unhex"?ScalarContract{"unhex","unhex",1,1,ScalarFamily::TextTransform}:
        name=="base64"?ScalarContract{"base64","to_base64",1,1,ScalarFamily::TextTransform}:
        name=="base64_chunked"?ScalarContract{"base64_chunked","base64_chunked",1,1,ScalarFamily::TextTransform}:
        name=="find_in_set"?ScalarContract{"find_in_set","find_in_set",2,2,ScalarFamily::TextPosition}:
        name=="is_integer_text"?ScalarContract{"is_integer_text","is_integer_text",1,1,ScalarFamily::TextPredicate}:
        name=="normalize_date_text"?ScalarContract{"normalize_date_text","normalize_date_text",1,1,ScalarFamily::TextTransform}:
        name=="format_spark_date"?ScalarContract{"format_spark_date","format_spark_date",1,1,ScalarFamily::TextTransform}:
        name=="is_fixed_point_text"?ScalarContract{"is_fixed_point_text","is_fixed_point_text",1,1,ScalarFamily::TextPredicate}:
        name=="is_floating_point_text"?ScalarContract{"is_floating_point_text","is_floating_point_text",1,1,ScalarFamily::TextPredicate}:
        scalar_contract(name);
    if(arguments<contract.min_args || arguments>contract.max_args)
        throw std::invalid_argument("native scalar function arity");
    return contract;
}
} // namespace lemo
