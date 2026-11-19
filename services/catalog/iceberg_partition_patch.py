"""Compatibility fixes for UUID identity partitions in pinned iceberg-cpp."""


def apply(source):
    reader = source / 'src/iceberg/manifest/manifest_reader.cc'
    text = reader.read_text()
    anchor = '    case ArrowType::NANOARROW_TYPE_BINARY: {\n'
    addition = """    case ArrowType::NANOARROW_TYPE_FIXED_SIZE_BINARY: {
      if (field_type->type_id() != TypeId::kUuid) {
        return InvalidManifest("Unsupported fixed partition type {}", field_type->ToString());
      }
      const auto bytes = ArrowArrayViewGetBytesUnsafe(view, row_idx);
      ICEBERG_ASSIGN_OR_RAISE(
          auto uuid, Uuid::FromBytes(std::span<const uint8_t>(
                         bytes.data.as_uint8, static_cast<size_t>(bytes.size_bytes))));
      partition.AddValue(Literal::UUID(std::move(uuid)));
      break;
    }
"""
    if addition not in text:
        if text.count(anchor) != 1:
            raise RuntimeError('pinned UUID manifest reader anchor changed')
        reader.write_text(text.replace(anchor, addition + anchor))

    literal = source / 'src/iceberg/expression/literal.cc'
    text = literal.read_text()
    old = """      if (this_val == other_val) {
        return std::partial_ordering::equivalent;
      }
      return std::partial_ordering::unordered;
"""
    # Iceberg Java UUID comparator uses UUID.compareTo, signed high then signed low.
    new = """      for (size_t index = 0; index < Uuid::kLength; ++index) {
        const uint8_t sign = (index == 0 || index == 8) ? 0x80 : 0;
        const uint8_t lhs = this_val[index] ^ sign;
        const uint8_t rhs = other_val[index] ^ sign;
        if (lhs != rhs) return lhs <=> rhs;
      }
      return std::partial_ordering::equivalent;
"""
    if new not in text:
        previous = """      const auto high_order = this_val.high_bits() <=> other_val.high_bits();
      if (high_order != 0) return high_order;
      return this_val.low_bits() <=> other_val.low_bits();
"""
        anchor = previous if previous in text else old
        if text.count(anchor) != 1:
            raise RuntimeError('pinned UUID literal ordering anchor changed')
        literal.write_text(text.replace(anchor, new))
