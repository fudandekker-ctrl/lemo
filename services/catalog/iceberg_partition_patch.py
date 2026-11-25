"""Compatibility fixes for identity partitions in pinned iceberg-cpp."""


def apply(source):
    # Match the pinned LiteralToScalar UUID conversion for partition rows too.
    partition = source / 'src/iceberg/row/partition_values.cc'
    text = partition.read_text()
    anchor = '    case TypeId::kDecimal:\n'
    addition = """    case TypeId::kUuid: {
      const auto& bytes = std::get<Uuid>(literal.value()).bytes();
      return Scalar{
          std::string_view(reinterpret_cast<const char*>(bytes.data()), bytes.size())};
    }
"""
    if addition not in text:
        if text.count(anchor) != 1:
            raise RuntimeError('pinned UUID partition scalar anchor changed')
        partition.write_text(text.replace(anchor, addition + anchor))

    adapter = source / 'src/iceberg/manifest/manifest_adapter.cc'
    text = adapter.read_text()
    for bound in ('lower_bound', 'upper_bound'):
        old = f'summary.{bound}.has_value() && !summary.{bound}->empty()'
        new = f'summary.{bound}.has_value()'
        if old in text:
            if text.count(old) != 1:
                raise RuntimeError('pinned manifest empty-bound anchor changed')
            text = text.replace(old, new)
        elif new not in text:
            raise RuntimeError('pinned manifest bound presence check missing')
    adapter.write_text(text)

    # Older manifests may already have lost an empty string/binary bound.
    # Missing bounds must remain conservative for these variable-width types.
    evaluator = source / 'src/iceberg/expression/manifest_evaluator.cc'
    text = evaluator.read_text()
    old = 'return kRowCannotMatch;  // values are all null'
    new = ('return ref->type()->type_id() == TypeId::kString ||\n'
           '             ref->type()->type_id() == TypeId::kBinary;  // Missing variable-width bound is unknown.')
    # Only literal predicates use `ref`; range predicates bind expr directly.
    eq = text.index('  Result<bool> Eq(')
    tail = text[eq:]
    if old + ' and literal cannot contain null' in tail:
        tail = tail.replace(old + ' and literal cannot contain null', new, 1)
    old_in = 'return kRowCannotMatch;\n    }\n    if (literal_set.size()'
    if old_in in tail:
        tail = tail.replace(old_in, new + '\n    }\n    if (literal_set.size()', 1)
    evaluator.write_text(text[:eq] + tail)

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
