// Included in internal_test.cpp's fixture namespace. Old bytes are test input,
// never produced through the current snapshot encoder.
void retired_v1_contracts(CatalogClient &client, InternalTransaction &tx, const fs::path &warehouse,
                          const fs::path &root, const fs::path &source, const CatalogSnapshot &current) {
    const auto v1_text = [&](const CatalogSnapshot &table, const std::string &operation,
                             const std::string &parent, int64_t revision, const fs::path &data) {
        const auto hash = fingerprint_local_file(data);
        std::ostringstream out;
        out << "CSPARK_INTERNAL_TABLE 1\n" << std::quoted(table.table_id) << ' ' << std::quoted(table.name) << ' '
            << std::quoted(operation) << ' ' << std::quoted(parent) << ' ' << revision << '\n' << table.schema.size() << '\n';
        for (const auto &field : table.schema)
            out << field.id << ' ' << std::quoted(field.name) << ' ' << static_cast<unsigned>(field.type.kind) << ' '
                << field.type.precision << ' ' << field.type.scale << ' ' << field.nullable << '\n';
        out << "1\n\"parquet\" " << std::quoted(data.string()) << " 2 " << hash.bytes << ' ' << std::quoted(hash.sha256) << '\n';
        return out.str();
    };
    const auto rejected = [&](auto action, const char *reason = "unsupported cspark internal snapshot version") {
        bool refused = false;
        try { action(); }
        catch (const std::invalid_argument &error) { refused = std::string(error.what()).find(reason) != std::string::npos; }
        check(refused, "retired metadata was not rejected at its format boundary");
    };
    CatalogSnapshot old{"retired-table", "retired_table", 1, (warehouse / "operations" / "retired-v1.txt").string(), current.schema};
    const auto old_text = v1_text(old, "retired-create", "", 1, source);
    { std::ofstream out(old.metadata_uri); out << old_text; }
    const auto old_hash = fingerprint_local_file(old.metadata_uri), source_hash = fingerprint_local_file(source);
    rejected([&] { decode_internal_snapshot(old_text); });
    rejected([&] { InternalTableFormat{}.plan(old, LocalFileIO{}); });
    rejected([&] { internal_snapshot_manifests(old, LocalFileIO{}); });
    auto invalid = decode_internal_snapshot(LocalFileIO{}.read_metadata(current.metadata_uri));
    check(InternalSnapshot{}.version == 2, "new snapshots defaulted to a retired version");
    invalid.version = 1;
    rejects([&] { encode_internal_snapshot(invalid); }, "encoder accepted a retired snapshot version");
    rejects([&] { internal_snapshot_files(invalid, LocalFileIO{}); }, "in-memory v1 snapshot was read");

    // A v2 wrapper must not smuggle in a v1 snapshot as a manifest.
    InternalSnapshot bridge{old.table_id, old.name, "retired-bridge", old.metadata_uri, 2, old.schema, 2,
        {{old.metadata_uri, old_hash, 1, 2, source_hash.bytes}}};
    auto bridge_text = encode_internal_snapshot(bridge);
    const auto kind = bridge_text.find("\"manifest\"");
    check(kind != std::string::npos, "missing manifest kind in fixture");
    bridge_text.replace(kind, std::string("\"manifest\"").size(), "\"legacy-v1\"");
    const auto bridge_path = root / "retired-bridge.txt";
    { std::ofstream out(bridge_path); out << bridge_text; }
    auto bridge_ref = old; bridge_ref.revision = 2; bridge_ref.metadata_uri = bridge_path.string();
    rejected([&] { decode_internal_snapshot(bridge_text); }, "unsupported cspark internal manifest reference kind");
    rejected([&] { InternalTableFormat{}.plan(bridge_ref, LocalFileIO{}); }, "unsupported cspark internal manifest reference kind");
    rejected([&] { internal_snapshot_manifests(bridge_ref, LocalFileIO{}); }, "unsupported cspark internal manifest reference kind");
    check(LocalFileIO{}.read_metadata(bridge_path.string()) == bridge_text, "rejection rewrote a legacy bridge");

    // Seed an already registered historical record without asking current
    // transaction code to publish or migrate old metadata.
    CatalogCommit registered{"retired-create", old.table_id, old.name, 0, old.metadata_uri, old.schema};
    client.begin_write(registered); client.reserve_files(registered.request_id, {old.metadata_uri});
    client.record_published_file(registered.request_id, {old.metadata_uri, static_cast<int64_t>(old_hash.bytes), old_hash.sha256});
    client.seal_references(registered.request_id, {old.metadata_uri, source.string()});
    client.commit(registered);
    for (const auto mode : {InternalWriteMode::Append, InternalWriteMode::Overwrite}) {
        const auto operation = mode == InternalWriteMode::Append ? "retired-append" : "retired-overwrite";
        const auto request = write(operation, old, source, 2, mode);
        rejected([&] { tx.prepare(request); });
        check(!client.write_state(operation) && !fs::exists(warehouse / "operations" / operation / "operation.txt"),
              "unsupported base created a write intent or journal");
    }

    const auto pending = write("retired-pending", old, source, 2);
    const auto dir = warehouse / "operations" / pending.operation;
    fs::create_directory(dir);
    const auto owned = dir / "data-0.parquet"; fs::copy_file(source, owned);
    const auto candidate = v1_text(old, pending.operation, old.metadata_uri, 2, owned);
    std::ostringstream journal;
    journal << "CSPARK_INTERNAL_WRITE 1 1 " << std::quoted(pending.query) << '\n' << std::quoted(candidate)
            << "\n1\n3 0 2 " << std::quoted(source.string()) << " 2 " << source_hash.bytes << ' '
            << std::quoted(source_hash.sha256) << '\n';
    const auto journal_text = journal.str();
    { std::ofstream out(dir / "operation.txt"); out << journal_text; }
    CatalogCommit intent{pending.operation, old.table_id, old.name, 1, (dir / "snapshot.txt").string(), old.schema};
    client.begin_write(intent); client.reserve_files(intent.request_id, {owned.string()});
    client.record_published_file(intent.request_id, {owned.string(), static_cast<int64_t>(source_hash.bytes), source_hash.sha256});
    rejected([&] { tx.prepare(pending); });
    rejected([&] { tx.prepare_for_commit(pending); });
    rejected([&] { tx.seal(pending.operation); });
    rejected([&] { tx.commit(pending.operation); });
    rejected([&] { tx.status(pending.operation); });
    rejected([&] { tx.abort(pending.operation); });
    rejected([&] { tx.reclaim(pending.operation); });
    check(client.write_state(intent.request_id) == WriteState::Prepared && !client.committed(intent.request_id) &&
          !client.reference_index(intent.request_id) && client.load(old.name).revision == 1 &&
          !fs::exists(dir / "snapshot.txt") && !fs::exists(dir / "manifest-0.txt") && !fs::exists(dir / "abandon.txt") &&
          LocalFileIO{}.read_metadata((dir / "operation.txt").string()) == journal_text &&
          fingerprint_local_file(owned).sha256 == source_hash.sha256,
          "v1 candidate rejection changed durable state or removed owned data");

    // A staged successor with a v1 candidate cannot be installed over a v2 journal.
    const auto retry = write("retired-retry", current, source, 2);
    tx.prepare(retry); tx.seal(retry.operation);
    const auto retry_dir = warehouse / "operations" / retry.operation;
    const auto original_journal = LocalFileIO{}.read_metadata((retry_dir / "operation.txt").string());
    check(original_journal.rfind("CSPARK_INTERNAL_WRITE 1 ", 0) == 0, "current operation journal format changed");
    const auto stored = *client.write_request(retry.operation);
    const auto successor = v1_text(current, retry.operation, current.metadata_uri, current.revision + 2, retry_dir / "data-0.parquet");
    { std::ofstream out(retry_dir / "retry-1.txt"); out << successor; }
    rejected([&] { tx.commit(retry.operation); });
    rejected([&] { tx.status(retry.operation); });
    const auto after = *client.write_request(retry.operation);
    check(after.metadata_uri == stored.metadata_uri && after.expected_revision == stored.expected_revision &&
          client.write_state(retry.operation) == WriteState::Prepared && !client.committed(retry.operation) &&
          client.load(current.name).revision == current.revision && !fs::exists(retry_dir / "snapshot-retry-1.txt") &&
          LocalFileIO{}.read_metadata((retry_dir / "retry-1.txt").string()) == successor &&
          LocalFileIO{}.read_metadata((retry_dir / "operation.txt").string()) == original_journal &&
          fingerprint_local_file(old.metadata_uri).sha256 == old_hash.sha256 &&
          fingerprint_local_file(source).sha256 == source_hash.sha256,
          "retired retry mutated an intent, head, journal or existing data");
}
