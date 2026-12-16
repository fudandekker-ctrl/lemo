message ShuffleMetadataRequest {
  string query = 1;
  RemoteShuffleRead read = 2;
  uint64 offset = 3;
  uint32 count = 4;
}
message ShuffleMetadataPage {
  string snapshot = 1;
  uint64 offset = 2;
  uint64 total = 3;
  repeated ShuffleBlockMetadata blocks = 4;
}

// Unknown (0) is conservative, including retired or unsupported identities.
message ShuffleOutputStatus { uint32 state = 1; }
