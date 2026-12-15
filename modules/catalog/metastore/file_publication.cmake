# Included from the project root; source paths remain root-relative.
lemo_module(lemo_transaction modules/catalog/transaction/src/file_publication.cpp)
target_link_libraries(lemo_transaction PUBLIC lemo_catalog_model lemo_storage_base
  PRIVATE lemo_catalog_client lemo_storage lemo_executor)
target_include_directories(lemo_transaction PUBLIC modules/catalog/transaction/include)
