# Keep full debug information. This only skips the optional identical-function
# folding pass in Apple's linker; Release links retain their usual behavior.
option(CSPARK_FAST_DEBUG_LINK "Skip identical-function folding in Apple Debug links" OFF)
if(DEFINED ENV{CSPARK_FAST_DEBUG_LINK})
  set(CSPARK_FAST_DEBUG_LINK "$ENV{CSPARK_FAST_DEBUG_LINK}" CACHE BOOL "Fast Debug linking" FORCE)
endif()
if(APPLE AND CSPARK_FAST_DEBUG_LINK)
  add_link_options("$<$<CONFIG:Debug>:-Wl,-no_deduplicate>")
endif()
