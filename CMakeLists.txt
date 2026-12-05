cmake_minimum_required(VERSION 3.22)

set(TARGET_NAME polyglot)
set(EXTENSION_NAME ${TARGET_NAME}_extension)
set(LOADABLE_EXTENSION_NAME ${TARGET_NAME}_loadable_extension)

project(${TARGET_NAME})
include_directories(src/include)

set(EXTENSION_SOURCES src/polyglot_extension.cpp)

# ---------------------------------------------------------------------------
# Rust translation engine (static library with a C ABI, see src/lib.rs)
# ---------------------------------------------------------------------------
find_program(CARGO_EXECUTABLE cargo REQUIRED)

# Rust_CARGO_TARGET is what extension-ci-tools passes for cross builds.
set(POLYGLOT_RUST_TARGET "${Rust_CARGO_TARGET}" CACHE STRING "Rust target triple of the polyglot core")
if(NOT POLYGLOT_RUST_TARGET)
  if(EMSCRIPTEN)
    set(POLYGLOT_RUST_TARGET wasm32-unknown-emscripten)
  elseif(APPLE AND "${OSX_BUILD_ARCH}" STREQUAL "arm64")
    set(POLYGLOT_RUST_TARGET aarch64-apple-darwin)
  elseif(APPLE AND "${OSX_BUILD_ARCH}" STREQUAL "x86_64")
    set(POLYGLOT_RUST_TARGET x86_64-apple-darwin)
  elseif(MINGW)
    set(POLYGLOT_RUST_TARGET x86_64-pc-windows-gnu)
  elseif(MSVC AND CMAKE_SYSTEM_PROCESSOR MATCHES "ARM64|aarch64")
    set(POLYGLOT_RUST_TARGET aarch64-pc-windows-msvc)
  elseif(MSVC)
    set(POLYGLOT_RUST_TARGET x86_64-pc-windows-msvc)
  endif()
endif()

set(POLYGLOT_CARGO_DIR ${CMAKE_BINARY_DIR}/polyglot_core)
set(POLYGLOT_CARGO_ARGS build --release --locked --lib --manifest-path
                        ${CMAKE_CURRENT_SOURCE_DIR}/Cargo.toml)
if(POLYGLOT_RUST_TARGET)
  list(APPEND POLYGLOT_CARGO_ARGS --target ${POLYGLOT_RUST_TARGET})
  set(POLYGLOT_CORE_DIR ${POLYGLOT_CARGO_DIR}/${POLYGLOT_RUST_TARGET}/release)
else()
  set(POLYGLOT_CORE_DIR ${POLYGLOT_CARGO_DIR}/release)
endif()
if(MSVC)
  set(POLYGLOT_CORE_LIB ${POLYGLOT_CORE_DIR}/polyglot_core.lib)
else()
  set(POLYGLOT_CORE_LIB ${POLYGLOT_CORE_DIR}/libpolyglot_core.a)
endif()

add_custom_command(
  OUTPUT ${POLYGLOT_CORE_LIB}
  COMMAND ${CMAKE_COMMAND} -E env CARGO_TARGET_DIR=${POLYGLOT_CARGO_DIR}
          ${CARGO_EXECUTABLE} ${POLYGLOT_CARGO_ARGS}
  DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/src/lib.rs
          ${CMAKE_CURRENT_SOURCE_DIR}/Cargo.toml
          ${CMAKE_CURRENT_SOURCE_DIR}/Cargo.lock
  WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
  COMMENT "Building the polyglot Rust core"
  VERBATIM)
add_custom_target(polyglot_core DEPENDS ${POLYGLOT_CORE_LIB})

# System libraries the Rust standard library needs.
set(POLYGLOT_CORE_SYSTEM_LIBS)
if(WIN32)
  list(APPEND POLYGLOT_CORE_SYSTEM_LIBS ws2_32 userenv bcrypt ntdll)
elseif(UNIX AND NOT APPLE AND NOT EMSCRIPTEN)
  list(APPEND POLYGLOT_CORE_SYSTEM_LIBS ${CMAKE_DL_LIBS} pthread m)
endif()

# ---------------------------------------------------------------------------
# DuckDB extension (C++ entry point)
# ---------------------------------------------------------------------------
build_static_extension(${TARGET_NAME} ${EXTENSION_SOURCES})
build_loadable_extension(${TARGET_NAME} " " ${EXTENSION_SOURCES})

foreach(POLYGLOT_TARGET ${EXTENSION_NAME} ${LOADABLE_EXTENSION_NAME})
  add_dependencies(${POLYGLOT_TARGET} polyglot_core)
  target_link_libraries(${POLYGLOT_TARGET} ${POLYGLOT_CORE_LIB}
                        ${POLYGLOT_CORE_SYSTEM_LIBS})
endforeach()

install(
  TARGETS ${EXTENSION_NAME}
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
