# Copyright (c) 2026, Anvai Labs
#
# Format-generic lakehouse storage engine — C glue directory
# (specs/lakehouse/01-architecture.md).
#
# M0: builds the pgdatalake-core Rust static library, the cbindgen-generated
# header, and the `lakehouse` extension module exposing lakehouse.version().
#
# Note: pg_mod_args and backend_mod_code (src/backend/meson.build) are defined
# after subdir('access'), so this dir assembles its module args from the
# earlier-defined components directly. Keep in sync if pg_mod_args changes.

# Rust core: libpgdatalake_core.a + pg_datalake_core.h (specs/lakehouse/01 §5).
# Rebuild scheduling is coarse (build_always_stale); cargo's own caching makes
# no-op rebuilds cheap. Fine-grained depfile tracking is planned for M1.
pg_datalake_core = custom_target('pg_datalake_core',
  output: ['libpgdatalake_core.a', 'pg_datalake_core.h'],
  command: [
    python, files('rust_build.py'),
    '--manifest-dir', meson.current_source_dir() / 'core',
    '--target-dir', meson.current_build_dir() / 'rust-target',
    '--out-dir', meson.current_build_dir(),
  ],
  build_always_stale: true,
  build_by_default: true,
)

# The generated header must be compiled against by glue sources; declaring it
# as a dependency source keeps the custom_target ordering explicit. The static
# library itself is linked via link_args + link_depends below, because meson
# cannot link_with a custom_target.
pg_datalake_core_dep = declare_dependency(
  sources: pg_datalake_core[1],
)

# --- lakehouse extension module --------------------------------------------

# The stock PGXS package compiles the same reader sources.
lakehouse_sources = files(fs.read('stock/SHARED_SOURCES').split())
lakehouse_sources += files(
  'tableam.c',
  'publisher.c',
  'managed_credentials.c',
  'managed_lookup.c',
  'managed_send.c',
  'managed_count.c',
  'managed_scan.c',
  'managed_identity.c',
  'managed_ddl.c',
  'telemetry.c',
  'scan_stats.c',
  'cte_stats_hook.c',
  'server_symbols.c',
)

if host_system == 'windows'
  lakehouse_sources += rc_lib_gen.process(win32ver_rc, extra_args: [
    '--NAME', 'lakehouse',
    '--FILEDESC', 'lakehouse - format-generic lakehouse storage engine support',
  ])
endif

lakehouse = shared_module('lakehouse',
  [lakehouse_sources, generated_backend_headers_stamp],
  c_args: cflags_mod,
  include_directories: [postgres_inc, include_directories('.')],
  link_args: ldflags_sl + ldflags_mod + [
    meson.current_build_dir() / 'libpgdatalake_core.a',
  ],
  link_depends: pg_datalake_core[0],
  dependencies: backend_both_deps + os_deps + [pg_datalake_core_dep],
  kwargs: default_mod_args,
)

# On macOS, no symbol the server defines may stay bound to a library: a later
# system library can export another of the server's names. Checked on the
# linked module, so a new collision fails this suite instead of a backend
# (server_symbols.c holds the definitions that keep the three known ones).
# The server binary is read by its path: it is defined after this directory,
# so it cannot be listed in `depends`; `meson test` builds every target first.
# Its listing parser is checked on every host: dyld_info prints an ordinal
# column first for an image linked with chained fixups, which no module in
# this tree is.
test('lakehouse/core-symbol-bindings-parser', python,
  args: [
    meson.project_source_root() / 'scripts/check_core_symbol_bindings.py',
    '--self-test',
  ],
  suite: 'lakehouse')
if host_system == 'darwin'
  test('lakehouse/core-symbol-bindings', python,
    args: [
      meson.project_source_root() / 'scripts/check_core_symbol_bindings.py',
      lakehouse.full_path(),
      meson.global_build_root() / 'src/backend/postgres',
    ],
    suite: 'lakehouse',
    depends: lakehouse)
endif

install_data(
  ['lakehouse.control', 'lakehouse--1.0.sql',
   'lakehouse--1.1.sql', 'lakehouse--1.0--1.1.sql',
   'lakehouse--1.2.sql', 'lakehouse--1.1--1.2.sql',
   'lakehouse--1.3.sql', 'lakehouse--1.2--1.3.sql', 'lakehouse--1.3--1.4.sql',
   'lakehouse--1.4--1.5.sql', 'lakehouse--1.5--1.6.sql', 'lakehouse--1.6--1.7.sql',
   'lakehouse--1.7--1.8.sql', 'lakehouse--1.8--1.9.sql',
   'lakehouse--1.9--1.10.sql', 'lakehouse--1.10--1.11.sql',
   'lakehouse--1.11--1.12.sql', 'lakehouse--1.12--1.13.sql',
   'lakehouse--1.13--1.14.sql', 'lakehouse--1.14--1.15.sql',
   'lakehouse--1.15--1.16.sql', 'lakehouse--1.16--1.17.sql',
   'lakehouse--1.17--1.18.sql', 'lakehouse--1.18--1.19.sql',
   'lakehouse--1.19--1.20.sql',
   'lakehouse--1.20--1.21.sql', 'lakehouse--1.21--1.22.sql', 'lakehouse--1.22--1.23.sql', 'lakehouse--1.23--1.24.sql', 'lakehouse--1.24--1.25.sql', 'lakehouse--1.25--1.26.sql',
   'lakehouse--1.26--1.27.sql', 'lakehouse--1.27--1.28.sql', 'lakehouse--1.28--1.29.sql', 'lakehouse--1.29--1.30.sql', 'lakehouse--1.30--1.31.sql', 'lakehouse--1.31--1.32.sql', 'lakehouse--1.32--1.33.sql', 'lakehouse--1.33--1.34.sql', 'lakehouse--1.34--1.35.sql', 'lakehouse--1.35--1.36.sql',
   'lakehouse--1.36--1.37.sql', 'lakehouse--1.37--1.38.sql',
   'lakehouse--1.38--1.39.sql', 'lakehouse--1.39--1.40.sql',
   'lakehouse--1.40--1.41.sql', 'lakehouse--1.41--1.42.sql',
   'lakehouse--1.42--1.43.sql', 'lakehouse--1.43--1.44.sql',
   'lakehouse--1.44--1.45.sql',
   'lakehouse--1.45--1.46.sql', 'lakehouse--1.46--1.47.sql',
   'lakehouse--1.47--1.48.sql'],
  install_dir: dir_data_extension,
)

# --- regression tests (specs/lakehouse/10-testing.md §3) --------------------
# Input/expected pairs live in src/test/regress/lakehouse/{sql,expected}/; the
# upstream parallel_schedule is untouched, so the upstream suite stays green
# and this group runs via `meson test --suite lakehouse`.
tests += {
  'name': 'lakehouse',
  'sd': meson.project_source_root() / 'src/test/regress/lakehouse',
  'bd': meson.current_build_dir(),
  'regress': {
    'sql': ['version', 'scan_files', 'file_inventory', 'rewrite_data_files', 'fdw', 'fdw_auth', 'fdw_writes', 'time_travel', 'tableam', 'gucs', 'cte_pivot', 'telemetry_policy', 'delta_table', 'staged_insert', 'count_elision', 'publisher', 'managed_fdw_parity', 'managed_identity', 'managed_count_grantee', 'managed_ddl', 'managed_adopt_base', 'managed_reattach', 'request_stats'],
    'test_kwargs': {'timeout': 120},
    'deps': [lakehouse],
  },
}
