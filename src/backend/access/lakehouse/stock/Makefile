# Build the extensions against the installed stock PostgreSQL headers.
# `lakehouse`: reads on every table, and direct appends on tables that opt in
# (module 05b). On PostgreSQL 19 also `lakehouse_managed`: managed tables. One
# library serves both.
EXTENSION = lakehouse
MODULE_big = anvai_lake_fdw
DATA = lakehouse--0.1-fdw.sql lakehouse--1.5-fdw--0.1-fdw.sql
# The notices of the third-party code the module is built from (RULES §9),
# generated below and installed with the package's documentation. Plain
# names: PGXS removes an installed file by the name given here.
DOCS = lakehouse-third-party-notices.txt lakehouse-rust-library-notices.html
# The fork's Meson target consumes the same source manifest.
shared_sources := $(shell cat $(dir $(lastword $(MAKEFILE_LIST)))SHARED_SOURCES)
managed_sources := $(shell cat $(dir $(lastword $(MAKEFILE_LIST)))MANAGED_SOURCES)
OBJS = $(shared_sources:.c=.o)

PG_CONFIG ?= pg_config
ifeq ($(filter 17.% 18.% 19.%,$(word 2,$(shell $(PG_CONFIG) --version))),)
$(error The stock lakehouse package requires a PostgreSQL 17, 18 or 19 pg_config)
endif

lake_dir := $(abspath $(dir $(lastword $(MAKEFILE_LIST)))/..)
rust_dir := $(CURDIR)/.pgdatalake-build
CARGO_TARGET_DIR ?= $(rust_dir)/target
header := $(rust_dir)/pg_datalake_core.h
archive := $(rust_dir)/libpgdatalake_core.a
notices := $(CURDIR)/lakehouse-third-party-notices.txt
library_notices := $(CURDIR)/lakehouse-rust-library-notices.html

ifneq ($(filter 19.%,$(word 2,$(shell $(PG_CONFIG) --version))),)
managed_sql := $(shell python3 $(dir $(lastword $(MAKEFILE_LIST)))managed_sql.py --lake-dir $(dir $(lastword $(MAKEFILE_LIST)))..)
ifeq ($(managed_sql),)
$(error managed_sql.py names no script of lakehouse_managed)
endif
EXTENSION += lakehouse_managed
OBJS += $(managed_sources:.c=.o)
DATA_built = $(managed_sql)
flavor = -DLAKEHOUSE_STOCK_SERVER
else
flavor = -DLAKEHOUSE_STOCK_FDW
endif
PG_CPPFLAGS = $(flavor) -I$(lake_dir) -I$(rust_dir)
SHLIB_LINK = $(archive) -lpthread -ldl -lm
EXTRA_CLEAN = .pgdatalake-build lakehouse-third-party-notices.txt lakehouse-rust-library-notices.html

PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)

# PGXS sets PORTNAME and supplies the bundle loader on macOS.
ifeq ($(PORTNAME),darwin)
SHLIB_LINK += -framework Security -framework CoreFoundation
endif

# The server headers declare all_rows_selectable() from 17.6 on and
# collations_agree_on_equality() from 18.4 on.  VERSION_NUM is the server's
# own number, so a suffix on the version text does not get past this.
ifneq ($(shell [ $(VERSION_NUM) -lt 170006 ] && echo old),)
$(error The stock lakehouse package requires PostgreSQL 17.6 or later on 17; found $(VERSION))
endif
ifneq ($(shell [ $(VERSION_NUM) -ge 180000 ] && [ $(VERSION_NUM) -lt 180004 ] && echo old),)
$(error The stock lakehouse package requires PostgreSQL 18.4 or later on 18; found $(VERSION))
endif

vpath %.c $(lake_dir)
# Every header for every object: with managed tables the shared sources include
# the managed headers too.
$(OBJS) $(OBJS:.o=.bc): $(wildcard $(lake_dir)/*.h)
$(managed_sql): managed_sql.py lakehouse_managed.control lakehouse--0.1-fdw.sql $(lake_dir)/lakehouse.control $(wildcard $(lake_dir)/lakehouse--*.sql)
	python3 managed_sql.py --lake-dir $(lake_dir) --out $@
$(OBJS) $(OBJS:.o=.bc): $(header)
$(shlib): $(archive)
$(header) $(archive) &: $(shell find $(lake_dir)/core/pgdatalake-core/src $(lake_dir)/core/anvai-io-contracts/src $(lake_dir)/core/anvai-io-plan/src $(lake_dir)/core/anvai-io-writer/src -name '*.rs') \
    $(lake_dir)/core/anvai-io-contracts/Cargo.toml \
    $(lake_dir)/core/anvai-io-writer/Cargo.toml $(lake_dir)/core/anvai-io-plan/Cargo.toml \
    $(lake_dir)/core/pgdatalake-core/Cargo.toml $(lake_dir)/core/Cargo.toml \
    $(lake_dir)/core/Cargo.lock $(lake_dir)/core/cbindgen.toml \
    $(lake_dir)/core/pgdatalake-core/src/reuse/inventory_defaults.json \
    $(lake_dir)/core/pgdatalake-core/src/read_pricing_defaults.json \
    $(lake_dir)/core/rust-toolchain.toml $(lake_dir)/rust_build.py
	mkdir -p "$(rust_dir)"
	env -u MAKEFLAGS -u MFLAGS python3 "$(lake_dir)/rust_build.py" --manifest-dir "$(lake_dir)/core" \
	    --target-dir "$(abspath $(CARGO_TARGET_DIR))" --out-dir "$(rust_dir)"
	@touch "$(header)" "$(archive)"

# After the archive, which fetches most of the locked crates. The generator
# reads the whole locked set, so it fetches the few the build does not need
# (those of the Python package and of tests) and needs the network for them.
all: $(notices) $(library_notices)
$(notices) $(library_notices) &: $(archive) $(lake_dir)/third_party_notices.py $(lake_dir)/core/Cargo.lock \
    $(lake_dir)/core/rust-toolchain.toml
	env -u MAKEFLAGS -u MFLAGS python3 "$(lake_dir)/third_party_notices.py" \
	    --manifest-dir "$(lake_dir)/core" --out "$(notices)" --library-out "$(library_notices)"

.PHONY: check-shared-sources
# The shared sources as the reader alone compiles them, on 19 too; there also
# everything as the build with managed tables does.
check-shared-sources: $(header)
	python3 $(lake_dir)/../../../../scripts/check_shared_sources.py --cc $(CC) $(CFLAGS) $(subst $(flavor),-DLAKEHOUSE_STOCK_FDW,$(CPPFLAGS))
ifneq ($(managed_sql),)
	python3 $(lake_dir)/../../../../scripts/check_shared_sources.py --managed --cc $(CC) $(CFLAGS) $(CPPFLAGS)
endif
