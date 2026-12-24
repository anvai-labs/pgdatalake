# Build the extension against the installed stock PostgreSQL headers: reads on
# every table, and direct appends on tables that opt in (module 05b).
EXTENSION = lakehouse
MODULE_big = anvai_lake_fdw
DATA = lakehouse--0.1-fdw.sql lakehouse--1.5-fdw--0.1-fdw.sql
# The fork's Meson target consumes the same source manifest.
shared_sources := $(shell cat $(dir $(lastword $(MAKEFILE_LIST)))SHARED_SOURCES)
OBJS = $(shared_sources:.c=.o)

PG_CONFIG ?= pg_config
pg_version := $(word 2,$(shell $(PG_CONFIG) --version))
ifeq ($(filter 17.% 18.% 19.%,$(pg_version)),)
$(error The stock lakehouse package requires a PostgreSQL 17, 18 or 19 pg_config)
endif
# all_rows_selectable() is declared from 17.6 on.
ifneq ($(filter 17.0 17.1 17.2 17.3 17.4 17.5,$(pg_version)),)
$(error The stock lakehouse package requires PostgreSQL 17.6 or later on 17; found $(pg_version))
endif

lake_dir := $(abspath $(dir $(lastword $(MAKEFILE_LIST)))/..)
rust_dir := $(CURDIR)/.pgdatalake-build
CARGO_TARGET_DIR ?= $(rust_dir)/target
header := $(rust_dir)/pg_datalake_core.h
archive := $(rust_dir)/libpgdatalake_core.a

PG_CPPFLAGS = -DLAKEHOUSE_STOCK_FDW -I$(lake_dir) -I$(rust_dir)
SHLIB_LINK = $(archive) -lpthread -ldl -lm
EXTRA_CLEAN = .pgdatalake-build

PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)

vpath %.c $(lake_dir)
$(OBJS) $(OBJS:.o=.bc): $(header) $(addprefix $(lake_dir)/,lakehouse.h pg_compat.h lakehouse_fdw.h batch_fill.h batch_source.h cte_pivot.h cte_pred_pushdown.h read_planning.h type_matrix.h join_filter.h reader_quals.h)
$(shlib): $(archive)
# A dependency of its own: the list above is one line that every new shared module edits.
$(OBJS) $(OBJS:.o=.bc): $(lake_dir)/scan_report.h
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

.PHONY: check-shared-sources
check-shared-sources: $(header)
	python3 $(lake_dir)/../../../../scripts/check_shared_sources.py --cc $(CC) $(CFLAGS) $(CPPFLAGS)
