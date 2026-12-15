# Sub-makefile for compiling PostgreSQL as part of Neon. This is
# included from the main Makefile, and is not meant to be called
# directly.
#
# CI workflows and Dockerfiles can take advantage of the following
# properties for caching:
#
# - Builds use vendor/ and, for v17, scripts/prepare_postgres.py and pg_patches/v17/.
# - All outputs go to POSTGRES_INSTALL_DIR (by default 'pg_install',
#   see parent Makefile)
# - intermediate build artifacts go to BUILD_DIR
#
#
# Variables passed from the parent Makefile that control what gets
# installed and where:
# - POSTGRES_VERSIONS
# - POSTGRES_INSTALL_DIR
# - BUILD_DIR
#
# Variables passed from the parent Makefile that affect the build
# process and the resulting binaries:
# - PG_CONFIGURE_OPTS
# - PG_CFLAGS
# - PG_LDFLAGS
# - EXTRA_PATH_OVERRIDES

###
### Main targets
###
### These are called from the main Makefile, and can also be called
### directly from command line

# PG_V17_SOURCE can also point at an unpacked archive of the pinned commit.
PG_V17_SOURCE ?= $(ROOT_PROJECT_DIR)vendor/postgres-v17
PG_V17_SERIES ?= series
PG_V17_SRC := $(abspath $(BUILD_DIR))/postgres-src/v17
PG_V17_PREPARE = python3 $(ROOT_PROJECT_DIR)scripts/prepare_postgres.py \
	--source "$(PG_V17_SOURCE)" --series "$(PG_V17_SERIES)" \
	"$(BUILD_DIR)" $(if $(PG_V17_BASELINE),--baseline)

.PHONY: postgres-prepare-v17 postgres-check-patches-v17 postgres-baseline-v17 postgres-csn-v17
postgres-prepare-v17: $(PG_V17_SRC)/.neon-patch-id

# Always replay into a disposable directory, even if the build is cached.
postgres-check-patches-v17:
	$(PG_V17_PREPARE) --check

# Keep the unpatched build and install entirely separate from the new ABI.
postgres-baseline-v17:
	$(MAKE) BUILD_DIR="$(abspath $(BUILD_DIR))/baseline" \
		POSTGRES_INSTALL_DIR="$(abspath $(POSTGRES_INSTALL_DIR))/baseline" \
		PG_V17_BASELINE=1 postgres-v17

# Opt in to the experimental CSN format without replacing the default installation.
postgres-csn-v17:
	$(MAKE) BUILD_DIR="$(abspath $(BUILD_DIR))/csn" \
		POSTGRES_INSTALL_DIR="$(abspath $(POSTGRES_INSTALL_DIR))/csn" \
		PG_V17_BASELINE= PG_V17_SERIES=series.csn postgres-v17
	mkdir -p "$(abspath $(BUILD_DIR))/csn/pgxn-v17"
	$(MAKE) PG_CONFIG="$(abspath $(POSTGRES_INSTALL_DIR))/csn/v17/bin/pg_config" \
		-C "$(abspath $(BUILD_DIR))/csn/pgxn-v17" \
		-f "$(ROOT_PROJECT_DIR)pgxn/Makefile" neon_rmgr

# The backend-only checks also work in build containers without a cluster.
CSN_SRC := $(CSN_BUILD)/postgres-src/v17/src
CSN_BIN := $(abspath $(POSTGRES_INSTALL_DIR))/csn/v17/bin
.PHONY: postgres-check-csn-unit-v17 postgres-check-csn-v17
postgres-check-csn-unit-v17: postgres-csn-v17
	$(CC) -Wall -Werror -I"$$("$(CSN_BIN)/pg_config" --includedir-server)" \
		"$(CSN_SRC)/test/heapxidbase.c" -o "$(CSN_BUILD)/test-heapxidbase"
	"$(CSN_BUILD)/test-heapxidbase"
ifeq ($(UNAME_S),Linux)
	$(MAKE) -C "$(CSN_BUILD)/v17/src/backend" -f Makefile \
		-f "$(ROOT_PROJECT_DIR)pg_patches/v17/tests/xid.mk" check-sql-xid test-csn-postgres
endif

# Requires a non-root build user and the project's psycopg2 dependency.
postgres-check-csn-v17: postgres-check-csn-unit-v17
ifeq ($(UNAME_S),Linux)
	python3 "$(ROOT_PROJECT_DIR)pg_patches/v17/tests/prepublish.py" "$(CSN_BIN)" \
		"$(CSN_BUILD)/v17/src/backend/test-csn-postgres"
endif
	python3 "$(ROOT_PROJECT_DIR)pg_patches/v17/tests/csn.py" "$(CSN_BIN)"
	python3 "$(ROOT_PROJECT_DIR)pg_patches/v17/tests/csn_horizon.py" "$(CSN_BIN)"
	python3 "$(ROOT_PROJECT_DIR)pg_patches/v17/tests/xid64.py" "$(CSN_BIN)"
	PG_CONFIG="$(CSN_BIN)/pg_config" "$(CSN_SRC)/test/heapxidbase_wal.sh"
	PG_CONFIG="$(CSN_BIN)/pg_config" "$(CSN_SRC)/test/logicalrep_xid.sh"
	$(MAKE) -C "$(CSN_BUILD)/v17" MAKELEVEL=0 check
	$(MAKE) -C "$(CSN_BUILD)/v17/src/test/isolation" MAKELEVEL=0 check

# Compile and install a specific PostgreSQL version
postgres-install-%: postgres-configure-% \
		  postgres-headers-install-% # to prevent `make install` conflicts with neon's `postgres-headers`

# Install the PostgreSQL header files into $(POSTGRES_INSTALL_DIR)/<version>/include
#
# This is implicitly part of the 'postgres-install-%' target, but this can be handy
# if you want to install just the headers without building PostgreSQL, e.g. for building
# extensions.
postgres-headers-install-%: postgres-configure-%
	+@echo "Installing PostgreSQL $* headers"
	$(MAKE) -C $(BUILD_DIR)/$*/src/include MAKELEVEL=0 install

# Run Postgres regression tests
postgres-check-%: postgres-install-%
	$(MAKE) -C $(BUILD_DIR)/$* MAKELEVEL=0 check

###
### Shorthands for the main targets, for convenience
###

# Same as the above main targets, but for all supported PostgreSQL versions
# For example, 'make postgres-install' is equivalent to
# 'make postgres-install-v14 postgres-install-v15 postgres-install-v16 postgres-install-v17'
all_version_targets=postgres-install postgres-headers-install postgres-check
.PHONY: $(all_version_targets)
$(all_version_targets): postgres-%: $(foreach pg_version,$(POSTGRES_VERSIONS),postgres-%-$(pg_version))

.PHONY: postgres
postgres: postgres-install

.PHONY: postgres-headers
postgres-headers: postgres-headers-install

# 'postgres-v17' is an alias for 'postgres-install-v17' etc.
$(foreach pg_version,$(POSTGRES_VERSIONS),postgres-$(pg_version)): postgres-%: postgres-install-%

###
### Intermediate targets
###
### These are not intended to be called directly, but are dependencies for the
### main targets.

# Check content on every build. The script preserves the stamp's mtime on cache hits.
$(PG_V17_SRC)/.neon-patch-id: FORCE
	$(PG_V17_PREPARE)

$(BUILD_DIR)/v17/config.status: $(PG_V17_SRC)/.neon-patch-id
pg_source = $(if $(filter v17,$*),$(PG_V17_SRC),$(ROOT_PROJECT_DIR)vendor/postgres-$*)

# Run 'configure'
$(BUILD_DIR)/%/config.status:
	mkdir -p $(BUILD_DIR)
	test -e $(BUILD_DIR)/CACHEDIR.TAG || echo "$(CACHEDIR_TAG_CONTENTS)" > $(BUILD_DIR)/CACHEDIR.TAG

	+@echo "Configuring Postgres $* build"
	@test -s $(pg_source)/configure || { \
		echo "\nPostgres submodule not found in $(ROOT_PROJECT_DIR)/vendor/postgres-$*/, execute "; \
		echo "'git submodule update --init --recursive --depth 2 --progress .' in project root.\n"; \
		exit 1; }
	# A patch can change the ABI or remove files, and release builds don't use --enable-depend.
	@if [ "$*" = v17 ] && [ -f "$@" ]; then \
		$(RM) -r "$(BUILD_DIR)/v17" "$(BUILD_DIR)/pgxn-v17" "$(BUILD_DIR)/walproposer-lib"; \
	fi
	mkdir -p $(BUILD_DIR)/$*

	VERSION=$*; \
	if [ "$*" = v17 ]; then \
		EXTRA_VERSION=$$(head -n1 $(ROOT_PROJECT_DIR)pg_patches/v17/BASE_REVISION); \
		if [ -z "$(PG_V17_BASELINE)" ]; then \
			EXTRA_VERSION=$$EXTRA_VERSION+$$(head -c12 $(PG_V17_SRC)/.neon-patch-id); \
		fi; \
	else \
		EXTRA_VERSION=$$(cd $(pg_source) && git rev-parse HEAD); \
	fi; \
	(cd $(BUILD_DIR)/$$VERSION && \
	env PATH="$(EXTRA_PATH_OVERRIDES):$$PATH" $(pg_source)/configure \
		CFLAGS='$(PG_CFLAGS)' LDFLAGS='$(PG_LDFLAGS)' \
		$(PG_CONFIGURE_OPTS) --with-extra-version=" ($$EXTRA_VERSION)" \
		--prefix=$(abspath $(POSTGRES_INSTALL_DIR))/$$VERSION > configure.log)

# nicer alias to run 'configure'.
#
# This tries to accomplish this rule:
#
# postgres-configure-%: $(BUILD_DIR)/%/config.status
#
# XXX: I'm not sure why the above rule doesn't work directly. But this accomplishses
# the same thing
$(foreach pg_version,$(POSTGRES_VERSIONS),postgres-configure-$(pg_version)): postgres-configure-%: FORCE $(BUILD_DIR)/%/config.status

# Compile and install PostgreSQL (and a few contrib modules used in tests)
postgres-install-%: postgres-configure-% \
		  postgres-headers-install-% # to prevent `make install` conflicts with neon's `postgres-headers-install`
	+@echo "Compiling PostgreSQL $*"
	$(MAKE) -C $(BUILD_DIR)/$* MAKELEVEL=0 install
	$(MAKE) -C $(BUILD_DIR)/$*/contrib/pg_prewarm install
	$(MAKE) -C $(BUILD_DIR)/$*/contrib/pg_buffercache install
	$(MAKE) -C $(BUILD_DIR)/$*/contrib/pg_visibility install
	$(MAKE) -C $(BUILD_DIR)/$*/contrib/pageinspect install
	$(MAKE) -C $(BUILD_DIR)/$*/contrib/pg_trgm install
	$(MAKE) -C $(BUILD_DIR)/$*/contrib/amcheck install
ifeq ($(PG_V17_SERIES),series.csn)
	$(if $(filter v17,$*),$(MAKE) -C $(BUILD_DIR)/$*/contrib/pgrowlocks install)
	$(if $(filter v17,$*),$(MAKE) -C $(BUILD_DIR)/$*/contrib/pg_walinspect install)
endif
	$(MAKE) -C $(BUILD_DIR)/$*/contrib/test_decoding install

.PHONY: FORCE
FORCE:
