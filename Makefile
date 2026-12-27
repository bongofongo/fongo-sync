.PHONY: check release-check deep bench speed speed-bench fmt-check lint doc deny advisories test test-sqlite test-sqlite-app test-sqlite-pair test-sqlite-reals wasm msrv lean lean-diff

LAKE := $(shell command -v lake || echo $(HOME)/.elan/bin/lake)

check: fmt-check lint doc deny test wasm lean lean-diff

# Before a release: what `check` runs, the oldest Rust each crate declares, the speed suite, and
# last, so that an open advisory keeps none of these from running, the security advisories.
release-check: check msrv speed advisories

fmt-check:
	cargo fmt --all --check

lint:
	cargo clippy --workspace --all-targets --all-features --locked -- -D warnings

# The API docs, with every rustdoc warning (broken intra-doc links and the like) an error.
doc:
	RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps --locked

# Dependencies banned, licences not listed in deny.toml, and sources other than crates.io.
deny:
	@cargo deny --version >/dev/null 2>&1 \
		|| { echo 'make deny needs cargo-deny: cargo install cargo-deny --locked' >&2; exit 1; }
	cargo deny check bans licenses sources

# Security advisories against Cargo.lock. Part of `release-check` and not of `check`: the advisory
# database changes without this repository changing, and would fail a change for a reason its
# author cannot fix.
advisories:
	@cargo deny --version >/dev/null 2>&1 \
		|| { echo 'make advisories needs cargo-deny: cargo install cargo-deny --locked' >&2; exit 1; }
	cargo deny check advisories

# cargo-nextest runs each test in a process of its own, every binary at once; it runs no doc
# tests, so `cargo test --doc` follows. Timeouts are in .config/nextest.toml.
test:
	@cargo nextest --version >/dev/null 2>&1 \
		|| { echo 'make test needs cargo-nextest: cargo install cargo-nextest --locked' >&2; exit 1; }
	cargo nextest run --workspace --all-features --locked
	cargo test --doc --workspace --all-features --locked

# The adapter's and the client's tests against another SQLite than the one the build bundles:
# `make test-sqlite SQLITE_SRC=dir`, for a directory holding that release's amalgamation
# (sqlite3.c and sqlite3.h), which is compiled into target/sqlite. The bundled release, SQLite
# 3.54.1, writes a real as the text the kernel keys rows by, so tests of reals in natural keys run
# whole under it; under a release that writes fifteen digits, as SQLite 3.46 does, they check only
# the refusal. An application may link such a release, so run this under one before a release. The
# source of libsqlite3-sys 0.30.1 on crates.io holds SQLite 3.46.0, in its directory sqlite3.
SQLITE_OUT := $(CURDIR)/target/sqlite
# The flags libsqlite3-sys 0.39.1 builds the bundled release with, and sqlx's unlock-notify.
SQLITE_FLAGS := -DSQLITE_CORE -DSQLITE_DEFAULT_FOREIGN_KEYS=1 -DSQLITE_ENABLE_API_ARMOR \
	-DSQLITE_ENABLE_COLUMN_METADATA -DSQLITE_ENABLE_DBSTAT_VTAB -DSQLITE_ENABLE_FTS3 \
	-DSQLITE_ENABLE_FTS3_PARENTHESIS -DSQLITE_ENABLE_FTS5 -DSQLITE_ENABLE_JSON1 \
	-DSQLITE_ENABLE_LOAD_EXTENSION=1 -DSQLITE_ENABLE_RTREE \
	-DSQLITE_ENABLE_STAT4 -DSQLITE_ENABLE_UNLOCK_NOTIFY -DSQLITE_SOUNDEX -DSQLITE_THREADSAFE=1 \
	-DSQLITE_USE_URI -DHAVE_USLEEP=1 -DHAVE_ISNAN
# Select libsqlite3-sys's external-library build, then disable its pkg-config
# probe: a system sqlite3.pc would otherwise win over SQLITE3_LIB_DIR.
# Cargo watches that directory name, not the static archive inside it. Change
# the name when a different amalgamation replaces one at the same path.
SQLITE_LIB := $(SQLITE_OUT)/lib
ifneq ($(wildcard $(SQLITE_SRC)/sqlite3.c),)
SQLITE_LIB := $(SQLITE_LIB)/$(shell cksum < "$(SQLITE_SRC)/sqlite3.c" | cut -d' ' -f1)
endif
SQLITE_OTHER := LIBSQLITE3_SYS_USE_PKG_CONFIG=1 SQLITE3_NO_PKG_CONFIG=1 SQLITE3_STATIC=1 \
	SQLITE3_LIB_DIR="$(SQLITE_LIB)" SQLITE3_INCLUDE_DIR="$(abspath $(SQLITE_SRC))" \
	FONGO_SQLITE_HEADER="$(abspath $(SQLITE_SRC))/sqlite3.h" CARGO_TARGET_DIR="$(SQLITE_OUT)"
$(SQLITE_SRC)/sqlite3.c $(SQLITE_SRC)/sqlite3.h:
	@echo 'make $(MAKECMDGOALS) SQLITE_SRC=<directory holding sqlite3.c and sqlite3.h>' >&2; exit 1
$(SQLITE_LIB)/libsqlite3.a: $(SQLITE_SRC)/sqlite3.c $(SQLITE_SRC)/sqlite3.h
	mkdir -p $(@D)
	$(CC) -O2 -w $(SQLITE_FLAGS) -c "$(SQLITE_SRC)/sqlite3.c" -o $(@D)/sqlite3.o
	$(AR) rcs $@ $(@D)/sqlite3.o

test-sqlite: $(SQLITE_LIB)/libsqlite3.a
	$(SQLITE_OTHER) cargo nextest run -p fongo-sync-sqlite -p fongo-sync-client --all-features --locked

# Check the requested source first, even for suites that omit the adapter tests.
.PHONY: check-sqlite-source
check-sqlite-source: $(SQLITE_LIB)/libsqlite3.a
	$(SQLITE_OTHER) cargo test --locked -p fongo-sync-sqlite --test sqlite_releases -- --exact the_linked_sqlite_matches_the_requested_source

# The app uses SQLite's authorizer and autocommit API directly.
test-sqlite-app: check-sqlite-source
	$(SQLITE_OTHER) cargo nextest run -p fongo-sync-app --all-features --locked

# The ignored comparison can exceed nextest's timeout.
test-sqlite-reals: check-sqlite-source
	$(SQLITE_OTHER) cargo test --locked -p fongo-sync-sqlite --lib -- --ignored --exact key_text::tests::every_real_is_written_as_the_sqlite_linked_writes_it --nocapture

# One set of database files passed between the bundled SQLite and the other, of which one writes
# reals as SQLite 3.54.1 does and one with fifteen digits, whichever is which: each is asked, and
# the odd stages run under the first, the even ones under the second (tests/sqlite_releases.rs).
RELEASES := cargo test --quiet --locked -p fongo-sync-sqlite --test sqlite_releases -- --ignored --exact
test-sqlite-pair: $(SQLITE_LIB)/libsqlite3.a
	@set -e; dir=$$(mktemp -d); export FONGO_RELEASES_DIR=$$dir; echo "in $$dir"; \
	FONGO_RELEASES_WAY=$$dir/bundled $(RELEASES) way; \
	FONGO_RELEASES_WAY=$$dir/other $(SQLITE_OTHER) $(RELEASES) way; \
	bundled=$$(cat $$dir/bundled); other=$$(cat $$dir/other); \
	echo "the bundled SQLite writes $$bundled digits, the other $$other"; \
	if [ "$$bundled" = "$$other" ]; then \
		echo 'make test-sqlite-pair needs a SQLite that writes reals otherwise than the bundled one' >&2; exit 1; \
	fi; \
	for stage in 1 2 3 4 5; do \
		if [ $$(( stage % 2 )) = 1 ]; then way=seventeen; else way=fifteen; fi; \
		if [ "$$bundled" = "$$way" ]; then FONGO_RELEASES_STAGE=$$stage $(RELEASES) stage; \
		else FONGO_RELEASES_STAGE=$$stage $(SQLITE_OTHER) $(RELEASES) stage; fi; \
	done

wasm:
	cargo build -p fongo-sync-protocol --target wasm32-unknown-unknown --locked

# Each crate checked by the oldest Rust it declares: the `rust-version` of its own manifest, or
# the workspace's where it takes that one. Not part of `check`: it compiles every dependency
# again under each of those toolchains.
RUST_VERSION := sed -n 's/^rust-version = "\(.*\)"/\1/p'
msrv:
	@set -e; workspace=$$($(RUST_VERSION) Cargo.toml); \
	for manifest in crates/*/Cargo.toml; do \
		version=$$($(RUST_VERSION) $$manifest); version=$${version:-$$workspace}; \
		rustup run $$version cargo --version >/dev/null 2>&1 \
			|| { echo "make msrv needs Rust $$version: rustup toolchain install $$version --profile minimal" >&2; exit 1; }; \
		echo "$$manifest under Rust $$version"; \
		cargo +$$version check --locked --all-features --manifest-path $$manifest; \
	done

# The long runs: the core's property tests on a new seed and its work and simulation suites at
# more cases, the adapter's property tests at thousands of cases and the exhaustive test at larger
# bounds, optimised, each run whatever the others found. `make deep SEED=n` repeats a run;
# every case is a function of the seed.
SEED ?= $(shell date +%s)
deep:
	@echo "make deep SEED=$(SEED)"; status=0; \
	PROPTEST_RNG_SEED=$(SEED) FONGO_WORK_CASES=2000 FONGO_SIM_CASES=2000 \
		cargo test --release --locked -p fongo-sync-core --all-features --tests || status=1; \
	PROPTEST_RNG_SEED=$(SEED) PROPTEST_CASES=4000 \
		cargo test --release --locked -p fongo-sync-sqlite --test property || status=1; \
	PROPTEST_RNG_SEED=$(SEED) PROPTEST_CASES=1000 \
		cargo test --release --locked -p fongo-sync-sqlite --test identity_upgrade || status=1; \
	MOVED_KEYS_SEED=$(SEED) MOVED_KEYS_CASES=3000 \
		cargo test --release --locked -p fongo-sync-sqlite --test moved_keys || status=1; \
	EXHAUSTIVE_STEPS=4 EXHAUSTIVE_COPIED_EVERY=1 \
		cargo test --release --locked -p fongo-sync-sqlite --test exhaustive -- --nocapture || status=1; \
	EXHAUSTIVE_REPLICAS=3 EXHAUSTIVE_STEPS=3 EXHAUSTIVE_SEEDS=2 EXHAUSTIVE_COPIED_EVERY=1 \
		cargo test --release --locked -p fongo-sync-sqlite --test exhaustive -- --nocapture || status=1; \
	exit $$status

# Timings over a large library, printed as a table.
bench:
	cargo test --release --locked -p fongo-sync-sqlite --test bench -- --ignored --nocapture

# The speed suite: the counts of SQLite's work in fixed scenarios at 1,000 rows, held to
# crates/client/tests/speed/baseline.json (`make speed SPEED_RECORD=1` records them), and
# crates/sqlite/tests/scaling.rs, which holds work in proportion to the rows. Not part of `check`:
# run before a release and on a branch that changes a hot path, which are collecting
# (crates/sqlite/src/collect.rs, replica.rs), applying (reconcile.rs, replica.rs), sending and
# joining (replica.rs, crates/client/src/sync.rs), and opening and upgrading (replica.rs,
# store.rs, rekey.rs). Built with the features `make test` builds with, it reuses what that built.
speed:
	SPEED_RECORD=$(SPEED_RECORD) cargo test --locked --workspace --all-features \
		--test speed --test scaling --no-fail-fast -- --ignored --skip speed_table --nocapture

# The same scenarios at 1,000 and 20,000 rows, optimised and timed, with the machine's load.
speed-bench:
	cargo test --release --locked -p fongo-sync-client --test speed -- \
		--ignored --exact speed_table --nocapture

# Builds the proofs in lean/ (toolchain in lean/lean-toolchain) and audits Laws.lean.
lean:
	cd lean && $(LAKE) build
	@! grep -rnwE 'sorry|admit|axiom|native_decide' lean/FongoSync lean/FongoSync.lean
	@grep -oE '^theorem [^ ]+' lean/FongoSync/Laws.lean \
		| sed 's/^theorem /#print axioms FongoSync.Laws./' > lean/.lake/laws.txt
	@grep '^#print axioms' lean/Audit.lean | cmp -s - lean/.lake/laws.txt \
		|| { echo 'lean/Audit.lean must list exactly the theorems of lean/FongoSync/Laws.lean' >&2; exit 1; }
	@cd lean && $(LAKE) env lean Audit.lean > .lake/axioms.txt && cat .lake/axioms.txt
	@! grep -oE '\[.*\]' lean/.lake/axioms.txt | tr -d '[] ' | tr ',' '\n' \
		| grep -vxE 'propext|Classical\.choice|Quot\.sound'

# Runs fixed cases through the Lean view and through model::view, and compares the output.
lean-diff:
	cd lean && $(LAKE) build cases
	lean/.lake/build/bin/cases > lean/.lake/cases-lean.txt
	cargo run --quiet -p fongo-sync-core --example view_cases --locked > lean/.lake/cases-rust.txt
	diff -u lean/.lake/cases-lean.txt lean/.lake/cases-rust.txt
