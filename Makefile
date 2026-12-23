# Copyright (C) 2026 el-signal contributors
# SPDX-License-Identifier: AGPL-3.0-only

EMACS ?= emacs
LISP = el-signal-protocol.el el-signal-audio.el el-signal-media.el el-signal.el

.PHONY: build release run demo check test release-check
build:
	cargo build --locked

release:
	cargo build --release --locked

release-check: check release
	EL_SIGNAL_TEST_HELPER="$(CURDIR)/target/release/el-signal-rs" $(EMACS) -Q --batch -L . -l tests/el-signal-test.el --eval "(ert-run-tests-batch-and-exit 'el-signal-rust-handshake)"

run: build
	EL_SIGNAL_PROGRAM="$(CURDIR)/target/debug/el-signal-rs" $(EMACS) -L "$(CURDIR)" -l "$(CURDIR)/el-signal.el" --eval '(setq el-signal-program (getenv "EL_SIGNAL_PROGRAM"))' -f el-signal

test: check

check: build
	cargo fmt --check
	cargo clippy --locked --all-targets -- -D warnings
	cargo test --locked
	$(EMACS) -Q --batch -L . --eval '(setq byte-compile-error-on-warn t)' -f batch-byte-compile $(LISP)
	$(EMACS) -Q --batch -L . -l tests/el-signal-test.el -f ert-run-tests-batch-and-exit

demo:
	$(EMACS) --no-splash -L "$(CURDIR)" -l "$(CURDIR)/el-signal.el" -l "$(CURDIR)/tests/preview.el"
