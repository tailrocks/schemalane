// trybuild spawns its own cargo into target/tests/trybuild. The audited lane
// (`velnor-ci inputs audit --root .`) refuses that nested target directory, so this
// test is #[ignore]d there and runs in its own CI job: `mise run test-trybuild`.
// Un-ignored, the audit fails (run https://github.com/tailrocks/schemalane/actions/runs/48222195074):
//   velnor-ci: .../target/tests/trybuild/x86_64-unknown-linux-gnu/debug/build/schemalane-macros-tests/a9e7e5f0c130b166/out/trybuild000-a9e7e5f0c130b166.d belongs to a unit with no fingerprint, so no build-script run can be matched to it; rebuild every observed target in this checkout through velnor-ci inputs build -- cargo clippy --workspace --all-targets, then velnor-ci inputs build -- cargo build --workspace --all-targets
#[test]
#[ignore = "runs in the lint-trybuild job: mise run test-trybuild"]
fn ui_tests() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/missing_migrations_dir.rs");
}
