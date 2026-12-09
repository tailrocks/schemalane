// trybuild spawns its own cargo into target/tests/trybuild. The audited nextest lane
// (velnor-ci inputs build) refuses that nested target directory, so this test is
// #[ignore]d there and runs in its own CI job: `mise run test-trybuild`.
#[test]
#[ignore = "runs in the lint-trybuild job: mise run test-trybuild"]
fn ui_tests() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/missing_migrations_dir.rs");
}
