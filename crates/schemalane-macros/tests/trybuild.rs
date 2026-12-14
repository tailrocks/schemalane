#[test]
#[ignore = "runs in the lint-trybuild job: mise run test-trybuild"]
fn ui_tests() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/missing_migrations_dir.rs");
}
