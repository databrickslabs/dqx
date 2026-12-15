from databricks_labs_dqx_app.backend.demo import manifest as m
from databricks_labs_dqx_app.backend.registry_models import RESERVED_RULE_METADATA_KEYS


def test_every_rule_has_contract_compliant_name_and_description():
    assert m.RULES, "expected a non-empty rule set"
    for r in m.RULES:
        assert r.name and len(r.name) <= 80, f"{r.key}: name empty or >80 chars"
        # minimal phrasing: no leading article
        first = r.name.split()[0].lower()
        assert first not in {"a", "an", "the"}, f"{r.key}: name starts with an article: {r.name!r}"
        assert r.description.endswith("."), f"{r.key}: description not one sentence: {r.description!r}"
        assert r.description.count(".") == 1, f"{r.key}: description has >1 sentence: {r.description!r}"
        dfirst = r.description.split()[0].lower()
        assert dfirst not in {"a", "an", "the"}, f"{r.key}: description starts with an article"
        assert r.dimension in {"Validity", "Completeness", "Accuracy", "Consistency", "Uniqueness", "Timeliness"}
        assert r.severity in {"Low", "Medium", "High", "Critical"}
        assert r.mode in {"dqx_native", "lowcode", "sql"}


def test_all_six_dimensions_and_all_severities_are_covered():
    dims = {r.dimension for r in m.RULES}
    sevs = {r.severity for r in m.RULES}
    assert dims == {"Validity", "Completeness", "Accuracy", "Consistency", "Uniqueness", "Timeliness"}
    assert sevs == {"Low", "Medium", "High", "Critical"}


def test_binding_mappings_reference_real_rules_and_fill_declared_slots():
    for b in m.BINDINGS:
        table = next(t for t in m.TABLES if t.name == b.table)
        for rule_key, groups in b.mappings.items():
            rule = m.RULES_BY_KEY[rule_key]  # KeyError => bad manifest
            slot_names = {s.name for s in rule.slots}
            for group in groups:
                assert set(group.keys()) == slot_names, f"{b.table}/{rule_key}: group {group} != slots {slot_names}"
                for col in group.values():
                    assert col in table.columns, f"{b.table}/{rule_key}: column {col} not in {table.name}"


def test_slot_tags_are_class_namespaced_and_reference_real_slots():
    rules_with_tags = 0
    for r in m.RULES:
        if r.slot_tags:
            rules_with_tags += 1
        for slot_name, tags in r.slot_tags.items():
            assert slot_name in {s.name for s in r.slots}, f"{r.key}: slot_tags names unknown slot {slot_name}"
            for tag in tags:
                assert tag.startswith("class."), f"{r.key}: slot tag not class.*: {tag}"
    # The tag showcase needs at least two rules demonstrating governed slot tags.
    assert rules_with_tags >= 2, "expected >=2 rules with slot_tags for the tag showcase"


def test_rule_tags_use_free_text_keys_and_cover_overlap_and_untagged_cases():
    for r in m.RULES:
        for key, value in r.tags.items():
            assert key not in RESERVED_RULE_METADATA_KEYS, f"{r.key}: tag key {key!r} is reserved"
            assert key and value, f"{r.key}: tag key and value must be non-empty"
    bound_keys = {rule_key for b in m.BINDINGS for rule_key in b.mappings}
    bound = [r for r in m.RULES if r.key in bound_keys]
    # Results by tag must show a check counted under two tags and checks with no tag.
    assert any(len(r.tags) >= 2 for r in bound), "expected a bound rule with two tags"
    assert any(not r.tags for r in bound), "expected a bound rule with no tags"


def test_no_email_validation_rule_is_seeded():
    # Email validation is reserved for a separate user-led demo flow.
    for r in m.RULES:
        assert r.body.get("function") != "is_valid_email", f"{r.key}: email validation must not be seeded"
        for tags in r.slot_tags.values():
            assert "class.email_address" not in tags, f"{r.key}: email tag must not be seeded"
    for ct in m.COLUMN_TAGS:
        assert ct.tag != "class.email_address", f"{ct.column}: email tag must not be seeded"


def test_object_tags_cover_every_demo_level_and_target_real_tables_and_columns():
    # Never the catalog: it is the deployer's, and removing the demo would not undo the tag.
    assert {tag.level for tag in m.OBJECT_TAGS} == {"schema", "table", "column"}
    tables = {table.name: table for table in m.TABLES}
    table_tags = [tag for tag in m.OBJECT_TAGS if tag.level == "table"]
    assert {tag.table for tag in table_tags} == set(tables)
    assert len({tag.value for tag in table_tags}) > 1
    for tag in m.OBJECT_TAGS:
        assert tag.key and tag.value and not tag.key.startswith("class.")
        if tag.level == "column":
            assert tag.column in tables[tag.table].columns


def test_column_tags_target_real_columns():
    for ct in m.COLUMN_TAGS:
        table = next(t for t in m.TABLES if t.name == ct.table)
        assert ct.column in table.columns
        assert ct.tag.startswith("class.")


def test_data_products_reference_real_tables():
    names = {t.name for t in m.TABLES}
    for dp in m.DATA_PRODUCTS:
        assert dp.members, f"{dp.name}: no members"
        assert set(dp.members) <= names


def test_author_kind_spread_and_polarity_by_mode():
    # BUG F: rules carry a realistic mix of provenance, and sql/lowcode rules
    # (whose predicate describes a passing row) carry polarity, while dqx_native
    # rules leave polarity None.
    valid_kinds = {"human", "ai_generated", "ai_assisted"}
    kinds = [r.author_kind for r in m.RULES]
    assert set(kinds) == valid_kinds, "all three author_kind values must be represented"
    for kind in valid_kinds:
        assert kinds.count(kind) >= 3, f"author_kind {kind!r} under-represented ({kinds.count(kind)})"
    for r in m.RULES:
        assert r.author_kind in valid_kinds, f"{r.key}: bad author_kind {r.author_kind!r}"
        if r.mode in {"sql", "lowcode"}:
            assert r.polarity == "pass", f"{r.key}: sql/lowcode demo rule must be polarity 'pass'"
        else:
            assert r.polarity is None, f"{r.key}: dqx_native rule must have polarity None"


def test_all_three_rule_modes_are_represented():
    # FEATURE H: the demo shows a believable spread across all three authoring
    # modes — roughly a third each. Assert every mode appears (>=1 each) and,
    # crucially, that low-code is present (it used to be entirely absent).
    modes = [r.mode for r in m.RULES]
    for mode in ("dqx_native", "lowcode", "sql"):
        assert mode in modes, f"mode {mode!r} not represented in the demo rule set"
    assert modes.count("lowcode") >= 3, "expected a real low-code presence (>=3 rules)"
    assert modes.count("dqx_native") >= 3, "expected a real dqx_native presence (>=3 rules)"
    assert modes.count("sql") >= 3, "expected a real sql presence (>=3 rules)"


def test_dqx_native_scalars_live_in_parameters_not_body_arguments():
    # BUG G: a dqx_native rule's body.arguments must hold ONLY {{slot}} column
    # placeholders; every scalar (non-column) check argument must be declared as
    # a typed ParamSpec in `parameters` so the authoring UI reads it from
    # definition.parameters (baked-in scalars render blank and drop on re-save).
    saw_a_parameterised_rule = False
    for r in m.RULES:
        if r.mode != "dqx_native":
            continue
        arguments = r.body.get("arguments", {})
        assert isinstance(arguments, dict)
        for arg_name, arg_value in arguments.items():
            assert isinstance(arg_value, str) and arg_value.startswith("{{") and arg_value.endswith("}}"), (
                f"{r.key}: body.arguments[{arg_name!r}] = {arg_value!r} is not a {{{{slot}}}} placeholder — "
                "scalars must move to `parameters`"
            )
        # a scalar param is never also a body argument
        arg_keys = set(arguments)
        for param in r.parameters:
            assert param.name not in arg_keys, f"{r.key}: scalar {param.name!r} must not appear in body.arguments"
            assert param.type in {"number", "string", "list", "boolean", "regex", "ref_table", "ref_column"}
            saw_a_parameterised_rule = True
    assert saw_a_parameterised_rule, "expected at least one dqx_native rule with a scalar ParamSpec"


def test_is_in_list_allowed_values_are_sql_quoted_literals():
    # C1 regression: DQX's is_in_list resolves each `allowed` entry like a
    # comparison limit — a BARE string is treated as a COLUMN reference, not a
    # string literal (see check_funcs.is_in_list docstring). An unquoted enum
    # therefore binds against a non-existent column and FAILS every run. Each
    # enum value must be a single-quoted SQL string literal (e.g. "'US'").
    is_in_list_rules = [r for r in m.RULES if r.body.get("function") == "is_in_list"]
    assert is_in_list_rules, "expected at least one is_in_list rule in the demo manifest"
    for r in is_in_list_rules:
        allowed = next((p for p in r.parameters if p.name == "allowed"), None)
        assert allowed is not None, f"{r.key}: is_in_list rule must declare an `allowed` parameter"
        assert isinstance(allowed.value, list) and allowed.value, f"{r.key}: `allowed` must be a non-empty list"
        for value in allowed.value:
            assert (
                isinstance(value, str) and value.startswith("'") and value.endswith("'") and len(value) >= 3
            ), f"{r.key}: is_in_list enum {value!r} must be a single-quoted SQL string literal (e.g. \"'US'\")"


def test_non_dqx_native_rules_declare_no_scalar_parameters():
    # Scalars-as-parameters is a dqx_native concern; sql/lowcode rules carry
    # their values inside the predicate / compiled AST, not `parameters`.
    for r in m.RULES:
        if r.mode != "dqx_native":
            assert not r.parameters, f"{r.key}: {r.mode} rule must not declare ParamSpecs"


def test_lowcode_rules_carry_a_reeditable_ast():
    # A low-code rule stores the re-editable lowcode_ast (with a row whose
    # column_ref names a declared slot) so the visual builder rehydrates it.
    lowcode = [r for r in m.RULES if r.mode == "lowcode"]
    assert lowcode, "expected at least one lowcode rule"
    for r in lowcode:
        ast = r.body.get("lowcode_ast")
        assert isinstance(ast, dict) and ast.get("rows"), f"{r.key}: lowcode body needs a non-empty lowcode_ast.rows"
        slot_names = {s.name for s in r.slots}
        for row in ast["rows"]:
            assert row["column_ref"] in slot_names, f"{r.key}: row column_ref {row['column_ref']!r} is not a slot"
        # low-code slots fill {{placeholders}}, not function args
        for s in r.slots:
            assert s.arg_key is None, f"{r.key}: low-code slot {s.name!r} must have arg_key=None"


def test_active_mapping_honours_lifecycle_windows():
    ship = next(b for b in m.BINDINGS if b.table == "shipments")
    # min_len is added at week 5 per the story
    assert ("shipments", "min_len") in m.RULE_LIFECYCLE
    start, end = m.RULE_LIFECYCLE[("shipments", "min_len")]
    assert "min_len" not in m.active_mapping(ship, start - 1)
    assert "min_len" in m.active_mapping(ship, start)


def test_tag_definitions_cover_every_demo_rule_tag_key():
    # Each tag a demo rule carries has an admin label definition, so the rule
    # editor shows a dropdown or toggle for it instead of free text.
    defined = {d.key: d for d in m.TAG_DEFINITIONS}
    used = {key for r in m.RULES for key in r.tags}
    assert used, "expected demo rules with tags"
    assert used <= set(defined), f"tag keys without a label definition: {used - set(defined)}"


def test_domain_definition_is_a_closed_dropdown_covering_every_demo_domain():
    domain = next(d for d in m.TAG_DEFINITIONS if d.key == "domain")
    assert domain.description.endswith(".")
    assert set(domain.values) == {"customer", "finance", "fulfillment"}
    assert domain.allow_custom_values is False
    for r in m.RULES:
        if "domain" in r.tags:
            assert r.tags["domain"] in domain.values, f"{r.key}: domain {r.tags['domain']!r} not in dropdown"


def test_pii_definition_is_a_boolean_toggle_matching_the_stored_value():
    # A definition with no values and no custom values is the editor's
    # true/false toggle, which writes the string "true" or "false".
    pii = next(d for d in m.TAG_DEFINITIONS if d.key == "pii")
    assert pii.values == ()
    assert pii.allow_custom_values is False
    # Both values occur, so a chart of pii has a line for each.
    pii_values = {r.tags["pii"] for r in m.RULES if "pii" in r.tags}
    assert pii_values == {"true", "false"}
    # Every rule with a domain says whether it checks personal data.
    assert all("pii" in r.tags for r in m.RULES if "domain" in r.tags)


def test_tag_definition_keys_are_unique():
    keys = [d.key for d in m.TAG_DEFINITIONS]
    assert len(keys) == len(set(keys))


def test_demo_tables_carry_the_certification_tag_and_a_domain():
    system_tags = [tag for tag in m.OBJECT_TAGS if tag.key.startswith("system.")]
    assert all(tag.level == "table" for tag in system_tags)
    certified = {tag.table for tag in system_tags if tag.key == "system.certification_status"}
    assert certified == {"customers", "orders", "payments"}
    assert {tag.value for tag in system_tags if tag.key == "system.certification_status"} == {"certified"}

    domains = {tag.table: tag.value for tag in m.OBJECT_TAGS if tag.level == "table" and tag.key == "domain"}
    assert domains == {
        "customers": "sales",
        "orders": "sales",
        "payments": "finance",
        "shipments": "supply_chain",
        "products": "operations",
    }


def test_plain_object_tags_are_kept_alongside_the_governed_system_tags():
    plain = {(tag.level, tag.table, tag.column, tag.key) for tag in m.OBJECT_TAGS if not tag.key.startswith("system.")}
    assert ("schema", "", "", "owner_team") in plain
    assert ("table", "customers", "", "layer") in plain
    assert ("column", "customers", "phone", "personal_data") in plain
