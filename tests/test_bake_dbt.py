from conftest import bake_with


def test_dbt_project_present_when_enabled(cookies):
    result = bake_with(cookies, include_dbt=True, include_lakehouse=False)
    project = result.project_path
    assert (project / "transformation" / "profiles.yml").is_file()
    assert (project / "transformation" / "models" / "staging" / "stg_events.sql").is_file()
    schema = (project / "transformation" / "models" / "staging" / "schema.yml").read_text()
    assert "not_null" in schema
    assert "unique" in schema
    stg_events = (project / "transformation" / "models" / "staging" / "stg_events.sql").read_text()
    assert "{{ ref('events_seed') }}" in stg_events


def test_sqlfluff_config_present_only_when_dbt_enabled(cookies):
    with_dbt = bake_with(cookies, include_dbt=True)
    without_dbt = bake_with(cookies, include_dbt=False)

    assert (with_dbt.project_path / ".sqlfluff").is_file()
    assert not (without_dbt.project_path / ".sqlfluff").exists()

    config = (with_dbt.project_path / ".sqlfluff").read_text()
    assert "dialect = duckdb" in config
    assert "templater = jinja" in config
    assert "apply_dbt_builtins = True" in config


def test_dbt_and_sqlfluff_versions_can_be_configured(cookies):
    result = bake_with(cookies, include_dbt=True, dbt_version="2.0.0", sqlfluff_version="3.2.0")

    pyproject = (result.project_path / "pyproject.toml").read_text()
    precommit = (result.project_path / ".pre-commit-config.yaml").read_text()

    assert '"dbt-oss>=2.0.0,<3"' in pyproject
    assert '"dbt>=' not in pyproject
    assert "dbt-duckdb" not in pyproject
    assert "rev: 3.2.0" in precommit


def test_dbt_on_run_start_ddl_matches_create_tables_sql(cookies):
    result = bake_with(cookies, include_dbt=True, include_lakehouse=True)
    project = result.project_path
    slug = result.context["project_slug"]

    ddl = (project / "src" / slug / "lakehouse" / "create_tables.sql").read_text()
    statement = " ".join(ddl.split()).rstrip(";")

    dbt_project = (project / "transformation" / "dbt_project.yml").read_text()
    assert f'- "{statement}"' in dbt_project
    assert "__LAKEHOUSE_CREATE_TABLE_DDL__" not in dbt_project
