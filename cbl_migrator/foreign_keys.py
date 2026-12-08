from sqlalchemy import ForeignKeyConstraint, inspect, text


class ForeignKeyMismatch(RuntimeError):
    """A destination foreign key exists with a different definition."""


def reuse_foreign_key(conn, constraint):
    engine = conn.dialect.name
    if engine not in ("mysql", "postgresql") or not (
        isinstance(constraint, ForeignKeyConstraint) and constraint.name
    ):
        return False

    table = constraint.table
    inspector = inspect(conn)
    keys = inspector.get_foreign_keys(table.name, schema=table.schema)
    existing = next((fk for fk in keys if fk["name"] == constraint.name), None)
    if existing is None:
        return False

    def action(value):
        value = (value or "NO ACTION").upper()
        return "NO ACTION" if engine == "mysql" and value == "RESTRICT" else value

    ref = constraint.referred_table
    schema = inspector.default_schema_name
    options = existing.get("options", {})
    matches = (
        existing["constrained_columns"] == [e.parent.name for e in constraint.elements]
        and existing["referred_columns"] == [e.column.name for e in constraint.elements]
        and existing["referred_table"] == ref.name
        and (existing["referred_schema"] or schema) == (ref.schema or schema)
        and action(options.get("ondelete")) == action(constraint.ondelete)
        and action(options.get("onupdate")) == action(constraint.onupdate)
        and (options.get("match") or "SIMPLE") == (constraint.match or "SIMPLE")
        and bool(options.get("deferrable")) == bool(constraint.deferrable)
        and (options.get("initially") or "IMMEDIATE") == (constraint.initially or "IMMEDIATE")
    )
    if engine == "postgresql" and matches:
        name = conn.dialect.identifier_preparer.format_table(table)
        matches = conn.execute(text("""
            SELECT convalidated FROM pg_constraint
            WHERE conrelid = to_regclass(:table) AND conname = :name AND contype = 'f'
        """), {"table": name, "name": constraint.name}).scalar_one_or_none() is True

    if not matches:
        raise ForeignKeyMismatch(f"Existing foreign key differs: {table.name}.{constraint.name}")
    return True
