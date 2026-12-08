from unittest import TestCase
from unittest.mock import MagicMock, Mock, patch

from sqlalchemy import Column, Integer, MetaData, String, Table, create_engine, inspect
from sqlalchemy.exc import IntegrityError

from cbl_migrator import migrator as migration


class DisabledUniqueConstraintTests(TestCase):
    def setUp(self):
        self.origin = create_engine("sqlite://")
        self.addCleanup(self.origin.dispose)
        metadata = MetaData()
        Table(
            "assay_parameters", metadata,
            Column("id", Integer, primary_key=True),
            Column("assay_id", Integer),
            Column("type", String(30)),
            Column("label", String(30)),
        )
        metadata.create_all(self.origin)

        self.inspector = Mock()
        self.inspector.get_unique_constraints.return_value = [
            {"name": "uk_assay_param", "column_names": ["assay_id", "type"]},
            {"name": "uk_label", "column_names": ["label"]},
        ]
        self.migrator = object.__new__(migration.DbMigrator)
        self.migrator.o_eng_conn = "source"
        self.migrator.d_eng_conn = "target"
        self.migrator.exclude_tables = []
        self.migrator.exclude_fields = {}
        self.migrator.schema_policy = None
        self.migrator._DbMigrator__disabled_unique_constraints = Mock(
            return_value={("assay_parameters", "uk_assay_param")}
        )

    def test_sqlite_preserves_rows_sharing_a_disabled_unique_key(self):
        dest = create_engine("sqlite://")
        self.addCleanup(dest.dispose)
        with patch.object(migration, "create_engine", side_effect=[self.origin, dest]):
            with patch.object(migration, "inspect", return_value=self.inspector):
                self.migrator._DbMigrator__copy_schema()

        uniques = inspect(dest).get_unique_constraints("assay_parameters")
        self.assertEqual([unique["name"] for unique in uniques], ["uk_label"])
        table = Table("assay_parameters", MetaData(), autoload_with=dest)

        with dest.begin() as conn:
            conn.execute(table.insert(), [
                {"id": 1, "assay_id": 7, "type": "Incubation time", "label": "a"},
                {"id": 2, "assay_id": 7, "type": "Incubation time", "label": "b"},
            ])
        with self.assertRaises(IntegrityError), dest.begin() as conn:
            conn.execute(table.insert(), {"id": 3, "label": "a"})

    def test_only_enabled_unique_keys_are_added_after_copy(self):
        dest = MagicMock()
        with patch.object(migration, "create_engine", side_effect=[self.origin, dest]):
            with patch.object(migration, "inspect", return_value=self.inspector):
                self.migrator._DbMigrator__copy_constraints()

        execute = dest.begin.return_value.__enter__.return_value.execute
        self.assertEqual(
            [call.args[0].element.name for call in execute.call_args_list],
            ["uk_label"],
        )

    def test_schema_policy_handles_constraints_and_surfaces_errors(self):
        policy = self.migrator.schema_policy = Mock()
        dest = MagicMock()

        def copy_constraints():
            with patch.object(migration, "create_engine", side_effect=[self.origin, dest]):
                with patch.object(migration, "inspect", return_value=self.inspector):
                    self.migrator._DbMigrator__copy_constraints()

        copy_constraints()
        self.assertEqual(policy.apply_constraint.call_args.args[1].name, "uk_label")
        dest.begin.return_value.__enter__.return_value.execute.assert_not_called()

        policy.apply_constraint.side_effect = ValueError("DDL failed")
        with self.assertRaisesRegex(RuntimeError, r"Failed schema object: assay_parameters\.uk_label"):
            copy_constraints()

    def test_schema_policy_handles_indexes(self):
        from sqlalchemy import Index

        table = Table("assay_parameters", MetaData(), autoload_with=self.origin)
        Index("ix_assay_type", table.c.type).create(self.origin)
        self.inspector.get_pk_constraint.return_value = {"name": None}
        policy = self.migrator.schema_policy = Mock()
        dest = MagicMock()
        with patch.object(migration, "create_engine", side_effect=[self.origin, dest]):
            with patch.object(migration, "inspect", return_value=self.inspector):
                self.migrator._DbMigrator__copy_indexes()

        policy.apply_index.assert_called_once()
        self.assertEqual(policy.apply_index.call_args.args[1].name, "ix_assay_type")
