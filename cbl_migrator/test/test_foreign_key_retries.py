from unittest import TestCase
from unittest.mock import MagicMock, patch

from sqlalchemy import Column, ForeignKey, Integer, MetaData, Table
from sqlalchemy.dialects import mysql, postgresql

from cbl_migrator.foreign_keys import ForeignKeyMismatch, reuse_foreign_key


class ForeignKeyRetryTests(TestCase):
    def setUp(self):
        metadata = MetaData()
        Table("source", metadata, Column("src_id", Integer, primary_key=True))
        docs = Table("docs", metadata, Column("src_id", Integer, ForeignKey(
            "source.src_id", name="fk_docs_src_id", ondelete="CASCADE"
        )))
        self.key = next(iter(docs.foreign_key_constraints))
        self.conn = MagicMock()
        self.conn.dialect = mysql.dialect()

        patcher = patch("cbl_migrator.foreign_keys.inspect")
        self.inspector = patcher.start().return_value
        self.addCleanup(patcher.stop)
        self.inspector.default_schema_name = "chembl_38"
        self.existing = {
            "name": "fk_docs_src_id",
            "constrained_columns": ["src_id"],
            "referred_schema": None,
            "referred_table": "source",
            "referred_columns": ["src_id"],
            "options": {"ondelete": "CASCADE"},
        }
        self.inspector.get_foreign_keys.return_value = [self.existing]

    def test_matching_key_is_reused(self):
        self.assertTrue(reuse_foreign_key(self.conn, self.key))

    def test_missing_key_can_be_created(self):
        self.inspector.get_foreign_keys.return_value = []
        self.assertFalse(reuse_foreign_key(self.conn, self.key))

    def test_different_delete_action_is_rejected(self):
        self.existing["options"]["ondelete"] = "SET NULL"
        with self.assertRaises(ForeignKeyMismatch):
            reuse_foreign_key(self.conn, self.key)

    def test_postgresql_key_must_be_validated(self):
        self.conn.dialect = postgresql.dialect()
        result = self.conn.execute.return_value.scalar_one_or_none
        result.return_value = False
        with self.assertRaises(ForeignKeyMismatch):
            reuse_foreign_key(self.conn, self.key)
        result.return_value = True
        self.assertTrue(reuse_foreign_key(self.conn, self.key))
