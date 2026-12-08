from unittest import TestCase

from sqlalchemy import Column, MetaData, Table
from sqlalchemy.dialects.oracle import NUMBER

from cbl_migrator import DbMigrator


class MySQLDecimalOverrideTests(TestCase):
    def convert(self, precision, scale):
        migrator = object.__new__(DbMigrator)
        migrator.mysql_decimal_overrides = {
            ("activity_properties", "value"): (precision, scale)
        }
        table = Table(
            "activity_properties", MetaData(),
            Column("value", NUMBER()), Column("other", NUMBER()),
        )
        return [
            migrator._DbMigrator__fix_column_type(col, "oracle", "mysql").type
            for col in table.columns
        ]

    def test_only_the_named_column_uses_the_override(self):
        selected, other = self.convert(65, 27)
        self.assertEqual((selected.precision, selected.scale), (65, 27))
        self.assertEqual((other.precision, other.scale), (64, 30))

    def test_precision_above_mysql_limit_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "Invalid MySQL decimal"):
            self.convert(66, 27)
