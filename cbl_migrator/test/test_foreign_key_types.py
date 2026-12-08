from unittest import TestCase

from sqlalchemy import BigInteger, Column, Integer, Numeric
from sqlalchemy.dialects import mysql, postgresql

from cbl_migrator import DbMigrator

align = DbMigrator._DbMigrator__align_numeric_foreign_keys


class ForeignKeyTypeTests(TestCase):
    def test_mysql_matches_parent_integer_width(self):
        child = Column("src_id", Integer())
        parent = Column("src_id", mysql.MEDIUMINT())
        align([(child, parent)], mysql.dialect())
        self.assertIsInstance(child.type, mysql.MEDIUMINT)

    def test_postgresql_aligns_a_chain_to_bigint(self):
        child = Column("activity_id", Numeric())
        middle = Column("activity_id", Integer())
        parent = Column("activity_id", BigInteger())
        align([(child, middle), (middle, parent)], postgresql.dialect())
        self.assertIsInstance(child.type, BigInteger)
        self.assertIsInstance(middle.type, BigInteger)
