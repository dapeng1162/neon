from __future__ import annotations

from enum import StrEnum

from typing_extensions import override

"""
This fixture is used to determine which version of Postgres to use for tests.
"""


# Stored in the existing PG_VERSION_NUM field on the safekeeper WAL protocol.
PG_XID64_WAL_FLAG = 0x40000000


# Inherit PgVersion from str rather than int to make it easier to pass as a command-line argument
class PgVersion(StrEnum):
    V14 = "14"
    V15 = "15"
    V16 = "16"
    V17 = "17"

    # Postgres Version for tests that uses `fixtures.utils.run_only_on_default_postgres`
    DEFAULT = V17

    # Instead of making version an optional parameter in methods, we can use this fake entry
    # to explicitly rely on the default server version (could be different from pg_version fixture value)
    NOT_SET = "<-POSTRGRES VERSION IS NOT SET->"

    # Make it less confusing in logs
    @override
    def __repr__(self) -> str:
        return f"'{self.value}'"

    @override
    def __str__(self) -> str:
        return self.value

    # In GitHub workflows we use Postgres version with v-prefix (e.g. v14 instead of just 14),
    # sometime we need to do so in tests.
    @property
    def v_prefixed(self) -> str:
        return f"v{self.value}"

    def to_wal_version(self, *, pg17_xid64: bool = False) -> int:
        if pg17_xid64 and self != PgVersion.V17:
            raise ValueError("64-bit XID WAL requires PostgreSQL 17")
        return int(self) * 10000 | (PG_XID64_WAL_FLAG if pg17_xid64 else 0)

    @classmethod
    def from_wal_version(cls, version: int) -> PgVersion:
        pg_version = version & ~PG_XID64_WAL_FLAG
        if not 140000 <= pg_version < 180000:
            raise ValueError(f"Invalid PostgreSQL WAL version {version}")
        major = cls(str(pg_version // 10000))
        if version & PG_XID64_WAL_FLAG and major != cls.V17:
            raise ValueError("64-bit XID WAL requires PostgreSQL 17")
        return major

    @classmethod
    @override
    def _missing_(cls, value: object) -> PgVersion | None:
        if not isinstance(value, str):
            return None

        known_values = set(cls.__members__.values())

        # Allow passing version as v-prefixed string (e.g. "v14")
        if value.lower().startswith("v") and (v := value[1:]) in known_values:
            return cls(v)

        # Allow passing version as an int (i.e. both "15" and "150002" matches PgVersion.V15)
        if value.isdigit() and (v := value[:2]) in known_values:
            return cls(v)

        return None
