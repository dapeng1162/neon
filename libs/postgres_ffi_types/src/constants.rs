//! Misc constants, copied from PostgreSQL headers.
//!
//! Any constants included here must be the same in all PostgreSQL versions and unlikely to change
//! in the future either!

// From pg_tablespace_d.h
pub const DEFAULTTABLESPACE_OID: u32 = 1663;
pub const GLOBALTABLESPACE_OID: u32 = 1664;

// From access/slru.h. The pagestream API transfers an entire SLRU segment.
pub const SLRU_PAGES_PER_SEGMENT: u32 = 32;
