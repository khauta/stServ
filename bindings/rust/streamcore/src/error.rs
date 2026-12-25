use streamcore_sys as sys;
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ScError {
    #[error("invalid argument")]
    InvalidArg,
    #[error("out of memory")]
    NoMemory,
    #[error("arena full")]
    ArenaFull,
    #[error("arena region is pinned by active ChunkRefs")]
    ArenaPinned,
    #[error("not found")]
    NotFound,
    #[error("would block / no data ready")]
    WouldBlock,
    #[error("invalid state")]
    InvalidState,
    #[error("I/O or checksum error")]
    IoError,
    #[error("mmap spillover error")]
    MmapError,
    #[error("internal engine error (code {0})")]
    Internal(i32),
    #[error("engine creation returned null")]
    CreateFailed,
}

impl ScError {
    pub(crate) fn from_code(code: i32) -> Result<(), Self> {
        match code {
            x if x == sys::SC_OK => Ok(()),
            x if x == sys::SC_ERR_INVALID_ARG => Err(Self::InvalidArg),
            x if x == sys::SC_ERR_NO_MEMORY => Err(Self::NoMemory),
            x if x == sys::SC_ERR_ARENA_FULL => Err(Self::ArenaFull),
            x if x == sys::SC_ERR_ARENA_PINNED => Err(Self::ArenaPinned),
            x if x == sys::SC_ERR_NOT_FOUND => Err(Self::NotFound),
            x if x == sys::SC_ERR_WOULD_BLOCK => Err(Self::WouldBlock),
            x if x == sys::SC_ERR_INVALID_STATE => Err(Self::InvalidState),
            x if x == sys::SC_ERR_IO => Err(Self::IoError),
            x if x == sys::SC_ERR_MMAP => Err(Self::MmapError),
            other => Err(Self::Internal(other)),
        }
    }
}
