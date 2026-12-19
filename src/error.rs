use thiserror::Error;

pub type GravelResult<T> = std::result::Result<T, GravelError>;

#[derive(Debug, Error)]
pub enum GravelError {
    #[error("point-only databases do not support scans or nonzero ordinals")]
    PointOnly,
    #[error("key belongs to a different logical shard")]
    WrongShard,
    #[error("an atomic batch must belong to one logical shard")]
    CrossShardBatch,
    #[error("writes throttled: maximum number of open memtables ({max_memtables:?}) reached")]
    WritesThrottled { max_memtables: usize },

    #[error("internal error: {err}")]
    InternalError { err: InternalError },
}

#[derive(Debug)]
pub struct InternalError {
    source: anyhow::Error,
    contexts: Vec<String>,
}

impl InternalError {
    pub fn new(source: anyhow::Error, contexts: Vec<String>) -> Self {
        Self { source, contexts }
    }
    pub fn context(self, context: impl Into<String>) -> Self {
        let mut contexts = self.contexts;
        contexts.push(context.into());
        Self {
            contexts,
            source: self.source,
        }
    }
    pub fn as_display(&self) -> String {
        format!("{}", self)
    }
}
impl From<anyhow::Error> for GravelError {
    fn from(source: anyhow::Error) -> Self {
        GravelError::InternalError {
            err: InternalError::new(source, Vec::new()),
        }
    }
}
impl From<std::io::Error> for GravelError {
    fn from(source: std::io::Error) -> Self {
        GravelError::InternalError {
            err: InternalError::new(source.into(), Vec::new()),
        }
    }
}

impl From<anyhow::Error> for InternalError {
    fn from(source: anyhow::Error) -> Self {
        Self {
            source,
            contexts: Vec::new(),
        }
    }
}

impl std::fmt::Display for InternalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "internal error: {}", self.source)
    }
}
