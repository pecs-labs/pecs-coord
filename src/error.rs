use thiserror::Error;

/// Unified error type for distributed coordination operations.
#[derive(Debug, Error)]
pub enum CoordError {
    /// Invalid configuration, disabled service, or malformed resource path.
    #[error("coordination config error: {0}")]
    Config(String),

    /// Failed to establish or communicate over a backend connection.
    #[error("coordination connection error: {0}")]
    Connection(String),

    /// Backend rejected credentials, token, or permissions.
    #[error("coordination auth error: {0}")]
    Auth(String),

    /// Backend lease operation failed or lease is missing/invalid.
    #[error("coordination lease error: {0}")]
    Lease(String),

    /// Operation exceeded its configured RPC or wait timeout budget.
    #[error("coordination timeout: {0}")]
    Timeout(String),

    /// Backend driver / protocol error.
    #[error("coordination driver error: {0}")]
    Driver(String),

    /// Lock ownership was lost or never confirmed before expiry.
    #[error("coordination ownership lost: {0}")]
    Lost(String),

    /// Other internal or runtime errors.
    #[error("coordination error: {0}")]
    Other(String),
}

impl CoordError {
    pub fn config(msg: impl Into<String>) -> Self {
        Self::Config(msg.into())
    }

    pub fn connection(msg: impl Into<String>) -> Self {
        Self::Connection(msg.into())
    }

    pub fn auth(msg: impl Into<String>) -> Self {
        Self::Auth(msg.into())
    }

    pub fn lease(msg: impl Into<String>) -> Self {
        Self::Lease(msg.into())
    }

    pub fn timeout(msg: impl Into<String>) -> Self {
        Self::Timeout(msg.into())
    }

    pub fn driver(msg: impl Into<String>) -> Self {
        Self::Driver(msg.into())
    }

    pub fn lost(msg: impl Into<String>) -> Self {
        Self::Lost(msg.into())
    }

    pub fn other(msg: impl Into<String>) -> Self {
        Self::Other(msg.into())
    }

    /// 是否为超时错误 (`CoordError::Timeout`)
    #[inline]
    pub fn is_timeout(&self) -> bool {
        matches!(self, Self::Timeout(_))
    }

    /// 是否为锁所有权丢失错误 (`CoordError::Lost`)
    #[inline]
    pub fn is_lost(&self) -> bool {
        matches!(self, Self::Lost(_))
    }

    /// 是否为配置或资源名非法错误 (`CoordError::Config`)
    #[inline]
    pub fn is_config(&self) -> bool {
        matches!(self, Self::Config(_))
    }

    /// 是否为后端连接错误 (`CoordError::Connection`)
    #[inline]
    pub fn is_connection(&self) -> bool {
        matches!(self, Self::Connection(_))
    }

    /// 是否为后端认证或权限错误 (`CoordError::Auth`)
    #[inline]
    pub fn is_auth(&self) -> bool {
        matches!(self, Self::Auth(_))
    }

    /// 是否为租约异常或所有权丢失 (`CoordError::Lease` / `CoordError::Lost`)
    #[inline]
    pub fn is_lease(&self) -> bool {
        matches!(self, Self::Lease(_) | Self::Lost(_))
    }

    /// 是否为因正常锁竞争导致的等待超时（区别于连接或 RPC 超时）
    #[inline]
    pub fn is_lock_contention_timeout(&self) -> bool {
        matches!(self, Self::Timeout(msg) if msg == "lock acquisition")
    }
}

pub type CoordResult<T> = Result<T, CoordError>;
