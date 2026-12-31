use {
    crate::{storage::files::StorageId, version::VERSION},
    human_size::Size,
    hyper::{
        HeaderMap,
        header::{HeaderName, HeaderValue},
    },
    reqwest::Version,
    richat_client::grpc::ConfigGrpcClient,
    richat_shared::config::{ConfigTokio, deserialize_affinity, deserialize_num_str},
    rocksdb::DBCompressionType,
    serde::{
        Deserialize,
        de::{self, Deserializer},
    },
    solana_rpc_client_api::request::MAX_GET_CONFIRMED_SIGNATURES_FOR_ADDRESS2_LIMIT,
    std::{
        collections::{HashMap, HashSet},
        fs::read_to_string as read_to_string_sync,
        net::{IpAddr, Ipv4Addr, SocketAddr},
        path::{Path, PathBuf},
        str::FromStr,
        time::Duration,
    },
};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub logs: ConfigLogs,
    #[serde(default)]
    pub metrics: ConfigMetrics,
    /// Rpc & Stream data sources
    #[serde(default)]
    pub source: ConfigSource,
    /// Storage
    pub storage: ConfigStorage,
    /// RPC
    pub rpc: ConfigRpc,
}

impl Config {
    pub fn load_from_file<P: AsRef<Path>>(file: P) -> anyhow::Result<Self> {
        let config = read_to_string_sync(&file)?;
        let mut config: Self = if matches!(
            file.as_ref().extension().and_then(|e| e.to_str()),
            Some("yml") | Some("yaml")
        ) {
            serde_yaml::from_str(&config)?
        } else {
            json5::from_str(&config)?
        };
        if config.metrics.token.is_none() {
            config.metrics.token = config.rpc.admin_token.clone();
        }
        anyhow::ensure!(
            config.storage.read.threads > 0 && config.storage.read.heavy_threads > 0,
            "`storage.read.threads` and `storage.read.heavy_threads` should be greater than zero"
        );
        Ok(config)
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ConfigLogs {
    pub json: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ConfigMetrics {
    /// Endpoint of Prometheus service
    pub endpoint: SocketAddr,
    /// Bearer token required for `/metrics`, falls back to `rpc.admin_token`. Open if both unset.
    /// `/health` and `/ready` always open.
    pub token: Option<String>,
}

impl Default for ConfigMetrics {
    fn default() -> Self {
        Self {
            endpoint: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 8001),
            token: None,
        }
    }
}

#[derive(Debug, Default, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ConfigSource {
    /// Tokio runtime: subscribe on new data, rpc requests, metrics server
    #[serde(default)]
    pub tokio: ConfigTokio,
    pub http: ConfigSourceHttp,
    pub stream: ConfigSourceStream,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ConfigSourceHttp {
    pub rpc: String,
    pub httpget: Option<String>,
    #[serde(with = "humantime_serde")]
    pub timeout: Duration,
    #[serde(deserialize_with = "deserialize_num_str")]
    pub concurrency: usize,
    #[serde(default = "ConfigSourceHttp::default_user_agent")]
    pub user_agent: String,
}

impl Default for ConfigSourceHttp {
    fn default() -> Self {
        Self {
            rpc: "http://127.0.0.1:8899".to_owned(),
            httpget: None,
            timeout: Duration::from_secs(30),
            concurrency: 10,
            user_agent: Self::default_user_agent(),
        }
    }
}

impl ConfigSourceHttp {
    fn default_user_agent() -> String {
        format!("alpamayo/v{}", VERSION.package)
    }
}

#[derive(Debug, Default, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ConfigSourceStream {
    pub source: ConfigSourceStreamKind,
    #[serde(default)]
    pub reconnect: Option<ConfigSourceStreamReconnect>,
    #[serde(flatten)]
    pub config: ConfigGrpcClient,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub enum ConfigSourceStreamKind {
    DragonsMouth,
    #[default]
    Richat,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ConfigSourceStreamReconnect {
    #[serde(with = "humantime_serde")]
    pub backoff_init: Duration,
    #[serde(with = "humantime_serde")]
    pub backoff_max: Duration,
    pub from_slot_max_attempts: u8,
}

impl Default for ConfigSourceStreamReconnect {
    fn default() -> Self {
        Self {
            backoff_init: Duration::from_millis(100),
            backoff_max: Duration::from_secs(1),
            from_slot_max_attempts: 2,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigStorage {
    /// Backfilling options
    pub backfilling: Option<ConfigStorageBackfilling>,
    /// Storage files for blocks
    pub blocks: ConfigStorageBlocks,
    /// Storage of slots and tx index (RocksDB)
    pub rocksdb: ConfigStorageRocksdb,
    /// Write thread config
    #[serde(default)]
    pub write: ConfigStorageWrite,
    /// Read threads options
    #[serde(default)]
    pub read: ConfigStorageRead,
    /// When false, vote transactions are stripped from block storage and all indexes
    #[serde(default = "ConfigStorage::default_index_vote_transactions")]
    pub index_vote_transactions: bool,
}

impl ConfigStorage {
    const fn default_index_vote_transactions() -> bool {
        true
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigStorageBackfilling {
    #[serde(deserialize_with = "deserialize_num_str")]
    pub sync_to: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigStorageBlocks {
    #[serde(deserialize_with = "deserialize_num_str")]
    pub max: usize,
    #[serde(
        default = "ConfigStorageBlocks::default_http_getblock_max_retries",
        deserialize_with = "deserialize_num_str"
    )]
    pub http_getblock_max_retries: usize,
    #[serde(
        default = "ConfigStorageBlocks::default_http_getblock_backoff_init",
        with = "humantime_serde"
    )]
    pub http_getblock_backoff_init: Duration,
    pub files: Vec<ConfigStorageFile>,
}

impl ConfigStorageBlocks {
    const fn default_http_getblock_max_retries() -> usize {
        10
    }

    const fn default_http_getblock_backoff_init() -> Duration {
        Duration::from_millis(100)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigStorageFile {
    pub id: StorageId,
    pub path: PathBuf,
    #[serde(deserialize_with = "deserialize_humansize")]
    pub size: u64,
    #[serde(default = "ConfigStorageFile::default_new_blocks")]
    pub new_blocks: bool,
}

impl ConfigStorageFile {
    const fn default_new_blocks() -> bool {
        true
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigStorageRocksdb {
    pub path: PathBuf,
    #[serde(default)]
    pub index_slot_compression: ConfigStorageRocksdbCompression,
    #[serde(default)]
    pub index_sfa_compression: ConfigStorageRocksdbCompression,
    #[serde(
        default = "ConfigStorageRocksdb::default_read_workers",
        deserialize_with = "deserialize_num_str"
    )]
    pub read_workers: usize,
}

impl ConfigStorageRocksdb {
    fn default_read_workers() -> usize {
        num_cpus::get()
    }
}

#[derive(Debug, Default, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "lowercase")]
pub enum ConfigStorageRocksdbCompression {
    #[default]
    None,
    Snappy,
    Zlib,
    Bz2,
    Lz4,
    Lz4hc,
    Zstd,
}

impl From<ConfigStorageRocksdbCompression> for DBCompressionType {
    fn from(value: ConfigStorageRocksdbCompression) -> Self {
        match value {
            ConfigStorageRocksdbCompression::None => Self::None,
            ConfigStorageRocksdbCompression::Snappy => Self::Snappy,
            ConfigStorageRocksdbCompression::Zlib => Self::Zlib,
            ConfigStorageRocksdbCompression::Bz2 => Self::Bz2,
            ConfigStorageRocksdbCompression::Lz4 => Self::Lz4,
            ConfigStorageRocksdbCompression::Lz4hc => Self::Lz4hc,
            ConfigStorageRocksdbCompression::Zstd => Self::Zstd,
        }
    }
}

#[derive(Debug, Default, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ConfigStorageWrite {
    // Thread affinity
    #[serde(deserialize_with = "deserialize_affinity")]
    pub affinity: Option<Vec<usize>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ConfigStorageRead {
    /// Number of threads for small lookups (getTransaction, getSignatureStatuses, etc)
    pub threads: usize,
    /// Number of threads for heavy reads (getBlock, getTransactionsForAddress)
    pub heavy_threads: usize,
    /// Thread affinity, `threads` first and then `heavy_threads`
    #[serde(deserialize_with = "deserialize_affinity")]
    pub affinity: Option<Vec<usize>>,
    #[serde(deserialize_with = "deserialize_num_str")]
    pub thread_max_async_requests: usize,
    #[serde(deserialize_with = "deserialize_num_str")]
    pub thread_max_files_requests: usize,
}

impl Default for ConfigStorageRead {
    fn default() -> Self {
        Self {
            threads: 1,
            heavy_threads: 1,
            affinity: None,
            thread_max_async_requests: 1024,
            thread_max_files_requests: 32,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigRpc {
    /// Endpoint of RPC service
    pub endpoint: SocketAddr,
    /// Tokio runtime for RPC
    #[serde(default)]
    pub tokio: ConfigTokio,
    /// Max body size limit in bytes
    #[serde(
        default = "ConfigRpc::default_body_limit",
        deserialize_with = "deserialize_humansize_usize"
    )]
    pub body_limit: usize,
    /// Extra headers added to response
    #[serde(default, deserialize_with = "ConfigRpc::deserialize_extra_headers")]
    pub extra_headers: HeaderMap,
    /// Request timeout
    #[serde(
        default = "ConfigRpc::default_request_timeout",
        with = "humantime_serde"
    )]
    pub request_timeout: Duration,
    /// Supported Http/Get methods
    #[serde(default)]
    pub calls_httpget: HashSet<ConfigRpcCallHttpGet>,
    /// Supported JSON-RPC calls
    #[serde(default)]
    pub calls_jsonrpc: HashSet<ConfigRpcCallJson>,
    /// Maximum number of Signatures in getSignaturesForAddress
    #[serde(
        default = "ConfigRpc::default_gsfa_limit",
        deserialize_with = "deserialize_num_str"
    )]
    pub gsfa_limit: usize,
    /// Maximum number of results in getTransactionsForAddress (signatures mode)
    #[serde(
        default = "ConfigRpc::default_gtfa_limit_signatures",
        deserialize_with = "deserialize_num_str"
    )]
    pub gtfa_limit_signatures: usize,
    /// Maximum number of results in getTransactionsForAddress (full transactions mode)
    #[serde(
        default = "ConfigRpc::default_gtfa_limit_full",
        deserialize_with = "deserialize_num_str"
    )]
    pub gtfa_limit_full: usize,
    /// Enable transaction history for getSignatureStatuses
    #[serde(default = "ConfigRpc::default_gss_transaction_history")]
    pub gss_transaction_history: bool,
    /// Enable `percentile` in getRecentPrioritizationFees
    #[serde(default = "ConfigRpc::default_grpf_percentile")]
    pub grpf_percentile: bool,
    /// TTL of getClusterNodes
    #[serde(default = "ConfigRpc::default_gcn_cache_ttl", with = "humantime_serde")]
    pub gcn_cache_ttl: Duration,
    /// Max number of requests in the queue
    #[serde(
        default = "ConfigRpc::default_request_channel_capacity",
        deserialize_with = "deserialize_num_str"
    )]
    pub request_channel_capacity: usize,
    /// In case of removed data upstream would be used to fetch data
    #[serde(default)]
    pub upstream_httpget: Vec<ConfigRpcUpstream>,
    /// In case of removed data upstream would be used to fetch data
    #[serde(default)]
    pub upstream_jsonrpc: Vec<ConfigRpcUpstream>,
    /// Thread pool to parse / encode data
    #[serde(default)]
    pub workers: ConfigRpcWorkers,
    /// Cache of encoded getBlock responses, shared between requests with the same params
    #[serde(default)]
    pub getblock_cache: ConfigRpcGetBlockCache,
    /// Health check options for getHealth
    #[serde(default)]
    pub health_check: ConfigRpcHealthCheck,
    /// Bearer token for admin endpoints (e.g. POST /admin/health). Endpoint disabled if unset.
    #[serde(default)]
    pub admin_token: Option<String>,
}

impl ConfigRpc {
    const fn default_body_limit() -> usize {
        50 * 1024 // 50KiB
    }

    fn deserialize_extra_headers<'de, D>(deserializer: D) -> Result<HeaderMap, D::Error>
    where
        D: Deserializer<'de>,
    {
        let mut map = HeaderMap::new();
        for (key, value) in HashMap::<String, String>::deserialize(deserializer)? {
            map.insert(
                HeaderName::try_from(&key)
                    .map_err(|_| de::Error::custom("failed to parse header key: {key}"))?,
                HeaderValue::try_from(&value)
                    .map_err(|_| de::Error::custom("failed to parse header value: {value}"))?,
            );
        }
        Ok(map)
    }

    const fn default_request_timeout() -> Duration {
        Duration::from_secs(60)
    }

    const fn default_gsfa_limit() -> usize {
        MAX_GET_CONFIRMED_SIGNATURES_FOR_ADDRESS2_LIMIT
    }

    const fn default_gtfa_limit_signatures() -> usize {
        1_000
    }

    const fn default_gtfa_limit_full() -> usize {
        100
    }

    const fn default_gss_transaction_history() -> bool {
        true
    }

    const fn default_grpf_percentile() -> bool {
        true
    }

    const fn default_gcn_cache_ttl() -> Duration {
        Duration::from_secs(1)
    }

    const fn default_request_channel_capacity() -> usize {
        4096
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ConfigRpcHealthCheck {
    pub rpc_uri: Option<String>,
    pub slot_distance: u64,
    #[serde(with = "humantime_serde")]
    pub interval: Duration,
}

impl Default for ConfigRpcHealthCheck {
    fn default() -> Self {
        Self {
            rpc_uri: None,
            slot_distance: 150,
            interval: Duration::from_secs(2),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub enum ConfigRpcCallHttpGet {
    GetBlock,
    GetTransaction,
    SetHealth,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub enum ConfigRpcCallJson {
    GetBlock,
    GetBlockHeight,
    GetBlocks,
    GetBlocksWithLimit,
    GetBlockTime,
    GetClusterNodes,
    GetFirstAvailableBlock,
    GetHealth,
    GetInflationReward,
    GetLatestBlockhash,
    GetLeaderSchedule,
    GetRecentPrioritizationFees,
    GetSignaturesForAddress,
    GetSignatureStatuses,
    GetSlot,
    GetTransaction,
    GetTransactionsForAddress,
    GetVersion,
    IsBlockhashValid,
}

impl ConfigRpcCallJson {
    fn all() -> impl Iterator<Item = Self> {
        [
            Self::GetBlock,
            Self::GetBlockHeight,
            Self::GetBlocks,
            Self::GetBlocksWithLimit,
            Self::GetBlockTime,
            Self::GetClusterNodes,
            Self::GetFirstAvailableBlock,
            Self::GetHealth,
            Self::GetInflationReward,
            Self::GetLatestBlockhash,
            Self::GetLeaderSchedule,
            Self::GetRecentPrioritizationFees,
            Self::GetSignaturesForAddress,
            Self::GetSignatureStatuses,
            Self::GetSlot,
            Self::GetTransaction,
            Self::GetTransactionsForAddress,
            Self::GetVersion,
            Self::IsBlockhashValid,
        ]
        .into_iter()
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ConfigRpcUpstream {
    pub name: String,
    pub calls: HashSet<ConfigRpcCallJson>,
    pub endpoint: String,
    pub user_agent: String,
    #[serde(deserialize_with = "ConfigRpcUpstream::deserialize_version")]
    pub version: Version,
    #[serde(with = "humantime_serde")]
    pub timeout: Duration,
}

impl Default for ConfigRpcUpstream {
    fn default() -> Self {
        Self {
            name: "main".to_owned(),
            calls: ConfigRpcCallJson::all().collect(),
            endpoint: "http://127.0.0.1:8899".to_owned(),
            user_agent: format!("alpamayo/v{}", VERSION.package),
            version: Version::default(),
            timeout: Duration::from_secs(30),
        }
    }
}

impl ConfigRpcUpstream {
    fn deserialize_version<'de, D>(deserializer: D) -> Result<Version, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(match String::deserialize(deserializer)?.as_str() {
            "HTTP/0.9" => Version::HTTP_09,
            "HTTP/1.0" => Version::HTTP_10,
            "HTTP/1.1" => Version::HTTP_11,
            "HTTP/2.0" => Version::HTTP_2,
            "HTTP/3.0" => Version::HTTP_3,
            value => {
                return Err(de::Error::custom(format!("unknown HTTP version: {value}")));
            }
        })
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ConfigRpcGetBlockCache {
    /// Max total size of cached responses, `0` disables the cache
    #[serde(deserialize_with = "deserialize_humansize_usize")]
    pub max_size: usize,
    /// How long an entry is kept after it was created
    #[serde(with = "humantime_serde")]
    pub ttl: Duration,
}

impl Default for ConfigRpcGetBlockCache {
    fn default() -> Self {
        Self {
            max_size: 1024 * 1024 * 1024, // 1GiB
            ttl: Duration::from_secs(60),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ConfigRpcWorkers {
    /// Number of worker threads
    #[serde(deserialize_with = "deserialize_num_str")]
    pub threads: usize,
    /// Threads affinity
    #[serde(deserialize_with = "deserialize_affinity")]
    pub affinity: Option<Vec<usize>>,
    /// Queue size
    #[serde(deserialize_with = "deserialize_num_str")]
    pub channel_size: usize,
}

impl Default for ConfigRpcWorkers {
    fn default() -> Self {
        Self {
            threads: num_cpus::get(),
            affinity: None,
            channel_size: 4096,
        }
    }
}

fn deserialize_humansize<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: Deserializer<'de>,
{
    let size: &str = Deserialize::deserialize(deserializer)?;

    Size::from_str(size)
        .map(|size| size.to_bytes())
        .map_err(|error| de::Error::custom(format!("failed to parse size {size:?}: {error}")))
}

fn deserialize_humansize_usize<'de, D>(deserializer: D) -> Result<usize, D::Error>
where
    D: Deserializer<'de>,
{
    deserialize_humansize(deserializer).map(|value| value as usize)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_read_heavy_threads() {
        // configs created before read lanes don't have `heavy_threads`
        let config: ConfigStorageRead = serde_yaml::from_str("threads: 2").unwrap();
        assert_eq!((config.threads, config.heavy_threads), (2, 1));

        let config: ConfigStorageRead =
            serde_yaml::from_str("threads: 1\nheavy_threads: 2").unwrap();
        assert_eq!((config.threads, config.heavy_threads), (1, 2));
    }
}
