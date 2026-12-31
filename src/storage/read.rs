use {
    crate::{
        metrics::{READ_DISK_SECONDS_TOTAL, READ_FILES_WAIT_SECONDS, READ_QUEUE_WAIT_SECONDS},
        rpc::api_jsonrpc::RpcRequestBlocksUntil,
        source::{block::BlockWithBinary, fees::TransactionsFees},
        storage::{
            blocks::{StorageBlockLocationResult, StoredBlocksRead},
            files::StorageFilesRead,
            rocksdb::{ReadRequestResultInflationReward, RocksdbRead, TransactionIndexValue},
            slots::StoredSlotsRead,
            sync::ReadWriteSyncMessage,
        },
        util::HashMap,
    },
    anyhow::Context,
    futures::{
        future::{FutureExt, LocalBoxFuture, ready},
        stream::{FuturesUnordered, StreamExt},
    },
    metrics::{gauge, histogram},
    richat_metrics::duration_to_seconds,
    solana_clock::{Epoch, MAX_PROCESSING_AGE, MAX_RECENT_BLOCKHASHES, Slot, UnixTimestamp},
    solana_commitment_config::{CommitmentConfig, CommitmentLevel},
    solana_pubkey::Pubkey,
    solana_rpc_client_api::response::{
        RpcConfirmedTransactionStatusWithSignature, RpcPrioritizationFee,
    },
    solana_signature::Signature,
    solana_transaction::TransactionError,
    solana_transaction_status::{TransactionConfirmationStatus, TransactionStatus},
    std::{
        collections::{BTreeMap, btree_map::Entry as BTreeMapEntry},
        io,
        sync::Arc,
        thread,
        time::Instant,
    },
    tokio::{
        sync::{Mutex, Semaphore, SemaphorePermit, broadcast, mpsc, oneshot},
        time::timeout_at,
    },
    tracing::error,
};

const RPF_MAX_NUM_RECENT_BLOCKS: usize = 150;

/// Reads are split in two lanes, each with own queue, read threads, files slots and rocksdb
/// workers, so a burst of heavy reads can't delay small lookups.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadLane {
    /// Small lookups: getTransaction, getSignatureStatuses, getBlockTime, etc.
    Fast,
    /// Large reads or reads with large fan-out: getBlock, getTransactionsForAddress
    Heavy,
}

impl ReadLane {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Fast => "fast",
            Self::Heavy => "heavy",
        }
    }
}

#[derive(Debug)]
pub struct QueuedReadRequest {
    queued_at: Instant,
    request: ReadRequest,
}

#[derive(Debug, Clone)]
pub struct ReadRequestsSender {
    fast: mpsc::Sender<QueuedReadRequest>,
    heavy: mpsc::Sender<QueuedReadRequest>,
}

impl ReadRequestsSender {
    /// Returns sender and receivers of the fast and the heavy lanes, `capacity` is per lane
    pub fn channel(
        capacity: usize,
    ) -> (
        Self,
        mpsc::Receiver<QueuedReadRequest>,
        mpsc::Receiver<QueuedReadRequest>,
    ) {
        let (fast, fast_rx) = mpsc::channel(capacity);
        let (heavy, heavy_rx) = mpsc::channel(capacity);
        (Self { fast, heavy }, fast_rx, heavy_rx)
    }

    /// Send request to the default lane of the request
    pub async fn send(&self, request: ReadRequest) -> Result<(), mpsc::error::SendError<()>> {
        self.send_to(request.lane(), request).await
    }

    pub async fn send_to(
        &self,
        lane: ReadLane,
        request: ReadRequest,
    ) -> Result<(), mpsc::error::SendError<()>> {
        let tx = match lane {
            ReadLane::Fast => &self.fast,
            ReadLane::Heavy => &self.heavy,
        };
        // taken before `send`, so time of waiting for free space in the queue is included
        let queued_at = Instant::now();
        tx.send(QueuedReadRequest { queued_at, request })
            .await
            .map_err(|_| mpsc::error::SendError(()))
    }
}

#[derive(Debug)]
struct FilesSlots {
    lane: ReadLane,
    semaphore: Semaphore,
}

impl FilesSlots {
    async fn acquire(&self) -> SemaphorePermit<'_> {
        let ts = Instant::now();
        let permit = self
            .semaphore
            .acquire()
            .await
            .expect("semaphore is never closed");
        histogram!(READ_FILES_WAIT_SECONDS, "lane" => self.lane.as_str())
            .record(duration_to_seconds(ts.elapsed()));
        permit
    }
}

#[allow(clippy::too_many_arguments)]
pub fn start(
    index: usize,
    lane: ReadLane,
    affinity: Option<Vec<usize>>,
    mut sync_rx: broadcast::Receiver<ReadWriteSyncMessage>,
    max_async_requests: usize,
    max_files_requests: usize,
    requests_rx: Arc<Mutex<mpsc::Receiver<QueuedReadRequest>>>,
    mut stored_slots_read: StoredSlotsRead,
) -> anyhow::Result<thread::JoinHandle<anyhow::Result<()>>> {
    thread::Builder::new()
        .name(format!("alpStorageRd{index:02}"))
        .spawn(move || {
            tokio_uring::start(async move {
                if let Some(cpus) = affinity {
                    affinity_linux::set_thread_affinity(cpus.into_iter())
                        .expect("failed to set affinity")
                }

                let mut confirmed_in_process = None;
                let mut storage_processed = StorageProcessed::default();
                let mut read_requests = FuturesUnordered::new();
                let (mut blocks, db_read, storage_files) = match sync_rx.recv().await {
                    Ok(ReadWriteSyncMessage::Init {
                        blocks,
                        db_read,
                        storage_files_init,
                        recent_blocks,
                    }) => {
                        let storage_files = StorageFilesRead::open(storage_files_init)
                            .await
                            .context("failed to open storage files")?;
                        for (slot, block) in recent_blocks {
                            storage_processed.set_confirmed(slot, Some(block));
                        }
                        (blocks, db_read.for_lane(lane), storage_files)
                    }
                    Ok(_) => anyhow::bail!("invalid sync message"),
                    Err(broadcast::error::RecvError::Closed) => return Ok(()), // shutdown
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        anyhow::bail!("read runtime lagged")
                    }
                };
                stored_slots_read.set_ready(storage_processed.is_ready());

                let max_files_requests = Arc::new(FilesSlots {
                    lane,
                    semaphore: Semaphore::new(max_files_requests),
                });
                let result = start2(
                    index,
                    sync_rx,
                    &mut blocks,
                    &db_read,
                    &storage_files,
                    &mut confirmed_in_process,
                    &mut storage_processed,
                    max_async_requests,
                    Arc::clone(&max_files_requests),
                    requests_rx,
                    &mut read_requests,
                    stored_slots_read,
                )
                .await;

                loop {
                    match read_requests.next().await {
                        Some(Some(request)) => {
                            if let Some(future) = request.process(
                                &blocks,
                                &db_read,
                                &storage_files,
                                &confirmed_in_process,
                                &storage_processed,
                                &max_files_requests,
                            ) {
                                read_requests.push(future);
                            }
                        }
                        Some(None) => continue,
                        None => break,
                    }
                }

                result
            })
        })
        .map_err(Into::into)
}

#[allow(clippy::too_many_arguments)]
async fn start2(
    index: usize,
    mut sync_rx: broadcast::Receiver<ReadWriteSyncMessage>,
    blocks: &mut StoredBlocksRead,
    db_read: &RocksdbRead,
    storage_files: &StorageFilesRead,
    confirmed_in_process: &mut Option<(Slot, Option<Arc<BlockWithBinary>>)>,
    storage_processed: &mut StorageProcessed,
    max_async_requests: usize,
    max_files_requests: Arc<FilesSlots>,
    read_requests_rx: Arc<Mutex<mpsc::Receiver<QueuedReadRequest>>>,
    read_requests: &mut FuturesUnordered<LocalBoxFuture<'_, Option<ReadRequest>>>,
    mut stored_slots_read: StoredSlotsRead,
) -> anyhow::Result<()> {
    loop {
        let read_requests_len = read_requests.len();
        tokio::select! {
            biased;
            // sync update
            message = sync_rx.recv() => match message {
                Ok(ReadWriteSyncMessage::Init { .. }) => anyhow::bail!("unexpected second init"),
                Ok(ReadWriteSyncMessage::BlockNew { slot, block }) => {
                    stored_slots_read.set_processed(index, slot);
                    storage_processed.add_processed_block(slot, block);
                },
                Ok(ReadWriteSyncMessage::BlockDead { slot }) => storage_processed.mark_dead(slot),
                Ok(ReadWriteSyncMessage::BlockConfirmed { slot, block }) => {
                    stored_slots_read.set_confirmed(index, slot);
                    storage_processed.set_confirmed(slot, block.clone());
                    stored_slots_read.set_ready(storage_processed.is_ready());
                    *confirmed_in_process = Some((slot, block));
                },
                Ok(ReadWriteSyncMessage::SlotFinalized { slot }) => {
                    stored_slots_read.set_finalized(index, slot);
                    storage_processed.set_finalized(slot);
                }
                Ok(ReadWriteSyncMessage::ConfirmedBlockPopBack) => blocks.pop_block_back(),
                Ok(ReadWriteSyncMessage::ConfirmedBlockPopFront) => blocks.pop_block_front(),
                Ok(ReadWriteSyncMessage::ConfirmedBlockPushBack { block }) => {
                    blocks.push_block_back(block);
                },
                Ok(ReadWriteSyncMessage::ConfirmedBlockPushFront { block }) => {
                    let Some((slot, _block)) = confirmed_in_process.take() else {
                        anyhow::bail!("expected confirmed before push");
                    };
                    anyhow::ensure!(slot == block.slot(), "unexpect confirmed block: {slot} vs {}", block.slot());
                    blocks.push_block_front(block);
                },
                Err(broadcast::error::RecvError::Closed) => return Ok(()), // shutdown
                Err(broadcast::error::RecvError::Lagged(_)) => anyhow::bail!("read runtime lagged"),
            },
            // existed request
            message = read_requests.next(), if !read_requests.is_empty() => match message {
                Some(Some(request)) => {
                    if let Some(future) = request.process(
                        blocks,
                        db_read,
                        storage_files,
                        confirmed_in_process,
                        storage_processed,
                        &max_files_requests,
                    ) {
                        read_requests.push(future);
                    }
                }
                Some(None) => continue,
                None => unreachable!(),
            },
            // get new request
            message = read_requests_rx.lock().then(|mut rx| async move { rx.recv().await }), if read_requests_len < max_async_requests => {
                let Some(QueuedReadRequest { queued_at, request }) = message else {
                    return Ok(());
                };
                histogram!(READ_QUEUE_WAIT_SECONDS, "lane" => max_files_requests.lane.as_str())
                    .record(duration_to_seconds(queued_at.elapsed()));

                if let Some(future) = request.process(
                    blocks,
                    db_read,
                    storage_files,
                    confirmed_in_process,
                    storage_processed,
                    &max_files_requests,
                ) {
                    read_requests.push(future);
                }
            }
        }
    }
}

#[derive(Debug)]
struct SignatureStatus {
    slot: Slot,
    block_height: Slot,
    err: Option<TransactionError>,
}

#[derive(Debug)]
struct RecentBlock {
    blockhash: String,
    block_height: Slot,
    signatures: Vec<Signature>,
    fees: Arc<TransactionsFees>,
}

#[derive(Debug, Default)]
struct StorageProcessed {
    processed_slot: Slot,
    processed_height: Slot,
    confirmed_slot: Slot,
    confirmed_height: Slot,
    finalized_slot: Slot,
    finalized_height: Slot,
    blocks: BTreeMap<Slot, Option<Arc<BlockWithBinary>>>, // only processed
    signature_statuses: HashMap<Signature, SignatureStatus>, // from MAX_RECENT_BLOCKHASHES
    recent_blocks: BTreeMap<Slot, RecentBlock>,           // MAX_RECENT_BLOCKHASHES
    block_heights: HashMap<String, Slot>,                 // MAX_RECENT_BLOCKHASHES
}

impl StorageProcessed {
    fn add_signatures(&mut self, slot: Slot, block: &BlockWithBinary) {
        if !self.blocks.contains_key(&slot) {
            if let Some(block_height) = block.block_height {
                for tx in block.transactions.values() {
                    self.signature_statuses.insert(
                        tx.signature,
                        SignatureStatus {
                            slot,
                            block_height,
                            err: tx.err.clone(),
                        },
                    );
                }
                self.recent_blocks.insert(
                    slot,
                    RecentBlock {
                        blockhash: block.blockhash.clone(),
                        block_height,
                        signatures: block.transactions.keys().copied().collect(),
                        fees: Arc::clone(&block.fees),
                    },
                );
                self.block_heights
                    .insert(block.blockhash.clone(), block_height);
            } else {
                error!(slot, "no block height for slot");
            }
        }
    }

    fn remove_signatures(&mut self, block: RecentBlock) {
        for signature in block.signatures {
            self.signature_statuses.remove(&signature);
        }
        self.block_heights.remove(&block.blockhash);
    }

    fn update_processed(&mut self) {
        let mut processed = None;
        for (slot, block) in self.blocks.iter().rev() {
            if let Some(block) = block {
                processed = Some((*slot, block.block_height));
                break;
            }
        }
        if let Some((slot, block_height)) = processed {
            self.processed_slot = self.processed_slot.max(slot);
            self.processed_height = self.processed_height.max(block_height.unwrap_or_default())
        } else {
            self.processed_slot = self.processed_slot.max(self.confirmed_slot);
            self.processed_height = self.processed_height.max(self.confirmed_height);
        }
    }

    fn add_processed_block(&mut self, slot: Slot, block: Arc<BlockWithBinary>) {
        self.add_signatures(slot, &block);
        if let BTreeMapEntry::Vacant(entry) = self.blocks.entry(slot) {
            entry.insert(Some(block));
        }
        self.update_processed();
    }

    fn mark_dead(&mut self, slot: Slot) {
        if self.blocks.insert(slot, None).is_some()
            && let Some(block) = self.recent_blocks.remove(&slot)
        {
            self.remove_signatures(block);
        }
        self.update_processed();
    }

    fn set_confirmed(&mut self, slot: Slot, block: Option<Arc<BlockWithBinary>>) {
        if let Some(block) = &block {
            self.add_signatures(slot, block);
        }

        self.confirmed_slot = slot;
        self.confirmed_height = self
            .recent_blocks
            .get(&slot)
            .map(|rb| rb.block_height)
            .unwrap_or(self.confirmed_height);

        loop {
            match self.blocks.first_key_value() {
                Some((first_slot, _block)) if *first_slot <= slot => self.blocks.pop_first(),
                _ => break,
            };
        }
        self.update_processed();

        loop {
            match self.recent_blocks.first_key_value() {
                Some((_slot, block))
                    if self
                        .confirmed_height
                        .checked_sub(block.block_height)
                        .unwrap_or_default() as usize
                        >= MAX_RECENT_BLOCKHASHES =>
                {
                    if let Some((_slot, block)) = self.recent_blocks.pop_first() {
                        self.remove_signatures(block);
                    }
                }
                _ => break,
            }
        }
    }

    fn set_finalized(&mut self, slot: Slot) {
        if let Some(block) = self.recent_blocks.get(&slot) {
            self.finalized_slot = slot;
            self.finalized_height = block.block_height;
        }
    }

    fn is_ready(&self) -> bool {
        self.recent_blocks.len() >= MAX_RECENT_BLOCKHASHES
    }

    fn get_processed_block(&self, slot: Slot) -> Option<&Arc<BlockWithBinary>> {
        self.blocks.get(&slot).and_then(|block| block.as_ref())
    }

    fn get_recent_block(&self, slot: Slot) -> Option<&RecentBlock> {
        self.recent_blocks.get(&slot)
    }

    fn get_signature_status(&self, signature: &Signature) -> Option<TransactionStatus> {
        self.signature_statuses.get(signature).map(|status| {
            let confirmations = if status.block_height > self.finalized_height {
                self.confirmed_height
                    .checked_sub(status.block_height)
                    .map(|x| (x + 1) as usize)
            } else {
                None
            };

            TransactionStatus {
                slot: status.slot,
                confirmations,
                status: match status.err.clone() {
                    Some(error) => Err(error),
                    None => Ok(()),
                },
                err: status.err.clone(),
                confirmation_status: Some(match confirmations {
                    Some(0) => TransactionConfirmationStatus::Processed,
                    Some(_) => TransactionConfirmationStatus::Confirmed,
                    None => TransactionConfirmationStatus::Finalized,
                }),
            }
        })
    }

    fn get_block_height_by_blockhash(&self, blockhash: &String) -> Option<Slot> {
        self.block_heights.get(blockhash).copied()
    }

    fn get_fees(&self, pubkeys: &[Pubkey], percentile: Option<u16>) -> Vec<RpcPrioritizationFee> {
        let mut fees = Vec::with_capacity(RPF_MAX_NUM_RECENT_BLOCKS);
        for (slot, block) in self.recent_blocks.iter().rev() {
            fees.push(RpcPrioritizationFee {
                slot: *slot,
                prioritization_fee: block.fees.get_fee(pubkeys, percentile),
            });
            if fees.len() == RPF_MAX_NUM_RECENT_BLOCKS {
                break;
            }
        }
        fees.reverse();
        fees
    }
}

#[derive(Debug)]
pub enum ReadResultBlock {
    Timeout,
    Removed,
    Dead,
    NotAvailable,
    Block(Vec<u8>),
    ReadError(io::Error),
}

#[derive(Debug)]
pub enum ReadResultBlockHeight {
    Timeout,
    BlockHeight { block_height: Slot, slot: Slot },
    ReadError(anyhow::Error),
}

#[derive(Debug)]
pub enum ReadResultBlocks {
    Timeout,
    Blocks(Vec<Slot>),
    Removed,
    ReadError(anyhow::Error),
}

#[derive(Debug)]
pub enum ReadResultBlockTime {
    Timeout,
    Removed,
    Dead,
    NotAvailable,
    BlockTime(Option<UnixTimestamp>),
    ReadError(anyhow::Error),
}

#[derive(Debug)]
pub enum ReadResultInflationReward {
    Timeout,
    Reward(ReadRequestResultInflationReward),
    ReadError(anyhow::Error),
}

#[derive(Debug)]
pub enum ReadResultLatestBlockhash {
    Timeout,
    LatestBlockhash {
        slot: Slot,
        blockhash: String,
        last_valid_block_height: Slot,
    },
    ReadError(anyhow::Error),
}

#[derive(Debug)]
pub enum ReadResultRecentPrioritizationFees {
    Timeout,
    Fees(Vec<RpcPrioritizationFee>),
}

#[derive(Debug)]
pub enum ReadResultSignaturesForAddress {
    Timeout,
    Signatures {
        signatures: Vec<RpcConfirmedTransactionStatusWithSignature>,
        finished: bool,
        before: Option<Signature>,
    },
    ReadError(anyhow::Error),
}

#[derive(Debug)]
pub enum ReadResultTransactionsForAddress {
    Timeout,
    Transactions {
        signatures: Vec<RpcConfirmedTransactionStatusWithSignature>,
        /// Parallel to `signatures`: transaction position within the block.
        transaction_indices: Vec<u32>,
        /// Parallel to `signatures`: token-owner flags per entry.
        /// Bit 0 = is_token_owner, bit 1 = token_balance_changed.
        token_owner_flags: Vec<u8>,
        finished: bool,
    },
    ReadError(anyhow::Error),
}

#[derive(Debug)]
pub enum ReadResultSignatureStatuses {
    Timeout,
    Signatures(Vec<Option<TransactionStatus>>),
    ReadError(anyhow::Error),
}

#[derive(Debug)]
pub enum ReadResultTransaction {
    Timeout,
    NotFound,
    Transaction {
        slot: Slot,
        block_time: Option<UnixTimestamp>,
        bytes: Vec<u8>,
        index: u32,
    },
    ReadError(anyhow::Error),
}

#[derive(Debug)]
pub enum ReadResultSignaturePosition {
    Timeout,
    /// Resolved `(slot, transaction_index)` of the signature within `address`'s history,
    /// or `None` if the signature isn't part of it.
    Position(Option<(Slot, u32)>),
    ReadError(anyhow::Error),
}

#[derive(Debug)]
pub enum ReadResultBlockhashValid {
    Timeout,
    Blockhash { slot: Slot, is_valid: bool },
    ReadError(anyhow::Error),
}

#[derive(Debug)]
pub enum ReadRequest {
    Block {
        deadline: Instant,
        slot: Slot,
        tx: oneshot::Sender<ReadResultBlock>,
        x_subscription_id: Arc<str>,
    },
    BlockHeight {
        deadline: Instant,
        commitment: CommitmentConfig,
        tx: oneshot::Sender<ReadResultBlockHeight>,
    },
    Blocks {
        deadline: Instant,
        start_slot: Slot,
        until: RpcRequestBlocksUntil,
        commitment: CommitmentConfig,
        tx: oneshot::Sender<ReadResultBlocks>,
    },
    BlockTime {
        deadline: Instant,
        slot: Slot,
        tx: oneshot::Sender<ReadResultBlockTime>,
    },
    InflationReward {
        deadline: Instant,
        epoch: Epoch,
        addresses: Vec<Pubkey>,
        tx: oneshot::Sender<ReadResultInflationReward>,
        x_subscription_id: Arc<str>,
    },
    LatestBlockhash {
        deadline: Instant,
        commitment: CommitmentConfig,
        tx: oneshot::Sender<ReadResultLatestBlockhash>,
    },
    RecentPrioritizationFees {
        deadline: Instant,
        pubkeys: Vec<Pubkey>,
        percentile: Option<u16>,
        tx: oneshot::Sender<ReadResultRecentPrioritizationFees>,
    },
    SignaturesForAddress {
        deadline: Instant,
        commitment: CommitmentConfig,
        address: Pubkey,
        before: Option<Signature>,
        until: Option<Signature>,
        limit: usize,
        tx: oneshot::Sender<ReadResultSignaturesForAddress>,
        x_subscription_id: Arc<str>,
    },
    SignaturesForAddress2 {
        deadline: Instant,
        address: Pubkey,
        slot: Slot,
        before: Option<Signature>,
        until: Signature,
        signatures: Vec<RpcConfirmedTransactionStatusWithSignature>,
        tx: oneshot::Sender<ReadResultSignaturesForAddress>,
        x_subscription_id: Arc<str>,
    },
    SignaturesForAddress3 {
        deadline: Instant,
        signatures: Vec<RpcConfirmedTransactionStatusWithSignature>,
        finished: bool,
        tx: oneshot::Sender<ReadResultSignaturesForAddress>,
    },
    TransactionsForAddress {
        deadline: Instant,
        commitment: CommitmentConfig,
        address: Pubkey,
        desc: bool,
        // resume point from a previous page: (slot, transaction_index within block)
        cursor: Option<(Slot, u32)>,
        // bounds derived from the `slot` filter, combined with the commitment
        // slot to determine the scan range and stop point per direction
        slot_filter_lower: Option<Slot>,
        slot_filter_upper: Option<Slot>,
        // bounds from the `blockTime` filter; converted to slot bounds in storage
        // using the in-memory block_time_index on StoredBlocksRead
        block_time_filter_lower: Option<UnixTimestamp>,
        block_time_filter_upper: Option<UnixTimestamp>,
        limit: usize,
        tx: oneshot::Sender<ReadResultTransactionsForAddress>,
        x_subscription_id: Arc<str>,
    },
    TransactionsForAddress2 {
        deadline: Instant,
        address: Pubkey,
        desc: bool,
        slot: Slot,
        cursor_transaction_index: Option<u32>,
        stop_slot: Option<Slot>,
        signatures: Vec<RpcConfirmedTransactionStatusWithSignature>,
        transaction_indices: Vec<u32>,
        token_owner_flags: Vec<u8>,
        tx: oneshot::Sender<ReadResultTransactionsForAddress>,
        x_subscription_id: Arc<str>,
    },
    TransactionsForAddress3 {
        deadline: Instant,
        signatures: Vec<RpcConfirmedTransactionStatusWithSignature>,
        transaction_indices: Vec<u32>,
        token_owner_flags: Vec<u8>,
        finished: bool,
        tx: oneshot::Sender<ReadResultTransactionsForAddress>,
    },
    SignatureStatuses {
        deadline: Instant,
        signatures: Vec<Signature>,
        search_transaction_history: bool,
        tx: oneshot::Sender<ReadResultSignatureStatuses>,
        x_subscription_id: Arc<str>,
    },
    Transaction {
        deadline: Instant,
        signature: Signature,
        tx: oneshot::Sender<ReadResultTransaction>,
        x_subscription_id: Arc<str>,
    },
    Transaction2 {
        deadline: Instant,
        index: TransactionIndexValue<'static>,
        tx: oneshot::Sender<ReadResultTransaction>,
        x_subscription_id: Arc<str>,
    },
    SignaturePosition {
        deadline: Instant,
        address: Pubkey,
        signature: Signature,
        tx: oneshot::Sender<ReadResultSignaturePosition>,
        x_subscription_id: Arc<str>,
    },
    SignaturePosition2 {
        deadline: Instant,
        address: Pubkey,
        slot: Slot,
        signature: Signature,
        tx: oneshot::Sender<ReadResultSignaturePosition>,
        x_subscription_id: Arc<str>,
    },
    BlockhashValid {
        deadline: Instant,
        blockhash: String,
        commitment: CommitmentConfig,
        tx: oneshot::Sender<ReadResultBlockhashValid>,
    },
}

impl ReadRequest {
    const fn lane(&self) -> ReadLane {
        match self {
            Self::Block { .. }
            | Self::TransactionsForAddress { .. }
            | Self::TransactionsForAddress2 { .. }
            | Self::TransactionsForAddress3 { .. }
            | Self::SignaturePosition { .. }
            | Self::SignaturePosition2 { .. } => ReadLane::Heavy,
            Self::BlockHeight { .. }
            | Self::Blocks { .. }
            | Self::BlockTime { .. }
            | Self::InflationReward { .. }
            | Self::LatestBlockhash { .. }
            | Self::RecentPrioritizationFees { .. }
            | Self::SignaturesForAddress { .. }
            | Self::SignaturesForAddress2 { .. }
            | Self::SignaturesForAddress3 { .. }
            | Self::SignatureStatuses { .. }
            | Self::Transaction { .. }
            | Self::Transaction2 { .. }
            | Self::BlockhashValid { .. } => ReadLane::Fast,
        }
    }

    fn process<'a>(
        self,
        blocks: &StoredBlocksRead,
        db_read: &RocksdbRead,
        storage_files: &StorageFilesRead,
        confirmed_in_process: &Option<(Slot, Option<Arc<BlockWithBinary>>)>,
        storage_processed: &StorageProcessed,
        max_files_requests: &Arc<FilesSlots>,
    ) -> Option<LocalBoxFuture<'a, Option<Self>>> {
        match self {
            Self::Block {
                deadline,
                slot,
                tx,
                x_subscription_id,
            } => {
                if deadline < Instant::now() {
                    let _ = tx.send(ReadResultBlock::Timeout);
                    return None;
                }

                if let Some((confirmed_in_process_slot, confirmed_in_process_block)) =
                    confirmed_in_process
                    && *confirmed_in_process_slot == slot
                {
                    let _ = tx.send(if let Some(block) = confirmed_in_process_block {
                        ReadResultBlock::Block(block.protobuf.clone())
                    } else {
                        ReadResultBlock::Dead
                    });
                    return None;
                }

                let location = match blocks.get_block_location(slot) {
                    StorageBlockLocationResult::Removed => {
                        let _ = tx.send(ReadResultBlock::Removed);
                        return None;
                    }
                    StorageBlockLocationResult::Dead => {
                        let _ = tx.send(ReadResultBlock::Dead);
                        return None;
                    }
                    StorageBlockLocationResult::NotAvailable => {
                        let _ = tx.send(ReadResultBlock::NotAvailable);
                        return None;
                    }
                    StorageBlockLocationResult::SlotMismatch => {
                        error!(slot, "item/slot mismatch");
                        let _ = tx.send(ReadResultBlock::ReadError(io::Error::other(
                            "item/slot mismatch",
                        )));
                        return None;
                    }
                    StorageBlockLocationResult::Found(location) => location,
                };

                let read_fut =
                    storage_files.read(location.storage_id, location.offset, location.size);

                let max_files_requests = Arc::clone(max_files_requests);
                Some(Box::pin(async move {
                    let lock = max_files_requests.acquire().await;
                    let ts = quanta::Instant::now();
                    let result = timeout_at(deadline.into(), read_fut).await;
                    gauge!(
                        READ_DISK_SECONDS_TOTAL,
                        "x_subscription_id" => x_subscription_id,
                        "type" => "file",
                    )
                    .increment(duration_to_seconds(ts.elapsed()));
                    drop(lock);

                    let result = match result {
                        Ok(Ok(bytes)) => ReadResultBlock::Block(bytes),
                        Ok(Err(error)) => ReadResultBlock::ReadError(error),
                        Err(_error) => ReadResultBlock::Timeout,
                    };
                    let _ = tx.send(result);
                    None
                }))
            }
            Self::BlockHeight {
                deadline,
                commitment,
                tx,
            } => {
                if deadline < Instant::now() {
                    let _ = tx.send(ReadResultBlockHeight::Timeout);
                    return None;
                }

                let mut block_height = None;
                let mut commitment_slot = None;

                if commitment.is_processed() {
                    block_height = Some(storage_processed.processed_height);
                    commitment_slot = Some(storage_processed.processed_slot);
                }

                if commitment.is_confirmed() {
                    if let Some((_confirmed_in_process_slot, Some(confirmed_in_process_block))) =
                        confirmed_in_process
                    {
                        block_height = confirmed_in_process_block.block_height;
                    }
                    commitment_slot = Some(storage_processed.confirmed_slot);
                }

                if commitment.is_finalized() {
                    commitment_slot = Some(storage_processed.finalized_slot);
                }

                if let Some(mut slot) = commitment_slot {
                    while block_height.is_none() {
                        match blocks.get_block_location(slot) {
                            StorageBlockLocationResult::Dead => {
                                slot -= 1;
                            }
                            StorageBlockLocationResult::SlotMismatch => {
                                error!(slot = slot, "item/slot mismatch");
                                let _ = tx.send(ReadResultBlockHeight::ReadError(anyhow::anyhow!(
                                    io::Error::other("item/slot mismatch",)
                                )));
                                return None;
                            }
                            StorageBlockLocationResult::Found(location) => {
                                block_height = location.block_height;
                            }
                            StorageBlockLocationResult::Removed
                            | StorageBlockLocationResult::NotAvailable => {
                                let _ = tx.send(ReadResultBlockHeight::ReadError(anyhow::anyhow!(
                                    "failed to find commitment slot"
                                )));
                                return None;
                            }
                        };
                    }
                }

                let result = block_height
                    .map(|block_height| ReadResultBlockHeight::BlockHeight {
                        block_height,
                        slot: commitment_slot.expect("should be defined"),
                    })
                    .unwrap_or_else(|| {
                        ReadResultBlockHeight::ReadError(anyhow::anyhow!(
                            "failed to get block height"
                        ))
                    });
                let _ = tx.send(result);
                None
            }
            Self::Blocks {
                deadline,
                start_slot,
                until,
                commitment,
                tx,
            } => {
                if deadline < Instant::now() {
                    let _ = tx.send(ReadResultBlocks::Timeout);
                    return None;
                }

                let result = if blocks
                    .get_back_slot()
                    .is_none_or(|tail_slot| start_slot < tail_slot)
                {
                    ReadResultBlocks::Removed
                } else {
                    match blocks.get_blocks(
                        start_slot,
                        if commitment.is_confirmed() {
                            if confirmed_in_process.is_some() {
                                storage_processed.confirmed_slot - 1
                            } else {
                                storage_processed.confirmed_slot
                            }
                        } else {
                            storage_processed.finalized_slot
                        },
                        until,
                    ) {
                        Ok(mut blocks) => {
                            // block is Some(_) if not dead
                            if commitment.is_confirmed()
                                && let Some((slot, Some(_))) = confirmed_in_process
                            {
                                let slot = *slot;
                                if slot >= start_slot {
                                    let should_push = match until {
                                        RpcRequestBlocksUntil::EndSlot(end_slot) => {
                                            slot <= end_slot
                                        }
                                        RpcRequestBlocksUntil::Limit(limit) => blocks.len() < limit,
                                    };
                                    if should_push {
                                        blocks.push(slot);
                                    }
                                }
                            }
                            ReadResultBlocks::Blocks(blocks)
                        }
                        Err(error) => ReadResultBlocks::ReadError(error),
                    }
                };

                let _ = tx.send(result);
                None
            }
            Self::BlockTime { deadline, slot, tx } => {
                if deadline < Instant::now() {
                    let _ = tx.send(ReadResultBlockTime::Timeout);
                    return None;
                }

                let result = if let Some((confirmed_slot, block)) = confirmed_in_process
                    && slot == *confirmed_slot
                {
                    match block {
                        Some(block) => ReadResultBlockTime::BlockTime(block.block_time),
                        None => ReadResultBlockTime::Dead,
                    }
                } else if slot <= storage_processed.confirmed_slot {
                    match blocks.get_block_location(slot) {
                        StorageBlockLocationResult::Removed => ReadResultBlockTime::Removed,
                        StorageBlockLocationResult::Dead => ReadResultBlockTime::Dead,
                        StorageBlockLocationResult::SlotMismatch => {
                            error!(slot = slot, "item/slot mismatch");
                            ReadResultBlockTime::ReadError(anyhow::anyhow!(io::Error::other(
                                "item/slot mismatch",
                            )))
                        }
                        StorageBlockLocationResult::Found(location) => {
                            ReadResultBlockTime::BlockTime(location.block_time)
                        }
                        StorageBlockLocationResult::NotAvailable => {
                            ReadResultBlockTime::ReadError(anyhow::anyhow!("failed to find slot"))
                        }
                    }
                } else {
                    match storage_processed.get_processed_block(slot) {
                        Some(block) => ReadResultBlockTime::BlockTime(block.block_time),
                        _ => ReadResultBlockTime::NotAvailable,
                    }
                };

                let _ = tx.send(result);
                None
            }
            Self::InflationReward {
                deadline,
                epoch,
                addresses,
                tx,
                x_subscription_id,
            } => {
                if deadline < Instant::now() {
                    let _ = tx.send(ReadResultInflationReward::Timeout);
                    return None;
                }

                let read_fut = match db_read.read_inflation_reward(epoch, addresses) {
                    Ok(fut) => fut,
                    Err(error) => {
                        let _ = tx.send(ReadResultInflationReward::ReadError(error));
                        return None;
                    }
                };

                Some(Box::pin(async move {
                    let ts = quanta::Instant::now();
                    let result = timeout_at(deadline.into(), read_fut).await;
                    gauge!(
                        READ_DISK_SECONDS_TOTAL,
                        "x_subscription_id" => Arc::clone(&x_subscription_id),
                        "type" => "index_ir",
                    )
                    .increment(duration_to_seconds(ts.elapsed()));

                    let result = match result {
                        Ok(Ok(result)) => ReadResultInflationReward::Reward(result),
                        Ok(Err(error)) => ReadResultInflationReward::ReadError(error),
                        Err(_error) => ReadResultInflationReward::Timeout,
                    };

                    let _ = tx.send(result);
                    None
                }))
            }
            Self::LatestBlockhash {
                deadline,
                commitment,
                tx,
            } => {
                if deadline < Instant::now() {
                    let _ = tx.send(ReadResultLatestBlockhash::Timeout);
                    return None;
                }

                let slot = match commitment.commitment {
                    CommitmentLevel::Processed => storage_processed.processed_slot,
                    CommitmentLevel::Confirmed => storage_processed.confirmed_slot,
                    CommitmentLevel::Finalized => storage_processed.finalized_slot,
                };
                let result = match storage_processed.get_recent_block(slot) {
                    Some(block) => ReadResultLatestBlockhash::LatestBlockhash {
                        slot,
                        blockhash: block.blockhash.clone(),
                        last_valid_block_height: block.block_height + MAX_PROCESSING_AGE as u64,
                    },
                    None => {
                        ReadResultLatestBlockhash::ReadError(anyhow::anyhow!("failed to get block"))
                    }
                };

                let _ = tx.send(result);
                None
            }
            Self::RecentPrioritizationFees {
                deadline,
                pubkeys,
                percentile,
                tx,
            } => {
                let result = if deadline < Instant::now() {
                    ReadResultRecentPrioritizationFees::Timeout
                } else {
                    ReadResultRecentPrioritizationFees::Fees(
                        storage_processed.get_fees(&pubkeys, percentile),
                    )
                };

                let _ = tx.send(result);
                None
            }
            Self::SignaturesForAddress {
                deadline,
                commitment,
                address,
                mut before,
                until,
                limit,
                tx,
                x_subscription_id,
            } => {
                if deadline < Instant::now() {
                    let _ = tx.send(ReadResultSignaturesForAddress::Timeout);
                    return None;
                }

                let until = until.unwrap_or_default();
                let mut signatures = Vec::with_capacity(limit);

                // try to get from current processing confirmed block
                let highest_slot = if commitment.is_confirmed() {
                    if let Some((confirmed_in_process_slot, Some(block))) = confirmed_in_process
                        && let Some(sfa) = block.sfa.get(&address)
                    {
                        let skip_count = match before {
                            Some(sig) => {
                                if let Some(index) =
                                    sfa.signatures.iter().position(|sfa| sfa.signature == sig)
                                {
                                    before = None; // reset before because we found it
                                    index + 1
                                } else {
                                    sfa.signatures.len() // skip signatures if before not found
                                }
                            }
                            None => 0, // add all signatures if no before arg
                        };

                        let mut finished = false;
                        for item in sfa.signatures.iter().skip(skip_count) {
                            if item.signature == until {
                                finished = true;
                                break;
                            }

                            signatures.push(RpcConfirmedTransactionStatusWithSignature {
                                signature: item.signature.to_string(),
                                slot: *confirmed_in_process_slot,
                                err: item.err.clone().map(Into::into),
                                memo: item.memo.clone(),
                                block_time: block.block_time,
                                confirmation_status: Some(TransactionConfirmationStatus::Confirmed),
                                transaction_index: Some(item.transaction_index),
                            });

                            if signatures.len() == signatures.capacity() {
                                finished = true;
                                break;
                            }
                        }
                        if finished {
                            let _ = tx.send(ReadResultSignaturesForAddress::Signatures {
                                signatures,
                                finished: true,
                                before: None,
                            });
                            return None;
                        }
                        storage_processed.confirmed_slot - 1 // because we already processed this slot
                    } else {
                        storage_processed.confirmed_slot
                    }
                } else {
                    storage_processed.finalized_slot
                };

                if let Some(before) = before {
                    // read slot for before signature
                    let read_fut = match db_read.read_tx_index(before) {
                        Ok(fut) => fut,
                        Err(error) => {
                            let _ = tx.send(ReadResultSignaturesForAddress::ReadError(error));
                            return None;
                        }
                    };

                    Some(Box::pin(async move {
                        let ts = quanta::Instant::now();
                        let result = timeout_at(deadline.into(), read_fut).await;
                        gauge!(
                            READ_DISK_SECONDS_TOTAL,
                            "x_subscription_id" => Arc::clone(&x_subscription_id),
                            "type" => "index_tx",
                        )
                        .increment(duration_to_seconds(ts.elapsed()));

                        let result = match result {
                            Ok(Ok(Some(index))) if index.slot <= highest_slot => {
                                return Some(ReadRequest::SignaturesForAddress2 {
                                    deadline,
                                    address,
                                    slot: index.slot,
                                    before: Some(before),
                                    until,
                                    signatures,
                                    tx,
                                    x_subscription_id,
                                });
                            }
                            // found but not satisfy commitment, return empty vec
                            Ok(Ok(Some(_index))) => ReadResultSignaturesForAddress::Signatures {
                                signatures: vec![],
                                finished: true,
                                before: None,
                            },
                            // not found, maybe upstream storage have an index
                            Ok(Ok(None)) => ReadResultSignaturesForAddress::Signatures {
                                signatures: vec![],
                                finished: false,
                                before: Some(before),
                            },
                            Ok(Err(error)) => ReadResultSignaturesForAddress::ReadError(error),
                            Err(_error) => ReadResultSignaturesForAddress::Timeout,
                        };

                        let _ = tx.send(result);
                        None
                    }))
                } else {
                    Some(Box::pin(ready(Some(ReadRequest::SignaturesForAddress2 {
                        deadline,
                        address,
                        slot: highest_slot,
                        before: None,
                        until,
                        signatures,
                        tx,
                        x_subscription_id,
                    }))))
                }
            }
            Self::SignaturesForAddress2 {
                deadline,
                address,
                slot,
                before,
                until,
                signatures,
                tx,
                x_subscription_id,
            } => {
                if deadline < Instant::now() {
                    let _ = tx.send(ReadResultSignaturesForAddress::Timeout);
                    return None;
                }

                let read_fut =
                    match db_read.read_sfa_index(address, slot, before, until, signatures) {
                        Ok(fut) => fut,
                        Err(error) => {
                            let _ = tx.send(ReadResultSignaturesForAddress::ReadError(error));
                            return None;
                        }
                    };

                Some(Box::pin(async move {
                    let ts = quanta::Instant::now();
                    let result = timeout_at(deadline.into(), read_fut).await;
                    gauge!(
                        READ_DISK_SECONDS_TOTAL,
                        "x_subscription_id" => x_subscription_id,
                        "type" => "index_sfa",
                    )
                    .increment(duration_to_seconds(ts.elapsed()));

                    match result {
                        Ok(Ok((signatures, finished))) => {
                            Some(ReadRequest::SignaturesForAddress3 {
                                deadline,
                                signatures,
                                finished,
                                tx,
                            })
                        }
                        Ok(Err(error)) => {
                            let _ = tx.send(ReadResultSignaturesForAddress::ReadError(error));
                            None
                        }
                        Err(_error) => {
                            let _ = tx.send(ReadResultSignaturesForAddress::Timeout);
                            None
                        }
                    }
                }))
            }
            Self::SignaturesForAddress3 {
                deadline,
                signatures,
                mut finished,
                tx,
            } => {
                if deadline < Instant::now() {
                    let _ = tx.send(ReadResultSignaturesForAddress::Timeout);
                    return None;
                }

                let result = match signatures
                    .into_iter()
                    .filter_map(|mut sig| {
                        if sig.block_time.is_some() {
                            return Some(Ok(sig));
                        }

                        match blocks.get_block_location(sig.slot) {
                            StorageBlockLocationResult::SlotMismatch => {
                                Some(Err(ReadResultSignaturesForAddress::ReadError(
                                    anyhow::anyhow!(io::Error::other("item/slot mismatch",)),
                                )))
                            }
                            StorageBlockLocationResult::Found(location) => {
                                sig.block_time = location.block_time;
                                sig.confirmation_status =
                                    Some(if sig.slot <= storage_processed.finalized_slot {
                                        TransactionConfirmationStatus::Finalized
                                    } else {
                                        TransactionConfirmationStatus::Confirmed
                                    });
                                Some(Ok(sig))
                            }
                            _ => {
                                finished = false;
                                None
                            }
                        }
                    })
                    .collect::<Result<Vec<_>, _>>()
                    .map(|signatures| ReadResultSignaturesForAddress::Signatures {
                        signatures,
                        finished,
                        before: None,
                    }) {
                    Ok(value) => value,
                    Err(value) => value,
                };

                let _ = tx.send(result);
                None
            }
            Self::TransactionsForAddress {
                deadline,
                commitment,
                address,
                desc,
                cursor,
                slot_filter_lower,
                slot_filter_upper,
                block_time_filter_lower,
                block_time_filter_upper,
                limit,
                tx,
                x_subscription_id,
            } => {
                if deadline < Instant::now() {
                    let _ = tx.send(ReadResultTransactionsForAddress::Timeout);
                    return None;
                }

                let commitment_slot = if commitment.is_confirmed() {
                    storage_processed.confirmed_slot
                } else {
                    storage_processed.finalized_slot
                };

                // Refine slot bounds using the block_time_index when a blockTime
                // filter is present. The conversion is approximate (block_time is
                // not strictly monotonic), so the app-side filter remains the
                // accuracy gate; these bounds only reduce the DB scan range.
                let slot_filter_lower = match (slot_filter_lower, block_time_filter_lower) {
                    (a, None) => a,
                    (None, Some(bt)) => blocks.block_time_to_slot_lower(bt),
                    (Some(s), Some(bt)) => {
                        Some(s.max(blocks.block_time_to_slot_lower(bt).unwrap_or(0)))
                    }
                };
                let slot_filter_upper = match (slot_filter_upper, block_time_filter_upper) {
                    (a, None) => a,
                    (None, Some(bt)) => blocks.block_time_to_slot_upper(bt),
                    (Some(s), Some(bt)) => {
                        Some(s.min(blocks.block_time_to_slot_upper(bt).unwrap_or(s)))
                    }
                };

                let mut signatures = Vec::with_capacity(limit);
                let mut transaction_indices = Vec::with_capacity(limit);
                let cursor_transaction_index = cursor.map(|(_, txidx)| txidx);

                let (mut slot, stop_slot) = if desc {
                    let start = cursor.map_or_else(
                        || {
                            slot_filter_upper
                                .map_or(commitment_slot, |bound| bound.min(commitment_slot))
                        },
                        |(slot, _)| slot,
                    );
                    (start, slot_filter_lower)
                } else {
                    let first_available = blocks.get_back_slot().unwrap_or(0);
                    let start = cursor.map_or(
                        slot_filter_lower.unwrap_or(0).max(first_available),
                        |(slot, _)| slot,
                    );
                    let stop = slot_filter_upper
                        .map_or(commitment_slot, |bound| bound.min(commitment_slot));
                    (start, Some(stop))
                };

                // Fast path for the very first (descending) page: pull matching signatures
                // out of the confirmed-in-process block before it lands in the sfa_index.
                // Note: if a `cursor` resumes pagination right at this slot the in-process
                // entries are skipped (sfa_index will contain them once the block is flushed).
                let mut token_owner_flags = Vec::with_capacity(limit);
                if desc
                    && cursor.is_none()
                    && commitment.is_confirmed()
                    && let Some((confirmed_in_process_slot, Some(block))) = confirmed_in_process
                    && *confirmed_in_process_slot <= slot
                    && let Some(sfa) = block.sfa.get(&address)
                {
                    let mut finished = false;
                    for item in sfa.signatures.iter() {
                        signatures.push(RpcConfirmedTransactionStatusWithSignature {
                            signature: item.signature.to_string(),
                            slot: *confirmed_in_process_slot,
                            err: item.err.clone().map(Into::into),
                            memo: item.memo.clone(),
                            block_time: block.block_time,
                            confirmation_status: Some(TransactionConfirmationStatus::Confirmed),
                            transaction_index: Some(item.transaction_index),
                        });
                        transaction_indices.push(item.transaction_index);
                        token_owner_flags.push(
                            (item.is_token_owner as u8) | ((item.token_balance_changed as u8) << 1),
                        );

                        if signatures.len() == signatures.capacity() {
                            finished = true;
                            break;
                        }
                    }
                    if finished {
                        let _ = tx.send(ReadResultTransactionsForAddress::Transactions {
                            signatures,
                            transaction_indices,
                            token_owner_flags,
                            finished: false,
                        });
                        return None;
                    }

                    slot = confirmed_in_process_slot.saturating_sub(1);
                }

                Some(Box::pin(ready(Some(
                    ReadRequest::TransactionsForAddress2 {
                        deadline,
                        address,
                        desc,
                        slot,
                        cursor_transaction_index,
                        stop_slot,
                        signatures,
                        transaction_indices,
                        token_owner_flags,
                        tx,
                        x_subscription_id,
                    },
                ))))
            }
            Self::TransactionsForAddress2 {
                deadline,
                address,
                desc,
                slot,
                cursor_transaction_index,
                stop_slot,
                signatures,
                transaction_indices,
                token_owner_flags,
                tx,
                x_subscription_id,
            } => {
                if deadline < Instant::now() {
                    let _ = tx.send(ReadResultTransactionsForAddress::Timeout);
                    return None;
                }

                let read_fut = match db_read.read_transactions_for_address(
                    address,
                    slot,
                    desc,
                    cursor_transaction_index,
                    stop_slot,
                    signatures,
                    transaction_indices,
                    token_owner_flags,
                ) {
                    Ok(fut) => fut,
                    Err(error) => {
                        let _ = tx.send(ReadResultTransactionsForAddress::ReadError(error));
                        return None;
                    }
                };

                Some(Box::pin(async move {
                    let ts = quanta::Instant::now();
                    let result = timeout_at(deadline.into(), read_fut).await;
                    gauge!(
                        READ_DISK_SECONDS_TOTAL,
                        "x_subscription_id" => x_subscription_id,
                        "type" => "index_tfa",
                    )
                    .increment(duration_to_seconds(ts.elapsed()));

                    match result {
                        Ok(Ok((signatures, transaction_indices, token_owner_flags, finished))) => {
                            Some(ReadRequest::TransactionsForAddress3 {
                                deadline,
                                signatures,
                                transaction_indices,
                                token_owner_flags,
                                finished,
                                tx,
                            })
                        }
                        Ok(Err(error)) => {
                            let _ = tx.send(ReadResultTransactionsForAddress::ReadError(error));
                            None
                        }
                        Err(_error) => {
                            let _ = tx.send(ReadResultTransactionsForAddress::Timeout);
                            None
                        }
                    }
                }))
            }
            Self::TransactionsForAddress3 {
                deadline,
                signatures,
                transaction_indices,
                token_owner_flags,
                mut finished,
                tx,
            } => {
                if deadline < Instant::now() {
                    let _ = tx.send(ReadResultTransactionsForAddress::Timeout);
                    return None;
                }

                let result = match signatures
                    .into_iter()
                    .zip(transaction_indices)
                    .zip(token_owner_flags)
                    .filter_map(|((mut sig, txidx), flags)| {
                        if sig.block_time.is_some() {
                            return Some(Ok((sig, txidx, flags)));
                        }

                        match blocks.get_block_location(sig.slot) {
                            StorageBlockLocationResult::SlotMismatch => {
                                Some(Err(ReadResultTransactionsForAddress::ReadError(
                                    anyhow::anyhow!(io::Error::other("item/slot mismatch",)),
                                )))
                            }
                            StorageBlockLocationResult::Found(location) => {
                                sig.block_time = location.block_time;
                                sig.confirmation_status =
                                    Some(if sig.slot <= storage_processed.finalized_slot {
                                        TransactionConfirmationStatus::Finalized
                                    } else {
                                        TransactionConfirmationStatus::Confirmed
                                    });
                                Some(Ok((sig, txidx, flags)))
                            }
                            _ => {
                                finished = false;
                                None
                            }
                        }
                    })
                    .collect::<Result<Vec<_>, _>>()
                    .map(|triples| {
                        let mut signatures = Vec::with_capacity(triples.len());
                        let mut transaction_indices = Vec::with_capacity(triples.len());
                        let mut token_owner_flags = Vec::with_capacity(triples.len());
                        for (sig, txidx, flags) in triples {
                            signatures.push(sig);
                            transaction_indices.push(txidx);
                            token_owner_flags.push(flags);
                        }
                        ReadResultTransactionsForAddress::Transactions {
                            signatures,
                            transaction_indices,
                            token_owner_flags,
                            finished,
                        }
                    }) {
                    Ok(value) => value,
                    Err(value) => value,
                };

                let _ = tx.send(result);
                None
            }
            Self::SignatureStatuses {
                deadline,
                signatures,
                search_transaction_history,
                tx,
                x_subscription_id,
            } => {
                if deadline < Instant::now() {
                    let _ = tx.send(ReadResultSignatureStatuses::Timeout);
                    return None;
                }

                let mut signatures_found =
                    HashMap::with_capacity_and_hasher(signatures.len(), Default::default());
                let mut signatures_history = Vec::with_capacity(if search_transaction_history {
                    signatures.len()
                } else {
                    0
                });
                for signature in signatures.iter().copied() {
                    if let Some(status) = storage_processed.get_signature_status(&signature) {
                        signatures_found.insert(signature, status.clone());
                        continue;
                    }

                    if search_transaction_history {
                        signatures_history.push(signature);
                    }
                }

                fn create_result(
                    signatures: &[Signature],
                    mut found: HashMap<Signature, TransactionStatus>,
                ) -> ReadResultSignatureStatuses {
                    ReadResultSignatureStatuses::Signatures(
                        signatures
                            .iter()
                            .map(|signature| found.remove(signature))
                            .collect(),
                    )
                }

                if signatures_history.is_empty() {
                    let _ = tx.send(create_result(&signatures, signatures_found));
                    return None;
                }

                let read_fut = match db_read.read_signature_statuses_index(signatures_history) {
                    Ok(fut) => fut,
                    Err(error) => {
                        let _ = tx.send(ReadResultSignatureStatuses::ReadError(error));
                        return None;
                    }
                };

                let finalized_slot = storage_processed.finalized_slot;
                Some(Box::pin(async move {
                    let ts = quanta::Instant::now();
                    let result = timeout_at(deadline.into(), read_fut).await;
                    gauge!(
                        READ_DISK_SECONDS_TOTAL,
                        "x_subscription_id" => x_subscription_id,
                        "type" => "index_signature_statuses",
                    )
                    .increment(duration_to_seconds(ts.elapsed()));

                    let result = match result {
                        Ok(Ok(signatures_history)) => {
                            for (signature, value) in signatures_history {
                                if value.slot <= finalized_slot {
                                    signatures_found.insert(
                                        signature,
                                        TransactionStatus {
                                            slot: value.slot,
                                            confirmations: None,
                                            status: match value.err.clone() {
                                                Some(error) => Err(error.into_owned()),
                                                None => Ok(()),
                                            },
                                            err: value.err.map(|x| x.into_owned()),
                                            confirmation_status: Some(
                                                TransactionConfirmationStatus::Finalized,
                                            ),
                                        },
                                    );
                                }
                            }
                            create_result(&signatures, signatures_found)
                        }
                        Ok(Err(error)) => ReadResultSignatureStatuses::ReadError(error),
                        Err(_error) => ReadResultSignatureStatuses::Timeout,
                    };

                    let _ = tx.send(result);
                    None
                }))
            }
            Self::Transaction {
                deadline,
                signature,
                tx,
                x_subscription_id,
            } => {
                if deadline < Instant::now() {
                    let _ = tx.send(ReadResultTransaction::Timeout);
                    return None;
                }

                if let Some((confirmed_in_process_slot, Some(block))) = confirmed_in_process
                    && let Some(transaction) = block.transactions.get(&signature)
                {
                    let _ = tx.send(ReadResultTransaction::Transaction {
                        slot: *confirmed_in_process_slot,
                        block_time: block.block_time,
                        bytes: transaction.protobuf.clone(),
                        index: transaction.index,
                    });
                    return None;
                }

                let read_fut = match db_read.read_tx_index(signature) {
                    Ok(fut) => fut,
                    Err(error) => {
                        let _ = tx.send(ReadResultTransaction::ReadError(error));
                        return None;
                    }
                };

                Some(Box::pin(async move {
                    let ts = quanta::Instant::now();
                    let result = timeout_at(deadline.into(), read_fut).await;
                    gauge!(
                        READ_DISK_SECONDS_TOTAL,
                        "x_subscription_id" => Arc::clone(&x_subscription_id),
                        "type" => "index_tx",
                    )
                    .increment(duration_to_seconds(ts.elapsed()));

                    let result = match result {
                        Ok(Ok(Some(index))) => {
                            return Some(ReadRequest::Transaction2 {
                                deadline,
                                index,
                                tx,
                                x_subscription_id,
                            });
                        }
                        Ok(Ok(None)) => ReadResultTransaction::NotFound,
                        Ok(Err(error)) => ReadResultTransaction::ReadError(error),
                        Err(_error) => ReadResultTransaction::Timeout,
                    };

                    let _ = tx.send(result);
                    None
                }))
            }
            Self::Transaction2 {
                deadline,
                index,
                tx,
                x_subscription_id,
            } => {
                if deadline < Instant::now() {
                    let _ = tx.send(ReadResultTransaction::Timeout);
                    return None;
                }

                let location = match blocks.get_block_location(index.slot) {
                    StorageBlockLocationResult::SlotMismatch => {
                        error!(slot = index.slot, "item/slot mismatch");
                        let _ = tx.send(ReadResultTransaction::ReadError(anyhow::anyhow!(
                            io::Error::other("item/slot mismatch",)
                        )));
                        return None;
                    }
                    StorageBlockLocationResult::Found(location) => location,
                    StorageBlockLocationResult::Removed
                    | StorageBlockLocationResult::Dead
                    | StorageBlockLocationResult::NotAvailable => {
                        let _ = tx.send(ReadResultTransaction::NotFound);
                        return None;
                    }
                };

                let read_fut = storage_files.read(
                    location.storage_id,
                    location.offset + index.offset,
                    index.size,
                );

                let max_files_requests = Arc::clone(max_files_requests);
                Some(Box::pin(async move {
                    let lock = max_files_requests.acquire().await;
                    let ts = quanta::Instant::now();
                    let result = timeout_at(deadline.into(), read_fut).await;
                    gauge!(
                        READ_DISK_SECONDS_TOTAL,
                        "x_subscription_id" => x_subscription_id,
                        "type" => "file",
                    )
                    .increment(duration_to_seconds(ts.elapsed()));
                    drop(lock);

                    let result = match result {
                        Ok(Ok(bytes)) => ReadResultTransaction::Transaction {
                            slot: index.slot,
                            block_time: location.block_time,
                            bytes,
                            index: index.index,
                        },
                        Ok(Err(error)) => {
                            ReadResultTransaction::ReadError(anyhow::Error::new(error))
                        }
                        Err(_error) => ReadResultTransaction::Timeout,
                    };
                    let _ = tx.send(result);
                    None
                }))
            }
            Self::SignaturePosition {
                deadline,
                address,
                signature,
                tx,
                x_subscription_id,
            } => {
                if deadline < Instant::now() {
                    let _ = tx.send(ReadResultSignaturePosition::Timeout);
                    return None;
                }

                let read_fut = match db_read.read_tx_index(signature) {
                    Ok(fut) => fut,
                    Err(error) => {
                        let _ = tx.send(ReadResultSignaturePosition::ReadError(error));
                        return None;
                    }
                };

                Some(Box::pin(async move {
                    let ts = quanta::Instant::now();
                    let result = timeout_at(deadline.into(), read_fut).await;
                    gauge!(
                        READ_DISK_SECONDS_TOTAL,
                        "x_subscription_id" => Arc::clone(&x_subscription_id),
                        "type" => "index_tx",
                    )
                    .increment(duration_to_seconds(ts.elapsed()));

                    let result = match result {
                        Ok(Ok(Some(index))) => {
                            return Some(ReadRequest::SignaturePosition2 {
                                deadline,
                                address,
                                slot: index.slot,
                                signature,
                                tx,
                                x_subscription_id,
                            });
                        }
                        Ok(Ok(None)) => ReadResultSignaturePosition::Position(None),
                        Ok(Err(error)) => ReadResultSignaturePosition::ReadError(error),
                        Err(_error) => ReadResultSignaturePosition::Timeout,
                    };

                    let _ = tx.send(result);
                    None
                }))
            }
            Self::SignaturePosition2 {
                deadline,
                address,
                slot,
                signature,
                tx,
                x_subscription_id,
            } => {
                if deadline < Instant::now() {
                    let _ = tx.send(ReadResultSignaturePosition::Timeout);
                    return None;
                }

                let read_fut = match db_read.read_sfa_position(address, slot, signature) {
                    Ok(fut) => fut,
                    Err(error) => {
                        let _ = tx.send(ReadResultSignaturePosition::ReadError(error));
                        return None;
                    }
                };

                Some(Box::pin(async move {
                    let ts = quanta::Instant::now();
                    let result = timeout_at(deadline.into(), read_fut).await;
                    gauge!(
                        READ_DISK_SECONDS_TOTAL,
                        "x_subscription_id" => x_subscription_id,
                        "type" => "index_sfa",
                    )
                    .increment(duration_to_seconds(ts.elapsed()));

                    let result = match result {
                        Ok(Ok(position)) => ReadResultSignaturePosition::Position(
                            position.map(|txidx| (slot, txidx)),
                        ),
                        Ok(Err(error)) => ReadResultSignaturePosition::ReadError(error),
                        Err(_error) => ReadResultSignaturePosition::Timeout,
                    };
                    let _ = tx.send(result);
                    None
                }))
            }
            Self::BlockhashValid {
                deadline,
                blockhash,
                commitment,
                tx,
            } => {
                if deadline < Instant::now() {
                    let _ = tx.send(ReadResultBlockhashValid::Timeout);
                    return None;
                }

                let commitment_slot = match commitment.commitment {
                    CommitmentLevel::Processed => storage_processed.processed_slot,
                    CommitmentLevel::Confirmed => storage_processed.confirmed_slot,
                    CommitmentLevel::Finalized => storage_processed.finalized_slot,
                };

                let commitment_height = match commitment.commitment {
                    CommitmentLevel::Processed => storage_processed.processed_height,
                    CommitmentLevel::Confirmed => storage_processed.confirmed_height,
                    CommitmentLevel::Finalized => storage_processed.finalized_height,
                };

                let Some(block_height) =
                    storage_processed.get_block_height_by_blockhash(&blockhash)
                else {
                    let _ = tx.send(ReadResultBlockhashValid::ReadError(anyhow::anyhow!(
                        "failed to get block height"
                    )));
                    return None;
                };

                let _ = tx.send(ReadResultBlockhashValid::Blockhash {
                    slot: commitment_slot,
                    is_valid: block_height + (MAX_PROCESSING_AGE as u64) > commitment_height,
                });
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block() -> ReadRequest {
        ReadRequest::Block {
            deadline: Instant::now(),
            slot: 1,
            tx: oneshot::channel().0,
            x_subscription_id: "".into(),
        }
    }

    fn transaction() -> ReadRequest {
        ReadRequest::Transaction {
            deadline: Instant::now(),
            signature: Signature::default(),
            tx: oneshot::channel().0,
            x_subscription_id: "".into(),
        }
    }

    #[test]
    fn full_heavy_lane_does_not_block_fast_lane() {
        let (tx, mut fast_rx, mut heavy_rx) = ReadRequestsSender::channel(1);

        // heavy queue is full: neither getBlock nor a fan-out transaction read fits
        assert!(tx.send(block()).now_or_never().unwrap().is_ok());
        assert!(tx.send(block()).now_or_never().is_none());
        assert!(
            tx.send_to(ReadLane::Heavy, transaction())
                .now_or_never()
                .is_none()
        );

        // single transaction lookup still goes through
        assert!(tx.send(transaction()).now_or_never().unwrap().is_ok());
        assert!(matches!(
            fast_rx.try_recv().unwrap().request,
            ReadRequest::Transaction { .. }
        ));

        // fan-out transaction read is delivered to the heavy lane
        assert!(heavy_rx.try_recv().is_ok());
        assert!(
            tx.send_to(ReadLane::Heavy, transaction())
                .now_or_never()
                .unwrap()
                .is_ok()
        );
        assert!(fast_rx.try_recv().is_err());
        assert!(matches!(
            heavy_rx.try_recv().unwrap().request,
            ReadRequest::Transaction { .. }
        ));
    }
}
