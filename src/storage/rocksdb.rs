use {
    crate::{
        config::ConfigStorageRocksdb,
        source::{block::BlockWithBinary, sfa::SignatureStatus},
        storage::{
            blocks::{StoredBlock, StoredBlocksWrite},
            files::{StorageFilesWrite, StorageId},
            read::ReadLane,
            sync::ReadWriteSyncMessage,
        },
        util::{HashMap, VecSide},
    },
    anyhow::Context,
    bitflags::bitflags,
    bitvec::vec::BitVec,
    foldhash::quality::SeedableRandomState,
    futures::future::BoxFuture,
    prost::{
        bytes::{Buf, BufMut},
        encoding::{decode_varint, encode_varint},
    },
    quanta::Instant,
    richat_shared::mutex_lock,
    rocksdb::{
        ColumnFamily, ColumnFamilyDescriptor, DB, DBCompressionType, Direction, IteratorMode,
        Options, WriteBatch,
    },
    solana_clock::{Epoch, Slot, UnixTimestamp},
    solana_epoch_rewards_hasher::EpochRewardsHasher,
    solana_hash::{HASH_BYTES, Hash},
    solana_pubkey::Pubkey,
    solana_rpc_client_api::response::{
        RpcConfirmedTransactionStatusWithSignature, RpcInflationReward,
    },
    solana_signature::Signature,
    solana_transaction::TransactionError,
    std::{
        borrow::Cow,
        hash::BuildHasher,
        sync::{Arc, Mutex, mpsc},
        thread::{Builder, JoinHandle},
    },
    tokio::sync::{broadcast, oneshot},
    tracing::{debug, error, info},
};

thread_local! {
    static HASHER: SeedableRandomState = SeedableRandomState::fixed();
}

fn make_hashed_key(bytes: &[u8]) -> [u8; 8] {
    HASHER.with(|hasher| hasher.hash_one(bytes)).to_be_bytes()
}

trait ColumnName {
    const NAME: &'static str;
}

#[derive(Debug)]
pub struct SlotBasicIndex;

impl ColumnName for SlotBasicIndex {
    const NAME: &'static str = "slot_basic_index";
}

impl SlotBasicIndex {
    pub const fn key(slot: Slot) -> [u8; 8] {
        slot.to_be_bytes()
    }

    pub fn decode(slice: &[u8]) -> anyhow::Result<Slot> {
        slice
            .try_into()
            .map(Slot::from_be_bytes)
            .context("invalid slice size")
    }
}

#[derive(Debug, Default, Clone)]
pub struct SlotBasicIndexValue {
    pub dead: bool,
    pub block_time: Option<UnixTimestamp>,
    pub block_height: Option<Slot>,
    pub storage_id: StorageId,
    pub offset: u64,
    pub size: u64,
}

impl SlotBasicIndexValue {
    fn encode(&self, buf: &mut Vec<u8>) {
        if self.dead {
            encode_varint(SlotBasicIndexValueFlags::DEAD.bits() as u64, buf);
            return;
        }

        let mut flags = SlotBasicIndexValueFlags::empty();
        if self.dead {
            flags |= SlotBasicIndexValueFlags::DEAD;
        }
        if self.block_time.is_some() {
            flags |= SlotBasicIndexValueFlags::BLOCK_TIME;
        }
        if self.block_height.is_some() {
            flags |= SlotBasicIndexValueFlags::BLOCK_HEIGHT;
        }

        encode_varint(flags.bits() as u64, buf);
        if let Some(block_time) = self.block_time {
            encode_varint(block_time as u64, buf);
        }
        if let Some(block_height) = self.block_height {
            encode_varint(block_height, buf);
        }
        encode_varint(self.storage_id as u64, buf);
        encode_varint(self.offset, buf);
        encode_varint(self.size, buf);
    }

    fn decode(mut slice: &[u8]) -> anyhow::Result<Self> {
        let flags = SlotBasicIndexValueFlags::from_bits(
            slice.try_get_u8().context("failed to read flags")?,
        )
        .context("invalid flags")?;

        if flags.contains(SlotBasicIndexValueFlags::DEAD) {
            return Ok(Self {
                dead: true,
                ..Default::default()
            });
        }

        Ok(Self {
            dead: false,
            block_time: flags
                .contains(SlotBasicIndexValueFlags::BLOCK_TIME)
                .then(|| decode_varint(&mut slice).map(|bt| bt as i64))
                .transpose()
                .context("failed to read block time")?,
            block_height: flags
                .contains(SlotBasicIndexValueFlags::BLOCK_HEIGHT)
                .then(|| decode_varint(&mut slice))
                .transpose()
                .context("failed to read block_height")?,
            storage_id: decode_varint(&mut slice)
                .context("failed to read storage id")?
                .try_into()
                .context("failed to convert storage id")?,
            offset: decode_varint(&mut slice).context("failed to read offset")?,
            size: decode_varint(&mut slice).context("failed to read size")?,
        })
    }
}

bitflags! {
    struct SlotBasicIndexValueFlags: u8 {
        const DEAD =         0b00000001;
        const BLOCK_TIME =   0b00000010;
        const BLOCK_HEIGHT = 0b00000100;
    }
}

#[derive(Debug)]
pub struct SlotExtraIndex;

impl ColumnName for SlotExtraIndex {
    const NAME: &'static str = "slot_extra_index";
}

impl SlotExtraIndex {
    pub const fn key(slot: Slot) -> [u8; 8] {
        slot.to_be_bytes()
    }

    pub fn decode(slice: &[u8]) -> anyhow::Result<Slot> {
        slice
            .try_into()
            .map(Slot::from_be_bytes)
            .context("invalid slice size")
    }
}

#[derive(Debug, Default, Clone)]
pub struct SlotExtraIndexValue {
    pub transactions: Vec<[u8; 8]>,
    pub sfa: Vec<[u8; 8]>,
}

impl SlotExtraIndexValue {
    fn encode(&self, buf: &mut Vec<u8>) {
        encode_varint(self.transactions.len() as u64, buf);
        for hash in self.transactions.iter() {
            buf.extend_from_slice(hash);
        }
        encode_varint(self.sfa.len() as u64, buf);
        for hash in self.sfa.iter() {
            buf.extend_from_slice(hash);
        }
    }

    fn decode(mut slice: &[u8]) -> anyhow::Result<Self> {
        let mut transactions = Vec::with_capacity(
            decode_varint(&mut slice)
                .context("failed to read transactions size")?
                .try_into()
                .context("failed to convert transactions size")?,
        );
        for i in 0..transactions.capacity() {
            let hash = slice[i * 8..(i + 1) * 8].try_into().expect("valid slice");
            transactions.push(hash);
        }
        slice.advance(transactions.len() * 8);

        let mut sfa = Vec::with_capacity(
            decode_varint(&mut slice)
                .context("failed to read sfa size")?
                .try_into()
                .context("failed to convert sfa size")?,
        );
        for i in 0..sfa.capacity() {
            let hash = slice[i * 8..(i + 1) * 8].try_into().expect("valid slice");
            sfa.push(hash);
        }
        slice.advance(sfa.len() * 8);
        anyhow::ensure!(slice.is_empty(), "invalid slice len, left: {}", slice.len());

        Ok(Self { transactions, sfa })
    }
}

#[derive(Debug)]
pub struct TransactionIndex;

impl ColumnName for TransactionIndex {
    const NAME: &'static str = "tx_index";
}

impl TransactionIndex {
    pub fn encode(signature: &Signature) -> [u8; 8] {
        make_hashed_key(signature.as_ref())
    }
}

#[derive(Debug, Clone)]
pub struct TransactionIndexValue<'a> {
    pub slot: Slot,
    pub offset: u64,
    pub size: u64,
    pub err: Option<Cow<'a, TransactionError>>,
    /// Transaction index within its block. `0` for records written before this field
    /// existed (no way to recover it after the fact).
    pub index: u32,
}

impl TransactionIndexValue<'_> {
    fn encode(&self, buf: &mut Vec<u8>) {
        encode_varint(self.slot, buf);
        encode_varint(self.offset, buf);
        encode_varint(self.size, buf);
        if let Some(err) = &self.err {
            let data = bincode::serialize(err).expect("bincode never fail");
            encode_varint(data.len() as u64, buf);
            buf.extend_from_slice(&data);
        }
        encode_varint(self.index as u64, buf);
    }

    fn decode(mut slice: &[u8], decode_error: bool) -> anyhow::Result<Self> {
        let slot = decode_varint(&mut slice).context("failed to decode slot")?;
        let offset = decode_varint(&mut slice).context("failed to decode offset")?;
        let size = decode_varint(&mut slice).context("failed to decode size")?;

        // records written before `err`/`index` existed have no trailing bytes here
        let (err, index) = if slice.is_empty() {
            (None, 0)
        } else {
            let a = decode_varint(&mut slice).context("failed to decode err size")?;
            // `index` is always the terminal field with nothing after it, and a real
            // serialized err is never 0 bytes, so if `a` can't be a valid err length
            // (too large, or exactly 0) it must be the bare `index` varint instead.
            if a == 0 || (slice.remaining() as u64) < a {
                (None, a as u32)
            } else {
                let err_size = a as usize;
                let err = decode_error
                    .then(|| bincode::deserialize(&slice[0..err_size]))
                    .transpose()
                    .context("failed to decode err")?
                    .map(Cow::Owned);
                slice.advance(err_size);
                let index = if slice.is_empty() {
                    0
                } else {
                    decode_varint(&mut slice).context("failed to decode index")? as u32
                };
                (err, index)
            }
        };

        Ok(Self {
            slot,
            offset,
            size,
            err,
            index,
        })
    }
}

#[derive(Debug)]
pub struct SfaIndex;

impl ColumnName for SfaIndex {
    const NAME: &'static str = "sfa_index";
}

impl SfaIndex {
    pub fn address_hash(address: &Pubkey) -> [u8; 8] {
        make_hashed_key(address.as_ref())
    }

    pub fn concat(address_hash: [u8; 8], slot: Slot) -> [u8; 16] {
        let mut key = [0; 16];
        key[0..8].copy_from_slice(&address_hash);
        key[8..].copy_from_slice(&slot.to_be_bytes());
        key
    }

    pub fn encode(address: &Pubkey, slot: Slot) -> [u8; 16] {
        Self::concat(Self::address_hash(address), slot)
    }

    pub fn decode(slice: &[u8]) -> anyhow::Result<([u8; 8], Slot)> {
        anyhow::ensure!(slice.len() == 16, "invalid key length: {}", slice.len());
        Ok((
            slice[0..8].try_into().expect("valid len"),
            Slot::from_be_bytes(slice[8..].try_into().expect("valid len")),
        ))
    }
}

#[derive(Debug)]
pub struct SfaIndexValue;

impl SfaIndexValue {
    fn encode(signatures: &[SignatureStatus], buf: &mut Vec<u8>) {
        for sig in signatures {
            let mut fields = SfaIndexValueFlags::empty();
            if sig.err.is_some() {
                fields |= SfaIndexValueFlags::ERR;
            }
            if sig.memo.is_some() {
                fields |= SfaIndexValueFlags::MEMO;
            }
            fields |= SfaIndexValueFlags::TRANSACTION_INDEX;
            if sig.is_token_owner {
                fields |= SfaIndexValueFlags::TOKEN_OWNER;
            }
            if sig.token_balance_changed {
                fields |= SfaIndexValueFlags::TOKEN_BALANCE_CHANGED;
            }
            buf.push(fields.bits());

            buf.extend_from_slice(sig.signature.as_ref());
            buf.extend_from_slice(&sig.transaction_index.to_be_bytes());
            if let Some(err) = &sig.err {
                let data = bincode::serialize(err).expect("bincode never fail");
                encode_varint(data.len() as u64, buf);
                buf.extend_from_slice(&data);
            }
            if let Some(memo) = &sig.memo {
                encode_varint(memo.len() as u64, buf);
                buf.extend_from_slice(memo.as_ref());
            }
        }
    }

    fn decode(slice: &mut &[u8]) -> anyhow::Result<Option<SignatureStatus>> {
        Ok(if slice.is_empty() {
            None
        } else {
            let flags =
                SfaIndexValueFlags::from_bits(slice.try_get_u8().context("failed to read flags")?)
                    .context("invalid flags")?;

            let mut signature = [0u8; 64];
            slice
                .try_copy_to_slice(&mut signature)
                .context("failed to read signature")?;

            let transaction_index = if flags.contains(SfaIndexValueFlags::TRANSACTION_INDEX) {
                let mut bytes = [0u8; 4];
                slice
                    .try_copy_to_slice(&mut bytes)
                    .context("failed to read transaction_index")?;
                u32::from_be_bytes(bytes)
            } else {
                0
            };

            let err = if flags.contains(SfaIndexValueFlags::ERR) {
                let size = decode_varint(slice).context("failed to decode err size")? as usize;
                anyhow::ensure!(slice.remaining() >= size, "not enough bytes for err");
                let err = bincode::deserialize(&slice[0..size]).context("failed to decode err")?;
                slice.advance(size);
                Some(err)
            } else {
                None
            };

            let memo = if flags.contains(SfaIndexValueFlags::MEMO) {
                let size = decode_varint(slice).context("failed to decode memo size")? as usize;
                anyhow::ensure!(slice.remaining() >= size, "not enough bytes for memo");
                let memo =
                    String::from_utf8(slice[0..size].to_vec()).context("expect utf8 memo")?;
                slice.advance(size);
                Some(memo)
            } else {
                None
            };

            Some(SignatureStatus {
                signature: signature.into(),
                transaction_index,
                err,
                memo,
                is_token_owner: flags.contains(SfaIndexValueFlags::TOKEN_OWNER),
                token_balance_changed: flags.contains(SfaIndexValueFlags::TOKEN_BALANCE_CHANGED),
            })
        })
    }
}

bitflags! {
    #[derive(Debug)]
    struct SfaIndexValueFlags: u8 {
        const ERR =                 0b00000001;
        const MEMO =                0b00000010;
        const TRANSACTION_INDEX =   0b00000100;
        const TOKEN_OWNER =         0b00001000;
        const TOKEN_BALANCE_CHANGED = 0b00010000;
    }
}

#[derive(Debug)]
pub struct InflationRewardIndex;

impl ColumnName for InflationRewardIndex {
    const NAME: &'static str = "ir_index";
}

impl InflationRewardIndex {
    const fn encode_base(epoch: Epoch) -> [u8; 8] {
        epoch.to_be_bytes()
    }

    fn encode_reward(epoch: Epoch, pubkey: Pubkey) -> [u8; 40] {
        let mut key = [0u8; 40];
        key[0..8].copy_from_slice(&epoch.to_be_bytes());
        key[8..].copy_from_slice(pubkey.as_ref());
        key
    }
}

#[derive(Debug)]
pub struct InflationRewardBaseValue {
    pub slot: Slot,
    pub block_height: Option<Slot>,
    pub previous_blockhash: Hash,
    pub num_reward_partitions: Option<u64>,
    partitions: BitVec<u8>,
}

impl InflationRewardBaseValue {
    pub fn new(
        slot: Slot,
        block_height: Option<Slot>,
        previous_blockhash: Hash,
        num_reward_partitions: Option<u64>,
    ) -> Self {
        Self {
            slot,
            block_height,
            previous_blockhash,
            num_reward_partitions,
            partitions: BitVec::repeat(false, num_reward_partitions.unwrap_or(0) as usize),
        }
    }

    fn encode(self, buf: &mut Vec<u8>) {
        let mut flags = 0u8;
        if self.block_height.is_some() {
            flags |= 0b01;
        }
        if self.num_reward_partitions.is_some() {
            flags |= 0b10;
        }
        buf.put_u8(flags);

        encode_varint(self.slot, buf);
        if let Some(block_height) = self.block_height {
            encode_varint(block_height, buf);
        }
        buf.extend_from_slice(self.previous_blockhash.as_ref());
        if let Some(num_reward_partitions) = self.num_reward_partitions {
            encode_varint(num_reward_partitions, buf);
        }
        let vec = self.partitions.into_vec();
        encode_varint(vec.len() as u64, buf);
        buf.extend_from_slice(vec.as_ref());
    }

    fn decode(mut slice: &[u8]) -> anyhow::Result<Self> {
        anyhow::ensure!(slice.remaining() >= 1, "not enough bytes for flags");
        let flags = slice[0];
        slice.advance(1);

        let slot = decode_varint(&mut slice).context("failed to decode slot")?;
        let block_height = if (flags & 0b01) > 0 {
            Some(decode_varint(&mut slice).context("failed to decode block height")?)
        } else {
            None
        };
        anyhow::ensure!(
            slice.remaining() >= HASH_BYTES,
            "not enough bytes for previous blockhash"
        );
        let previous_blockhash = Hash::new_from_array(slice[0..HASH_BYTES].try_into().unwrap());
        slice.advance(HASH_BYTES);
        let num_reward_partitions = if (flags & 0b10) > 0 {
            Some(decode_varint(&mut slice).context("failed to decode num reward partitions")?)
        } else {
            None
        };
        let len = decode_varint(&mut slice).context("failed to decode partitions len")? as usize;
        anyhow::ensure!(slice.remaining() >= len, "not enough bytes for partitions");
        let vec = slice[0..len].to_vec();

        Ok(Self {
            slot,
            block_height,
            previous_blockhash,
            num_reward_partitions,
            partitions: BitVec::from_vec(vec),
        })
    }
}

#[derive(Debug)]
pub struct InflationRewardAddressValue {
    reward: RpcInflationReward,
}

impl InflationRewardAddressValue {
    // Records with `block_reward_amount` (agave 4.5, feature block_revenue_sharing) start
    // their tail with this marker. Legacy tails start with `commission`, a percentage
    // (<= 100), so the marker never collides with a legacy record.
    const EXTENDED: u8 = u8::MAX;
    const FLAG_COMMISSION: u8 = 0b01;
    const FLAG_COMMISSION_BPS: u8 = 0b10;

    fn encode(&self, buf: &mut Vec<u8>) {
        encode_varint(self.reward.epoch, buf);
        encode_varint(self.reward.effective_slot, buf);
        encode_varint(self.reward.amount, buf);
        encode_varint(self.reward.post_balance, buf);
        if let Some(block_reward_amount) = self.reward.block_reward_amount {
            let mut flags = 0;
            if self.reward.commission.is_some() {
                flags |= Self::FLAG_COMMISSION;
            }
            if self.reward.commission_bps.is_some() {
                flags |= Self::FLAG_COMMISSION_BPS;
            }
            buf.put_u8(Self::EXTENDED);
            buf.put_u8(flags);
            if let Some(commission) = self.reward.commission {
                buf.put_u8(commission);
            }
            if let Some(commission_bps) = self.reward.commission_bps {
                buf.put_u16_le(commission_bps);
            }
            encode_varint(block_reward_amount, buf);
        } else if let Some(commission) = self.reward.commission {
            // commission_bps is only ever set alongside commission (SIMD-0291), so it's
            // appended right after it; old records (pre commission_bps) end up exactly 0
            // or 1 trailing bytes, which decode() below still reads correctly.
            buf.put_u8(commission);
            if let Some(commission_bps) = self.reward.commission_bps {
                buf.put_u16_le(commission_bps);
            }
        }
    }

    fn decode(mut slice: &[u8]) -> anyhow::Result<Self> {
        let epoch = decode_varint(&mut slice).context("failed to decode epoch")?;
        let effective_slot =
            decode_varint(&mut slice).context("failed to decode effective_slot")?;
        let amount = decode_varint(&mut slice).context("failed to decode amount")?;
        let post_balance = decode_varint(&mut slice).context("failed to decode post_balance")?;
        let (commission, commission_bps, block_reward_amount) = match slice {
            [] => (None, None, None),
            [Self::EXTENDED, flags, rest @ ..] => {
                let flags = *flags;
                let mut rest = rest;
                let commission = if flags & Self::FLAG_COMMISSION != 0 {
                    anyhow::ensure!(rest.remaining() >= 1, "not enough bytes for commission");
                    Some(rest.get_u8())
                } else {
                    None
                };
                let commission_bps = if flags & Self::FLAG_COMMISSION_BPS != 0 {
                    anyhow::ensure!(rest.remaining() >= 2, "not enough bytes for commission_bps");
                    Some(rest.get_u16_le())
                } else {
                    None
                };
                let block_reward_amount =
                    decode_varint(&mut rest).context("failed to decode block_reward_amount")?;
                (commission, commission_bps, Some(block_reward_amount))
            }
            [commission] => (Some(*commission), None, None),
            [commission, lo, hi, ..] => (
                Some(*commission),
                Some(u16::from_le_bytes([*lo, *hi])),
                None,
            ),
            [_, _] => anyhow::bail!("invalid inflation reward tail length"),
        };

        Ok(Self {
            reward: RpcInflationReward {
                epoch,
                effective_slot,
                amount,
                post_balance,
                commission,
                commission_bps,
                block_reward_amount,
            },
        })
    }
}

#[derive(Debug, Clone)]
pub struct Rocksdb;

impl Rocksdb {
    #[allow(clippy::type_complexity)]
    pub fn open(
        config: ConfigStorageRocksdb,
        blocks_max: usize,
        sync_tx: broadcast::Sender<ReadWriteSyncMessage>,
    ) -> anyhow::Result<(
        RocksdbWrite,
        RocksdbWriteInflationReward,
        RocksdbRead,
        Vec<(String, Option<JoinHandle<anyhow::Result<()>>>)>,
    )> {
        let db_options = Self::get_db_options();
        // Solana target slot time is ~400ms. Multiply by 1.25 so periodic
        // compaction fires after the slot window has fully turned over and
        // tombstones from pruned slots exist — not while entries are still live.
        let periodic_compaction_secs = blocks_max as u64 * 400 / 1000 * 5 / 4;
        let cf_descriptors = Self::cf_descriptors(
            config.index_slot_compression.into(),
            config.index_sfa_compression.into(),
            periodic_compaction_secs,
        );

        let db = Arc::new(
            DB::open_cf_descriptors(&db_options, &config.path, cf_descriptors)
                .with_context(|| format!("failed to open rocksdb with path: {:?}", config.path))?,
        );

        let (write_tx, write_rx) = mpsc::sync_channel(1);
        let (read_tx, read_rx) = mpsc::channel();
        let (read_heavy_tx, read_heavy_rx) = mpsc::channel();

        let mut threads = vec![];
        let jh = Builder::new().name("rocksdbWrt".to_owned()).spawn({
            let db = Arc::clone(&db);
            move || {
                RocksdbWrite::spawn(db, write_rx);
                Ok(())
            }
        })?;
        threads.push(("rocksdbWrt".to_owned(), Some(jh)));
        let read_rx = Arc::new(Mutex::new(read_rx));
        let read_heavy_rx = Arc::new(Mutex::new(read_heavy_rx));
        // workers are split equally between read lanes, at least one per lane
        for index in 0..config.read_workers.max(2) {
            let th_name = format!("rocksdbRd{index:02}");
            let jh = Builder::new().name(th_name.clone()).spawn({
                let db = Arc::clone(&db);
                let read_rx = Arc::clone(if index % 2 == 0 {
                    &read_rx
                } else {
                    &read_heavy_rx
                });
                move || {
                    RocksdbRead::spawn(db, read_rx);
                    Ok(())
                }
            })?;
            threads.push((th_name, Some(jh)));
        }

        Ok((
            RocksdbWrite {
                req_tx: write_tx.clone(),
                sync_tx,
            },
            RocksdbWriteInflationReward { req_tx: write_tx },
            RocksdbRead {
                req_tx: read_tx,
                req_heavy_tx: read_heavy_tx,
            },
            threads,
        ))
    }

    fn get_db_options() -> Options {
        let mut options = Options::default();

        // Create if not exists
        options.create_if_missing(true);
        options.create_missing_column_families(true);

        // Set_max_background_jobs(N), configures N/4 low priority threads and 3N/4 high priority threads
        options.set_max_background_jobs(num_cpus::get() as i32);

        // Set max total WAL size to 4GiB
        options.set_max_total_wal_size(4 * 1024 * 1024 * 1024);

        options
    }

    fn get_cf_options(compression: DBCompressionType, periodic_compaction_secs: u64) -> Options {
        let mut options = Options::default();

        const MAX_WRITE_BUFFER_SIZE: u64 = 256 * 1024 * 1024;
        options.set_max_write_buffer_number(8);
        options.set_write_buffer_size(MAX_WRITE_BUFFER_SIZE as usize);

        let file_num_compaction_trigger = 4;
        let total_size_base = MAX_WRITE_BUFFER_SIZE * file_num_compaction_trigger;
        let file_size_base = total_size_base / 10;
        options.set_level_zero_file_num_compaction_trigger(file_num_compaction_trigger as i32);
        options.set_max_bytes_for_level_base(total_size_base);
        options.set_target_file_size_base(file_size_base);

        options.set_compression_type(compression);

        // At steady state the write rate drops to ~1 block/400ms, so L0 rarely
        // accumulates enough files to trigger automatic compaction. Without this,
        // delete tombstones from slot pruning (sfa_index / tx_index) accumulate
        // indefinitely. periodic_compaction_secs is derived from blocks_max so
        // compaction fires after the slot window turns over and tombstones exist,
        // not while entries are still live.
        options.set_periodic_compaction_seconds(periodic_compaction_secs);

        options
    }

    fn cf_descriptors(
        index_slot_compression: DBCompressionType,
        index_sfa_compression: DBCompressionType,
        periodic_compaction_secs: u64,
    ) -> Vec<ColumnFamilyDescriptor> {
        vec![
            Self::cf_descriptor::<SlotBasicIndex>(
                DBCompressionType::None,
                periodic_compaction_secs,
            ),
            Self::cf_descriptor::<SlotExtraIndex>(index_slot_compression, periodic_compaction_secs),
            Self::cf_descriptor::<TransactionIndex>(
                DBCompressionType::None,
                periodic_compaction_secs,
            ),
            Self::cf_descriptor::<SfaIndex>(index_sfa_compression, periodic_compaction_secs),
            Self::cf_descriptor::<InflationRewardIndex>(
                DBCompressionType::None,
                periodic_compaction_secs,
            ),
        ]
    }

    fn cf_descriptor<C: ColumnName>(
        compression: DBCompressionType,
        periodic_compaction_secs: u64,
    ) -> ColumnFamilyDescriptor {
        ColumnFamilyDescriptor::new(
            C::NAME,
            Self::get_cf_options(compression, periodic_compaction_secs),
        )
    }

    fn cf_handle<C: ColumnName>(db: &DB) -> &ColumnFamily {
        db.cf_handle(C::NAME)
            .expect("should never get an unknown column")
    }
}

#[derive(Debug)]
enum WriteRequest {
    AddIndexes {
        slot: Slot,
        block: Arc<BlockWithBinary>,
        tx: oneshot::Sender<anyhow::Result<()>>,
    },
    SlotAdd {
        slot: Slot,
        data: Option<(Arc<BlockWithBinary>, StorageId, u64)>,
        _slot_arrived: Instant,
        fetched_at: Option<Instant>,
        tx: oneshot::Sender<anyhow::Result<()>>,
    },
    SlotRemove {
        slot: Slot,
        dead: bool,
        tx: oneshot::Sender<anyhow::Result<()>>,
    },
    InflationRewardBase {
        epoch: Epoch,
        slot: Slot,
        block_height: Option<Slot>,
        previous_blockhash: Hash,
        num_reward_partitions: Option<u64>,
        reward_map: HashMap<Pubkey, RpcInflationReward>,
    },
    InflationRewardPartition {
        epoch: Epoch,
        partition_index: usize,
        reward_map: HashMap<Pubkey, RpcInflationReward>,
    },
}

#[derive(Debug)]
pub struct RocksdbWrite {
    req_tx: mpsc::SyncSender<WriteRequest>,
    sync_tx: broadcast::Sender<ReadWriteSyncMessage>,
}

impl RocksdbWrite {
    fn spawn(db: Arc<DB>, write_rx: mpsc::Receiver<WriteRequest>) {
        let mut buf = vec![];

        loop {
            let Ok(request) = write_rx.recv() else {
                break;
            };

            match request {
                WriteRequest::AddIndexes { slot, block, tx } => {
                    let mut batch = WriteBatch::with_capacity_bytes(2 * 1024 * 1024); // 2MiB
                    buf.clear();
                    SlotExtraIndexValue {
                        transactions: block.txs_offset.iter().map(|txo| txo.key).collect(),
                        sfa: block.sfa.values().map(|sfa| sfa.address_hash).collect(),
                    }
                    .encode(&mut buf);
                    batch.put_cf(
                        Rocksdb::cf_handle::<SlotExtraIndex>(&db),
                        SlotExtraIndex::key(slot),
                        &buf,
                    );
                    for tx_offset in block.txs_offset.iter() {
                        buf.clear();
                        TransactionIndexValue {
                            slot,
                            offset: tx_offset.offset,
                            size: tx_offset.size,
                            err: tx_offset.err.as_ref().map(Cow::Borrowed),
                            index: tx_offset.index,
                        }
                        .encode(&mut buf);
                        batch.put_cf(
                            Rocksdb::cf_handle::<TransactionIndex>(&db),
                            tx_offset.key,
                            &buf,
                        );
                    }
                    for sfa in block.sfa.values() {
                        buf.clear();
                        SfaIndexValue::encode(&sfa.signatures, &mut buf);
                        batch.put_cf(Rocksdb::cf_handle::<SfaIndex>(&db), sfa.key, &buf);
                    }
                    if tx.send(db.write(batch).map_err(Into::into)).is_err() {
                        break;
                    }
                }
                WriteRequest::SlotAdd {
                    slot,
                    data,
                    _slot_arrived,
                    fetched_at,
                    tx,
                } => {
                    buf.clear();
                    if let Some((block, storage_id, offset)) = data {
                        SlotBasicIndexValue {
                            dead: false,
                            block_time: block.block_time,
                            block_height: block.block_height,
                            storage_id,
                            offset,
                            size: block.protobuf.len() as u64,
                        }
                    } else {
                        SlotBasicIndexValue {
                            dead: true,
                            ..Default::default()
                        }
                    }
                    .encode(&mut buf);

                    let result = db.put_cf(
                        Rocksdb::cf_handle::<SlotBasicIndex>(&db),
                        SlotBasicIndex::key(slot),
                        &buf,
                    );
                    if result.is_ok() {
                        if let Some(_) = fetched_at {
                            debug!(slot, "backfill slot fully indexed");
                        } else {
                            debug!(slot, "slot fully indexed");
                        }
                    }
                    if tx.send(result.map_err(Into::into)).is_err() {
                        break;
                    }
                }
                WriteRequest::SlotRemove { slot, dead, tx } => {
                    if tx.send(Self::spawn_remove_slot(&db, slot, dead)).is_err() {
                        break;
                    }
                }
                WriteRequest::InflationRewardBase {
                    epoch,
                    slot,
                    block_height,
                    previous_blockhash,
                    num_reward_partitions,
                    reward_map,
                } => {
                    let ts = Instant::now();
                    if let Err(error) = Self::spawn_push_reward(
                        &db,
                        epoch,
                        InflationRewardBaseValue::new(
                            slot,
                            block_height,
                            previous_blockhash,
                            num_reward_partitions,
                        ),
                        reward_map,
                        &mut buf,
                    ) {
                        error!(?error, epoch, elapsed = ?ts.elapsed(), "failed to savebase inflation reward");
                    } else {
                        info!(epoch, elapsed = ?ts.elapsed(), "save base inflation reward");
                    }
                }
                WriteRequest::InflationRewardPartition {
                    epoch,
                    partition_index,
                    reward_map,
                } => {
                    let ts = Instant::now();
                    if let Err(error) = Self::spawn_push_partition_reward(
                        &db,
                        epoch,
                        partition_index,
                        reward_map,
                        &mut buf,
                    ) {
                        error!(?error, epoch, partition_index, elapsed = ?ts.elapsed(), "failed to save partition inflation reward");
                    } else {
                        info!(epoch, partition_index, elapsed = ?ts.elapsed(), "save partition inflation reward");
                    }
                }
            }
        }
    }

    fn spawn_remove_slot(db: &DB, slot: Slot, dead: bool) -> anyhow::Result<()> {
        let mut batch = WriteBatch::with_capacity_bytes(128 * 1024); // 128KiB
        batch.delete_cf(
            Rocksdb::cf_handle::<SlotBasicIndex>(db),
            SlotBasicIndex::key(slot),
        );

        if !dead {
            let value = db
                .get_pinned_cf(
                    Rocksdb::cf_handle::<SlotExtraIndex>(db),
                    SlotExtraIndex::key(slot),
                )
                .context("failed to get existed slot")?
                .ok_or_else(|| anyhow::anyhow!("existed slot {slot} not found"))?;
            let block =
                SlotExtraIndexValue::decode(&value).context("failed to decode slot data")?;
            batch.delete_cf(
                Rocksdb::cf_handle::<SlotExtraIndex>(db),
                SlotExtraIndex::key(slot),
            );
            for hash in block.transactions {
                batch.delete_cf(Rocksdb::cf_handle::<TransactionIndex>(db), hash);
            }
            for hash in block.sfa {
                batch.delete_cf(
                    Rocksdb::cf_handle::<SfaIndex>(db),
                    SfaIndex::concat(hash, slot),
                );
            }
        }

        db.write(batch).map_err(Into::into)
    }

    fn spawn_push_partition_reward(
        db: &DB,
        epoch: Epoch,
        partition_index: usize,
        reward_map: HashMap<Pubkey, RpcInflationReward>,
        buf: &mut Vec<u8>,
    ) -> anyhow::Result<()> {
        let value = db
            .get_pinned_cf(
                Rocksdb::cf_handle::<InflationRewardIndex>(db),
                InflationRewardIndex::encode_base(epoch),
            )
            .context("failed to get existed epoch reward")?
            .ok_or_else(|| anyhow::anyhow!("existed epoch {epoch} not found"))?;
        let mut base = InflationRewardBaseValue::decode(&value)?;
        anyhow::ensure!(
            base.partitions.len() >= partition_index,
            "not enough partitions"
        );
        base.partitions.set(partition_index, true);

        Self::spawn_push_reward(db, epoch, base, reward_map, buf).map_err(Into::into)
    }

    fn spawn_push_reward(
        db: &DB,
        epoch: Epoch,
        base: InflationRewardBaseValue,
        reward_map: HashMap<Pubkey, RpcInflationReward>,
        buf: &mut Vec<u8>,
    ) -> Result<(), rocksdb::Error> {
        let mut batch = WriteBatch::with_capacity_bytes(2 * 1024 * 1024); // 2MiB

        buf.clear();
        base.encode(buf);
        batch.put_cf(
            Rocksdb::cf_handle::<InflationRewardIndex>(db),
            InflationRewardIndex::encode_base(epoch),
            &buf,
        );

        for (pubkey, reward) in reward_map {
            buf.clear();
            InflationRewardAddressValue { reward }.encode(buf);
            batch.put_cf(
                Rocksdb::cf_handle::<InflationRewardIndex>(db),
                InflationRewardIndex::encode_reward(epoch, pubkey),
                &buf,
            );
        }

        db.write(batch)
    }

    pub async fn push_block_back(
        &self,
        slot: Slot,
        block: Option<Arc<BlockWithBinary>>,
        files: &mut StorageFilesWrite,
        blocks: &mut StoredBlocksWrite,
    ) -> anyhow::Result<bool> {
        if let Some(next_slot) = blocks.get_back_slot().map(|slot| slot - 1) {
            anyhow::ensure!(
                next_slot == slot,
                "trying to push back invalid slot: {slot}, expected {next_slot}"
            );
        }
        if let Some((back_slot, back_height)) = blocks.get_back_height()
            && let Some(block) = &block
        {
            let block_height = block.block_height.expect("should have height");
            anyhow::ensure!(
                block_height + 1 == back_height,
                "trying to push back block with invalid height: {block_height} (slot {slot}), current: {back_height} (slot {back_slot})",
            );
        }

        // make sure that we not reached blocks limit
        if blocks.is_full() {
            return Ok(false);
        }

        // store dead slot
        let Some(block) = block else {
            // db
            let (tx, rx) = oneshot::channel();
            self.req_tx
                .send(WriteRequest::SlotAdd {
                    slot,
                    data: None,
                    _slot_arrived: Instant::now(),
                    fetched_at: None,
                    tx,
                })
                .context("failed to send WriteRequest::SlotAdd request")?;
            rx.await
                .context("failed to get WriteRequest::SlotAdd request result")??;

            // blocks
            blocks.push_block_back_dead(slot)?;

            return Ok(true);
        };

        // 1) store block in file
        // 2) tx and sfa index in db
        let ((buffer, files_result), block) =
            tokio::try_join!(files.push_block_back(block.protobuf.clone()), async move {
                let (tx, rx) = oneshot::channel();
                self.req_tx
                    .send(WriteRequest::AddIndexes {
                        slot,
                        block: Arc::clone(&block),
                        tx,
                    })
                    .context("failed to send WriteRequest::TxSfaIndex request")?;
                rx.await
                    .context("failed to get WriteRequest::TxSfaIndex request result")??;
                Ok::<_, anyhow::Error>(block)
            })?;
        let Some((storage_id, offset)) = files_result else {
            return Ok(false);
        };

        let block_time = block.block_time;
        let block_height = block.block_height;
        let slot_arrived = block.slot_arrived;
        let fetched_at = block.fetched_at;
        let (tx, rx) = oneshot::channel();
        self.req_tx
            .send(WriteRequest::SlotAdd {
                slot,
                data: Some((block, storage_id, offset)),
                _slot_arrived: slot_arrived,
                fetched_at,
                tx,
            })
            .context("failed to send WriteRequest::SlotAdd request")?;
        rx.await
            .context("failed to get WriteRequest::SlotAdd request result")??;

        blocks.push_block_back_confirmed(
            slot,
            block_time,
            block_height,
            storage_id,
            offset,
            buffer.len() as u64,
        )?;
        Ok(true)
    }

    pub async fn push_block_front(
        &self,
        slot: Slot,
        block: Option<Arc<BlockWithBinary>>,
        files: &mut StorageFilesWrite,
        blocks: &mut StoredBlocksWrite,
    ) -> anyhow::Result<()> {
        if let Some(next_slot) = blocks.get_front_slot().map(|slot| slot + 1) {
            anyhow::ensure!(
                next_slot == slot,
                "trying to push front invalid slot: {slot}, expected {next_slot}"
            );
        }
        if let Some((front_slot, front_height)) = blocks.get_front_height()
            && let Some(block) = &block
        {
            let block_height = block.block_height.expect("should have height");
            anyhow::ensure!(
                front_height + 1 == block_height,
                "trying to push front block with invalid height: {block_height} (slot {slot}), current: {front_height} (slot {front_slot})"
            );
        }

        // get some space if we reached blocks limit
        if blocks.is_full() {
            self.pop_block_back(files, blocks).await?;
        }

        // store dead slot
        let Some(block) = block else {
            // db
            let (tx, rx) = oneshot::channel();
            self.req_tx
                .send(WriteRequest::SlotAdd {
                    slot,
                    data: None,
                    _slot_arrived: Instant::now(),
                    fetched_at: None,
                    tx,
                })
                .context("failed to send WriteRequest::SlotAdd request")?;
            rx.await
                .context("failed to get WriteRequest::SlotAdd request result")??;

            // blocks
            blocks.push_block_front_dead(slot)?;

            return Ok(());
        };

        // 1) store block in file
        // 2) tx and sfa index in db
        let mut buffer = block.protobuf.clone();
        let ((storage_id, offset, buffer, blocks), block) = tokio::try_join!(
            async move {
                loop {
                    let (buffer2, result) = files.push_block_front(buffer).await?;
                    buffer = buffer2;

                    if let Some((storage_id, offset)) = result {
                        return Ok((storage_id, offset, buffer, blocks));
                    }

                    self.pop_block_back(files, blocks).await?;
                }
            },
            async move {
                let (tx, rx) = oneshot::channel();
                self.req_tx
                    .send(WriteRequest::AddIndexes {
                        slot,
                        block: Arc::clone(&block),
                        tx,
                    })
                    .context("failed to send WriteRequest::TxSfaIndex request")?;
                rx.await
                    .context("failed to get WriteRequest::TxSfaIndex request result")??;
                Ok::<_, anyhow::Error>(block)
            }
        )?;

        let block_time = block.block_time;
        let block_height = block.block_height;
        let slot_arrived = block.slot_arrived;
        let fetched_at = block.fetched_at;
        let (tx, rx) = oneshot::channel();
        self.req_tx
            .send(WriteRequest::SlotAdd {
                slot,
                data: Some((block, storage_id, offset)),
                _slot_arrived: slot_arrived,
                fetched_at,
                tx,
            })
            .context("failed to send WriteRequest::SlotAdd request")?;
        rx.await
            .context("failed to get WriteRequest::SlotAdd request result")??;

        blocks.push_block_front_confirmed(
            slot,
            block_time,
            block_height,
            storage_id,
            offset,
            buffer.len() as u64,
        )
    }

    pub async fn pop_block_back(
        &self,
        files: &mut StorageFilesWrite,
        blocks: &mut StoredBlocksWrite,
    ) -> anyhow::Result<()> {
        self.pop_block(files, blocks, VecSide::Back).await
    }

    pub async fn pop_block_front(
        &self,
        files: &mut StorageFilesWrite,
        blocks: &mut StoredBlocksWrite,
    ) -> anyhow::Result<()> {
        self.pop_block(files, blocks, VecSide::Front).await
    }

    async fn pop_block(
        &self,
        files: &mut StorageFilesWrite,
        blocks: &mut StoredBlocksWrite,
        side: VecSide,
    ) -> anyhow::Result<()> {
        let Some(block) = (match side {
            VecSide::Back => blocks.pop_block_back(),
            VecSide::Front => blocks.pop_block_front(),
        }) else {
            anyhow::bail!("no blocks to remove from front");
        };
        let _ = self.sync_tx.send(match side {
            VecSide::Back => ReadWriteSyncMessage::ConfirmedBlockPopBack,
            VecSide::Front => ReadWriteSyncMessage::ConfirmedBlockPopFront,
        });

        // remove from db
        let (tx, rx) = oneshot::channel();
        self.req_tx
            .send(WriteRequest::SlotRemove {
                slot: block.slot,
                dead: block.dead,
                tx,
            })
            .context("failed to send WriteRequest::SlotRemove request")?;
        rx.await
            .context("failed to get WriteRequest::SlotRemove request result")??;

        // update offset in file
        if block.size == 0 {
            Ok(())
        } else {
            match side {
                VecSide::Back => files.pop_block_back(block),
                VecSide::Front => files.pop_block_front(block),
            }
        }
    }
}

#[derive(Debug)]
pub struct RocksdbWriteInflationReward {
    req_tx: mpsc::SyncSender<WriteRequest>,
}

impl RocksdbWriteInflationReward {
    pub fn push_base(
        &self,
        epoch: Epoch,
        slot: Slot,
        block_height: Option<Slot>,
        previous_blockhash: Hash,
        num_reward_partitions: Option<u64>,
        reward_map: HashMap<Pubkey, RpcInflationReward>,
    ) {
        if let Err(error) = self.req_tx.send(WriteRequest::InflationRewardBase {
            epoch,
            slot,
            block_height,
            previous_blockhash,
            num_reward_partitions,
            reward_map,
        }) {
            error!(
                ?error,
                epoch, epoch, "failed to send inflation reward base write request"
            );
        }
    }

    pub fn push_partition(
        &self,
        epoch: Epoch,
        partition_index: usize,
        reward_map: HashMap<Pubkey, RpcInflationReward>,
    ) {
        if let Err(error) = self.req_tx.send(WriteRequest::InflationRewardPartition {
            epoch,
            partition_index,
            reward_map,
        }) {
            error!(
                ?error,
                epoch, epoch, "failed to send inflation reward partition write request"
            );
        }
    }
}

#[derive(Debug)]
pub struct ReadRequestResultInflationReward {
    pub addresses: Vec<Pubkey>,
    pub rewards: Vec<Option<RpcInflationReward>>,
    pub missed: Vec<usize>,
    pub base: Option<InflationRewardBaseValue>,
}

#[derive(Debug)]
enum ReadRequest {
    Slots {
        tx: oneshot::Sender<anyhow::Result<Vec<StoredBlock>>>,
    },
    Transaction {
        signature: Signature,
        tx: oneshot::Sender<anyhow::Result<Option<TransactionIndexValue<'static>>>>,
    },
    SignaturesForAddress {
        address: Pubkey,
        slot: Slot,
        before: Option<Signature>,
        until: Signature,
        signatures: Vec<RpcConfirmedTransactionStatusWithSignature>,
        tx: oneshot::Sender<
            anyhow::Result<(Vec<RpcConfirmedTransactionStatusWithSignature>, bool)>,
        >,
    },
    TransactionsForAddress {
        address: Pubkey,
        slot: Slot,
        desc: bool,
        cursor_transaction_index: Option<u32>,
        stop_slot: Option<Slot>,
        signatures: Vec<RpcConfirmedTransactionStatusWithSignature>,
        transaction_indices: Vec<u32>,
        token_owner_flags: Vec<u8>,
        tx: oneshot::Sender<
            anyhow::Result<(
                Vec<RpcConfirmedTransactionStatusWithSignature>,
                Vec<u32>,
                Vec<u8>,
                bool,
            )>,
        >,
    },
    SfaPosition {
        address: Pubkey,
        slot: Slot,
        signature: Signature,
        tx: oneshot::Sender<anyhow::Result<Option<u32>>>,
    },
    SignatureStatuses {
        signatures: Vec<Signature>,
        tx: oneshot::Sender<anyhow::Result<Vec<(Signature, TransactionIndexValue<'static>)>>>,
    },
    InflationReward {
        epoch: Epoch,
        addresses: Vec<Pubkey>,
        tx: oneshot::Sender<anyhow::Result<ReadRequestResultInflationReward>>,
    },
}

#[derive(Debug, Clone)]
pub struct RocksdbRead {
    req_tx: mpsc::Sender<ReadRequest>,
    req_heavy_tx: mpsc::Sender<ReadRequest>,
}

impl RocksdbRead {
    /// Use workers of the given lane for all reads, fast lane is used by default
    pub fn for_lane(mut self, lane: ReadLane) -> Self {
        if lane == ReadLane::Heavy {
            self.req_tx = self.req_heavy_tx.clone();
        }
        self
    }

    fn spawn(db: Arc<DB>, read_rx: Arc<Mutex<mpsc::Receiver<ReadRequest>>>) {
        loop {
            let lock = mutex_lock(&read_rx);
            let Ok(request) = lock.recv() else {
                break;
            };
            drop(lock);

            match request {
                ReadRequest::Slots { tx } => {
                    let _ = tx.send(Self::spawn_slots(&db)).is_err();
                }
                ReadRequest::Transaction { signature, tx } => {
                    let result = match db.get_pinned_cf(
                        Rocksdb::cf_handle::<TransactionIndex>(&db),
                        TransactionIndex::encode(&signature),
                    ) {
                        Ok(Some(slice)) => {
                            TransactionIndexValue::decode(slice.as_ref(), false).map(Some)
                        }
                        Ok(None) => Ok(None),
                        Err(error) => Err(anyhow::anyhow!("failed to get tx location: {error:?}")),
                    };

                    let _ = tx.send(result).is_err();
                }
                ReadRequest::SignaturesForAddress {
                    address,
                    slot,
                    before,
                    until,
                    signatures,
                    tx,
                } => {
                    let _ = tx
                        .send(Self::spawn_signatires_for_address(
                            &db, address, slot, before, until, signatures,
                        ))
                        .is_err();
                }
                ReadRequest::TransactionsForAddress {
                    address,
                    slot,
                    desc,
                    cursor_transaction_index,
                    stop_slot,
                    signatures,
                    transaction_indices,
                    token_owner_flags,
                    tx,
                } => {
                    let _ = tx
                        .send(Self::spawn_transactions_for_address(
                            &db,
                            address,
                            slot,
                            desc,
                            cursor_transaction_index,
                            stop_slot,
                            signatures,
                            transaction_indices,
                            token_owner_flags,
                        ))
                        .is_err();
                }
                ReadRequest::SfaPosition {
                    address,
                    slot,
                    signature,
                    tx,
                } => {
                    let _ = tx
                        .send(Self::spawn_sfa_position(&db, address, slot, signature))
                        .is_err();
                }
                ReadRequest::SignatureStatuses { signatures, tx } => {
                    let _ = tx
                        .send(Self::spawn_signature_statuses(&db, signatures))
                        .is_err();
                }
                ReadRequest::InflationReward {
                    epoch,
                    addresses,
                    tx,
                } => {
                    let _ = tx
                        .send(Self::spawn_inflation_reward(&db, epoch, addresses))
                        .is_err();
                }
            }
        }
    }

    fn spawn_slots(db: &DB) -> anyhow::Result<Vec<StoredBlock>> {
        let mut slots = vec![];
        let mut current_slot = None;
        for item in db.iterator_cf(
            Rocksdb::cf_handle::<SlotBasicIndex>(db),
            IteratorMode::Start,
        ) {
            let (key, value) = item.context("failed to get next item")?;
            let slot = SlotBasicIndex::decode(&key).context("failed to decode slot key")?;
            let value =
                SlotBasicIndexValue::decode(&value).context("failed to decode slot data")?;
            slots.push(StoredBlock {
                exists: true,
                dead: value.dead,
                slot,
                block_time: value.block_time,
                block_height: value.block_height,
                storage_id: value.storage_id,
                offset: value.offset,
                size: value.size,
            });

            if let Some(next_slot) = current_slot.map(|slot| slot + 1) {
                anyhow::ensure!(
                    next_slot == slot,
                    "failed to load slots from index, found a hole: {slot}, expected {next_slot}"
                );
            }
            current_slot = Some(slot);
        }
        Ok(slots)
    }

    fn spawn_sfa_position(
        db: &DB,
        address: Pubkey,
        slot: Slot,
        signature: Signature,
    ) -> anyhow::Result<Option<u32>> {
        let key = SfaIndex::encode(&address, slot);
        let Some(value) = db
            .get_pinned_cf(Rocksdb::cf_handle::<SfaIndex>(db), key)
            .context("failed to get sfa_index")?
        else {
            return Ok(None);
        };

        let mut slice = value.as_ref();
        while let Some(sigstatus) = SfaIndexValue::decode(&mut slice)? {
            if sigstatus.signature == signature {
                return Ok(Some(sigstatus.transaction_index));
            }
        }
        Ok(None)
    }

    fn spawn_signatires_for_address(
        db: &DB,
        address: Pubkey,
        slot: Slot,
        mut before: Option<Signature>,
        until: Signature,
        mut signatures: Vec<RpcConfirmedTransactionStatusWithSignature>,
    ) -> anyhow::Result<(Vec<RpcConfirmedTransactionStatusWithSignature>, bool)> {
        let address_hash = SfaIndex::address_hash(&address);
        let key = SfaIndex::concat(address_hash, slot);
        let mut finished = false;
        'outer: for item in db.iterator_cf(
            Rocksdb::cf_handle::<SfaIndex>(db),
            IteratorMode::From(&key, Direction::Reverse),
        ) {
            let (key, value) = item.context("failed to read next row")?;
            let (item_address_hash, slot) = SfaIndex::decode(&key)?;
            if item_address_hash != address_hash {
                break;
            }

            let mut slice = value.as_ref();
            loop {
                let Some(sigstatus) = SfaIndexValue::decode(&mut slice)? else {
                    break;
                };

                if let Some(sigbefore) = before {
                    if sigstatus.signature == sigbefore {
                        before = None;
                    }
                    continue;
                }

                if sigstatus.signature == until {
                    finished = true;
                    break 'outer;
                }

                signatures.push(RpcConfirmedTransactionStatusWithSignature {
                    signature: sigstatus.signature.to_string(),
                    slot,
                    err: sigstatus.err.map(Into::into),
                    memo: sigstatus.memo,
                    block_time: None,
                    confirmation_status: None,
                    transaction_index: Some(sigstatus.transaction_index),
                });

                if signatures.len() == signatures.capacity() {
                    finished = true;
                    break 'outer;
                }
            }
        }
        Ok((signatures, finished))
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_transactions_for_address(
        db: &DB,
        address: Pubkey,
        slot: Slot,
        desc: bool,
        mut cursor_transaction_index: Option<u32>,
        stop_slot: Option<Slot>,
        mut signatures: Vec<RpcConfirmedTransactionStatusWithSignature>,
        mut transaction_indices: Vec<u32>,
        mut token_owner_flags: Vec<u8>,
    ) -> anyhow::Result<(
        Vec<RpcConfirmedTransactionStatusWithSignature>,
        Vec<u32>,
        Vec<u8>,
        bool,
    )> {
        let address_hash = SfaIndex::address_hash(&address);
        let key = SfaIndex::concat(address_hash, slot);
        let direction = if desc {
            Direction::Reverse
        } else {
            Direction::Forward
        };
        // unless we stop early because the result page is full, there is no more
        // local data left to scan (no upstream fallback for this method)
        let mut finished = true;
        'outer: for item in db.iterator_cf(
            Rocksdb::cf_handle::<SfaIndex>(db),
            IteratorMode::From(&key, direction),
        ) {
            let (key, value) = item.context("failed to read next row")?;
            let (item_address_hash, item_slot) = SfaIndex::decode(&key)?;
            if item_address_hash != address_hash {
                break;
            }

            if let Some(stop_slot) = stop_slot {
                let out_of_range = if desc {
                    item_slot < stop_slot
                } else {
                    item_slot > stop_slot
                };
                if out_of_range {
                    break;
                }
            }

            // entries inside a slot are stored newest-first (i.e. in descending
            // transaction order); for ascending scans we need them oldest-first
            let mut slice = value.as_ref();
            let mut entries = vec![];
            while let Some(sigstatus) = SfaIndexValue::decode(&mut slice)? {
                entries.push(sigstatus);
            }
            let iter: Box<dyn Iterator<Item = SignatureStatus>> = if desc {
                Box::new(entries.into_iter())
            } else {
                Box::new(entries.into_iter().rev())
            };

            for sigstatus in iter {
                if let Some(cursor_txidx) = cursor_transaction_index {
                    let skip = if desc {
                        sigstatus.transaction_index >= cursor_txidx
                    } else {
                        sigstatus.transaction_index <= cursor_txidx
                    };
                    if skip {
                        if sigstatus.transaction_index == cursor_txidx {
                            cursor_transaction_index = None;
                        }
                        continue;
                    }
                }

                let flags = (sigstatus.is_token_owner as u8)
                    | ((sigstatus.token_balance_changed as u8) << 1);
                signatures.push(RpcConfirmedTransactionStatusWithSignature {
                    signature: sigstatus.signature.to_string(),
                    slot: item_slot,
                    err: sigstatus.err.map(Into::into),
                    memo: sigstatus.memo,
                    block_time: None,
                    confirmation_status: None,
                    transaction_index: Some(sigstatus.transaction_index),
                });
                transaction_indices.push(sigstatus.transaction_index);
                token_owner_flags.push(flags);

                if signatures.len() == signatures.capacity() {
                    finished = false;
                    break 'outer;
                }
            }
        }
        Ok((signatures, transaction_indices, token_owner_flags, finished))
    }

    fn spawn_signature_statuses(
        db: &DB,
        signatures: Vec<Signature>,
    ) -> anyhow::Result<Vec<(Signature, TransactionIndexValue<'static>)>> {
        let mut values = Vec::with_capacity(signatures.len());
        for signature in signatures {
            if let Some(slice) = db.get_pinned_cf(
                Rocksdb::cf_handle::<TransactionIndex>(db),
                TransactionIndex::encode(&signature),
            )? {
                values.push((
                    signature,
                    TransactionIndexValue::decode(slice.as_ref(), true)?,
                ));
            }
        }
        Ok(values)
    }

    fn spawn_inflation_reward(
        db: &DB,
        epoch: Epoch,
        addresses: Vec<Pubkey>,
    ) -> anyhow::Result<ReadRequestResultInflationReward> {
        let mut rewards =
            std::iter::repeat_n(None, addresses.len()).collect::<Vec<Option<RpcInflationReward>>>();

        let mut base_with_hasher = None;
        let mut base_fetched = false;
        let mut missed = Vec::with_capacity(addresses.len());
        for (index, address) in addresses.iter().enumerate() {
            if let Some(slice) = db.get_pinned_cf(
                Rocksdb::cf_handle::<InflationRewardIndex>(db),
                InflationRewardIndex::encode_reward(epoch, *address),
            )? {
                let value = InflationRewardAddressValue::decode(slice.as_ref())?;
                rewards[index] = Some(value.reward);
                continue;
            }

            if base_with_hasher.is_none() && !base_fetched {
                base_fetched = true;
                if let Some(slice) = db.get_pinned_cf(
                    Rocksdb::cf_handle::<InflationRewardIndex>(db),
                    InflationRewardIndex::encode_base(epoch),
                )? {
                    let base = InflationRewardBaseValue::decode(slice.as_ref())?;
                    let num_partitions_hasher =
                        if let Some(num_partitions) = base.num_reward_partitions {
                            let num_partitions = num_partitions as usize;
                            let hasher =
                                EpochRewardsHasher::new(num_partitions, &base.previous_blockhash);
                            Some((num_partitions, hasher))
                        } else {
                            None
                        };
                    base_with_hasher = Some((base, num_partitions_hasher));
                }
            }
            if let Some((base, num_partitions_hasher)) = base_with_hasher.as_ref() {
                if let Some((num_partitions, hasher)) = num_partitions_hasher {
                    let partition_index =
                        hasher.clone().hash_address_to_partition(&addresses[index]);
                    if partition_index < *num_partitions
                        && base.partitions.get(partition_index).as_deref() == Some(&true)
                    {
                        continue;
                    }
                } else {
                    continue;
                }
            }

            missed.push(index);
        }

        Ok(ReadRequestResultInflationReward {
            addresses,
            rewards,
            missed,
            base: base_with_hasher.map(|(base, _hasher)| base),
        })
    }

    pub fn read_slot_indexes(
        &self,
    ) -> anyhow::Result<BoxFuture<'static, anyhow::Result<Vec<StoredBlock>>>> {
        let (tx, rx) = oneshot::channel();
        self.req_tx
            .send(ReadRequest::Slots { tx })
            .context("failed to send ReadRequest::Slots request")?;
        Ok(Box::pin(async move {
            let ts = Instant::now();
            let slots = rx
                .await
                .context("failed to get ReadRequest::Slots request result")?;
            info!(elapsed = ?ts.elapsed(), total = ?slots.as_ref().map(|vec| vec.len()).ok(), "read slot index");
            slots
        }))
    }

    pub fn read_tx_index(
        &self,
        signature: Signature,
    ) -> anyhow::Result<BoxFuture<'static, anyhow::Result<Option<TransactionIndexValue<'static>>>>>
    {
        let (tx, rx) = oneshot::channel();
        self.req_tx
            .send(ReadRequest::Transaction { signature, tx })
            .context("failed to send ReadRequest::Transaction request")?;
        Ok(Box::pin(async move {
            rx.await
                .context("failed to get ReadRequest::Transaction request result")?
        }))
    }

    pub fn read_sfa_position(
        &self,
        address: Pubkey,
        slot: Slot,
        signature: Signature,
    ) -> anyhow::Result<BoxFuture<'static, anyhow::Result<Option<u32>>>> {
        let (tx, rx) = oneshot::channel();
        self.req_tx
            .send(ReadRequest::SfaPosition {
                address,
                slot,
                signature,
                tx,
            })
            .context("failed to send ReadRequest::SfaPosition request")?;
        Ok(Box::pin(async move {
            rx.await
                .context("failed to get ReadRequest::SfaPosition request result")?
        }))
    }

    #[allow(clippy::type_complexity)]
    pub fn read_sfa_index(
        &self,
        address: Pubkey,
        slot: Slot,
        before: Option<Signature>,
        until: Signature,
        signatures: Vec<RpcConfirmedTransactionStatusWithSignature>,
    ) -> anyhow::Result<
        BoxFuture<'static, anyhow::Result<(Vec<RpcConfirmedTransactionStatusWithSignature>, bool)>>,
    > {
        let (tx, rx) = oneshot::channel();
        self.req_tx
            .send(ReadRequest::SignaturesForAddress {
                address,
                slot,
                before,
                until,
                signatures,
                tx,
            })
            .context("failed to send ReadRequest::SignaturesForAddress request")?;
        Ok(Box::pin(async move {
            rx.await
                .context("failed to get ReadRequest::SignaturesForAddress request result")?
        }))
    }

    #[allow(clippy::type_complexity)]
    pub fn read_transactions_for_address(
        &self,
        address: Pubkey,
        slot: Slot,
        desc: bool,
        cursor_transaction_index: Option<u32>,
        stop_slot: Option<Slot>,
        signatures: Vec<RpcConfirmedTransactionStatusWithSignature>,
        transaction_indices: Vec<u32>,
        token_owner_flags: Vec<u8>,
    ) -> anyhow::Result<
        BoxFuture<
            'static,
            anyhow::Result<(
                Vec<RpcConfirmedTransactionStatusWithSignature>,
                Vec<u32>,
                Vec<u8>,
                bool,
            )>,
        >,
    > {
        let (tx, rx) = oneshot::channel();
        self.req_tx
            .send(ReadRequest::TransactionsForAddress {
                address,
                slot,
                desc,
                cursor_transaction_index,
                stop_slot,
                signatures,
                transaction_indices,
                token_owner_flags,
                tx,
            })
            .context("failed to send ReadRequest::TransactionsForAddress request")?;
        Ok(Box::pin(async move {
            rx.await
                .context("failed to get ReadRequest::TransactionsForAddress request result")?
        }))
    }

    #[allow(clippy::type_complexity)]
    pub fn read_signature_statuses_index(
        &self,
        signatures: Vec<Signature>,
    ) -> anyhow::Result<
        BoxFuture<'static, anyhow::Result<Vec<(Signature, TransactionIndexValue<'static>)>>>,
    > {
        let (tx, rx) = oneshot::channel();
        self.req_tx
            .send(ReadRequest::SignatureStatuses { signatures, tx })
            .context("failed to send ReadRequest::SignatureStatuses request")?;
        Ok(Box::pin(async move {
            rx.await
                .context("failed to get ReadRequest::SignatureStatuses request result")?
        }))
    }

    pub fn read_inflation_reward(
        &self,
        epoch: Epoch,
        addresses: Vec<Pubkey>,
    ) -> anyhow::Result<BoxFuture<'static, anyhow::Result<ReadRequestResultInflationReward>>> {
        let (tx, rx) = oneshot::channel();
        self.req_tx
            .send(ReadRequest::InflationReward {
                epoch,
                addresses,
                tx,
            })
            .context("failed to send ReadRequest::InflationReward request")?;
        Ok(Box::pin(async move {
            rx.await
                .context("failed to get ReadRequest::InflationReward request result")?
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reward(
        commission: Option<u8>,
        commission_bps: Option<u16>,
        block_reward_amount: Option<u64>,
    ) -> RpcInflationReward {
        RpcInflationReward {
            epoch: 900,
            effective_slot: 388_800_000,
            amount: 123_456,
            post_balance: 9_000_000_000,
            commission,
            commission_bps,
            block_reward_amount,
        }
    }

    #[test]
    fn inflation_reward_address_value_roundtrip() {
        for reward in [
            reward(None, None, None),
            reward(Some(5), None, None),
            reward(Some(5), Some(500), None),
            reward(None, None, Some(0)),
            reward(None, None, Some(77)),
            reward(Some(100), None, Some(0)),
            reward(Some(5), Some(500), Some(u64::MAX)),
            reward(None, Some(500), Some(1)),
        ] {
            let mut buf = vec![];
            InflationRewardAddressValue {
                reward: reward.clone(),
            }
            .encode(&mut buf);
            let decoded = InflationRewardAddressValue::decode(&buf).unwrap().reward;
            assert_eq!(decoded, reward);
        }
    }

    #[test]
    fn inflation_reward_address_value_legacy_tails() {
        let mut head = vec![];
        encode_varint(900, &mut head);
        encode_varint(388_800_000, &mut head);
        encode_varint(123_456, &mut head);
        encode_varint(9_000_000_000, &mut head);

        let decode = |tail: &[u8]| {
            let mut buf = head.clone();
            buf.extend_from_slice(tail);
            InflationRewardAddressValue::decode(&buf).map(|value| value.reward)
        };
        assert_eq!(decode(&[]).unwrap(), reward(None, None, None));
        assert_eq!(decode(&[100]).unwrap(), reward(Some(100), None, None));
        assert_eq!(
            decode(&[7, 0xf4, 0x01]).unwrap(),
            reward(Some(7), Some(500), None)
        );
        assert!(decode(&[7, 0xf4]).is_err());
        assert!(decode(&[InflationRewardAddressValue::EXTENDED, 0b01]).is_err());
    }
}
