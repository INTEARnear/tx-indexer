use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
};

use async_trait::async_trait;
use inindexer::near_indexer_primitives::{types::BlockHeight, CryptoHash};
use inindexer::{
    neardata::NeardataProvider, run_indexer, BlockRange, IndexerOptions, MessageStreamer,
    StreamerMessage,
};
use intear_events::events::transactions::{
    tx_receipt::TxReceiptEvent, tx_transaction::TxTransactionEvent,
};
use tokio::{sync::mpsc, task::JoinHandle};
use tx_indexer::{TxEventHandler, TxIndexer};

/// The trees also read the blocks just before the range, which have the transactions of the
/// receipts at its start.
const WARM_UP_BLOCKS: BlockHeight = 50;

const RECORD_ENV_VAR: &str = "RECORD_FIXTURES";

/// Streams mainnet blocks saved in `fixtures/blocks`, so that tests work offline and don't break
/// when block providers stop serving old blocks. Run tests with `RECORD_FIXTURES=1` to download
/// the missing ones from neardata.
pub struct FixtureBlocks;

#[async_trait]
impl MessageStreamer for FixtureBlocks {
    type Error = std::convert::Infallible;

    async fn stream(
        self,
        first_block_inclusive: BlockHeight,
        last_block_exclusive: Option<BlockHeight>,
    ) -> Result<
        (
            JoinHandle<Result<(), Self::Error>>,
            mpsc::Receiver<StreamerMessage>,
        ),
        Self::Error,
    > {
        let last_block_exclusive =
            last_block_exclusive.expect("Block fixtures need a range with an end");
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "fixtures/blocks/{first_block_inclusive}-{last_block_exclusive}.json.zst"
        ));
        let blocks: Vec<StreamerMessage> = if path.exists() {
            let compressed = std::fs::read(&path).unwrap();
            serde_json::from_slice(&zstd::decode_all(compressed.as_slice()).unwrap()).unwrap()
        } else if std::env::var_os(RECORD_ENV_VAR).is_some() {
            let mut blocks =
                download_from_neardata(first_block_inclusive, last_block_exclusive).await;
            strip_unused_warm_up_data(&mut blocks, first_block_inclusive + WARM_UP_BLOCKS);
            let json = serde_json::to_vec(&blocks).unwrap();
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, zstd::encode_all(json.as_slice(), 19).unwrap()).unwrap();
            blocks
        } else {
            panic!(
                "No block fixture {}, run the test with {RECORD_ENV_VAR}=1 to download it",
                path.display()
            );
        };

        let (sender, receiver) = mpsc::channel(blocks.len());
        for block in blocks {
            sender.try_send(block).unwrap();
        }
        Ok((tokio::spawn(async { Ok(()) }), receiver))
    }
}

async fn download_from_neardata(
    first_block_inclusive: BlockHeight,
    last_block_exclusive: BlockHeight,
) -> Vec<StreamerMessage> {
    let (handle, mut receiver) = NeardataProvider::mainnet()
        .stream(first_block_inclusive, Some(last_block_exclusive))
        .await
        .unwrap();
    let mut blocks = Vec::new();
    while let Some(block) = receiver.recv().await {
        blocks.push(block);
    }
    handle.await.unwrap().unwrap();
    blocks
}

/// Warm-up blocks only fill the transaction trees, so they only need the transactions and
/// receipts of the trees that the tested blocks use. The rest is most of the fixture size.
fn strip_unused_warm_up_data(blocks: &mut [StreamerMessage], first_tested_block: BlockHeight) {
    let first_tested_block_index =
        blocks.partition_point(|block| block.block.header.height < first_tested_block);
    let (warm_up_blocks, tested_blocks) = blocks.split_at_mut(first_tested_block_index);
    let used_transactions: HashSet<CryptoHash> = tested_blocks
        .iter()
        .flat_map(|block| &block.shards)
        .flat_map(|shard| &shard.receipt_execution_outcomes)
        .map(|receipt| receipt.tx_hash)
        .collect();
    for shard in warm_up_blocks
        .iter_mut()
        .flat_map(|block| &mut block.shards)
    {
        shard
            .receipt_execution_outcomes
            .retain(|receipt| used_transactions.contains(&receipt.tx_hash));
        shard.state_changes.clear();
        if let Some(chunk) = &mut shard.chunk {
            chunk.transactions.retain(|transaction| {
                used_transactions.contains(&transaction.outcome.execution_outcome.id)
            });
            chunk.receipts.clear();
            chunk.local_receipts.clear();
            chunk.instant_receipts.clear();
        }
    }
}

#[derive(Default)]
struct TestIndexer {
    transaction_logs: HashMap<CryptoHash, Vec<TxTransactionEvent>>,
    receipt_logs: HashMap<CryptoHash, Vec<TxReceiptEvent>>,
}

#[async_trait]
impl TxEventHandler for TestIndexer {
    async fn handle_transaction(&mut self, event: TxTransactionEvent) {
        self.transaction_logs
            .entry(event.transaction_id)
            .or_default()
            .push(event);
    }

    async fn handle_receipt(&mut self, event: TxReceiptEvent) {
        self.receipt_logs
            .entry(event.receipt_id)
            .or_default()
            .push(event);
    }

    async fn flush_events(&mut self, _block_height: BlockHeight) {
        // No need to flush in tests
    }
}

#[tokio::test]
async fn handles_transactions() {
    let mut indexer = TxIndexer(TestIndexer::default());

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        IndexerOptions {
            warm_up_blocks: WARM_UP_BLOCKS,
            ..IndexerOptions::default_with_range(BlockRange::Range {
                start_inclusive: 124099140,
                end_exclusive: Some(124099143),
            })
        },
    )
    .await
    .unwrap();

    assert_eq!(
        indexer
            .0
            .transaction_logs
            .get(
                &"5ZkqyN3pfRyfyJg67M6U6yS8xQrb2SnLgaruQ2fyHBUk"
                    .parse::<CryptoHash>()
                    .unwrap()
            )
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn handles_receipts() {
    let mut indexer = TxIndexer(TestIndexer::default());

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        IndexerOptions {
            warm_up_blocks: WARM_UP_BLOCKS,
            ..IndexerOptions::default_with_range(BlockRange::Range {
                start_inclusive: 124099140,
                end_exclusive: Some(124099142),
            })
        },
    )
    .await
    .unwrap();

    assert_eq!(
        indexer
            .0
            .receipt_logs
            .get(
                &"4YCAaFSM4c4S7fUNvXw2fbBjtu3VdTWiaWV4DkDYGNEF"
                    .parse::<CryptoHash>()
                    .unwrap()
            )
            .unwrap()
            .len(),
        1
    );
}
