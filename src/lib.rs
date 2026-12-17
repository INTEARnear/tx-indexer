pub mod redis_handler;

use async_trait::async_trait;
use inindexer::near_indexer_primitives::{types::BlockHeight, views::ExecutionStatusView};
use inindexer::transaction_trees::TransactionTree;
use inindexer::{Indexer, IndexerExecutionOutcomeWithReceipt, StreamerMessage};
use intear_events::events::transactions::{
    tx_receipt::TxReceiptEvent, tx_transaction::TxTransactionEvent,
};

#[async_trait]
pub trait TxEventHandler: Send + Sync {
    async fn handle_transaction(&mut self, event: TxTransactionEvent);
    async fn handle_receipt(&mut self, event: TxReceiptEvent);

    /// Called after each block
    async fn flush_events(&mut self, block_height: BlockHeight);
}

pub struct TxIndexer<T: TxEventHandler + Send + Sync + 'static>(pub T);

#[async_trait]
impl<T: TxEventHandler + Send + Sync + 'static> Indexer for TxIndexer<T> {
    type Error = String;

    async fn process_receipt(
        &mut self,
        receipt: &IndexerExecutionOutcomeWithReceipt,
        transaction: &TransactionTree,
        _block: &StreamerMessage,
    ) -> Result<(), Self::Error> {
        let receipt = transaction
            .receipt(&receipt.receipt.receipt_id)
            .expect("The tree has the receipts of the block it comes with");
        let receipt_event = TxReceiptEvent {
            block_timestamp_nanosec: receipt.block_timestamp_nanosec,
            block_height: receipt.block_height,
            receipt_id: receipt.receipt.receipt.receipt_id,
            transaction_id: transaction.transaction.outcome.execution_outcome.id,
            predecessor_id: receipt.receipt.receipt.predecessor_id.clone(),
            executor_id: receipt
                .receipt
                .execution_outcome
                .outcome
                .executor_id
                .clone(),
            success: match receipt.receipt.execution_outcome.outcome.status {
                ExecutionStatusView::SuccessValue(_) | ExecutionStatusView::SuccessReceiptId(_) => {
                    Some(true)
                }
                ExecutionStatusView::Failure(_) => Some(false),
                ExecutionStatusView::Unknown => None,
            },
        };
        self.0.handle_receipt(receipt_event).await;
        Ok(())
    }

    async fn process_transaction(
        &mut self,
        transaction: &TransactionTree,
        block: &StreamerMessage,
    ) -> Result<(), Self::Error> {
        // The event has a signed transaction's key, nonce and signature, which external calls don't
        let Some(signed) = transaction.transaction.transaction.as_signed() else {
            return Ok(());
        };
        let transaction_event = TxTransactionEvent {
            block_timestamp_nanosec: block.block.header.timestamp_nanosec as u128,
            block_height: block.block.header.height,
            transaction_id: signed.hash,
            signer_id: signed.signer_id.clone(),
            receiver_id: signed.receiver_id.clone(),
            public_key: signed.public_key.to_string(),
            nonce: signed.nonce,
            priority_fee: None,
            signature: signed.signature.to_string(),
        };
        self.0.handle_transaction(transaction_event).await;
        Ok(())
    }

    async fn process_block_end(&mut self, block: &StreamerMessage) -> Result<(), Self::Error> {
        self.0.flush_events(block.block.header.height).await;
        Ok(())
    }
}
