//! The metadata pool as the loader sees it. Tests replace it.

use std::future::Future;

use denc::Bytes;
use osdc::{ObjectLocator, ObjectOperation, Objecter, OpError, OpReply, OpRequest};

use crate::persistence::StoreError;

pub trait Backend {
    fn operate(
        &self,
        object: &str,
        operation: ObjectOperation,
    ) -> impl Future<Output = Result<OpReply, StoreError>> + Send;
}

pub trait PoolListing {
    type Cursor: Send;
    fn list_pool_page(
        &self,
        cursor: Option<Self::Cursor>,
        max_entries: u32,
        max_bytes: usize,
    ) -> impl Future<Output = Result<PoolPage<Self::Cursor>, osdc::PoolListError>> + Send;
}

pub struct PoolPage<C> {
    pub objects: Vec<osdc::PoolObject>,
    pub next: Option<C>,
}

pub struct RadosPool {
    pub objecter: Objecter,
    pub pool: i64,
}

impl Backend for RadosPool {
    async fn operate(
        &self,
        object: &str,
        operation: ObjectOperation,
    ) -> Result<OpReply, StoreError> {
        let count = operation.ops.len();
        let reply = self
            .objecter
            .operate_checked(OpRequest::new(
                ObjectLocator::new(self.pool),
                Bytes::copy_from_slice(object.as_bytes()),
                operation,
            ))
            .await
            .map_err(|error| match error {
                OpError::Blocklisted => StoreError::Fenced,
                OpError::Rados(-2) | OpError::Rados(-61) => StoreError::MissingState,
                _ => StoreError::Io,
            })?;
        if reply.ops.len() != count {
            return Err(StoreError::Corrupt);
        }
        Ok(reply)
    }
}

impl PoolListing for RadosPool {
    type Cursor = osdc::PoolListCursor;
    async fn list_pool_page(
        &self,
        cursor: Option<Self::Cursor>,
        max_entries: u32,
        max_bytes: usize,
    ) -> Result<PoolPage<Self::Cursor>, osdc::PoolListError> {
        let page = self
            .objecter
            .list_pool_page(
                self.pool,
                osdc::NamespaceScope::All,
                cursor,
                max_entries,
                max_bytes,
            )
            .await?;
        Ok(PoolPage {
            objects: page.objects,
            next: page.next,
        })
    }
}
