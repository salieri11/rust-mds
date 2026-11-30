//! Test doubles for fencing and the data OSDs.

pub mod data;

use std::sync::{Arc, Mutex};

#[derive(Clone, Default)]
pub struct Fence {
    pub fail: bool,
    blocked: Arc<Mutex<Vec<denc::EntityAddr>>>,
}
impl crate::fencing::FenceBackend for Fence {
    fn is_blocklisted(&self, addr: &denc::EntityAddr) -> bool {
        self.blocked.lock().unwrap().contains(addr)
    }
    async fn blocklist(&self, addr: &denc::EntityAddr) -> Result<(), String> {
        if self.fail {
            return Err("injected blocklist rejection".into());
        }
        self.blocked.lock().unwrap().push(*addr);
        Ok(())
    }
    async fn latest_epoch(&self) -> Result<u32, String> {
        Ok(9)
    }
    async fn wait_epoch(&self, epoch: u32) -> Result<u32, String> {
        Ok(epoch)
    }
}
