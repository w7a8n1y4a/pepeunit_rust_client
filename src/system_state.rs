use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};
use sysinfo::{CpuRefreshKind, MemoryRefreshKind, RefreshKind, System};

use crate::{Result, Settings};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SystemState {
    pub millis: u64,
    pub mem_free: u64,
    pub mem_alloc: u64,
    pub freq: u64,
    pub pu_commit_version: String,
}

impl SystemState {
    pub(crate) async fn collect(settings: Arc<Settings>) -> Result<Self> {
        Ok(tokio::task::spawn_blocking(move || {
            let system = System::new_with_specifics(
                RefreshKind::nothing()
                    .with_memory(MemoryRefreshKind::nothing().with_ram())
                    .with_cpu(CpuRefreshKind::nothing().with_frequency()),
            );
            let mem_free = system.available_memory();
            let frequencies = system
                .cpus()
                .iter()
                .map(sysinfo::Cpu::frequency)
                .filter(|&frequency| frequency > 0);
            let (total, count) = frequencies.fold((0, 0), |(sum, count), hz| (sum + hz, count + 1));
            let freq = (total * 1_000_000_u64)
                .checked_div(count)
                .unwrap_or_default();
            let millis = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis();
            Self {
                millis: u64::try_from(millis).unwrap_or(u64::MAX),
                mem_free,
                mem_alloc: system.total_memory().saturating_sub(mem_free),
                freq,
                pu_commit_version: settings.pu_commit_version.clone(),
            }
        })
        .await?)
    }
}
