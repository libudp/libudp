/*
 * Copyright 2026 Ada Morgan, John Regan and the libudp contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

use crate::entities::channel::concrete::ThreadChannel;
#[cfg(unix)]
use crate::unix::DirectManager;
use crate::utils::cache::ChannelCacheView;
use crate::utils::concurrent::ScheduledThreadPoolExecutor;
use crate::utils::{Buffer, EventManagerProxy, EventQueue};
use crate::{ManagerBase, ManagerType, Message, SocketManager};
use std::cell::RefCell;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::rc::Rc;
use std::time::Duration;
use typedmap::TypedDashMap;

/// The manager of a channel.
#[derive(Clone)]
#[non_exhaustive]
pub enum Manager {
    /// The channel is handled by a [`SocketManager`].
    Socket(SocketManager),
    /// The channel is handled by a [`DirectManager`].
    #[cfg(unix)]
    Unix(DirectManager),
}

impl Manager {
    pub(crate) fn local_address(&self) -> Option<SocketAddr> {
        match self {
            Self::Socket(manager) => Some(manager.local_address()),
            #[cfg(unix)]
            Self::Unix(_) => None,
        }
    }

    pub(crate) fn remote_address(&self) -> Option<SocketAddr> {
        match self {
            Self::Socket(manager) => manager.remote_address(),
            #[cfg(unix)]
            Self::Unix(_) => None,
        }
    }

    pub(crate) fn topic_groups(&self) -> &[IpAddr] {
        match self {
            Self::Socket(manager) => manager.topic_groups(),
            #[cfg(unix)]
            Self::Unix(_) => &[],
        }
    }

    pub(crate) fn network_interface(&self) -> Option<u32> {
        match self {
            Self::Socket(manager) => manager.network_interface(),
            #[cfg(unix)]
            Self::Unix(_) => None,
        }
    }

    pub(crate) fn proxy(
        &self,
        buffer: &Rc<RefCell<Buffer>>,
        thread_channel: &ThreadChannel<Message, Message>,
        inbound: &Rc<EventQueue<Message>>,
    ) -> Rc<dyn EventManagerProxy> {
        let provider = match self {
            Self::Socket(manager) => manager.provider(),
            #[cfg(unix)]
            Self::Unix(manager) => manager.provider(),
        };
        provider(self, buffer, thread_channel, inbound)
    }
}

impl ManagerBase for Manager {
    fn manager_type(&self) -> ManagerType {
        match self {
            Self::Socket(manager) => manager.manager_type(),
            #[cfg(unix)]
            Self::Unix(manager) => manager.manager_type(),
        }
    }

    fn socket_pool(&self) -> &ScheduledThreadPoolExecutor {
        match self {
            Self::Socket(manager) => manager.socket_pool(),
            #[cfg(unix)]
            Self::Unix(manager) => manager.socket_pool(),
        }
    }

    fn buffer_size(&self) -> usize {
        match self {
            Self::Socket(manager) => manager.buffer_size(),
            #[cfg(unix)]
            Self::Unix(manager) => manager.buffer_size(),
        }
    }

    fn threshold(&self) -> usize {
        match self {
            Self::Socket(manager) => manager.threshold(),
            #[cfg(unix)]
            Self::Unix(manager) => manager.threshold(),
        }
    }

    fn large_threshold(&self) -> usize {
        match self {
            Self::Socket(manager) => manager.large_threshold(),
            #[cfg(unix)]
            Self::Unix(manager) => manager.large_threshold(),
        }
    }

    fn shutdown_timeout(&self) -> Duration {
        match self {
            Self::Socket(manager) => manager.shutdown_timeout(),
            #[cfg(unix)]
            Self::Unix(manager) => manager.shutdown_timeout(),
        }
    }

    fn chunk_limit(&self) -> usize {
        match self {
            Self::Socket(manager) => manager.chunk_limit(),
            #[cfg(unix)]
            Self::Unix(manager) => manager.chunk_limit(),
        }
    }

    fn packet_limit(&self) -> usize {
        match self {
            Self::Socket(manager) => manager.packet_limit(),
            #[cfg(unix)]
            Self::Unix(manager) => manager.packet_limit(),
        }
    }

    fn is_power_suppressed_enabled(&self) -> bool {
        match self {
            Self::Socket(manager) => manager.is_power_suppressed_enabled(),
            #[cfg(unix)]
            Self::Unix(manager) => manager.is_power_suppressed_enabled(),
        }
    }

    fn receive_buffer_size(&self) -> Option<usize> {
        match self {
            Self::Socket(manager) => manager.receive_buffer_size(),
            #[cfg(unix)]
            Self::Unix(manager) => manager.receive_buffer_size(),
        }
    }

    fn send_buffer_size(&self) -> Option<usize> {
        match self {
            Self::Socket(manager) => manager.send_buffer_size(),
            #[cfg(unix)]
            Self::Unix(manager) => manager.send_buffer_size(),
        }
    }

    fn afk_timeout(&self) -> Option<Duration> {
        match self {
            Self::Socket(manager) => manager.afk_timeout(),
            #[cfg(unix)]
            Self::Unix(manager) => manager.afk_timeout(),
        }
    }

    fn timeout(&self) -> Duration {
        match self {
            Self::Socket(manager) => manager.timeout(),
            #[cfg(unix)]
            Self::Unix(manager) => manager.timeout(),
        }
    }

    fn context_map(&self) -> &TypedDashMap {
        match self {
            Self::Socket(manager) => manager.context_map(),
            #[cfg(unix)]
            Self::Unix(manager) => manager.context_map(),
        }
    }

    fn channel_cache(&self) -> &ChannelCacheView {
        match self {
            Self::Socket(manager) => manager.channel_cache(),
            #[cfg(unix)]
            Self::Unix(manager) => manager.channel_cache(),
        }
    }

    fn channels<N: 'static, P: 'static>(&self) -> Vec<ThreadChannel<N, P>> {
        match self {
            Self::Socket(manager) => manager.channels(),
            #[cfg(unix)]
            Self::Unix(manager) => manager.channels(),
        }
    }

    fn channel_by_id<N: 'static, P: 'static>(&self, id: u64) -> Option<ThreadChannel<N, P>> {
        match self {
            Self::Socket(manager) => manager.channel_by_id(id),
            #[cfg(unix)]
            Self::Unix(manager) => manager.channel_by_id(id),
        }
    }

    fn shutdown(&self) {
        match self {
            Self::Socket(manager) => manager.shutdown(),
            #[cfg(unix)]
            Self::Unix(manager) => manager.shutdown(),
        }
    }

    fn shutdown_now(&self) -> io::Result<()> {
        match self {
            Self::Socket(manager) => manager.shutdown_now(),
            #[cfg(unix)]
            Self::Unix(manager) => manager.shutdown_now(),
        }
    }

    fn await_shutdown(&self, timeout: Duration) -> bool {
        match self {
            Self::Socket(manager) => manager.await_shutdown(timeout),
            #[cfg(unix)]
            Self::Unix(manager) => manager.await_shutdown(timeout),
        }
    }
}
