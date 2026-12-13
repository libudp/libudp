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
use crate::utils::EventManagerProvider;
use crate::utils::cache::ChannelCacheView;
use crate::utils::concurrent::ScheduledThreadPoolExecutor;
use crate::utils::config::{SocketConfig, ThreadingConfig};
use crate::{ManagerBase, ManagerType};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::mpsc::Receiver;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use typedmap::TypedDashMap;

/// The core of libudp. Acts as a manager for the channel of a UDP socket. All parts of the API can be accessed
/// starting from this struct.
///
/// To create new instances use the [`DefaultSocketManagerBuilder`](crate::DefaultSocketManagerBuilder).
#[derive(Clone)]
pub struct SocketManager {
    threading_config: ThreadingConfig,
    socket_config: SocketConfig,
    address: SocketAddr,
    provider: EventManagerProvider,
    context_map: Arc<OnceLock<TypedDashMap>>,
    channel_cache: Arc<ChannelCacheView>,
}

impl SocketManager {
    pub(crate) fn new(
        threading_config: ThreadingConfig,
        socket_config: SocketConfig,
        address: SocketAddr,
        provider: EventManagerProvider,
    ) -> Self {
        Self {
            threading_config,
            socket_config,
            address,
            provider,
            context_map: Arc::default(),
            channel_cache: Arc::default(),
        }
    }

    /// This value is the local address the socket is bound to.
    ///
    /// If the socket was requested with port `0`, this has the port that the operating system assigned.
    pub fn local_address(&self) -> SocketAddr {
        self.address
    }

    /// This value is the peer address the socket is connected to, or `None` if not connected.
    pub fn remote_address(&self) -> Option<SocketAddr> {
        self.socket_config.remote_address()
    }

    /// Used to determine whether or not `SO_REUSEPORT` is set on the socket.
    pub fn is_address_shared(&self) -> bool {
        self.socket_config.is_address_shared()
    }

    /// Used to determine whether or not `SO_BROADCAST` is set on the socket.
    pub fn is_broadcast_enabled(&self) -> bool {
        self.socket_config.is_broadcast_enabled()
    }

    /// The topic groups that the socket joined once it was bound.
    ///
    /// The topic groups that a channel joins or leaves later are not included, see
    /// [`DatagramChannel::joined_topic_groups`].
    ///
    /// [`DatagramChannel::joined_topic_groups`]: crate::entities::channel::middleman::DatagramChannel::joined_topic_groups
    pub fn topic_groups(&self) -> &[IpAddr] {
        self.socket_config.topic_groups()
    }

    /// Gets the index of the network interface used for the topic groups, or `None` for the interface of the operating
    /// system.
    pub fn network_interface(&self) -> Option<u32> {
        self.socket_config.network_interface()
    }

    /// Gets the value of the `IP_MULTICAST_TTL` and `IPV6_MULTICAST_HOPS` options used for the socket, or `None` for
    /// the value of the operating system.
    pub fn max_age(&self) -> Option<u32> {
        self.socket_config.max_age()
    }

    /// Used to determine whether or not `IP_MULTICAST_LOOP` and `IPV6_MULTICAST_LOOP` are set on the socket.
    pub fn is_loopback_enabled(&self) -> bool {
        self.socket_config.is_loopback_enabled()
    }

    pub(crate) fn provider(&self) -> &EventManagerProvider {
        &self.provider
    }
}

impl ManagerBase for SocketManager {
    fn manager_type(&self) -> ManagerType {
        ManagerType::Socket
    }

    fn socket_pool(&self) -> &ScheduledThreadPoolExecutor {
        self.threading_config.socket_pool()
    }

    fn buffer_size(&self) -> usize {
        self.threading_config.buffer_size()
    }

    fn threshold(&self) -> usize {
        self.threading_config.threshold()
    }

    fn large_threshold(&self) -> usize {
        self.threading_config.large_threshold()
    }

    fn shutdown_timeout(&self) -> Duration {
        self.threading_config.shutdown_timeout()
    }

    fn chunk_limit(&self) -> usize {
        self.threading_config.chunk_limit()
    }

    fn packet_limit(&self) -> usize {
        self.threading_config.packet_limit()
    }

    fn is_power_suppressed_enabled(&self) -> bool {
        self.threading_config.is_power_suppressed_enabled()
    }

    fn receive_buffer_size(&self) -> Option<usize> {
        self.socket_config.receive_buffer_size()
    }

    fn send_buffer_size(&self) -> Option<usize> {
        self.socket_config.send_buffer_size()
    }

    fn afk_timeout(&self) -> Option<Duration> {
        self.socket_config.afk_timeout()
    }

    fn timeout(&self) -> Duration {
        self.socket_config.timeout()
    }

    fn context_map(&self) -> &TypedDashMap {
        self.context_map.get_or_init(TypedDashMap::new)
    }

    fn channel_cache(&self) -> &ChannelCacheView {
        &self.channel_cache
    }

    fn channels<N: 'static, P: 'static>(&self) -> Vec<ThreadChannel<N, P>> {
        self.channel_cache.to_vec()
    }

    fn channel_by_id<N: 'static, P: 'static>(&self, id: u64) -> Option<ThreadChannel<N, P>> {
        self.channel_cache.element_by_id(id)
    }

    fn shutdown(&self) {
        self.threading_config.shutdown()
    }

    fn shutdown_now(&self) -> io::Result<()> {
        self.threading_config.shutdown_now()
    }

    fn await_shutdown(&self, timeout: Duration) -> bool {
        self.threading_config.await_shutdown(timeout)
    }
}

pub(crate) fn sync(data: Receiver<io::Result<()>>) -> io::Result<()> {
    data.recv()
        .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))?
}
