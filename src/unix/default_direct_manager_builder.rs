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

use crate::DefaultSocketManagerBuilder;
use crate::events::Sealed;
use crate::hooks::ListenerAdapter;
use crate::requests::BufferedSink;
use crate::unix::DirectManager;
use crate::utils::concurrent::ScheduledThreadPoolExecutor;
use crate::utils::{EventManager, InterfacedEventManager};
use std::any::Any;
use std::io;
use std::rc::Rc;
use std::time::Duration;

/// Used to create new instances of [`DirectManager`].
pub struct DefaultDirectManagerBuilder<P = Rc<BufferedSink>>(DefaultSocketManagerBuilder<P>);

impl Default for DefaultDirectManagerBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl DefaultDirectManagerBuilder {
    /// Creates a [`DefaultDirectManagerBuilder`] with recommended default settings.
    ///
    /// Note that these defaults can potentially change in the future.
    pub fn new() -> Self {
        Self(DefaultSocketManagerBuilder::new())
    }
}

impl<P: EventManager> DefaultDirectManagerBuilder<P> {
    /// Sets value for the `SO_RCVBUF` option on the sockets.
    ///
    /// Changes the size of the operating system's receive buffer associated with each socket.
    ///
    /// Default: `None` (the value of the operating system)
    pub fn set_receive_buffer_size(self, receive_buffer_size: usize) -> Self {
        Self(self.0.set_receive_buffer_size(receive_buffer_size))
    }

    /// Sets value for the `SO_SNDBUF` option on the sockets.
    ///
    /// Changes the size of the operating system's send buffer associated with each socket.
    ///
    /// Default: `None` (the value of the operating system)
    pub fn set_send_buffer_size(self, send_buffer_size: usize) -> Self {
        Self(self.0.set_send_buffer_size(send_buffer_size))
    }

    /// Sets the size, in bytes, of the buffer used to read messages.
    ///
    /// Every read uses this size. A message that is larger is cut off.
    ///
    /// Default: `4096`
    pub fn set_buffer_size(self, buffer_size: usize) -> Self {
        Self(self.0.set_buffer_size(buffer_size))
    }

    /// Decides the total number of queued bytes at which a channel in slow mode should leave slow mode.
    ///
    /// Once the write buffer of the channel drops below this threshold, a [`ChannelUpdateSlowmodeEvent`] is fired
    /// again. See [`set_large_threshold`](Self::set_large_threshold).
    ///
    /// Default: `32768`
    ///
    /// [`ChannelUpdateSlowmodeEvent`]: crate::events::channel::update::ChannelUpdateSlowmodeEvent
    pub fn set_threshold(self, threshold: usize) -> Self {
        Self(self.0.set_threshold(threshold))
    }

    /// Decides the total number of queued bytes at which a channel should start to use slow mode.
    ///
    /// Once the write buffer of the channel exceeds this threshold, a [`ChannelUpdateSlowmodeEvent`] is fired.
    ///
    /// Default: `65536`
    ///
    /// [`ChannelUpdateSlowmodeEvent`]: crate::events::channel::update::ChannelUpdateSlowmodeEvent
    pub fn set_large_threshold(self, large_threshold: usize) -> Self {
        Self(self.0.set_large_threshold(large_threshold))
    }

    /// Sets the maximum time that [`ManagerBase::shutdown`] and a closed channel wait for pending messages, before
    /// the sockets are closed and the pool is shut down.
    ///
    /// Default: `15` seconds
    ///
    /// [`ManagerBase::shutdown`]: crate::ManagerBase::shutdown
    pub fn set_shutdown_timeout(self, shutdown_timeout: Duration) -> Self {
        Self(self.0.set_shutdown_timeout(shutdown_timeout))
    }

    /// Sets the maximum number of messages to read per read loop.
    ///
    /// Default: `16`
    pub fn set_chunk_limit(self, chunk_limit: usize) -> Self {
        Self(self.0.set_chunk_limit(chunk_limit))
    }

    /// Sets the maximum number of messages taken from the write buffer at once.
    ///
    /// Default: `1024`
    pub fn set_packet_limit(self, packet_limit: usize) -> Self {
        Self(self.0.set_packet_limit(packet_limit))
    }

    /// Sets the AFK timeout of the channels.
    ///
    /// A [`ChannelTimeoutEvent`] is fired after each period of this length without read or write.
    ///
    /// Default: `None` (disabled)
    ///
    /// [`ChannelTimeoutEvent`]: crate::events::channel::ChannelTimeoutEvent
    pub fn set_afk_timeout(self, afk_timeout: Duration) -> Self {
        Self(self.0.set_afk_timeout(afk_timeout))
    }

    /// Sets the maximum time that the listeners of a closed channel may still handle the remaining events.
    ///
    /// The time starts with the [`ChannelDisconnectEvent`], after it the processing is cancelled.
    ///
    /// Default: `30` seconds
    ///
    /// [`ChannelDisconnectEvent`]: crate::events::channel::ChannelDisconnectEvent
    pub fn set_timeout(self, timeout: Duration) -> Self {
        Self(self.0.set_timeout(timeout))
    }

    /// Sets the [`ScheduledThreadPoolExecutor`] that should be used for the sockets.
    ///
    /// Only change this pool if you know what you're doing.
    ///
    /// Default: Shared [`ScheduledThreadPoolExecutor`] with (`2 *` [`available_parallelism`]) shards.
    ///
    /// [`available_parallelism`]: std::thread::available_parallelism
    pub fn set_socket_pool(self, socket_pool: ScheduledThreadPoolExecutor) -> Self {
        Self(self.0.set_socket_pool(socket_pool))
    }

    /// Adds the listener to the list of listeners that will be used to populate the [`DirectManager`] object.
    ///
    /// Each channel uses its own clone of the listener. Listeners are called in the order they are added.
    pub fn add_event_listener<L, O, E, N>(
        self,
        listener: L,
    ) -> DefaultDirectManagerBuilder<InterfacedEventManager<P, L, O, E, N>>
    where
        L: ListenerAdapter<P::Output, O, E, N, P::Input> + Clone + Sync + 'static,
        O: Any + Send,
        E: ?Sized + Sealed,
        N: Any + Send,
    {
        DefaultDirectManagerBuilder(self.0.add_event_listener(listener))
    }

    /// Adds the provided listener provider to the list of listener providers that will be used to create listeners.
    ///
    /// On channel creation the provider must return a listener, which will be used, along all other listeners, to
    /// populate the listeners of that channel.
    pub fn add_event_listener_provider<F, L, O, E, N>(
        self,
        provider: F,
    ) -> DefaultDirectManagerBuilder<InterfacedEventManager<P, L, O, E, N>>
    where
        F: Fn() -> L + Send + Sync + 'static,
        L: ListenerAdapter<P::Output, O, E, N, P::Input> + 'static,
        O: Any + Send,
        E: ?Sized + Sealed,
        N: Any + Send,
    {
        DefaultDirectManagerBuilder(self.0.add_event_listener_provider(provider))
    }

    /// Builds a new [`DirectManager`] instance.
    ///
    /// # Errors
    ///
    /// Fails with [`InvalidInput`] if no listener was added, or if the default socket pool cannot be created.
    ///
    /// [`InvalidInput`]: io::ErrorKind::InvalidInput
    pub fn build(self) -> io::Result<DirectManager> {
        let (threading_config, socket_config, provider) = self.0.configure()?;
        Ok(DirectManager::new(
            threading_config,
            socket_config,
            provider,
        ))
    }
}
