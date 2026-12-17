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
use crate::handle::{self, socket};
use crate::socket_manager::sync;
use crate::utils::EventManagerProvider;
use crate::utils::cache::ChannelCacheView;
use crate::utils::concurrent::ScheduledThreadPoolExecutor;
use crate::utils::config::{SocketConfig, ThreadingConfig};
use crate::{Manager, ManagerBase, ManagerType};
use std::io;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use typedmap::TypedDashMap;

/// Acts as a manager for all channels of Unix domain sockets. All parts of the API can be accessed starting from this
/// struct.
///
/// To create new instances use the [`DefaultDirectManagerBuilder`](crate::unix::DefaultDirectManagerBuilder).
#[derive(Clone)]
pub struct DirectManager {
    threading_config: ThreadingConfig,
    socket_config: SocketConfig,
    provider: EventManagerProvider,
    context_map: Arc<OnceLock<TypedDashMap>>,
    channel_cache: Arc<ChannelCacheView>,
}

impl DirectManager {
    pub(crate) fn new(
        threading_config: ThreadingConfig,
        socket_config: SocketConfig,
        provider: EventManagerProvider,
    ) -> Self {
        Self {
            threading_config,
            socket_config,
            provider,
            context_map: Arc::default(),
            channel_cache: Arc::default(),
        }
    }

    pub(crate) fn provider(&self) -> &EventManagerProvider {
        &self.provider
    }

    /// Creates a new socket, which will be bound to the specified path, with a new channel.
    ///
    /// The address of a message received by the channel is the path of the sender, a reply is sent to it.
    ///
    /// # Errors
    ///
    /// Returns an error if the socket could not be bound, for example because the path already exists.
    pub fn bind<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        let socket = socket::unix(path.as_ref(), &self.socket_config)?;
        let pool = self.socket_pool().provide();
        sync(handle::bind(pool, socket, Manager::Unix(self.clone())))
    }
}

impl ManagerBase for DirectManager {
    fn manager_type(&self) -> ManagerType {
        ManagerType::Unix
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Message;
    use crate::entities::channel::middleman::DatagramChannel;
    use crate::hooks::{EventListener, ListenerAdapter};
    use crate::requests::sockactions::SocketAction;
    use crate::unix::DefaultDirectManagerBuilder;
    use std::os::unix::net::UnixDatagram;
    use std::path::PathBuf;
    use std::{fs, process};

    #[derive(Clone)]
    struct EchoAdapter;

    impl EventListener<Message, Message> for EchoAdapter {}

    impl ListenerAdapter<Message, Message> for EchoAdapter {
        async fn on_message_received(
            &mut self,
            channel: &mut DatagramChannel<Message, Message>,
            message: Message,
        ) -> io::Result<()> {
            channel.send_message(message).complete()
        }

        async fn write(
            &mut self,
            channel: &mut DatagramChannel<Message, Message>,
            message: Message,
        ) -> io::Result<()> {
            channel.write(message)
        }
    }

    fn path(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("libudp-{}-{name}.sock", process::id()));
        fs::remove_file(&path).ok();
        path
    }

    #[test]
    fn bind() {
        exchange(ScheduledThreadPoolExecutor::new(1, 64).unwrap(), "bind");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn epoll() {
        let factory = crate::handle::CompletionService::epoll_factory();
        exchange(
            ScheduledThreadPoolExecutor::with_factory(1, 64, factory).unwrap(),
            "epoll",
        );
    }

    fn exchange(pool: ScheduledThreadPoolExecutor, name: &str) {
        let server = path(&format!("{name}-server"));
        let manager = DefaultDirectManagerBuilder::new()
            .set_socket_pool(pool)
            .add_event_listener(EchoAdapter)
            .build()
            .unwrap();
        manager.bind(&server).unwrap();
        assert!(manager.bind(&server).is_err());
        assert_eq!(manager.manager_type(), ManagerType::Unix);
        let channel = &manager.channels::<Message, Message>()[0];
        assert_eq!(channel.local_address(), None);

        let client = path(&format!("{name}-client"));
        let socket = UnixDatagram::bind(&client).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        socket.send_to(b"ping", &server).unwrap();
        let mut data = [0; 16];
        let (length, sender) = socket.recv_from(&mut data).unwrap();
        assert_eq!(&data[..length], b"ping");
        assert_eq!(sender.as_pathname(), Some(server.as_path()));

        manager.shutdown_now().unwrap();
        fs::remove_file(server).ok();
        fs::remove_file(client).ok();
    }
}
