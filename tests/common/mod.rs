//! Test fixtures: an rmodbus Modbus TCP device, a mosquitto broker, TLS
//! certificates, and an MQTT watcher.
#![allow(dead_code)]

use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    thread,
    time::{Duration, Instant},
};

use rmodbus::{
    ModbusFrameBuf, ModbusProto,
    server::{ModbusFrame, storage::ModbusStorageSmall},
};
use rumqttc::{AsyncClient, Event, Incoming, MqttOptions, QoS};
use tokio::{sync::mpsc, task::JoinHandle, time::timeout};

/// Returns a free local TCP port.
pub fn free_port() -> u16 {
    TcpListener::bind(("127.0.0.1", 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// A Modbus TCP device simulated with rmodbus.
///
/// Registers live in `storage`. `writes` counts write frames the device received,
/// and `write_log` holds the first written holding register's value after each
/// write, in arrival order. Setting `down` makes the device drop every connection,
/// like a dead panel.
pub struct RmodbusDevice {
    pub port: u16,
    pub storage: Arc<RwLock<ModbusStorageSmall>>,
    pub writes: Arc<AtomicUsize>,
    pub write_log: Arc<Mutex<Vec<u16>>>,
    pub down: Arc<AtomicBool>,
}

impl RmodbusDevice {
    pub fn start(unit: u8) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let device = Self {
            port,
            storage: Arc::new(RwLock::new(ModbusStorageSmall::default())),
            writes: Arc::new(AtomicUsize::new(0)),
            write_log: Arc::new(Mutex::new(Vec::new())),
            down: Arc::new(AtomicBool::new(false)),
        };
        let (storage, writes, log, down) = (
            Arc::clone(&device.storage),
            Arc::clone(&device.writes),
            Arc::clone(&device.write_log),
            Arc::clone(&device.down),
        );
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                if down.load(SeqCst) {
                    drop(stream);
                    continue;
                }
                let (storage, writes, log, down) = (
                    Arc::clone(&storage),
                    Arc::clone(&writes),
                    Arc::clone(&log),
                    Arc::clone(&down),
                );
                thread::spawn(move || serve(stream, unit, &storage, &writes, &log, &down));
            }
        });
        device
    }

    pub fn set_holding(&self, address: usize, value: u16) {
        self.storage.write().unwrap().holdings[address] = value;
    }

    pub fn coil(&self, address: usize) -> bool {
        self.storage.read().unwrap().coils[address]
    }
}

fn serve(
    mut stream: TcpStream,
    unit: u8,
    storage: &RwLock<ModbusStorageSmall>,
    writes: &AtomicUsize,
    log: &Mutex<Vec<u16>>,
    down: &AtomicBool,
) {
    loop {
        let mut buf: ModbusFrameBuf = [0; 256];
        let mut response = Vec::new();
        if down.load(SeqCst) || stream.read(&mut buf).unwrap_or(0) == 0 {
            return;
        }
        let mut frame = ModbusFrame::new(unit, &buf, ModbusProto::TcpUdp, &mut response);
        if frame.parse().is_err() {
            return;
        }
        if frame.processing_required {
            let result = if frame.readonly {
                frame.process_read(&*storage.read().unwrap())
            } else {
                writes.fetch_add(1, SeqCst);
                let mut storage = storage.write().unwrap();
                let result = frame.process_write(&mut *storage);
                log.lock()
                    .unwrap()
                    .push(storage.holdings[frame.reg as usize]);
                result
            };
            if result.is_err() {
                return;
            }
        }
        if frame.response_required {
            frame.finalize_response().unwrap();
            if stream.write_all(&response).is_err() {
                return;
            }
        }
    }
}

/// Paths of a test CA and a `localhost` server certificate signed by it.
pub struct TestCerts {
    pub dir: PathBuf,
    pub ca: PathBuf,
    pub server_cert: PathBuf,
    pub server_key: PathBuf,
}

impl TestCerts {
    pub fn generate(name: &str) -> Self {
        use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};

        let dir = std::env::temp_dir().join(format!(
            "modbus_mqtt_bridge_certs_{name}_{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = CertifiedIssuer::self_signed(ca_params, KeyPair::generate().unwrap()).unwrap();

        let server_key = KeyPair::generate().unwrap();
        let server = CertificateParams::new(vec!["localhost".to_string()])
            .unwrap()
            .signed_by(&server_key, &ca)
            .unwrap();

        let certs = Self {
            ca: dir.join("ca.pem"),
            server_cert: dir.join("server.pem"),
            server_key: dir.join("server.key"),
            dir,
        };
        std::fs::write(&certs.ca, ca.pem()).unwrap();
        std::fs::write(&certs.server_cert, server.pem()).unwrap();
        std::fs::write(&certs.server_key, server_key.serialize_pem()).unwrap();
        certs
    }
}

/// A mosquitto broker with a plain listener and, optionally, a TLS listener.
pub struct Broker {
    child: Child,
    pub port: u16,
    pub tls_port: Option<u16>,
    _conf: PathBuf,
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Broker {
    pub async fn start(name: &str, tls: Option<&TestCerts>) -> Self {
        let port = free_port();
        let mut conf = format!("allow_anonymous true\nlistener {port} 127.0.0.1\n");
        let tls_port = tls.map(|certs| {
            let tls_port = free_port();
            conf.push_str(&format!(
                "listener {tls_port} 127.0.0.1\ncafile {}\ncertfile {}\nkeyfile {}\n",
                certs.ca.display(),
                certs.server_cert.display(),
                certs.server_key.display()
            ));
            tls_port
        });
        let conf_path = std::env::temp_dir().join(format!(
            "modbus_mqtt_bridge_mosquitto_{name}_{}.conf",
            std::process::id()
        ));
        std::fs::write(&conf_path, conf).unwrap();
        let child = Command::new("mosquitto")
            .arg("-c")
            .arg(&conf_path)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("install mosquitto before running this test");
        let broker = Self {
            child,
            port,
            tls_port,
            _conf: conf_path,
        };
        for listener in [Some(port), tls_port].into_iter().flatten() {
            wait_for_port(listener).await;
        }
        broker
    }
}

pub async fn wait_for_port(port: u16) {
    timeout(Duration::from_secs(5), async {
        while tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("port did not open");
}

/// An MQTT subscriber that collects `(topic, payload, retain)` messages.
pub struct Watcher {
    pub client: AsyncClient,
    rx: mpsc::UnboundedReceiver<(String, String, bool)>,
    task: JoinHandle<()>,
}

impl Drop for Watcher {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Watcher {
    pub async fn start(name: &str, port: u16, filter: &str) -> Self {
        let (client, mut events) = AsyncClient::new(MqttOptions::new(name, "127.0.0.1", port), 16);
        client.subscribe(filter, QoS::AtLeastOnce).await.unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            loop {
                match events.poll().await {
                    Ok(Event::Incoming(Incoming::Publish(publish))) => {
                        let payload = String::from_utf8_lossy(&publish.payload).into_owned();
                        let _ = tx.send((publish.topic, payload, publish.retain));
                    }
                    Ok(_) => {}
                    Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
                }
            }
        });
        Self { client, rx, task }
    }

    /// Waits for a message on `topic` whose payload satisfies `accept`.
    pub async fn wait_for(
        &mut self,
        topic: &str,
        within: Duration,
        accept: impl Fn(&str) -> bool,
    ) -> (String, bool) {
        let deadline = Instant::now() + within;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match timeout(left, self.rx.recv()).await {
                Ok(Some((got, payload, retain))) if got == topic && accept(&payload) => {
                    return (payload, retain);
                }
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => panic!("no matching message on '{topic}' within {within:?}"),
            }
        }
    }
}

/// Runs `bridge::run` on its own Tokio runtime, so `kill` drops every task and
/// socket at once, the way a crashed process would (no MQTT DISCONNECT is sent).
pub struct BridgeProcess {
    stop: Option<std::sync::mpsc::Sender<()>>,
    thread: Option<thread::JoinHandle<()>>,
}

impl BridgeProcess {
    pub fn start(config: modbus_mqtt_bridge::config::AppConfig) -> Self {
        let (stop, stopped) = std::sync::mpsc::channel::<()>();
        let thread = thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            runtime.spawn(modbus_mqtt_bridge::bridge::run(config));
            let _ = stopped.recv();
            runtime.shutdown_background();
        });
        Self {
            stop: Some(stop),
            thread: Some(thread),
        }
    }

    pub fn kill(&mut self) {
        drop(self.stop.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for BridgeProcess {
    fn drop(&mut self) {
        self.kill();
    }
}
