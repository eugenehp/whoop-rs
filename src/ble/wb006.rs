//! The Bluetooth layer over `webbluetooth` (and, in a browser,
//! `webbluetooth-wasm`) 0.0.6. See [`super`] for the contract.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::{Context, Result};
use uuid::Uuid;
use webbluetooth::chooser::{Candidate, FirstMatch};
use webbluetooth::stream::{select_all, BoxStream, StreamExt};
use webbluetooth::{
    Bluetooth, BluetoothDevice, DeviceFilter, DisconnectEvents, Grant, LeScanOptions,
    RemoteGattCharacteristic, RemoteGattServer, RemoteGattService, RequestDeviceOptions,
};

use super::{Filter, Sighting};
use crate::platform;

// The adapter session is `Bluetooth::shared()`: one per process, cloned by
// every caller. It has to be shared, because a device is only usable through
// the session that found it, and a caller may well scan with one client and
// connect with another.
//
// `Uuid`s are passed to webbluetooth as they are, without conversion, through
// its `uuid` feature.

fn device_filter(filter: &Filter) -> Result<DeviceFilter> {
    let mut f = DeviceFilter::new();
    if let Some(service) = filter.service {
        f = f.service(service)?;
    }
    if let Some(prefix) = &filter.name_prefix {
        f = f.name_prefix(prefix);
    }
    Ok(f)
}

/// What a grant covers: `services`, and no manufacturer data.
///
/// A Web Bluetooth grant covers exactly the services it lists, and
/// `get_primary_service` refuses everything else.
fn grant(services: &[Uuid]) -> Result<Grant> {
    let mut grant = Grant::new();
    for &service in services {
        grant = grant.service(service)?;
    }
    Ok(grant)
}

// ── Adapter ───────────────────────────────────────────────────────────────────

/// Waits for the adapter's first state report.
pub(crate) async fn ready() -> Result<()> {
    Bluetooth::shared()
        .availability()
        .await
        .context("Bluetooth is not usable")?;
    Ok(())
}

/// Scan options matching any of `filters`.
fn scan_options(filters: &[Filter]) -> Result<LeScanOptions> {
    let mut options = LeScanOptions::new();
    for filter in filters {
        options = options.filter(device_filter(filter)?);
    }
    Ok(options)
}

/// The first device matching any of `filters` to advertise, granted
/// `services`.
///
/// `FirstMatch` returns as soon as something matching advertises, so
/// `timeout` is a deadline rather than a fixed scan window. In a browser this
/// is the page's device chooser.
pub(crate) async fn request_first(
    filters: &[Filter],
    services: &[Uuid],
    timeout: Duration,
) -> Result<Device> {
    let mut options = RequestDeviceOptions::new();
    for filter in filters {
        options = options.filter(device_filter(filter)?);
    }
    for &service in services {
        options = options.optional_service(service)?;
    }
    let chooser = FirstMatch::with_timeout(timeout);
    let device = Bluetooth::shared()
        .request_device_with(options, &chooser)
        .await?;
    Ok(Device(device))
}

// ── Sightings ─────────────────────────────────────────────────────────────────
//
// For a crate that matches on more than a scan filter can say (a substring of
// the name, manufacturer data), and so takes every advertisement in, merges
// them per device, and decides afterwards.

fn sighting(candidate: &Candidate) -> Sighting {
    let adv = &candidate.advertisement;
    Sighting {
        id: candidate.id.clone(),
        name: candidate.name.clone().or_else(|| adv.local_name.clone()),
        services: adv
            .service_uuids
            .iter()
            .chain(&adv.overflow_service_uuids)
            .map(|u| Uuid::from(*u))
            .collect(),
    }
}

/// Advertisements matching any of `filters`, or every one when there are
/// none; repeats kept, so a name or manufacturer data sent in a later packet
/// is not lost.
fn sighting_options(filters: &[Filter]) -> Result<LeScanOptions> {
    let options = if filters.is_empty() {
        LeScanOptions::accept_all_advertisements()
    } else {
        scan_options(filters)?
    };
    Ok(options.keep_repeated_devices(true))
}

/// Every device seen in `window`, its advertisements merged.
pub(crate) async fn sightings(filters: &[Filter], window: Duration) -> Result<Vec<Sighting>> {
    let mut scan = Bluetooth::shared()
        .request_le_scan(sighting_options(filters)?)
        .await?;
    let mut seen: BTreeMap<String, Candidate> = BTreeMap::new();
    let _ = platform::timeout(window, async {
        while let Some(candidate) = scan.next().await {
            match seen.get_mut(&candidate.id) {
                Some(known) => known.merge(candidate),
                None => {
                    seen.insert(candidate.id.clone(), candidate);
                }
            }
        }
    })
    .await;
    scan.stop(); // stop the radio before connecting to anything
    Ok(seen.values().map(sighting).collect())
}

/// A device known by its id, found again without a scan.
pub(crate) async fn adopt(id: &str, services: &[Uuid]) -> Result<Device> {
    let device = Bluetooth::shared()
        .adopt_device(id, grant(services)?)
        .await?;
    Ok(Device(device))
}

// ── Device and GATT ───────────────────────────────────────────────────────────

#[derive(Clone, Debug)]
pub(crate) struct Device(BluetoothDevice);

impl Device {
    pub fn id(&self) -> String {
        self.0.id().to_owned()
    }

    pub fn name(&self) -> Option<String> {
        self.0.name()
    }

    /// No deadline of its own: it waits for the device to come into range for
    /// as long as that takes.
    pub async fn connect(&self) -> Result<()> {
        Ok(self.0.gatt().connect().await?)
    }

    pub fn link(&self) -> Link {
        Link(self.0.gatt())
    }

    /// Fires when the link drops — often sooner than the notification streams
    /// close.
    pub fn disconnects(&self) -> Disconnects {
        Disconnects(self.0.watch_disconnect())
    }
}

#[derive(Clone)]
pub(crate) struct Link(RemoteGattServer);

impl Link {
    pub fn connected(&self) -> bool {
        self.0.connected()
    }

    pub fn disconnect(&self) {
        self.0.disconnect();
    }

    pub async fn primary_service(&self, uuid: Uuid) -> Result<Service> {
        Ok(Service(self.0.get_primary_service(uuid).await?))
    }
}

pub(crate) struct Service(RemoteGattService);

impl Service {
    pub async fn characteristics(&self) -> Result<Vec<Char>> {
        let chars = self.0.get_characteristics(None).await?;
        Ok(chars.into_iter().map(Char).collect())
    }
}

#[derive(Clone)]
pub(crate) struct Char(RemoteGattCharacteristic);

impl Char {
    pub fn uuid(&self) -> Uuid {
        Uuid::from(*self.0.uuid())
    }

    /// Subscribes, and tags each value with this characteristic's UUID.
    pub async fn notifications(&self) -> Result<Notifications> {
        let uuid = self.uuid();
        let values = self.0.start_notifications().await?;
        Ok(Notifications(
            values.map(move |value| (uuid, value)).boxed(),
        ))
    }

    pub async fn read(&self) -> Result<Vec<u8>> {
        Ok(self.0.read_value().await?)
    }

    /// An acknowledged write.
    pub async fn write(&self, value: &[u8]) -> Result<()> {
        Ok(self.0.write_value_with_response(value).await?)
    }
}

pub(crate) struct Notifications(BoxStream<'static, (Uuid, Vec<u8>)>);

impl Notifications {
    pub async fn next(&mut self) -> Option<(Uuid, Vec<u8>)> {
        self.0.next().await
    }

    /// One stream of everything `streams` carry, ending when all of them have.
    pub fn merge(streams: Vec<Notifications>) -> Notifications {
        Notifications(select_all(streams.into_iter().map(|s| s.0)).boxed())
    }
}

pub(crate) struct Disconnects(DisconnectEvents);

impl Disconnects {
    pub async fn next(&mut self) -> Option<()> {
        self.0.next().await
    }
}

// ── Browser runtime ───────────────────────────────────────────────────────────
//
// A page has no tokio. What it has is the event loop `webbluetooth-wasm`
// already speaks to: `exec::spawn` polls a task whenever something wakes it,
// and the shim's `SET_TIMEOUT` operation is `setTimeout` reached over the same
// request/settle path as every BLE call. They live here rather than in
// `platform` because both are this version's ABI: `exec` and `host` keep their
// task table and pending-request map in module-level state, so they have to be
// the copy the BLE calls go through.

/// Run `task` on the page's event loop.
#[cfg(target_arch = "wasm32")]
pub(crate) fn spawn_local(task: impl std::future::Future<Output = ()> + 'static) {
    webbluetooth_wasm::exec::spawn(task);
}

#[cfg(target_arch = "wasm32")]
pub(crate) async fn sleep(duration: Duration) {
    use webbluetooth_wasm::codec::Writer;
    use webbluetooth_wasm::host::{call, Op};

    // The shim reads one `u32` of milliseconds, then settles the call from a
    // `setTimeout`. Saturating rather than truncating: a wrapped delay is a
    // sleep that returns immediately.
    let ms = u32::try_from(duration.as_millis()).unwrap_or(u32::MAX);
    let mut message = Writer::new();
    message.u32(ms);

    // An error here means the page never called back; the caller asked to
    // wait, not to hear about the host.
    let _ = call(Op::SetTimeout, &message.finish()).await;
}
