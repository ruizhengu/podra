mod adb;
mod composite;
mod emulator;
mod runner;
mod usb;

pub use composite::CompositeDeviceBackend;
pub use emulator::{
    AndroidEmulatorAdapter, AndroidEmulatorConfig, EmulatorGrpcAuth, SweepReport,
    discover_emulator_jwks,
};
pub use usb::{AndroidUsbAdapter, AndroidUsbConfig};

#[cfg(test)]
mod tests;
