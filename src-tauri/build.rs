use std::fs;
use std::path::PathBuf;

use base64::Engine;

const ICON_PNG_BASE64: &str = "iVBORw0KGgoAAAANSUhEUgAAAIAAAACACAYAAADDPmHLAAACm0lEQVR42u3dsVEDQQwFUJdAAVRARCHMUCdluAICUtdBaiISw9i+9WpXe3qauQb83+15fJJ8OCillFJKKaWUUuvX0/PrufflUy0UNhRCh0HoMAgehP2EUeECAAAAAAAAAAAAAAAAAAAAAAAAAABgwnX6Pt99AVA0+N4QAEgW/tvH7asnAgAWCj4CAgCTw28J/hoEABYC0CP8SwQAFAz/EQQALHz093gUALCTu7/1FABgJ3d/6ykAwI7u/pZTAAAAAAAAAAAAAAAAAAAAAAAAAOh7vXwd0wIIR1A9+N8r6y+BoQAEf/wXQaa7PxSB4I9DT4FUjSGCH38KPNojCEBg8NEI0jWICn7coyBdh7DgtyGY2RUcgkDw910Z5gIAmBR8lsmg7gCEf3/wGWYDuyNYfXhyRvC7mhhedXhS8EkBXAb6fvq8eW1BIPikAFqC3wJB8AEAIsJvCf4ahFHf7Esi6A2gR/iXCASfHEBE+BEI7A4KAND76I94FFgeNQBARPiPngK2hwUDiL77W08B6+MGA4gMf8spYH9gUQC6mIsCEHpRAMIuDEDQTgBh+w7gOwAAIAAAgl8CQfAuAARvA0HQDwCCjiAdQXoC9QTqCtYVbC7AXIDJIJNBZgPNBpoONh0Mgf0ANoTYEGJHkB1BtoTZEmZPoD2BANgUCoFdwQDYFg6B/wsAwD+GAOA/gwAAAAAAAAAAAAAAAAAAAAAAQPh/u34y/RIIwM5OgVS/AgIw9hRI9x4AgLGnQMubQAB2giDda2AAxj0K0jWCALB9ymlWVzAAC0Lo2Q4OQEIEIyeDAFgUQqpJIACK7gIAAAAAAAAAAAAAAAAAAAAAAICJJRi1PATpFYUgrYIYpFIQg0+/EAqfqlJKKaWUUmr9+gGXRCUNPe9ZCAAAAABJRU5ErkJggg==";

fn main() {
    let manifest_dir = PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR").expect("manifest dir"));
    let icon_dir = manifest_dir.join("icons");
    fs::create_dir_all(&icon_dir).expect("create Tauri icon directory");
    let icon = base64::engine::general_purpose::STANDARD
        .decode(ICON_PNG_BASE64)
        .expect("decode bundled Tauri icon");
    let icon_path = icon_dir.join("icon.png");
    if fs::read(&icon_path).ok().as_deref() != Some(icon.as_slice()) {
        fs::write(icon_path, icon).expect("write bundled Tauri icon");
    }
    tauri_build::build()
}
