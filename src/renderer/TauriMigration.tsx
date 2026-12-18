export default function TauriMigration() {
  return (
    <main
      style={{
        minHeight: "100vh",
        display: "grid",
        placeItems: "center",
        padding: 32,
        background: "#f2f4f7",
        color: "#1a2530",
        fontFamily: "Inter, ui-sans-serif, system-ui, sans-serif",
      }}
    >
      <section
        style={{
          width: "min(720px, 100%)",
          padding: 32,
          border: "1px solid #d2d9df",
          borderRadius: 20,
          background: "#fff",
          boxShadow: "0 12px 32px rgba(20, 35, 52, .06)",
        }}
      >
        <p
          style={{
            margin: 0,
            color: "#587d3b",
            fontSize: 12,
            fontWeight: 800,
            letterSpacing: ".14em",
          }}
        >
          NATIVE MIGRATION TRACK
        </p>
        <h1 style={{ margin: "12px 0", fontSize: 30 }}>
          Rust core + Tauri shell
        </h1>
        <p style={{ color: "#586571", lineHeight: 1.7 }}>
          The Tauri window is running. The Rust shell and LAN discovery are being
          introduced here before the peer security, file catalog and transfer
          engine are migrated.
        </p>
        <div style={{ display: "grid", gap: 10, marginTop: 24 }}>
          {[
            ["Tauri 2 desktop shell", "Bootstrapped"],
            ["Rust LAN discovery", "Implemented in this migration slice"],
            ["Safe shared-folder catalog", "Implemented with unit tests"],
            ["TLS identity and peer transport", "Next migration stage"],
            ["File catalog, transfer and resume", "Pending Rust port"],
            ["React-to-Tauri command adapter", "Pending bridge migration"],
          ].map(([label, status]) => (
            <div
              key={label}
              style={{
                display: "flex",
                justifyContent: "space-between",
                gap: 16,
                padding: "12px 14px",
                borderRadius: 10,
                background: "#f7f8fa",
                fontSize: 13,
              }}
            >
              <strong>{label}</strong>
              <span style={{ color: "#687780", textAlign: "right" }}>
                {status}
              </span>
            </div>
          ))}
        </div>
        <p style={{ margin: "24px 0 0", color: "#87939b", fontSize: 12 }}>
          The Electron build remains available while this branch is migrated.
        </p>
      </section>
    </main>
  );
}
