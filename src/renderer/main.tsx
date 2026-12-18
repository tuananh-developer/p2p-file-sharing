import React from "react";
import ReactDOM from "react-dom/client";
import App from "./App";
import { installTauriBridge } from "./tauriBridge";
import "./styles.css";

const rootElement = document.getElementById("root");
if (!rootElement) {
  throw new Error("The application root element was not found.");
}

// Electron continues to receive window.p2p from its isolated Preload API.
// Tauri installs an adapter that keeps the same frontend contract while
// dispatching supported operations to the Rust Core.
const isTauriRuntime = "__TAURI_INTERNALS__" in window;
if (isTauriRuntime) {
  installTauriBridge();
}

ReactDOM.createRoot(rootElement).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>,
);
