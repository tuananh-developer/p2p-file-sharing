import React from "react";
import ReactDOM from "react-dom/client";
import App from "./App";
import TauriMigration from "./TauriMigration";
import "./styles.css";

const rootElement = document.getElementById("root");
if (!rootElement) {
  throw new Error("The application root element was not found.");
}

// Keep the production Electron route untouched while the Tauri migration is
// developed in parallel. Tauri v2 injects this internal marker into its webview.
const isTauriRuntime = "__TAURI_INTERNALS__" in window;

ReactDOM.createRoot(rootElement).render(
  <React.StrictMode>
    {isTauriRuntime ? <TauriMigration /> : <App />}
  </React.StrictMode>,
);
