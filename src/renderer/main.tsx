import React from "react";
import ReactDOM from "react-dom/client";
import App from "./App";
import "./styles.css";
import { createTauriBridge } from "./tauriBridge";

if (!window.p2p && window.__TAURI__) {
  window.p2p = createTauriBridge();
}

const rootElement = document.getElementById("root");
if (!rootElement) {
  throw new Error("The application root element was not found.");
}

ReactDOM.createRoot(rootElement).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>,
);
