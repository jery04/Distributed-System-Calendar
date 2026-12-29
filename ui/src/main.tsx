/**
 * Main script.
 * Provides implementation and supporting behavior for the project.
 */
import React from "react";  // Imports implementation dependencies
import ReactDOM from "react-dom/client";  // Imports implementation dependencies
import App from "./App";  // Imports implementation dependencies
import "./styles/index.css";  // Imports implementation dependencies

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>
);
