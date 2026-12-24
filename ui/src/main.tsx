import React from "react";
import ReactDOM from "react-dom/client";
import App from "./App.tsx";
import "./index.css";
import { applyTheme, type ThemeChoice } from "./theme";

try {
  const saved = localStorage.getItem("liven-theme");
  const initial: ThemeChoice = saved === "dark" ? "dark" : "light";
  applyTheme(initial);
} catch {
  applyTheme("light");
}

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>,
);
