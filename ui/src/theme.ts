import { useEffect, useState } from "react";

export type ThemeChoice = "light" | "dark";
const KEY = "liven-theme";

function read(): ThemeChoice {
  try {
    const v = localStorage.getItem(KEY);
    if (v === "light" || v === "dark") return v;
  } catch {
    // storage unavailable
  }
  return "light";
}

export function applyTheme(choice: ThemeChoice) {
  document.documentElement.classList.toggle("dark", choice === "dark");
}

export function useTheme() {
  const [theme, setTheme] = useState<ThemeChoice>(read);

  useEffect(() => {
    try {
      localStorage.setItem(KEY, theme);
    } catch {
      // storage unavailable
    }
  }, [theme]);

  useEffect(() => {
    applyTheme(theme);
  }, [theme]);

  return { theme, setTheme, resolvedTheme: theme };
}
