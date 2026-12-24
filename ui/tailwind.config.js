/** @type {import('tailwindcss').Config} */
const v = (name) => `rgb(var(--${name}) / <alpha-value>)`;
export default {
  darkMode: "class",
  content: ["./index.html", "./src/**/*.{js,ts,jsx,tsx}"],
  theme: {
    extend: {
      fontFamily: {
        sans: ['"DM Sans"', "system-ui", "sans-serif"],
        mono: ['"DM Mono"', "ui-monospace", "monospace"],
      },
      colors: {
        page: v("page"),
        top: v("top"),
        surface: v("surface"),
        sunken: v("sunken"),
        line: v("line"),
        hair: v("hair"),
        ink: v("ink"),
        muted: v("muted"),
        faint: v("faint"),
        accent: v("accent"),
        "accent-text": v("accent-text"),
        "accent-soft": v("accent-soft"),
        code: v("code"),
        side: v("side"),
        "side-line": v("side-line"),
        ok: v("ok"),
        "ok-soft": v("ok-soft"),
        bad: v("bad"),
        "bad-soft": v("bad-soft"),
        warn: v("warn"),
        "warn-soft": v("warn-soft"),
        chip: v("chip"),
      },
    },
  },
  plugins: [],
};
