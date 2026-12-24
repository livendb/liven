import { tags as t } from "@lezer/highlight";
import { createTheme } from "@uiw/codemirror-themes";

const SHARED_STYLES = {
  light: {
    background: "#fcf6f0",
    foreground: "#2e211d",
    caret: "#a13e2b",
    selection: "#fbe9e0",
    lineHighlight: "#fcf6f0",
    gutterBackground: "#fcf6f0",
    gutterForeground: "#9a8174",
    keyword: "#a13e2b",
    function: "#9a5a08",
    string: "#0d7a58",
    number: "#9a5a08",
    operator: "#65514a",
    plain: "#2e211d",
    comment: "#8a7268",
  },
  dark: {
    background: "#1a1310",
    foreground: "#f3e8df",
    caret: "#ef8f74",
    selection: "#3a2b24",
    lineHighlight: "#1f1713",
    gutterBackground: "#1a1310",
    gutterForeground: "#a8928a",
    keyword: "#ef8f74",
    function: "#f0b45a",
    string: "#4fd1a0",
    number: "#f0b45a",
    operator: "#c9b3a8",
    plain: "#f3e8df",
    comment: "#a8928a",
  },
};

export const gruvboxDark = createTheme({
  theme: "dark",
  settings: {
    background: SHARED_STYLES.dark.background,
    foreground: SHARED_STYLES.dark.foreground,
    caret: SHARED_STYLES.dark.caret,
    selection: SHARED_STYLES.dark.selection,
    selectionMatch: SHARED_STYLES.dark.selection,
    gutterBackground: SHARED_STYLES.dark.gutterBackground,
    gutterForeground: SHARED_STYLES.dark.gutterForeground,
    gutterBorder: "transparent",
    lineHighlight: SHARED_STYLES.dark.lineHighlight,
  },
  styles: [
    {
      tag: [
        t.function(t.variableName),
        t.function(t.propertyName),
        t.className,
        t.url,
        t.processingInstruction,
      ],
      color: SHARED_STYLES.dark.function,
    },
    { tag: [t.tagName, t.heading, t.keyword], color: SHARED_STYLES.dark.keyword },
    { tag: t.comment, color: SHARED_STYLES.dark.comment, fontStyle: "italic" },
    {
      tag: [t.propertyName, t.variableName],
      color: SHARED_STYLES.dark.plain,
    },
    {
      tag: [t.attributeName, t.number, t.bool, t.null],
      color: SHARED_STYLES.dark.number,
    },
    {
      tag: [t.string, t.regexp, t.special(t.propertyName)],
      color: SHARED_STYLES.dark.string,
    },
    { tag: t.operator, color: SHARED_STYLES.dark.operator },
  ],
});

export const atomOneLight = createTheme({
  theme: "light",
  settings: {
    background: SHARED_STYLES.light.background,
    foreground: SHARED_STYLES.light.foreground,
    caret: SHARED_STYLES.light.caret,
    selection: SHARED_STYLES.light.selection,
    selectionMatch: SHARED_STYLES.light.selection,
    gutterBackground: SHARED_STYLES.light.gutterBackground,
    gutterForeground: SHARED_STYLES.light.gutterForeground,
    gutterBorder: "transparent",
    lineHighlight: SHARED_STYLES.light.lineHighlight,
  },
  styles: [
    {
      tag: [
        t.function(t.variableName),
        t.function(t.propertyName),
        t.className,
        t.url,
        t.processingInstruction,
      ],
      color: SHARED_STYLES.light.function,
    },
    {
      tag: [t.tagName, t.heading, t.keyword],
      color: SHARED_STYLES.light.keyword,
    },
    {
      tag: t.comment,
      color: SHARED_STYLES.light.comment,
      fontStyle: "italic",
    },
    {
      tag: [t.propertyName, t.variableName],
      color: SHARED_STYLES.light.plain,
    },
    {
      tag: [t.attributeName, t.number, t.bool, t.null],
      color: SHARED_STYLES.light.number,
    },
    {
      tag: [t.string, t.regexp, t.special(t.propertyName)],
      color: SHARED_STYLES.light.string,
    },
    { tag: t.operator, color: SHARED_STYLES.light.operator },
  ],
});
