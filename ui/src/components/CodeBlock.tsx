import { Fragment } from "react";

interface HighlightProps {
  code: string | string[];
  language?: "liven" | "json" | "txt";
  showLineNumbers?: boolean;
  className?: string;
}

type TokenKind =
  | "plain"
  | "comment"
  | "string"
  | "keyword"
  | "number"
  | "operator"
  | "property"
  | "boolean";

interface Token {
  kind: TokenKind;
  text: string;
}

const LIVEN_KEYWORDS = new Set([
  "from",
  "drop",
  "streams",
  "tail",
  "filter",
  "limit",
  "get",
  "map",
  "distinct",
  "count",
  "sum",
  "avg",
  "min",
  "max",
  "group",
  "sort",
  "page",
  "enrich",
  "window",
  "correlate",
  "sequence",
  "chain",
  "vector_search",
  "vector_filter",
  "recall",
  "history",
  "trash",
  "export",
  "explain",
  "backup",
  "status",
  "cursor",
  "insert",
  "upsert",
  "update",
  "delete",
  "empty",
  "listen",
  "remember",
  "forget",
  "vec",
  "rotate_tenant_key",
  "shred_tenant",
  "within",
  "then",
  "in",
  "between",
  "startsWith",
  "endsWith",
  "contains",
  "and",
  "or",
  "not",
]);

const TOKEN_CLASS: Record<TokenKind, string> = {
  plain: "text-ink",
  comment: "text-faint italic",
  string: "text-ok",
  keyword: "text-accent-text font-semibold",
  number: "text-warn",
  operator: "text-muted",
  property: "text-warn",
  boolean: "text-warn",
};

function tokenizeLine(line: string, language: "liven" | "json" | "txt"): Token[] {
  if (language === "txt") return [{ kind: "plain", text: line }];
  const tokens: Token[] = [];
  let i = 0;

  const push = (kind: TokenKind, text: string) => {
    tokens.push({ kind, text });
  };

  while (i < line.length) {
    const rest = line.slice(i);

    if (language === "liven" && (rest.startsWith("#") || rest.startsWith("//"))) {
      push("comment", rest);
      break;
    }

    const stringMatch = rest.match(/^"(?:[^"\\]|\\.)*"|^'(?:[^'\\]|\\.)*'/);
    if (stringMatch) {
      const text = stringMatch[0];
      if (language === "json" && /^\s*:/.test(line.slice(i + text.length))) {
        push("property", text);
      } else {
        push("string", text);
      }
      i += text.length;
      continue;
    }

    if (language === "liven") {
      const method = rest.match(/^\.[a-zA-Z_][a-zA-Z0-9_]*/);
      if (method) {
        push("property", method[0]);
        i += method[0].length;
        continue;
      }
    }

    const number = rest.match(/^-?\d+(?:\.\d+)?/);
    if (number) {
      push("number", number[0]);
      i += number[0].length;
      continue;
    }

    const word = rest.match(/^[a-zA-Z_][a-zA-Z0-9_-]*/);
    if (word) {
      const text = word[0];
      if (/^(?:true|false|null)$/.test(text)) {
        push("boolean", text);
      } else if (language === "liven" && LIVEN_KEYWORDS.has(text)) {
        push("keyword", text);
      } else if (language === "liven" && /^\s*\(/.test(line.slice(i + text.length))) {
        push("property", text);
      } else {
        push("plain", text);
      }
      i += text.length;
      continue;
    }

    const operator = rest.match(/^(?:==|!=|>=|<=|[|><=,:{}()[\]])/);
    if (operator) {
      push("operator", operator[0]);
      i += operator[0].length;
      continue;
    }

    const last = tokens[tokens.length - 1];
    if (last?.kind === "plain") {
      last.text += rest[0];
    } else {
      push("plain", rest[0]);
    }
    i++;
  }

  return tokens;
}

function renderLine(line: string, language: "liven" | "json" | "txt") {
  return tokenizeLine(line, language).map((token, i) => (
    <span key={i} className={TOKEN_CLASS[token.kind]}>
      {token.text}
    </span>
  ));
}

export default function CodeBlock({
  code,
  language = "liven",
  showLineNumbers = false,
  className = "",
}: HighlightProps) {
  const text = Array.isArray(code) ? code.join("\n") : code;
  const lines = text.split("\n");

  return (
    <pre
      className={`code my-2 overflow-x-auto whitespace-pre-wrap border border-line [tab-size:2] ${className}`}
    >
      {showLineNumbers ? (
        lines.map((line, i) => (
          <div key={i} className="flex">
            <span
              aria-hidden="true"
              className="mr-4 inline-block min-w-6 select-none text-right text-faint"
            >
              {i + 1}
            </span>
            <code className="flex-1 whitespace-pre">
              {renderLine(line, language)}
            </code>
          </div>
        ))
      ) : (
        <code>
          {lines.map((line, i) => (
            <Fragment key={i}>
              {renderLine(line, language)}
              {i < lines.length - 1 && "\n"}
            </Fragment>
          ))}
        </code>
      )}
    </pre>
  );
}
