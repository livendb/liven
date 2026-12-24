export const getDbApiUrl = (path: string): string => path;

// Helper function to recursively parse any stringified JSON
export function parseStringifiedJson(val: unknown): unknown {
  if (typeof val === "string") {
    const trimmed = val.trim();
    if (
      (trimmed.startsWith("{") && trimmed.endsWith("}")) ||
      (trimmed.startsWith("[") && trimmed.endsWith("]"))
    ) {
      try {
        const parsed: unknown = JSON.parse(trimmed);
        return parseStringifiedJson(parsed);
      } catch {
        return val;
      }
    }
    return val;
  }
  if (Array.isArray(val)) {
    return val.map(parseStringifiedJson);
  }
  if (val !== null && typeof val === "object") {
    const res: Record<string, unknown> = {};
    for (const key of Object.keys(val)) {
      res[key] = parseStringifiedJson((val as Record<string, unknown>)[key]);
    }
    return res;
  }
  return val;
}

const DATA_VALUE_TAGS = new Set([
  "Null",
  "Bool",
  "Int",
  "UInt",
  "Float",
  "String",
  "Binary",
  "Array",
  "Object",
  "Vector",
]);

/**
 * Decode Liven's externally tagged DataValue JSON (e.g. {"String": "..."})
 * into a plain value for display. Untagged values pass through unchanged.
 */
export function decodeDataValue(val: unknown): unknown {
  if (Array.isArray(val)) return val.map(decodeDataValue);
  if (!val || typeof val !== "object") return val;

  const obj = val as Record<string, unknown>;
  const keys = Object.keys(obj);
  if (keys.length === 1 && DATA_VALUE_TAGS.has(keys[0])) {
    const tag = keys[0];
    const inner = obj[tag];
    switch (tag) {
      case "Null":
        return null;
      case "Bool":
      case "Int":
      case "UInt":
      case "Float":
      case "String":
      case "Binary":
      case "Vector":
        return inner;
      case "Array":
        return Array.isArray(inner) ? inner.map(decodeDataValue) : inner;
      case "Object": {
        if (!inner || typeof inner !== "object" || Array.isArray(inner)) {
          return inner;
        }
        const out: Record<string, unknown> = {};
        for (const [k, v] of Object.entries(inner as Record<string, unknown>)) {
          out[k] = decodeDataValue(v);
        }
        return out;
      }
    }
  }

  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(obj)) out[k] = decodeDataValue(v);
  return out;
}

export function normalizeRecord<T extends { value: unknown }>(record: T): T {
  return { ...record, value: decodeDataValue(record.value) };
}

// Helper formatting for bytes
export const formatBytes = (bytes: number): string => {
  if (bytes === 0) return "0 B";
  const k = 1024;
  const sizes = ["B", "KB", "MB", "GB"];
  const i = Math.floor(Math.log(bytes) / Math.log(k));
  return parseFloat((bytes / Math.pow(k, i)).toFixed(2)) + " " + sizes[i];
};
