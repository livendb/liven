export type JsonValue =
  string | number | boolean | null | JsonValue[] | { [key: string]: JsonValue };

export interface Record {
  sequence_id: number;
  timestamp: number;
  type_tag: number;
  flags: number;
  stream_name: string;
  key: string;
  value: JsonValue;
}

export interface Metrics {
  ram_usage: number;
  disk_size: number;
  segments: number;
  sequence_id: number;
  reads: number;
  writes: number;
  key_count: number;
  total_streams: number;
}

export interface ActivityLog {
  id: string;
  timestamp: string;
  type: "info" | "success" | "warn" | "error";
  category: "storage" | "query" | "server" | "stream";
  message: string;
}
