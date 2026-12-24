export interface GuideSample {
  title: string;
  badge: string;
  code: string;
  desc: string;
  hint?: string;
}

export interface GuideCategory {
  category: string;
  adminOnly?: boolean;
  samples: GuideSample[];
}

export const QUERY_GUIDE: GuideCategory[] = [
  {
    category: "Read",
    samples: [
      {
        title: "Browse a stream",
        badge: "FROM",
        code: 'from("events") | limit(20)',
        desc: "Read records from a stream.",
        hint: "Use limit() to bound result size.",
      },
      {
        title: "Get by key",
        badge: "GET",
        code: 'from("users") | get("user_102")',
        desc: "Direct O(1) lookup for one record by key.",
      },
      {
        title: "Filter records",
        badge: "FILTER",
        code: 'from("orders") | filter(amount > 100 and status == "completed")',
        desc: "Filter with comparisons and logical operators.",
        hint: "Operators: ==, !=, >, <, >=, <=, in, contains, startsWith, endsWith, between, and, or, not.",
      },
      {
        title: "Filter by key set",
        badge: "IN",
        code: 'from("users") | filter(key in ["user_102", "user_103", "user_104"])',
        desc: "Fetch several keys in one query.",
      },
      {
        title: "Filter by key prefix",
        badge: "STARTSWITH",
        code: 'from("users") | filter(key startsWith "user_")',
        desc: "Match keys by prefix.",
      },
      {
        title: "Substring match",
        badge: "CONTAINS",
        code: 'from("logs") | filter(message contains "error")',
        desc: "Match string fields containing a substring.",
      },
      {
        title: "Suffix match",
        badge: "ENDSWITH",
        code: 'from("files") | filter(name endsWith ".log")',
        desc: "Match string fields by suffix.",
      },
      {
        title: "Range filter",
        badge: "BETWEEN",
        code: 'from("orders") | filter(amount between [100, 500])',
        desc: "Inclusive numeric range check.",
      },
      {
        title: "Negate a filter",
        badge: "NOT",
        code: 'from("users") | filter(not status == "inactive")',
        desc: "Invert any filter expression with not.",
      },
      {
        title: "Filter by timestamp",
        badge: "TIMESTAMP",
        code: 'from("events") | filter(timestamp > 1700000000000)',
        desc: "Filter by the record timestamp (milliseconds since Unix epoch).",
      },
      {
        title: "Timestamp window",
        badge: "BETWEEN",
        code: 'from("sensors") | filter(timestamp between [1600000000000, 2000000000000])',
        desc: "Read records inside a timestamp window.",
      },
      {
        title: "Map fields",
        badge: "MAP",
        code: 'from("users") | map(name, email, status)',
        desc: "Project only the selected fields from each record.",
      },
      {
        title: "Distinct by field",
        badge: "DISTINCT",
        code: 'from("events") | distinct(type)',
        desc: "Keep only the first record for each unique field value.",
      },
      {
        title: "Count records",
        badge: "COUNT",
        code: 'from("users") | count()',
        desc: "Count records after the preceding pipeline stages.",
      },
      {
        title: "Sort records",
        badge: "SORT",
        code: 'from("orders") | sort(timestamp, desc)',
        desc: "Sort results by a field in ascending or descending order.",
      },
      {
        title: "Group and aggregate",
        badge: "GROUP",
        code: 'from("orders") | group(status, count(), sum(amount))',
        desc: "Group by fields and compute aggregations.",
        hint: "Supported aggregations: count(), sum(), avg(), min(), max().",
      },
      {
        title: "Page records",
        badge: "PAGE",
        code: 'from("users") | page(2, 50)',
        desc: "Skip to a page using the built-in page stage.",
      },
      {
        title: "Cursor page",
        badge: "PAGE",
        code: 'from("events") | page(cursor("2026-05-30T11:42:00Z"), 50)',
        desc: "Continue paging from a key cursor.",
      },
      {
        title: "Stream history",
        badge: "HISTORY",
        code: 'from("events") | history() | limit(20)',
        desc: "Read every stored version, including tombstones, in sequence order.",
      },
      {
        title: "Trash marker view",
        badge: "TRASH",
        code: 'from("users") | trash()',
        desc: "Retain records carrying the transient trash marker.",
        hint: "The trash marker is pipeline-internal and is never persisted.",
      },
      {
        title: "Export results",
        badge: "EXPORT",
        code: 'from("events") | limit(100) | export(jsonl)',
        desc: "Download query results from the Query Console.",
        hint: "Supported formats: jsonl, csv, msgpack.",
      },
      {
        title: "List streams",
        badge: "STREAMS",
        code: "streams()",
        desc: "List streams visible to the current session.",
      },
      {
        title: "Server status",
        badge: "STATUS",
        code: "status()",
        desc: "Read server activity counters; detailed engine diagnostics require an admin key.",
        hint: "Non-admin keys receive aggregate counters and sizes only.",
      },
      {
        title: "Explain a query",
        badge: "EXPLAIN",
        code: 'explain(\'from("orders") | filter(amount > 100)\')',
        desc: "Parse a query and return its execution plan without running it.",
      },
    ],
  },
  {
    category: "Write",
    samples: [
      {
        title: "Insert a record",
        badge: "INSERT",
        code: 'from("users").insert("user_121", { name: "Alice", email: "alice@example.com", status: "active" })',
        desc: "Insert a new unique key.",
        hint: "Fails if the key already exists.",
      },
      {
        title: "Batch insert",
        badge: "INSERT",
        code: 'from("users").insert([["user_122", { name: "Bob" }], ["user_123", { name: "Cara" }]])',
        desc: "Insert multiple new keys in one batch.",
      },
      {
        title: "Upsert",
        badge: "UPSERT",
        code: 'from("users").upsert("user_102", { name: "Alice", status: "active", updated: true })',
        desc: "Overwrite an existing key or create it if missing.",
      },
      {
        title: "Batch upsert",
        badge: "UPSERT",
        code: 'from("inventory").upsert([["SKU-001", { qty: 150 }], ["SKU-002", { qty: 85 }]])',
        desc: "Upsert multiple keys in one batch.",
      },
      {
        title: "Update by key",
        badge: "UPDATE",
        code: 'from("users").update("user_102", { status: "inactive", lastLogin: 1700000000000 })',
        desc: "Merge fields into one record.",
      },
      {
        title: "Update filtered records",
        badge: "UPDATE",
        code: 'from("orders") | filter(status == "pending") .update({ status: "processing" })',
        desc: "Apply a merge update to filtered records.",
      },
      {
        title: "Delete by key",
        badge: "DELETE",
        code: 'from("users").delete("user_105")',
        desc: "Write a tombstone for one key.",
      },
      {
        title: "Delete filtered",
        badge: "DELETE",
        code: 'from("users") | filter(status == "inactive") .delete()',
        desc: "Delete records matching a pipeline.",
      },
      {
        title: "Empty stream",
        badge: "EMPTY",
        code: 'from("logs").empty()',
        desc: "Delete all live records while keeping the stream registered.",
      },
    ],
  },
  {
    category: "Vectors",
    samples: [
      {
        title: "Insert a native vector",
        badge: "VECTOR",
        code: 'from("embeddings").insert("doc_006", vec([8, -16, 24]))',
        desc: "Store an int8 quantized vector as a native vector value.",
        hint: "Use vec([...]) for native vectors; elements must be integers in -128..127.",
      },
      {
        title: "Insert a document embedding",
        badge: "INSERT",
        code: 'from("documents").insert("doc_006", { text: "Hello LIVEN", embedding: [12, -45, 98] })',
        desc: "Store structured text with an int8 embedding field.",
      },
      {
        title: "Vector similarity filter",
        badge: "VECTOR_FILTER",
        code: 'from("embeddings") | vector_filter(value, [10, -20, 30], 0.85)',
        desc: "Keep records whose vector cosine similarity is at least the threshold.",
        hint: "Vectors must share the query dimension; all elements are int8.",
      },
      {
        title: "Vector top-k search",
        badge: "VECTOR_SEARCH",
        code: 'from("embeddings") | vector_search(value, [10, -20, 30], 3)',
        desc: "Return the top-k most similar native vectors, best first.",
        hint: "Each result carries a _score field in the range -1.0..=1.0.",
      },
      {
        title: "Document vector filter",
        badge: "VECTOR_FILTER",
        code: 'from("documents") | vector_filter(embedding, [12, -45, 98], 0.85)',
        desc: "Filter structured documents by an embedded vector field.",
      },
      {
        title: "Document vector search",
        badge: "VECTOR_SEARCH",
        code: 'from("documents") | vector_search(embedding, [12, -45, 98], 3)',
        desc: "Rank documents by cosine similarity to a query vector.",
      },
    ],
  },
  {
    category: "Relations",
    samples: [
      {
        title: "Enrich from another stream",
        badge: "ENRICH",
        code: 'from("orders") | enrich("customers", "customer_id")',
        desc: "Left-join a matching record from another stream.",
      },
      {
        title: "Correlate streams",
        badge: "CORRELATE",
        code: 'from("transactions") | correlate("logins", "user_id", within: 60000)',
        desc: "Keep records with a matching event in the time window.",
      },
      {
        title: "Correlate for fraud detection",
        badge: "CORRELATE",
        code: 'from("transactions") | filter(amount > 1000) | correlate("logins", "user_id", within: 300000)',
        desc: "Filter high-value transactions before correlating with recent logins.",
        hint: "Filter before correlate to reduce the records it evaluates.",
      },
      {
        title: "Detect event sequences",
        badge: "SEQUENCE",
        code: 'from("telemetry") | sequence(event == "cpu_spike", then: event == "memory_leak", within: 30000)',
        desc: "Detect an ordered event pattern within a time window.",
      },
      {
        title: "Detect repeated failed logins",
        badge: "SEQUENCE",
        code: 'from("auth") | sequence(action == "login_fail", then: action == "login_fail", then: action == "login_fail", within: 60000)',
        desc: "Match three consecutive login failures within 60 seconds.",
      },
      {
        title: "Chain streams",
        badge: "CHAIN",
        code: 'from("prompts") | chain("responses", "prompt_id")',
        desc: "Follow a key relationship into another stream.",
      },
      {
        title: "Multi-hop chain",
        badge: "CHAIN",
        code: 'from("prompts") | chain("responses", "prompt_id") | chain("memory", "response_id")',
        desc: "Traverse a causal chain across multiple streams.",
      },
      {
        title: "Order fulfillment chain",
        badge: "CHAIN",
        code: 'from("orders") | chain("shipments", "order_id") | chain("deliveries", "shipment_id")',
        desc: "Follow an order through shipment and delivery records.",
      },
      {
        title: "Time window aggregate",
        badge: "WINDOW",
        code: 'from("logs") | window(10000, average)',
        desc: "Aggregate records into fixed time buckets.",
        hint: "Aggregation strategies: count, sum, average.",
      },
    ],
  },
  {
    category: "Memory",
    samples: [
      {
        title: "Browse memories",
        badge: "MEMORY",
        code: 'from("memories") | limit(50)',
        desc: "List stored memories in the memory stream.",
      },
      {
        title: "Remember",
        badge: "REMEMBER",
        code: 'from("memories").remember({"id": "m1", "text": "prefers email", "embedding": [0.12, -0.4, 0.33], "metadata": {"user": "u_123"}})',
        desc: "Store a memory with its embedding and optional metadata or ttl.",
      },
      {
        title: "Recall",
        badge: "RECALL",
        code: 'from("memories") | recall([0.12, -0.4, 0.33], 5)',
        desc: "Find the closest memories, best first, with a _score field.",
        hint: "Embedding dimensions must match the memory stream.",
      },
      {
        title: "Recall for one user",
        badge: "RECALL",
        code: 'from("memories") | recall([0.12, -0.4, 0.33], 20) | filter(metadata.user == "u_123") | limit(5)',
        desc: "Recall memories and filter them by metadata before limiting.",
      },
      {
        title: "Memory history",
        badge: "HISTORY",
        code: 'from("memories") | history() | filter(key == "m1")',
        desc: "Read every version of one memory, including its forget tombstone.",
      },
      {
        title: "Forget",
        badge: "FORGET",
        code: 'from("memories").forget("m1")',
        desc: "Tombstone one memory and remove it from recall.",
      },
    ],
  },
  {
    category: "Live",
    samples: [
      {
        title: "Listen to a stream",
        badge: "LISTEN",
        code: 'from("orders").listen()',
        desc: "Receive the historical snapshot, then stream new records over WebSocket.",
      },
      {
        title: "Filtered listen",
        badge: "LISTEN",
        code: 'from("orders") | filter(amount > 100) .listen()',
        desc: "Stream only records matching the pipeline.",
        hint: "Live pipelines support from, filter, get and map.",
      },
      {
        title: "Projected listen",
        badge: "LISTEN",
        code: 'from("orders") | filter(amount > 100) | map(amount) .listen()',
        desc: "Project matching records before they are streamed.",
      },
      {
        title: "Tail a stream",
        badge: "TAIL",
        code: 'tail("orders")',
        desc: "Low-level WebSocket subscription for incoming records on a stream.",
      },
    ],
  },
  {
    category: "Admin",
    adminOnly: true,
    samples: [
      {
        title: "Drop stream",
        badge: "DROP",
        code: 'drop("old_metrics_2025")',
        desc: "Drop a stream and its stored records.",
      },
      {
        title: "Backup",
        badge: "BACKUP",
        code: 'backup("nightly")',
        desc: "Run an online hot backup into the configured backup root.",
      },
      {
        title: "Rotate tenant key",
        badge: "ADMIN",
        code: 'rotate_tenant_key("acme")',
        desc: "Give a tenant a new data key for new writes; old keys stay readable.",
        hint: "Requires encryption and an existing tenant namespace.",
      },
      {
        title: "Shred tenant",
        badge: "ADMIN",
        code: 'shred_tenant("acme")',
        desc: "Destroy a tenant's keys and purge its data.",
        hint: "Irreversible. Requires encryption and a configured backup root for the shred ledger.",
      },
    ],
  },
];
