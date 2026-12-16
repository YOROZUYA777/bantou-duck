//! Tables and views of the two database kinds (bantou docs/messages.md,
//! 四、存储). No ICU is linked, so TIMESTAMPTZ values are UTC and arithmetic
//! goes through TIMESTAMP. Migrations only add: a new column is nullable, and
//! the views read Parquet with `union_by_name` so older files still load.
//!
//! An archive keeps layers: `raw_events` (the platform's events, byte for
//! byte, never changed), `messages` (parsed from them, rebuilt when the
//! parser changes), `annotations` (judgements, append-only), `directory`
//! (name snapshots) and `assets` (the index of stored resources). Each table
//! is a staging table that `flush` moves into encrypted Parquet under its own
//! directory.

/// Bumped when the DDL below changes; stored in `schema_version`.
pub const VERSION: i64 = 2;

/// A staging table and where its rows go once flushed.
pub struct Table {
    pub name: &'static str,
    pub columns: &'static [(&'static str, &'static str)],
    /// Directory under the database dir holding its Parquet files.
    pub dir: &'static str,
    /// Hive partition columns; `dt` is the UTC day of `time`.
    pub partition: &'static [&'static str],
    /// The column a row's age is measured by (flush) and its day taken from.
    pub time: &'static str,
    /// What makes a row unique; the newest copy (by `newest`) wins in views
    /// and compaction, since a crash between copy and delete duplicates rows.
    pub key: &'static str,
    pub newest: &'static str,
}

impl Table {
    /// The UTC day a row belongs to.
    pub fn day(&self) -> String {
        format!("CAST(CAST({} AS TIMESTAMP) AS DATE)", self.time)
    }
}

pub const RAW_EVENTS: Table = Table {
    name: "raw_events",
    columns: &[
        ("seq", "BIGINT"),
        ("source_kind", "VARCHAR"),
        ("event_type", "VARCHAR"),
        ("event_id", "VARCHAR"),
        ("parent_event_id", "VARCHAR"),
        ("message_id", "VARCHAR"),
        ("conversation_id", "VARCHAR"),
        ("conversation_external_id", "VARCHAR"),
        ("received_at", "TIMESTAMPTZ"),
        // The event as the platform sent it. VARCHAR, not JSON: kept byte
        // for byte.
        ("body", "VARCHAR"),
    ],
    dir: "raw",
    partition: &["dt"],
    time: "received_at",
    key: "event_type, event_id",
    newest: "received_at DESC",
};

pub const MESSAGES: Table = Table {
    name: "messages",
    columns: &[
        ("seq", "BIGINT"),
        ("source_kind", "VARCHAR"),
        ("event_type", "VARCHAR"),
        ("event_id", "VARCHAR"),
        ("parent_event_id", "VARCHAR"),
        ("message_id", "VARCHAR"),
        ("kind", "VARCHAR"),
        ("conversation_id", "VARCHAR"),
        ("conversation_external_id", "VARCHAR"),
        ("conversation_type", "VARCHAR"),
        ("conversation_name", "VARCHAR"),
        ("thread_id", "VARCHAR"),
        ("sender_id", "VARCHAR"),
        ("sender_name", "VARCHAR"),
        ("sender_member_id", "VARCHAR"),
        ("trust", "VARCHAR"),
        ("text", "VARCHAR"),
        // The body in order: text, image, file, link, mention … blocks.
        ("parts", "JSON"),
        ("mentions", "JSON"),
        ("attachments", "JSON"),
        ("reply_to", "VARCHAR"),
        ("forward_of", "VARCHAR"),
        ("ts", "TIMESTAMPTZ"),
        ("received_at", "TIMESTAMPTZ"),
        ("parser_version", "BIGINT"),
    ],
    dir: "messages",
    partition: &["conversation_id", "dt"],
    time: "coalesce(ts, received_at)",
    key: "event_type, event_id",
    newest: "parser_version DESC NULLS LAST, received_at DESC",
};

pub const ANNOTATIONS: Table = Table {
    name: "annotations",
    columns: &[
        ("id", "VARCHAR"),
        ("message_id", "VARCHAR"),
        ("conversation_id", "VARCHAR"),
        // keep / drop, or null for tags only.
        ("decision", "VARCHAR"),
        ("tags", "JSON"),
        ("score", "DOUBLE"),
        ("summary", "VARCHAR"),
        ("reason", "VARCHAR"),
        // member / agent, and who.
        ("by_kind", "VARCHAR"),
        ("by_id", "VARCHAR"),
        ("task_id", "VARCHAR"),
        ("created_at", "TIMESTAMPTZ"),
    ],
    dir: "annotations",
    partition: &["dt"],
    time: "created_at",
    key: "id",
    newest: "created_at DESC",
};

pub const DIRECTORY: Table = Table {
    name: "directory",
    columns: &[
        ("source_kind", "VARCHAR"),
        // user / chat.
        ("kind", "VARCHAR"),
        ("external_id", "VARCHAR"),
        ("name", "VARCHAR"),
        ("seen_at", "TIMESTAMPTZ"),
    ],
    dir: "directory",
    partition: &["dt"],
    time: "seen_at",
    key: "kind, external_id, name",
    newest: "seen_at DESC",
};

pub const ASSETS: Table = Table {
    name: "assets",
    columns: &[
        ("event_id", "VARCHAR"),
        ("message_id", "VARCHAR"),
        // The platform key or link the resource came from.
        ("source", "VARCHAR"),
        ("type", "VARCHAR"),
        ("sha256", "VARCHAR"),
        ("mime", "VARCHAR"),
        ("size", "BIGINT"),
        // pending / fetched / failed / expired / skipped.
        ("status", "VARCHAR"),
        ("error", "VARCHAR"),
        ("recorded_at", "TIMESTAMPTZ"),
    ],
    dir: "assets_index",
    partition: &["dt"],
    time: "recorded_at",
    key: "event_id, source",
    newest: "recorded_at DESC",
};

pub const AUDIT: Table = Table {
    name: "audit",
    columns: &[
        ("logged_at", "TIMESTAMPTZ"),
        ("task_id", "VARCHAR"),
        ("agent_id", "VARCHAR"),
        ("purpose", "VARCHAR"),
        ("op", "VARCHAR"),
        ("db", "VARCHAR"),
        ("detail", "JSON"),
        ("rows", "BIGINT"),
        ("verdict", "VARCHAR"),
    ],
    dir: "audit",
    partition: &["dt"],
    time: "logged_at",
    // Audit rows are never deduplicated.
    key: "",
    newest: "logged_at DESC",
};

/// Columns of `agent_messages`: no platform sender ids, plus the latest
/// judgement of each message.
pub const AGENT_COLUMNS: &[&str] = &[
    "source_kind",
    "event_type",
    "message_id",
    "kind",
    "conversation_id",
    "conversation_type",
    "conversation_name",
    "thread_id",
    "sender_name",
    "sender_member_id",
    "trust",
    "text",
    "parts",
    "mentions",
    "attachments",
    "reply_to",
    "forward_of",
    "ts",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Archive,
    Audit,
}

impl Kind {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "archive" => Some(Self::Archive),
            "audit" => Some(Self::Audit),
            _ => None,
        }
    }

    /// The tables `append` may write to.
    pub fn tables(self) -> &'static [Table] {
        match self {
            Self::Archive => &[RAW_EVENTS, MESSAGES, ANNOTATIONS, DIRECTORY, ASSETS],
            Self::Audit => &[AUDIT],
        }
    }

    pub fn table(self, name: &str) -> Option<&'static Table> {
        self.tables().iter().find(|t| t.name == name)
    }
}

pub fn create_table(t: &Table) -> String {
    let cols: Vec<String> = t
        .columns
        .iter()
        .map(|(c, ty)| format!("{c} {ty}"))
        .collect();
    format!(
        "CREATE TABLE IF NOT EXISTS {} ({});",
        t.name,
        cols.join(", ")
    )
}

/// `all_<table>`: the staging table plus every flushed Parquet file of it,
/// one row per key (the newest). The Parquet half is left out until a file
/// exists, because a glob that matches nothing is an error.
pub fn all_view(t: &Table, parquet_glob: Option<&str>) -> String {
    let staging = format!("SELECT *, {} AS dt FROM {}", t.day(), t.name);
    let union = match parquet_glob {
        None => staging,
        Some(glob) => format!(
            "{staging} UNION ALL BY NAME \
             SELECT * FROM read_parquet({glob}, hive_partitioning = true, union_by_name = true, \
             encryption_config = {{footer_key: 'k'}})"
        ),
    };
    let dedupe = if t.key.is_empty() {
        String::new()
    } else {
        format!(
            " QUALIFY row_number() OVER (PARTITION BY {} ORDER BY {}) = 1",
            t.key, t.newest
        )
    };
    format!(
        "CREATE OR REPLACE VIEW all_{} AS SELECT * FROM ({union}){dedupe};",
        t.name
    )
}

/// Views agent-written SQL may read (`agent_*`). `agent_messages`: one row
/// per message and kind (an edit's newest text wins), with the latest
/// judgement. `agent_raw_events`: the platform's events, readable only when
/// the daemon grants raw access for the query.
pub fn agent_views() -> String {
    format!(
        "CREATE OR REPLACE VIEW agent_messages AS \
         WITH judged AS (SELECT * FROM all_annotations \
           QUALIFY row_number() OVER (PARTITION BY message_id ORDER BY created_at DESC) = 1) \
         SELECT {}, j.decision, j.tags, j.summary FROM all_messages m \
         LEFT JOIN judged j ON j.message_id = m.message_id \
         QUALIFY row_number() OVER (PARTITION BY coalesce(m.message_id, m.event_id), m.kind \
           ORDER BY m.received_at DESC) = 1; \
         CREATE OR REPLACE VIEW agent_raw_events AS \
         SELECT source_kind, event_type, event_id, message_id, conversation_id, received_at, body \
         FROM all_raw_events;",
        AGENT_COLUMNS
            .iter()
            .map(|c| format!("m.{c}"))
            .collect::<Vec<_>>()
            .join(", ")
    )
}
