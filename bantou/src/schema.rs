//! Tables and views of the two database kinds. No ICU is linked, so
//! TIMESTAMPTZ values are UTC and arithmetic goes through TIMESTAMP. Migrations only add: a new
//! column is nullable, and the views read Parquet with `union_by_name` so files
//! written before it still load.

/// Bumped when the DDL below changes; stored in `schema_version`.
pub const VERSION: i64 = 1;

/// The UTC day a message belongs to: its partition in Parquet.
pub const DAY_EXPR: &str = "CAST(CAST(coalesce(ts, received_at) AS TIMESTAMP) AS DATE)";

/// One message or message event (recall, edit) from any channel per row;
/// platform-specific fields stay in `raw`.
pub const MESSAGES: &[(&str, &str)] = &[
    ("seq", "BIGINT"),
    ("source_kind", "VARCHAR"),
    ("message_id", "VARCHAR"),
    ("kind", "VARCHAR"),
    ("conversation_id", "VARCHAR"),
    ("conversation_type", "VARCHAR"),
    ("thread_id", "VARCHAR"),
    ("sender_id", "VARCHAR"),
    ("sender_name", "VARCHAR"),
    ("sender_member_id", "VARCHAR"),
    ("trust", "VARCHAR"),
    ("text", "VARCHAR"),
    ("mentions", "JSON"),
    ("attachments", "JSON"),
    ("reply_to", "VARCHAR"),
    ("ts", "TIMESTAMPTZ"),
    ("received_at", "TIMESTAMPTZ"),
    ("raw", "JSON"),
];

/// Columns agents may see: no platform sender IDs, no raw events.
pub const AGENT_COLUMNS: &[&str] = &[
    "source_kind",
    "message_id",
    "kind",
    "conversation_id",
    "conversation_type",
    "thread_id",
    "sender_name",
    "sender_member_id",
    "trust",
    "text",
    "mentions",
    "attachments",
    "reply_to",
    "ts",
];

pub const AUDIT: &[(&str, &str)] = &[
    ("logged_at", "TIMESTAMPTZ"),
    ("task_id", "VARCHAR"),
    ("agent_id", "VARCHAR"),
    ("purpose", "VARCHAR"),
    ("op", "VARCHAR"),
    ("db", "VARCHAR"),
    ("detail", "JSON"),
    ("rows", "BIGINT"),
    ("verdict", "VARCHAR"),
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

    /// The tables `append` may write to, with their columns in order.
    pub fn tables(self) -> &'static [(&'static str, &'static [(&'static str, &'static str)])] {
        match self {
            Self::Archive => &[("messages", MESSAGES)],
            Self::Audit => &[("audit", AUDIT)],
        }
    }
}

pub fn create_table(name: &str, columns: &[(&str, &str)]) -> String {
    let cols: Vec<String> = columns.iter().map(|(c, t)| format!("{c} {t}")).collect();
    format!("CREATE TABLE IF NOT EXISTS {name} ({});", cols.join(", "))
}

/// `all_messages`: the staging table plus every flushed Parquet file. The
/// Parquet half is left out until a file exists, because a glob that matches
/// nothing is an error.
pub fn all_messages_view(parquet_glob: Option<&str>) -> String {
    let staging = format!("SELECT *, {DAY_EXPR} AS dt FROM messages");
    match parquet_glob {
        None => format!("CREATE OR REPLACE VIEW all_messages AS {staging};"),
        Some(glob) => format!(
            "CREATE OR REPLACE VIEW all_messages AS {staging} \
             UNION ALL BY NAME \
             SELECT * FROM read_parquet({glob}, hive_partitioning = true, union_by_name = true, \
             encryption_config = {{footer_key: 'k'}});"
        ),
    }
}

/// `agent_messages`: what agent-written SQL may read. One row per message and
/// event kind, the latest copy winning (flush and compaction may leave
/// duplicates after a crash).
pub fn agent_messages_view() -> String {
    format!(
        "CREATE OR REPLACE VIEW agent_messages AS SELECT {} FROM all_messages \
         QUALIFY row_number() OVER (PARTITION BY message_id, kind ORDER BY received_at DESC) = 1;",
        AGENT_COLUMNS.join(", ")
    )
}
