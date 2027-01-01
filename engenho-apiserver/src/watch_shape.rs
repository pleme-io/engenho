//! What the lines of one watch carry: the whole object, its metadata, or a
//! one-row Table.
//!
//! A client sends one `Accept` for its LIST and its WATCH, and installs a
//! decoder for exactly the kind it asked for. So every line of the stream has
//! that shape: an event, the end of the initial state, and a bookmark.

use bytes::Bytes;
use engenho_store::{Revision, WatchEventKind};
use serde_json::Value;

use crate::params::{WatchGvk, bookmark_object, event_line, stamp_type_meta};
use crate::printer::Printer;
use crate::table::{IncludeObject, to_partial_object_metadata, to_table};

/// The shape the client negotiated.
#[derive(Clone)]
pub(crate) enum ShownAs {
    Whole,
    Metadata,
    Table {
        include: IncludeObject,
        printer: Printer,
    },
}

/// One watch's lines.
#[derive(Clone)]
pub(crate) struct WatchShape {
    api_version: String,
    kind: String,
    shown_as: ShownAs,
    columns_said: bool,
}

impl WatchShape {
    /// These lines were sent before, in this shape.
    pub(crate) fn goes_on_after(&mut self, lines: &[u8]) {
        self.columns_said |= !lines.is_empty();
    }

    pub(crate) fn new(api_version: String, kind: &str, shown_as: ShownAs) -> Self {
        Self {
            api_version,
            kind: kind.to_owned(),
            shown_as,
            columns_said: false,
        }
    }

    pub(crate) fn event(&mut self, kind: WatchEventKind, object: &Value) -> Bytes {
        match &self.shown_as {
            ShownAs::Whole => event_line(kind, object, self.gvk()),
            ShownAs::Metadata => event_line(kind, &to_partial_object_metadata(object), self.gvk()),
            ShownAs::Table { include, .. } => {
                let include = *include;
                self.table_line(kind, &stamp_type_meta(object, self.gvk()), include)
            }
        }
    }

    /// `initial_events_end` marks the end of the initial state. That mark is
    /// an annotation on the object, so its row carries the metadata even for a
    /// client that asked for no objects.
    pub(crate) fn bookmark(&mut self, revision: Revision, initial_events_end: bool) -> Bytes {
        let object = bookmark_object(revision, self.gvk(), initial_events_end);
        match &self.shown_as {
            ShownAs::Whole | ShownAs::Metadata => {
                event_line(WatchEventKind::Bookmark, &object, self.gvk())
            }
            ShownAs::Table { include, .. } => {
                let include = match include {
                    IncludeObject::None if initial_events_end => IncludeObject::Metadata,
                    asked => *asked,
                };
                self.table_line(WatchEventKind::Bookmark, &object, include)
            }
        }
    }

    /// The columns are said once, on the first line. A client keeps the last
    /// ones it was told.
    fn table_line(
        &mut self,
        kind: WatchEventKind,
        object: &Value,
        include: IncludeObject,
    ) -> Bytes {
        let ShownAs::Table { printer, .. } = &self.shown_as else {
            return event_line(kind, object, self.gvk());
        };
        let mut table = to_table(object, include, printer, chrono::Utc::now().timestamp());
        if self.columns_said {
            table.column_definitions = None;
        }
        self.columns_said = true;
        let table = serde_json::to_value(&table).unwrap_or(Value::Null);
        event_line(kind, &table, self.gvk())
    }

    fn gvk(&self) -> WatchGvk<'_> {
        match self.shown_as {
            ShownAs::Metadata => WatchGvk {
                api_version: "meta.k8s.io/v1",
                kind: "PartialObjectMetadata",
            },
            ShownAs::Whole | ShownAs::Table { .. } => WatchGvk {
                api_version: &self.api_version,
                kind: &self.kind,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn config_map(name: &str, revision: &str) -> Value {
        json!({
            "metadata": {"name": name, "namespace": "default", "resourceVersion": revision},
            "data": {"k": "v"}
        })
    }

    fn shape(shown_as: ShownAs) -> WatchShape {
        WatchShape::new("v1".into(), "ConfigMap", shown_as)
    }

    fn as_table(include: IncludeObject) -> WatchShape {
        shape(ShownAs::Table {
            include,
            printer: Printer::for_kind("", "ConfigMap"),
        })
    }

    fn said(line: &Bytes) -> Value {
        assert_eq!(line.iter().filter(|b| **b == b'\n').count(), 1);
        serde_json::from_slice(line).unwrap()
    }

    #[test]
    fn a_whole_watch_says_the_object_with_its_own_type() {
        let line = said(&shape(ShownAs::Whole).event(WatchEventKind::Added, &config_map("a", "7")));
        assert_eq!(line["type"], "ADDED");
        assert_eq!(line["object"]["kind"], "ConfigMap");
        assert_eq!(line["object"]["data"], json!({"k": "v"}));
    }

    #[test]
    fn a_metadata_watch_says_the_metadata_and_nothing_else() {
        let mut shape = shape(ShownAs::Metadata);
        let line = said(&shape.event(WatchEventKind::Added, &config_map("a", "7")));
        assert_eq!(line["object"]["kind"], "PartialObjectMetadata");
        assert_eq!(line["object"]["apiVersion"], "meta.k8s.io/v1");
        assert_eq!(line["object"]["metadata"]["resourceVersion"], "7");
        assert!(line["object"].get("data").is_none(), "{line}");
        let line = said(&shape.bookmark(Revision(9), false));
        assert_eq!(line["object"]["kind"], "PartialObjectMetadata");
    }

    #[test]
    fn a_table_watch_says_one_row_an_event_and_its_columns_once() {
        let mut shape = as_table(IncludeObject::Metadata);
        let first = said(&shape.event(WatchEventKind::Added, &config_map("a", "7")));
        let table = &first["object"];
        assert_eq!(table["kind"], "Table", "{first}");
        assert_eq!(table["apiVersion"], "meta.k8s.io/v1");
        assert_eq!(table["metadata"]["resourceVersion"], "7");
        assert_eq!(table["columnDefinitions"][0]["name"], "Name");
        assert_eq!(table["rows"].as_array().unwrap().len(), 1);
        assert_eq!(table["rows"][0]["cells"][0], "a");
        assert_eq!(table["rows"][0]["object"]["kind"], "PartialObjectMetadata");

        let gone = said(&shape.event(WatchEventKind::Deleted, &config_map("a", "8")));
        assert_eq!(gone["type"], "DELETED");
        assert_eq!(gone["object"]["rows"][0]["cells"][0], "a");
        assert_eq!(gone["object"]["columnDefinitions"], Value::Null, "{gone}");
    }

    #[test]
    fn a_table_watch_embeds_what_the_client_asked_for() {
        let row = |include| {
            let line = said(&as_table(include).event(WatchEventKind::Added, &config_map("a", "7")));
            line["object"]["rows"][0].clone()
        };
        assert!(row(IncludeObject::None).get("object").is_none());
        let whole = row(IncludeObject::Object);
        assert_eq!(whole["object"]["kind"], "ConfigMap");
        assert_eq!(whole["object"]["apiVersion"], "v1");
        assert_eq!(whole["object"]["data"], json!({"k": "v"}));
    }

    #[test]
    fn a_table_watch_says_the_end_of_the_initial_state_even_without_objects() {
        let mut shape = as_table(IncludeObject::None);
        let end = said(&shape.bookmark(Revision(9), true));
        assert_eq!(end["type"], "BOOKMARK");
        assert_eq!(end["object"]["kind"], "Table");
        assert_eq!(end["object"]["metadata"]["resourceVersion"], "9");
        let annotations = &end["object"]["rows"][0]["object"]["metadata"]["annotations"];
        assert_eq!(annotations["k8s.io/initial-events-end"], "true", "{end}");

        let later = said(&shape.bookmark(Revision(10), false));
        assert!(
            later["object"]["rows"][0].get("object").is_none(),
            "{later}"
        );
    }
}
