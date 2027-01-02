//! The columns a host asks for: a JSON array, since a name may hold any
//! separator.

use serde::Deserialize;

/// A column by its name. A name in an array of its own asks for the value as
/// the file stores it: the host has bytes for it where the table has a string.
#[derive(Deserialize)]
#[serde(untagged)]
enum Column {
    Named(String),
    AsStored([String; 1]),
}

/// An empty projection reads no column.
#[derive(Default)]
pub(super) struct Projection {
    /// Every name, in the order of the host.
    pub(super) names: Vec<String>,
    pub(super) as_stored: Vec<String>,
}

impl Projection {
    pub(super) fn parse(json: &str) -> Result<Self, serde_json::Error> {
        let mut read = Self::default();
        if json.is_empty() {
            return Ok(read);
        }
        for column in serde_json::from_str::<Vec<Column>>(json)? {
            read.names.push(match column {
                Column::Named(name) => name,
                Column::AsStored([name]) => {
                    read.as_stored.push(name.clone());
                    name
                }
            });
        }
        Ok(read)
    }

    pub(super) fn names(&self) -> Vec<&str> {
        self.names.iter().map(String::as_str).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_in_an_array_asks_for_the_stored_value() {
        let read = Projection::parse(r#"["a,b", ["c]"], "[d]", ["a"]]"#).unwrap();
        assert_eq!(read.names(), ["a,b", "c]", "[d]", "a"]);
        assert_eq!(read.as_stored, ["c]", "a"]);
        for none in ["", "[]"] {
            assert_eq!(Projection::parse(none).unwrap().names().len(), 0, "{none}");
        }
        for wrong in ["a", "{}", "[1]", "[[]]", r#"[["a","b"]]"#, r#"[[["a"]]]"#] {
            assert!(Projection::parse(wrong).is_err(), "{wrong}");
        }
    }
}
