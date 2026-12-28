//! Writes JSON.

use std::fmt::Write;

/// Builds one JSON object; arrays are lists of finished values.
pub struct Object(String);

impl Object {
    pub fn new() -> Self {
        Self("{".into())
    }

    /// Adds `value`, which is JSON already.
    pub fn raw(mut self, name: &str, value: &str) -> Self {
        if self.0.len() > 1 {
            self.0.push(',');
        }
        let _ = write!(self.0, "\"{name}\":{value}");
        self
    }

    pub fn number(self, name: &str, value: impl Into<i128>) -> Self {
        let value: i128 = value.into();
        self.raw(name, &value.to_string())
    }

    pub fn optional(self, name: &str, value: Option<impl Into<i128>>) -> Self {
        match value {
            Some(value) => self.number(name, value),
            None => self.raw(name, "null"),
        }
    }

    pub fn boolean(self, name: &str, value: bool) -> Self {
        self.raw(name, if value { "true" } else { "false" })
    }

    pub fn string(self, name: &str, value: &str) -> Self {
        self.raw(name, &string(value))
    }

    /// The `Debug` text of an enum, or null.
    pub fn variant(self, name: &str, value: Option<impl std::fmt::Debug>) -> Self {
        match value {
            Some(value) => self.string(name, &format!("{value:?}")),
            None => self.raw(name, "null"),
        }
    }

    pub fn array(self, name: &str, values: impl IntoIterator<Item = String>) -> Self {
        self.raw(name, &array(values))
    }

    pub fn end(mut self) -> String {
        self.0.push('}');
        self.0
    }
}

pub fn array(values: impl IntoIterator<Item = String>) -> String {
    let values: Vec<String> = values.into_iter().collect();
    format!("[{}]", values.join(","))
}

fn string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_every_kind_of_value() {
        let json = Object::new()
            .number("n", -3)
            .optional("none", None::<i64>)
            .boolean("b", true)
            .string("s", "a \"b\" \\ \n é")
            .variant("v", Some(std::cmp::Ordering::Less))
            .array("a", ["1".to_string(), "2".to_string()])
            .end();
        assert_eq!(
            json,
            "{\"n\":-3,\"none\":null,\"b\":true,\"s\":\"a \\\"b\\\" \\\\ \\u000a é\",\
             \"v\":\"Less\",\"a\":[1,2]}"
        );
        assert_eq!(Object::new().end(), "{}");
    }
}
