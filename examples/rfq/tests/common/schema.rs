//! Reads the vendored upstream schema (`schema/protocol-codecs.xml`) independently of the codec,
//! so layout tests compare the codec against the schema rather than against itself.

use std::collections::BTreeMap;

/// Kind of a schema field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Kind {
    I32,
    I64,
    /// Fixed-length char array of the given length.
    Chars(usize),
    /// int32 enum with the given type name.
    Enum(String),
}

#[derive(Debug, Clone)]
pub struct FieldDef {
    pub name: String,
    pub offset: usize,
    pub size: usize,
    pub kind: Kind,
}

#[derive(Debug, Clone)]
pub struct GroupDef {
    pub name: String,
    pub block_length: usize,
    pub fields: Vec<FieldDef>,
}

#[derive(Debug, Clone)]
pub struct MessageDef {
    pub name: String,
    pub id: u16,
    pub block_length: usize,
    pub fields: Vec<FieldDef>,
    pub groups: Vec<GroupDef>,
}

#[derive(Debug, Clone)]
pub struct Schema {
    pub id: u16,
    pub version: u16,
    pub messages: Vec<MessageDef>,
    /// enum name -> [(value name, value)]
    pub enums: BTreeMap<String, Vec<(String, i32)>>,
}

impl Schema {
    pub fn message(&self, name: &str) -> &MessageDef {
        self.messages
            .iter()
            .find(|m| m.name == name)
            .unwrap_or_else(|| panic!("no message {name}"))
    }
}

fn prim_size(p: &str) -> usize {
    match p {
        "char" | "int8" | "uint8" => 1,
        "int16" | "uint16" => 2,
        "int32" | "uint32" | "float" => 4,
        "int64" | "uint64" | "double" => 8,
        other => panic!("primitive {other}"),
    }
}

fn fields_of(
    node: roxmltree::Node<'_, '_>,
    types: &BTreeMap<String, (usize, Kind)>,
) -> (Vec<FieldDef>, usize) {
    let mut fields = Vec::new();
    let mut offset = 0;
    for f in node.children().filter(|c| c.has_tag_name("field")) {
        let name = f.attribute("name").unwrap().to_string();
        let ty = f.attribute("type").unwrap();
        let (size, kind) = match types.get(ty) {
            Some(t) => t.clone(),
            None => {
                let size = prim_size(ty);
                let kind = match ty {
                    "int32" => Kind::I32,
                    "int64" => Kind::I64,
                    other => panic!("field type {other}"),
                };
                (size, kind)
            }
        };
        if let Some(o) = f.attribute("offset") {
            offset = o.parse().unwrap();
        }
        fields.push(FieldDef {
            name,
            offset,
            size,
            kind,
        });
        offset += size;
    }
    (fields, offset)
}

pub fn load() -> Schema {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/schema/protocol-codecs.xml");
    let text = std::fs::read_to_string(path).unwrap();
    let doc = roxmltree::Document::parse(&text).unwrap();
    let root = doc.root_element();
    let mut types: BTreeMap<String, (usize, Kind)> = BTreeMap::new();
    let mut enums = BTreeMap::new();
    let types_node = root.children().find(|c| c.has_tag_name("types")).unwrap();
    for t in types_node.children().filter(|c| c.is_element()) {
        let name = t.attribute("name").unwrap().to_string();
        match t.tag_name().name() {
            "type" => {
                let p = t.attribute("primitiveType").unwrap();
                let len: usize = t.attribute("length").map_or(1, |l| l.parse().unwrap());
                let kind = match (p, len) {
                    ("char", n) if n > 1 => Kind::Chars(n),
                    ("int64", 1) => Kind::I64,
                    ("int32", 1) => Kind::I32,
                    other => panic!("type {other:?}"),
                };
                types.insert(name, (prim_size(p) * len, kind));
            }
            "enum" => {
                let size = prim_size(t.attribute("encodingType").unwrap());
                assert_eq!(size, 4, "enum {name} is int32");
                let values = t
                    .children()
                    .filter(|c| c.has_tag_name("validValue"))
                    .map(|v| {
                        (
                            v.attribute("name").unwrap().to_string(),
                            v.text().unwrap().trim().parse().unwrap(),
                        )
                    })
                    .collect();
                enums.insert(name.clone(), values);
                types.insert(name.clone(), (4, Kind::Enum(name)));
            }
            _ => {}
        }
    }
    let mut messages = Vec::new();
    for m in root.children().filter(|c| c.has_tag_name("message")) {
        let (fields, computed) = fields_of(m, &types);
        let block_length = m
            .attribute("blockLength")
            .map_or(computed, |b| b.parse().unwrap());
        let groups = m
            .children()
            .filter(|c| c.has_tag_name("group"))
            .map(|g| {
                let (fields, len) = fields_of(g, &types);
                GroupDef {
                    name: g.attribute("name").unwrap().to_string(),
                    block_length: g
                        .attribute("blockLength")
                        .map_or(len, |b| b.parse().unwrap()),
                    fields,
                }
            })
            .collect();
        messages.push(MessageDef {
            name: m.attribute("name").unwrap().to_string(),
            id: m.attribute("id").unwrap().parse().unwrap(),
            block_length,
            fields,
            groups,
        });
    }
    Schema {
        id: root.attribute("id").unwrap().parse().unwrap(),
        version: root.attribute("version").unwrap().parse().unwrap(),
        messages,
        enums,
    }
}
