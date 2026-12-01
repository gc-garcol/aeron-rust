//! SBE code generator (Req 16.1, 16.2): turns the vendored upstream 1.53.0 schemas in
//! `schemas/` into Rust codecs under `$OUT_DIR`, one module per schema.
//!
//! Supported subset (everything the Aeron schemas use): little-endian primitive fields,
//! simple types with optional null values, enums, explicit field offsets and message block
//! lengths, repeating groups of fields and var data, `varAsciiEncoding`/`varDataEncoding`
//! var data with `uint32` lengths, and `sinceVersion` on fields, groups and data.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;

const SCHEMAS: &[(&str, &str)] = &[
    ("archive", "aeron-archive-codecs.xml"),
    ("archive_mark", "aeron-archive-mark-codecs.xml"),
    ("cluster", "aeron-cluster-codecs.xml"),
    ("cluster_mark", "aeron-cluster-mark-codecs.xml"),
];

#[derive(Debug, Clone, Copy)]
struct Prim {
    rust: &'static str,
    size: usize,
    null: &'static str,
}

fn prim(name: &str) -> Option<Prim> {
    Some(match name {
        "char" | "uint8" => Prim {
            rust: "u8",
            size: 1,
            null: "u8::MAX",
        },
        "int8" => Prim {
            rust: "i8",
            size: 1,
            null: "i8::MIN",
        },
        "int16" => Prim {
            rust: "i16",
            size: 2,
            null: "i16::MIN",
        },
        "uint16" => Prim {
            rust: "u16",
            size: 2,
            null: "u16::MAX",
        },
        "int32" => Prim {
            rust: "i32",
            size: 4,
            null: "i32::MIN",
        },
        "uint32" => Prim {
            rust: "u32",
            size: 4,
            null: "u32::MAX",
        },
        "int64" => Prim {
            rust: "i64",
            size: 8,
            null: "i64::MIN",
        },
        "uint64" => Prim {
            rust: "u64",
            size: 8,
            null: "u64::MAX",
        },
        _ => return None,
    })
}

#[derive(Debug, Clone)]
enum TypeDef {
    Simple { prim: Prim, null: String },
    Enum { name: String, prim: Prim },
}

#[derive(Debug, Clone)]
struct Field {
    rust_name: String,
    ty: TypeDef,
    offset: usize,
    since: u16,
    doc: String,
}

#[derive(Debug, Clone)]
struct Data {
    rust_name: String,
    ascii: bool,
    since: u16,
}

#[derive(Debug, Clone)]
struct Group {
    rust_name: String,
    struct_name: String,
    block_length: usize,
    fields: Vec<Field>,
    data: Vec<Data>,
    since: u16,
}

#[derive(Debug, Clone)]
struct Message {
    rust_name: String,
    id: u16,
    block_length: usize,
    fields: Vec<Field>,
    groups: Vec<Group>,
    data: Vec<Data>,
    doc: String,
}

fn camel(name: &str) -> String {
    let mut out = String::new();
    for part in name.split('_').filter(|p| !p.is_empty()) {
        let lower = if part.chars().all(|c| !c.is_lowercase()) {
            part.to_ascii_lowercase()
        } else {
            part.to_string()
        };
        let mut chars = lower.chars();
        if let Some(first) = chars.next() {
            out.push(first.to_ascii_uppercase());
            out.extend(chars);
        }
    }
    out
}

fn snake(name: &str) -> String {
    let mut out = String::new();
    let chars: Vec<char> = name.chars().collect();
    for (i, c) in chars.iter().enumerate() {
        if c.is_uppercase() {
            let prev_lower =
                i > 0 && (chars[i - 1].is_lowercase() || chars[i - 1].is_ascii_digit());
            let next_lower = chars.get(i + 1).is_some_and(|n| n.is_lowercase());
            if i > 0 && (prev_lower || (next_lower && chars[i - 1].is_uppercase())) {
                out.push('_');
            }
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(*c);
        }
    }
    match out.as_str() {
        "type" | "match" | "ref" | "mod" | "self" | "struct" | "enum" | "fn" | "loop" | "move"
        | "crate" | "use" | "where" | "in" | "as" | "impl" | "trait" | "box" | "final"
        | "override" | "async" | "await" | "dyn" | "yield" => format!("{out}_"),
        _ => out,
    }
}

fn since(node: &roxmltree::Node<'_, '_>) -> u16 {
    node.attribute("sinceVersion")
        .map(|v| v.parse().expect("sinceVersion"))
        .unwrap_or(0)
}

fn doc(node: &roxmltree::Node<'_, '_>) -> String {
    node.attribute("description")
        .unwrap_or("")
        .replace(['\n', '\r'], " ")
}

fn parse_fields_and_data(
    node: roxmltree::Node<'_, '_>,
    types: &BTreeMap<String, TypeDef>,
    parent_struct: &str,
) -> (Vec<Field>, Vec<Group>, Vec<Data>, usize) {
    let mut fields = Vec::new();
    let mut groups = Vec::new();
    let mut data = Vec::new();
    let mut offset = 0usize;
    for child in node.children().filter(|c| c.is_element()) {
        match child.tag_name().name() {
            "field" => {
                let ty_name = child.attribute("type").expect("field type");
                let ty = match prim(ty_name) {
                    Some(p) => TypeDef::Simple {
                        prim: p,
                        null: p.null.to_string(),
                    },
                    None => types
                        .get(ty_name)
                        .unwrap_or_else(|| panic!("unknown type {ty_name}"))
                        .clone(),
                };
                if let Some(o) = child.attribute("offset") {
                    offset = o.parse().expect("offset");
                }
                let size = match &ty {
                    TypeDef::Simple { prim, .. } | TypeDef::Enum { prim, .. } => prim.size,
                };
                fields.push(Field {
                    rust_name: snake(child.attribute("name").expect("field name")),
                    ty,
                    offset,
                    since: since(&child),
                    doc: doc(&child),
                });
                offset += size;
            }
            "group" => {
                let name = child.attribute("name").expect("group name");
                let struct_name = format!("{parent_struct}{}", camel(name));
                let (g_fields, nested, g_data, g_len) =
                    parse_fields_and_data(child, types, &struct_name);
                assert!(nested.is_empty(), "nested groups are not supported");
                let block_length = child
                    .attribute("blockLength")
                    .map(|b| b.parse().expect("blockLength"))
                    .unwrap_or(g_len);
                groups.push(Group {
                    rust_name: snake(name),
                    struct_name,
                    block_length,
                    fields: g_fields,
                    data: g_data,
                    since: since(&child),
                });
            }
            "data" => {
                let ty = child.attribute("type").expect("data type");
                data.push(Data {
                    rust_name: snake(child.attribute("name").expect("data name")),
                    ascii: match ty {
                        "varAsciiEncoding" => true,
                        "varDataEncoding" => false,
                        other => panic!("unsupported data type {other}"),
                    },
                    since: since(&child),
                });
            }
            _ => {}
        }
    }
    (fields, groups, data, offset)
}

fn since_cond(since: u16) -> String {
    if since == 0 {
        String::new()
    } else {
        format!("acting_version >= {since} && ")
    }
}

fn field_type(f: &Field) -> String {
    match &f.ty {
        TypeDef::Simple { prim, .. } => prim.rust.to_string(),
        TypeDef::Enum { name, .. } => name.clone(),
    }
}

fn gen_field_struct(out: &mut String, f: &Field) {
    if !f.doc.is_empty() {
        let _ = writeln!(out, "    /// {}", f.doc);
    }
    let _ = writeln!(out, "    pub {}: {},", f.rust_name, field_type(f));
}

fn gen_data_struct(out: &mut String, d: &Data) {
    let ty = if d.ascii { "String" } else { "Vec<u8>" };
    let _ = writeln!(out, "    pub {}: {ty},", d.rust_name);
}

fn null_expr(f: &Field) -> String {
    match &f.ty {
        TypeDef::Simple { null, .. } => null.clone(),
        TypeDef::Enum { name, .. } => format!("{name}::NullVal"),
    }
}

fn gen_encode_fields(out: &mut String, fields: &[Field], base: &str, value: &str) {
    for f in fields {
        let (raw, prim) = match &f.ty {
            TypeDef::Simple { prim, .. } => (format!("{value}.{}", f.rust_name), prim),
            TypeDef::Enum { prim, .. } => (format!("{value}.{}.raw()", f.rust_name), prim),
        };
        let _ = writeln!(
            out,
            "        out[{base} + {}..{base} + {}].copy_from_slice(&({raw} as {}).to_le_bytes());",
            f.offset,
            f.offset + prim.size,
            prim.rust
        );
    }
}

fn gen_decode_fields(out: &mut String, fields: &[Field], base: &str, block: &str) {
    for f in fields {
        let (prim, wrap_open, wrap_close) = match &f.ty {
            TypeDef::Simple { prim, .. } => (prim, String::new(), String::new()),
            TypeDef::Enum { name, prim } => (prim, format!("{name}::from_raw("), ")".to_string()),
        };
        let _ = writeln!(
            out,
            "        let {name} = if {since}{end} <= {block} {{ {wrap_open}{rust}::from_le_bytes(crate::codec::array(buf, {base} + {off})?){wrap_close} }} else {{ {null} }};",
            name = f.rust_name,
            since = since_cond(f.since),
            end = f.offset + prim.size,
            rust = prim.rust,
            off = f.offset,
            null = null_expr(f),
        );
    }
}

fn gen_data_encode(out: &mut String, data: &[Data], value: &str) {
    for d in data {
        let bytes = if d.ascii {
            format!("{value}.{}.as_bytes()", d.rust_name)
        } else {
            format!("&{value}.{}[..]", d.rust_name)
        };
        let _ = writeln!(out, "        crate::codec::put_var_data(out, {bytes})?;");
    }
}

fn gen_data_decode(out: &mut String, data: &[Data]) {
    for d in data {
        let conv = if d.ascii {
            "String::from_utf8_lossy(bytes).into_owned()"
        } else {
            "bytes.to_vec()"
        };
        if d.since == 0 {
            let _ = writeln!(
                out,
                "        let {name} = {{ let bytes = crate::codec::var_data(buf, &mut pos)?; {conv} }};",
                name = d.rust_name,
            );
        } else {
            let _ = writeln!(
                out,
                "        let {name} = if acting_version >= {since} {{ let bytes = crate::codec::var_data(buf, &mut pos)?; {conv} }} else {{ Default::default() }};",
                name = d.rust_name,
                since = d.since,
            );
        }
    }
}

fn gen_data_length(data: &[Data], value: &str) -> String {
    data.iter()
        .map(|d| format!(" + 4 + {value}.{}.len()", d.rust_name))
        .collect()
}

fn arbitrary_field(f: &Field) -> String {
    match &f.ty {
        TypeDef::Simple { prim, .. } => format!("{}: next() as {}", f.rust_name, prim.rust),
        TypeDef::Enum { name, prim } => format!(
            "{}: if next() % 4 == 0 {{ {name}::from_raw(next() as {}) }} else {{ {name}::VALUES.get(next() as usize % {name}::VALUES.len().max(1)).copied().unwrap_or_default() }}",
            f.rust_name, prim.rust
        ),
    }
}

fn arbitrary_data(d: &Data) -> String {
    if d.ascii {
        format!(
            "{}: (0..next() % 24).map(|_| (32 + next() % 95) as u8 as char).collect()",
            d.rust_name
        )
    } else {
        format!(
            "{}: (0..next() % 24).map(|_| next() as u8).collect()",
            d.rust_name
        )
    }
}

fn gen_group(out: &mut String, g: &Group) {
    let _ = writeln!(out, "/// Entry of a repeating group.");
    let _ = writeln!(out, "#[derive(Debug, Clone, PartialEq, Default)]");
    let _ = writeln!(out, "pub struct {} {{", g.struct_name);
    for f in &g.fields {
        gen_field_struct(out, f);
    }
    for d in &g.data {
        gen_data_struct(out, d);
    }
    let _ = writeln!(out, "}}\n");
    let _ = writeln!(out, "impl {} {{", g.struct_name);
    let _ = writeln!(out, "    /// Block length of one entry.");
    let _ = writeln!(out, "    pub const BLOCK_LENGTH: u16 = {};", g.block_length);
    let _ = writeln!(
        out,
        "    fn encoded_length(&self) -> usize {{ {}{} }}",
        g.block_length,
        gen_data_length(&g.data, "self")
    );
    let parts: Vec<String> = g
        .fields
        .iter()
        .map(arbitrary_field)
        .chain(g.data.iter().map(arbitrary_data))
        .collect();
    let _ = writeln!(
        out,
        "    /// Arbitrary entry drawing values from `next` (property tests)."
    );
    let _ = writeln!(out, "    #[doc(hidden)]");
    let _ = writeln!(
        out,
        "    pub fn arbitrary(next: &mut dyn FnMut() -> u64) -> Self {{"
    );
    let _ = writeln!(out, "        Self {{ {} }}", parts.join(", "));
    let _ = writeln!(out, "    }}");
    let _ = writeln!(
        out,
        "    fn encode_entry(&self, out: &mut Vec<u8>) -> Result<(), SbeError> {{"
    );
    let _ = writeln!(out, "        let start = out.len();");
    let _ = writeln!(out, "        out.resize(start + {}, 0);", g.block_length);
    gen_encode_fields(out, &g.fields, "start", "self");
    gen_data_encode(out, &g.data, "self");
    let _ = writeln!(out, "        Ok(())");
    let _ = writeln!(out, "    }}");
    let _ = writeln!(
        out,
        "    fn decode_entry(buf: &[u8], pos: &mut usize, acting_block_length: usize, acting_version: u16) -> Result<Self, SbeError> {{"
    );
    let _ = writeln!(out, "        let base = *pos;");
    let _ = writeln!(
        out,
        "        crate::codec::check(buf, base, acting_block_length)?;"
    );
    gen_decode_fields(out, &g.fields, "base", "acting_block_length");
    let _ = writeln!(
        out,
        "        let mut pos_local = base + acting_block_length;"
    );
    let _ = writeln!(out, "        let pos_ref = &mut pos_local;");
    let mut data_decode = String::new();
    gen_data_decode(&mut data_decode, &g.data);
    let _ = write!(out, "{}", data_decode.replace("&mut pos)", "pos_ref)"));
    let _ = writeln!(out, "        *pos = *pos_ref;");
    let _ = writeln!(out, "        let _ = acting_version;");
    let fields: Vec<String> = g
        .fields
        .iter()
        .map(|f| f.rust_name.clone())
        .chain(g.data.iter().map(|d| d.rust_name.clone()))
        .collect();
    let _ = writeln!(out, "        Ok(Self {{ {} }})", fields.join(", "));
    let _ = writeln!(out, "    }}");
    let _ = writeln!(out, "}}\n");
}

fn gen_message(out: &mut String, m: &Message) {
    for g in &m.groups {
        gen_group(out, g);
    }
    if !m.doc.is_empty() {
        let _ = writeln!(out, "/// {}", m.doc);
    }
    let _ = writeln!(out, "#[derive(Debug, Clone, PartialEq, Default)]");
    let _ = writeln!(out, "pub struct {} {{", m.rust_name);
    for f in &m.fields {
        gen_field_struct(out, f);
    }
    for g in &m.groups {
        let _ = writeln!(out, "    pub {}: Vec<{}>,", g.rust_name, g.struct_name);
    }
    for d in &m.data {
        gen_data_struct(out, d);
    }
    let _ = writeln!(out, "}}\n");
    let _ = writeln!(out, "impl {} {{", m.rust_name);
    let _ = writeln!(out, "    /// Template id.");
    let _ = writeln!(out, "    pub const TEMPLATE_ID: u16 = {};", m.id);
    let _ = writeln!(out, "    /// Root block length.");
    let _ = writeln!(out, "    pub const BLOCK_LENGTH: u16 = {};", m.block_length);
    let groups_len: String = m
        .groups
        .iter()
        .map(|g| {
            format!(
                " + 4 + self.{}.iter().map(|e| e.encoded_length()).sum::<usize>()",
                g.rust_name
            )
        })
        .collect();
    let _ = writeln!(out, "    /// Encoded length including the message header.");
    let _ = writeln!(
        out,
        "    pub fn encoded_length(&self) -> usize {{ MessageHeader::ENCODED_LENGTH + {}{groups_len}{} }}",
        m.block_length,
        gen_data_length(&m.data, "self")
    );
    let _ = writeln!(
        out,
        "    /// Appends the header and message to `out`; returns the bytes written."
    );
    let _ = writeln!(
        out,
        "    pub fn encode(&self, out: &mut Vec<u8>) -> Result<usize, SbeError> {{"
    );
    let _ = writeln!(out, "        let begin = out.len();");
    let _ = writeln!(
        out,
        "        MessageHeader {{ block_length: Self::BLOCK_LENGTH, template_id: Self::TEMPLATE_ID, schema_id: SCHEMA_ID, version: SCHEMA_VERSION }}.encode(out);"
    );
    let _ = writeln!(out, "        let start = out.len();");
    let _ = writeln!(out, "        out.resize(start + {}, 0);", m.block_length);
    gen_encode_fields(out, &m.fields, "start", "self");
    for g in &m.groups {
        let _ = writeln!(
            out,
            "        crate::codec::put_group_header(out, {}::BLOCK_LENGTH, self.{}.len())?;",
            g.struct_name, g.rust_name
        );
        let _ = writeln!(
            out,
            "        for entry in &self.{} {{ entry.encode_entry(out)?; }}",
            g.rust_name
        );
    }
    gen_data_encode(out, &m.data, "self");
    let _ = writeln!(out, "        Ok(out.len() - begin)");
    let _ = writeln!(out, "    }}");
    let parts: Vec<String> = m
        .fields
        .iter()
        .map(arbitrary_field)
        .chain(m.groups.iter().map(|g| {
            format!(
                "{}: (0..next() % 3).map(|_| {}::arbitrary(next)).collect()",
                g.rust_name, g.struct_name
            )
        }))
        .chain(m.data.iter().map(arbitrary_data))
        .collect();
    let _ = writeln!(
        out,
        "    /// Arbitrary message drawing values from `next` (property tests)."
    );
    let _ = writeln!(out, "    #[doc(hidden)]");
    let _ = writeln!(
        out,
        "    pub fn arbitrary(next: &mut dyn FnMut() -> u64) -> Self {{"
    );
    let _ = writeln!(out, "        let _ = &next;");
    let _ = writeln!(out, "        Self {{ {} }}", parts.join(", "));
    let _ = writeln!(out, "    }}");
    let _ = writeln!(out, "    /// Encodes into a new buffer.");
    let _ = writeln!(
        out,
        "    pub fn to_bytes(&self) -> Result<Vec<u8>, SbeError> {{"
    );
    let _ = writeln!(
        out,
        "        let mut out = Vec::with_capacity(self.encoded_length());"
    );
    let _ = writeln!(out, "        self.encode(&mut out)?;");
    let _ = writeln!(out, "        Ok(out)");
    let _ = writeln!(out, "    }}");
    let _ = writeln!(
        out,
        "    /// Decodes header and message, validating schema and template ids (Req 16.3)."
    );
    let _ = writeln!(
        out,
        "    pub fn decode(buf: &[u8]) -> Result<Self, SbeError> {{"
    );
    let _ = writeln!(out, "        let header = MessageHeader::decode(buf)?;");
    let _ = writeln!(out, "        header.check_schema(SCHEMA_ID)?;");
    let _ = writeln!(
        out,
        "        if header.template_id != Self::TEMPLATE_ID {{ return Err(SbeError::TemplateMismatch {{ expected: Self::TEMPLATE_ID, actual: header.template_id }}); }}"
    );
    let _ = writeln!(
        out,
        "        Self::decode_body(&buf[MessageHeader::ENCODED_LENGTH..], header.block_length, header.version)"
    );
    let _ = writeln!(out, "    }}");
    let _ = writeln!(
        out,
        "    /// Decodes the body using the acting block length and version from the header: fields\n    /// beyond the acting block length or newer than the acting version read as null, and\n    /// extra trailing fields of newer encoders are skipped (Req 16.4)."
    );
    let _ = writeln!(
        out,
        "    pub fn decode_body(buf: &[u8], acting_block_length: u16, acting_version: u16) -> Result<Self, SbeError> {{"
    );
    let _ = writeln!(out, "        let block = acting_block_length as usize;");
    let _ = writeln!(out, "        crate::codec::check(buf, 0, block)?;");
    gen_decode_fields(out, &m.fields, "0", "block");
    let _ = writeln!(out, "        #[allow(unused_mut, unused_variables)]");
    let _ = writeln!(out, "        let mut pos = block;");
    for g in &m.groups {
        let _ = writeln!(
            out,
            "        let {name} = if {since}true {{ let (entry_block, count) = crate::codec::group_header(buf, &mut pos)?; let mut entries = Vec::with_capacity(count.min(1024)); for _ in 0..count {{ entries.push({ty}::decode_entry(buf, &mut pos, entry_block, acting_version)?); }} entries }} else {{ Vec::new() }};",
            name = g.rust_name,
            since = since_cond(g.since),
            ty = g.struct_name
        );
    }
    gen_data_decode(out, &m.data);
    let _ = writeln!(out, "        let _ = (acting_version, pos);");
    let fields: Vec<String> = m
        .fields
        .iter()
        .map(|f| f.rust_name.clone())
        .chain(m.groups.iter().map(|g| g.rust_name.clone()))
        .chain(m.data.iter().map(|d| d.rust_name.clone()))
        .collect();
    let _ = writeln!(out, "        Ok(Self {{ {} }})", fields.join(", "));
    let _ = writeln!(out, "    }}");
    let _ = writeln!(out, "}}\n");
}

fn gen_enum(out: &mut String, name: &str, p: Prim, values: &[(String, String, String)]) {
    let _ = writeln!(out, "/// Enum `{name}` (encoding `{}`).", p.rust);
    let _ = writeln!(
        out,
        "#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]"
    );
    let _ = writeln!(out, "pub enum {name} {{");
    for (variant, _, doc) in values {
        if !doc.is_empty() {
            let _ = writeln!(out, "    /// {doc}");
        }
        let _ = writeln!(out, "    {variant},");
    }
    let _ = writeln!(out, "    /// The encoding's null value.");
    let _ = writeln!(out, "    #[default]");
    let _ = writeln!(out, "    NullVal,");
    let _ = writeln!(out, "    /// A value not known to this schema version.");
    let _ = writeln!(out, "    Other({}),", p.rust);
    let _ = writeln!(out, "}}\n");
    let _ = writeln!(out, "impl {name} {{");
    let _ = writeln!(out, "    /// Maps a raw wire value.");
    let _ = writeln!(out, "    pub fn from_raw(raw: {}) -> Self {{", p.rust);
    let _ = writeln!(out, "        match raw {{");
    for (variant, value, _) in values {
        let _ = writeln!(out, "            {value} => Self::{variant},");
    }
    let _ = writeln!(out, "            {} => Self::NullVal,", p.null);
    let _ = writeln!(out, "            other => Self::Other(other),");
    let _ = writeln!(out, "        }}");
    let _ = writeln!(out, "    }}");
    let _ = writeln!(out, "    /// Raw wire value.");
    let _ = writeln!(out, "    pub fn raw(self) -> {} {{", p.rust);
    let _ = writeln!(out, "        match self {{");
    for (variant, value, _) in values {
        let _ = writeln!(out, "            Self::{variant} => {value},");
    }
    let _ = writeln!(out, "            Self::NullVal => {},", p.null);
    let _ = writeln!(out, "            Self::Other(raw) => raw,");
    let _ = writeln!(out, "        }}");
    let _ = writeln!(out, "    }}");
    let _ = writeln!(out, "    /// All named values.");
    let values_list: Vec<String> = values
        .iter()
        .map(|(v, _, _)| format!("Self::{v}"))
        .collect();
    let _ = writeln!(
        out,
        "    pub const VALUES: &'static [Self] = &[{}];",
        values_list.join(", ")
    );
    let _ = writeln!(out, "}}\n");
}

fn generate(file: &Path) -> String {
    let text = std::fs::read_to_string(file).expect("schema");
    let doc_tree = roxmltree::Document::parse(&text).expect("valid XML");
    let root = doc_tree.root_element();
    assert_eq!(root.attribute("byteOrder"), Some("littleEndian"));
    let schema_id: u16 = root.attribute("id").expect("id").parse().expect("id");
    let version: u16 = root
        .attribute("version")
        .unwrap_or("0")
        .parse()
        .expect("version");
    let mut out = String::new();
    let _ = writeln!(
        out,
        "// Generated by aeron-sbe/build.rs from {}. Do not edit.\n",
        file.file_name().unwrap().to_string_lossy()
    );
    let _ = writeln!(out, "use crate::{{MessageHeader, SbeError}};\n");
    let _ = writeln!(out, "/// Schema id.");
    let _ = writeln!(out, "pub const SCHEMA_ID: u16 = {schema_id};");
    let _ = writeln!(out, "/// Schema version.");
    let _ = writeln!(out, "pub const SCHEMA_VERSION: u16 = {version};");
    if let Some(sv) = root.attribute("semanticVersion") {
        let _ = writeln!(out, "/// Semantic version of the schema.");
        let _ = writeln!(out, "pub const SEMANTIC_VERSION: &str = \"{sv}\";");
    }
    let _ = writeln!(out);

    let mut types: BTreeMap<String, TypeDef> = BTreeMap::new();
    let types_node = root
        .children()
        .find(|c| c.has_tag_name("types"))
        .expect("types");
    for t in types_node.children().filter(|c| c.is_element()) {
        let name = t.attribute("name").expect("type name");
        match t.tag_name().name() {
            "type" => {
                let p =
                    prim(t.attribute("primitiveType").expect("primitiveType")).expect("primitive");
                let null = match t.attribute("nullValue") {
                    Some(v) => format!("{v} as {}", p.rust),
                    None => p.null.to_string(),
                };
                let _ = writeln!(out, "/// Null value of `{name}`.");
                let _ = writeln!(
                    out,
                    "pub const {}_NULL: {} = {null};",
                    snake(name).to_uppercase(),
                    p.rust
                );
                types.insert(name.to_string(), TypeDef::Simple { prim: p, null });
            }
            "enum" => {
                let p = prim(t.attribute("encodingType").expect("encodingType")).expect("encoding");
                let values: Vec<(String, String, String)> = t
                    .children()
                    .filter(|c| c.has_tag_name("validValue"))
                    .map(|v| {
                        let variant = camel(v.attribute("name").expect("value name"));
                        assert!(
                            variant != "NullVal" && variant != "Other",
                            "reserved variant {variant}"
                        );
                        (
                            variant,
                            v.text().expect("value").trim().to_string(),
                            doc(&v),
                        )
                    })
                    .collect();
                gen_enum(&mut out, name, p, &values);
                types.insert(
                    name.to_string(),
                    TypeDef::Enum {
                        name: name.to_string(),
                        prim: p,
                    },
                );
            }
            _ => {}
        }
    }

    let mut messages = Vec::new();
    for m in root
        .children()
        .filter(|c| c.is_element() && c.tag_name().name() == "message")
    {
        let name = camel(m.attribute("name").expect("message name"));
        let (fields, groups, data, computed) = parse_fields_and_data(m, &types, &name);
        let block_length = m
            .attribute("blockLength")
            .map(|b| b.parse().expect("blockLength"))
            .unwrap_or(computed);
        messages.push(Message {
            rust_name: name,
            id: m.attribute("id").expect("id").parse().expect("id"),
            block_length,
            fields,
            groups,
            data,
            doc: doc(&m),
        });
    }
    for m in &messages {
        gen_message(&mut out, m);
    }

    // Dispatch over all messages of the schema.
    let _ = writeln!(out, "/// Any message of the schema.");
    let _ = writeln!(out, "#[derive(Debug, Clone, PartialEq)]");
    let _ = writeln!(out, "pub enum Message {{");
    for m in &messages {
        let _ = writeln!(out, "    {0}({0}),", m.rust_name);
    }
    let _ = writeln!(out, "}}\n");
    let _ = writeln!(out, "impl Message {{");
    let _ = writeln!(
        out,
        "    /// Decodes any message of this schema by template id."
    );
    let _ = writeln!(
        out,
        "    pub fn decode(buf: &[u8]) -> Result<Self, SbeError> {{"
    );
    let _ = writeln!(out, "        let header = MessageHeader::decode(buf)?;");
    let _ = writeln!(out, "        header.check_schema(SCHEMA_ID)?;");
    let _ = writeln!(
        out,
        "        let body = &buf[MessageHeader::ENCODED_LENGTH..];"
    );
    let _ = writeln!(out, "        Ok(match header.template_id {{");
    for m in &messages {
        let _ = writeln!(
            out,
            "            {0}::TEMPLATE_ID => Self::{0}({0}::decode_body(body, header.block_length, header.version)?),",
            m.rust_name
        );
    }
    let _ = writeln!(
        out,
        "            other => return Err(SbeError::UnknownTemplate(other)),"
    );
    let _ = writeln!(out, "        }})");
    let _ = writeln!(out, "    }}");
    let _ = writeln!(
        out,
        "    /// Arbitrary message of `template_id` (property tests)."
    );
    let _ = writeln!(out, "    #[doc(hidden)]");
    let _ = writeln!(
        out,
        "    pub fn arbitrary(template_id: u16, next: &mut dyn FnMut() -> u64) -> Option<Self> {{"
    );
    let _ = writeln!(out, "        Some(match template_id {{");
    for m in &messages {
        let _ = writeln!(
            out,
            "            {0}::TEMPLATE_ID => Self::{0}({0}::arbitrary(next)),",
            m.rust_name
        );
    }
    let _ = writeln!(out, "            _ => return None,");
    let _ = writeln!(out, "        }})");
    let _ = writeln!(out, "    }}");
    let _ = writeln!(out, "    /// Template id of the message.");
    let _ = writeln!(out, "    pub fn template_id(&self) -> u16 {{");
    let _ = writeln!(out, "        match self {{");
    for m in &messages {
        let _ = writeln!(
            out,
            "            Self::{0}(_) => {0}::TEMPLATE_ID,",
            m.rust_name
        );
    }
    let _ = writeln!(out, "        }}");
    let _ = writeln!(out, "    }}");
    let _ = writeln!(out, "    /// Encodes the message with its header.");
    let _ = writeln!(
        out,
        "    pub fn encode(&self, out: &mut Vec<u8>) -> Result<usize, SbeError> {{"
    );
    let _ = writeln!(out, "        match self {{");
    for m in &messages {
        let _ = writeln!(
            out,
            "            Self::{}(m) => m.encode(out),",
            m.rust_name
        );
    }
    let _ = writeln!(out, "        }}");
    let _ = writeln!(out, "    }}");
    let _ = writeln!(out, "}}");
    let _ = writeln!(out, "\n/// Template ids of all messages.");
    let ids: Vec<String> = messages.iter().map(|m| m.id.to_string()).collect();
    let _ = writeln!(
        out,
        "pub const TEMPLATE_IDS: &[u16] = &[{}];",
        ids.join(", ")
    );
    out
}

fn main() {
    let manifest = std::env::var("CARGO_MANIFEST_DIR").expect("manifest dir");
    let out_dir = std::env::var("OUT_DIR").expect("out dir");
    for (module, file) in SCHEMAS {
        let path = Path::new(&manifest).join("schemas").join(file);
        println!("cargo:rerun-if-changed={}", path.display());
        let code = generate(&path);
        std::fs::write(Path::new(&out_dir).join(format!("{module}.rs")), code)
            .expect("write generated code");
    }
    println!("cargo:rerun-if-changed=build.rs");
}
