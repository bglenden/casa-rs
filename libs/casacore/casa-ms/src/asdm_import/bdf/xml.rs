// SPDX-License-Identifier: LGPL-3.0-or-later
//! Small XML trees for the size-limited main and subset MIME headers only.
use std::collections::{BTreeMap, BTreeSet};

use quick_xml::events::{BytesRef, BytesStart, Event};
use quick_xml::{Reader, XmlVersion};

use super::{Result, invalid};

#[derive(Default)]
pub(super) struct Node {
    pub(super) name: String,
    pub(super) text: String,
    pub(super) children: Vec<Self>,
    attributes: BTreeMap<String, String>,
}

impl Node {
    fn from_tag(tag: &BytesStart<'_>) -> Result<Self> {
        let mut attributes = BTreeMap::new();
        let mut seen_raw = BTreeSet::new();
        for attr in tag.attributes() {
            let attr = attr.map_err(invalid)?;
            // XML namespace declarations are outside the application's attribute set.
            let key = attr.key.as_ref();
            if key == "xmlns" || key.starts_with("xmlns:") {
                continue;
            }
            if !seen_raw.insert(key.to_owned()) {
                return Err(invalid(format!("duplicate XML attribute {key}")));
            }
            let name = attr.key.local_name().into_inner();
            let value = attr
                .normalized_value(XmlVersion::Implicit1_0)
                .map_err(invalid)?;
            // ALMA WVR headers carry both `schemaVersion="2"` and `xvers:schemaVersion="0"`.
            // Keep unprefixed attributes over prefixed ones with the same local name.
            if !key.contains(':') || !attributes.contains_key(name) {
                attributes.insert(name.to_owned(), value.into_owned());
            }
        }
        Ok(Self {
            name: tag.local_name().into_inner().to_owned(),
            attributes,
            ..Default::default()
        })
    }

    pub(super) fn attr(&self, name: &str) -> Result<&str> {
        self.opt_attr(name)
            .ok_or_else(|| invalid(format!("{} lacks {name}", self.name)))
    }

    pub(super) fn opt_attr(&self, name: &str) -> Option<&str> {
        self.attributes.get(name).map(String::as_str)
    }

    pub(super) fn child(&self, name: &str) -> Result<&Self> {
        self.opt_child(name)?
            .ok_or_else(|| invalid(format!("{} lacks {name}", self.name)))
    }

    pub(super) fn opt_child(&self, name: &str) -> Result<Option<&Self>> {
        let mut matches = self.children.iter().filter(|n| n.name == name);
        let Some(child) = matches.next() else {
            return Ok(None);
        };
        if matches.next().is_some() {
            return Err(invalid(format!("duplicate {name} in {}", self.name)));
        }
        Ok(Some(child))
    }
}

fn decode_entity(reference: &BytesRef<'_>, out: &mut String) -> Result<()> {
    if let Some(ch) = reference.resolve_char_ref().map_err(invalid)? {
        out.push(ch);
    } else {
        let name = reference.as_ref();
        out.push_str(
            quick_xml::escape::resolve_xml_entity(name)
                .ok_or_else(|| invalid(format!("unknown XML entity &{name};")))?,
        );
    }
    Ok(())
}

pub(super) fn root(bytes: &[u8], name: &str) -> Result<Node> {
    let mut r = Reader::from_reader(bytes);
    let mut parents = vec![Node::default()];
    let mut buf = Vec::new();
    loop {
        match r.read_event_into(&mut buf).map_err(invalid)? {
            Event::Start(tag) => {
                if parents.len() == 16 {
                    return Err(invalid("excessive header nesting"));
                }
                parents.push(Node::from_tag(&tag)?);
            }
            Event::Empty(tag) => parents
                .last_mut()
                .unwrap()
                .children
                .push(Node::from_tag(&tag)?),
            Event::End(_) => {
                if parents.len() == 1 {
                    return Err(invalid("unmatched header closing tag"));
                }
                let node = parents.pop().unwrap();
                parents.last_mut().unwrap().children.push(node);
            }
            Event::Text(text) => parents
                .last_mut()
                .unwrap()
                .text
                .push_str(&text.xml_content(XmlVersion::Implicit1_0)),
            Event::CData(text) => parents
                .last_mut()
                .unwrap()
                .text
                .push_str(&text.xml_content(XmlVersion::Implicit1_0)),
            Event::GeneralRef(reference) => {
                decode_entity(&reference, &mut parents.last_mut().unwrap().text)?;
            }
            Event::Decl(_) | Event::Comment(_) => {}
            Event::Eof => break,
            _ => return Err(invalid("unexpected XML construct in BDF header")),
        }
        buf.clear();
    }
    if parents.len() != 1 {
        return Err(invalid("incomplete BDF header"));
    }
    let mut doc = parents.pop().unwrap();
    if !doc.text.trim().is_empty() || doc.children.len() != 1 || doc.children[0].name != name {
        return Err(invalid(format!("expected {name} XML document")));
    }
    Ok(doc.children.pop().unwrap())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_xml_entities_char_refs_and_cdata_while_rejecting_dtd_and_unknown_entities() {
        let doc = root(
            b"<sdmDataHeader><note>a&amp;b&#32;<![CDATA[<ok>]]></note></sdmDataHeader>",
            "sdmDataHeader",
        )
        .unwrap();
        assert_eq!(doc.child("note").unwrap().text, "a&b <ok>");

        assert!(
            root(
                b"<sdmDataHeader><note>&bogus;</note></sdmDataHeader>",
                "sdmDataHeader"
            )
            .is_err()
        );
        assert!(root(b"<!DOCTYPE x><sdmDataHeader/>", "sdmDataHeader").is_err());
    }
}
