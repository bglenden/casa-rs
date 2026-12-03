// SPDX-License-Identifier: LGPL-3.0-or-later
//! Small XML trees for the size-limited main and subset MIME headers only.
use std::collections::BTreeMap;

use quick_xml::events::{BytesStart, Event};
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
        for attr in tag.attributes() {
            let attr = attr.map_err(invalid)?;
            // XML namespace declarations are outside the application's attribute set.
            let key = attr.key.as_ref();
            if key == "xmlns" || key.starts_with("xmlns:") {
                continue;
            }
            let name = attr.key.local_name().into_inner();
            let value = attr
                .normalized_value(XmlVersion::Implicit1_0)
                .map_err(invalid)?;
            if attributes
                .insert(name.to_owned(), value.into_owned())
                .is_some()
            {
                return Err(invalid(format!("duplicate XML attribute {name}")));
            }
        }
        Ok(Self {
            name: tag.local_name().into_inner().to_owned(),
            attributes,
            ..Default::default()
        })
    }

    pub(super) fn attr(&self, name: &str) -> Result<&str> {
        self.attributes
            .get(name)
            .map(String::as_str)
            .ok_or_else(|| invalid(format!("{} lacks {name}", self.name)))
    }

    pub(super) fn child(&self, name: &str) -> Result<&Self> {
        let mut matches = self.children.iter().filter(|n| n.name == name);
        let child = matches
            .next()
            .ok_or_else(|| invalid(format!("{} lacks {name}", self.name)))?;
        if matches.next().is_some() {
            return Err(invalid(format!("duplicate {name} in {}", self.name)));
        }
        Ok(child)
    }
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
            Event::Text(text) => parents.last_mut().unwrap().text.push_str(text.as_ref()),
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
