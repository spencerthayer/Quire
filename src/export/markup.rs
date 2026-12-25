//! Converts sanitized article HTML to strict XHTML for EPUB and to plain text for
//! speech. Stored HTML is not valid XML (`<br>`, `&nbsp;`) and may nest elements in ways
//! EPUB forbids, so the output is rebuilt from a small set of elements.

use dom_query::{Document, NodeRef};
use url::Url;

use crate::articles::normalizer::normalize_whitespace;

/// Deeper content is kept as plain text, so hostile nesting cannot exhaust the stack.
const MAX_DEPTH: usize = 100;

const BLOCKS: [&str; 30] = [
    "p",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "ul",
    "ol",
    "li",
    "dl",
    "dt",
    "dd",
    "blockquote",
    "pre",
    "hr",
    "figure",
    "figcaption",
    "table",
    "caption",
    "thead",
    "tbody",
    "tfoot",
    "tr",
    "td",
    "th",
    "div",
    "section",
    "article",
    "body",
];

const INLINES: [&str; 16] = [
    "em", "i", "strong", "b", "u", "s", "del", "ins", "sub", "sup", "mark", "small", "abbr",
    "cite", "q", "code",
];

#[derive(Debug, Default, PartialEq)]
pub struct Markup {
    pub xhtml: String,
    /// Paragraphs separated by blank lines.
    pub text: String,
}

pub fn convert(html: &str) -> Markup {
    let mut out = Markup::default();
    if let Some(body) = Document::from(html).body() {
        out.flow(body.children_it(false), 0);
    }
    out
}

/// Escape text for XML content and attributes, dropping characters XML cannot contain.
pub fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            c if is_xml_char(c) => out.push(c),
            _ => {}
        }
    }
    out
}

pub fn is_xml_char(c: char) -> bool {
    matches!(c, '\t' | '\n' | '\r' | ' '..='\u{FFFD}' | '\u{10000}'..)
}

fn name(node: &NodeRef) -> String {
    node.node_name().map(|n| n.to_string()).unwrap_or_default()
}

fn is_block(node: &NodeRef) -> bool {
    node.is_element()
        && (BLOCKS.contains(&name(node).as_str())
            || node
                .descendants_it()
                .any(|d| d.is_element() && BLOCKS.contains(&name(&d).as_str())))
}

impl Markup {
    fn push_block(&mut self, tag: &str, xhtml: &str, text: &str) {
        self.xhtml.push_str(&format!("<{tag}>{xhtml}</{tag}>\n"));
        self.push_text(text);
    }

    fn push_text(&mut self, text: &str) {
        let text = text.trim();
        if !text.is_empty() {
            self.text.push_str(text);
            self.text.push_str("\n\n");
        }
    }

    /// Block content. Loose text and inline elements between blocks become paragraphs.
    fn flow<'a>(&mut self, nodes: impl Iterator<Item = NodeRef<'a>>, depth: usize) {
        let mut run = Vec::new();
        for node in nodes {
            if is_block(&node) {
                self.phrase("p", &run, depth);
                run.clear();
                self.block(&node, depth + 1);
            } else {
                run.push(node);
            }
        }
        self.phrase("p", &run, depth);
    }

    /// One element that holds only inline content. Skipped when it has no text.
    fn phrase(&mut self, tag: &str, nodes: &[NodeRef], depth: usize) {
        let mut inner = Self::default();
        for node in nodes {
            inner.inline(node, depth + 1);
        }
        let text = normalize_whitespace(&inner.text);
        if !text.is_empty() {
            self.push_block(tag, inner.xhtml.trim(), &text);
        }
    }

    fn block(&mut self, node: &NodeRef, depth: usize) {
        if depth > MAX_DEPTH {
            let text = normalize_whitespace(&node.text());
            if !text.is_empty() {
                self.push_block("p", &escape(&text), &text);
            }
            return;
        }
        match name(node).as_str() {
            // The article title is the only h1.
            "h1" => self.phrase("h2", &node.children(), depth),
            tag @ ("h2" | "h3" | "h4" | "h5" | "h6") => self.phrase(tag, &node.children(), depth),
            "hr" => self.xhtml.push_str("<hr/>\n"),
            "pre" => {
                let text = node.text();
                if !text.trim().is_empty() {
                    self.push_block("pre", &escape(&text), &text);
                }
            }
            "blockquote" => {
                let mut inner = Self::default();
                inner.flow(node.children_it(false), depth);
                if !inner.xhtml.is_empty() {
                    self.push_block("blockquote", &inner.xhtml, &inner.text);
                }
            }
            tag @ ("ul" | "ol") => self.list(tag, node, depth),
            "table" => self.table(node, depth),
            _ => self.flow(node.children_it(false), depth),
        }
    }

    fn list(&mut self, tag: &str, node: &NodeRef, depth: usize) {
        let mut items = Self::default();
        let mut number = 0;
        for child in node.children_it(false) {
            let mut item = Self::default();
            if name(&child) == "li" {
                item.flow(child.children_it(false), depth);
            } else {
                item.flow(std::iter::once(child), depth);
            }
            if item.xhtml.is_empty() {
                continue;
            }
            number += 1;
            let text = if tag == "ol" {
                format!("{number}. {}", item.text)
            } else {
                item.text
            };
            items.push_block("li", &item.xhtml, &text);
        }
        if number > 0 {
            self.push_block(tag, &items.xhtml, &items.text);
        }
    }

    fn table(&mut self, node: &NodeRef, depth: usize) {
        let mut rows = Vec::new();
        for child in node.children_it(false) {
            match name(&child).as_str() {
                "tr" => rows.push(child),
                "thead" | "tbody" | "tfoot" => {
                    rows.extend(child.children_it(false).filter(|n| name(n) == "tr"));
                }
                "caption" => self.flow(child.children_it(false), depth),
                _ => {}
            }
        }
        let mut body = Self::default();
        for row in rows {
            let mut cells = String::new();
            let mut spoken = Vec::new();
            for cell in row.children_it(false) {
                let tag = name(&cell);
                if tag != "td" && tag != "th" {
                    continue;
                }
                let mut inner = Self::default();
                inner.flow(cell.children_it(false), depth);
                cells.push_str(&format!("<{tag}>{}</{tag}>", inner.xhtml));
                let text = normalize_whitespace(&inner.text);
                if !text.is_empty() {
                    spoken.push(text);
                }
            }
            if !spoken.is_empty() {
                body.push_block("tr", &cells, &spoken.join(", "));
            }
        }
        if !body.xhtml.is_empty() {
            self.push_block("table", &body.xhtml, &body.text);
        }
    }

    fn inline(&mut self, node: &NodeRef, depth: usize) {
        if node.is_text() || depth > MAX_DEPTH {
            let text = node.text();
            self.xhtml.push_str(&escape(&text));
            self.text.push_str(&text);
            return;
        }
        if !node.is_element() {
            return;
        }
        let tag = name(node);
        let mut inner = Self::default();
        for child in node.children_it(false) {
            inner.inline(&child, depth + 1);
        }
        self.text.push_str(&inner.text);
        match tag.as_str() {
            "br" => {
                self.xhtml.push_str("<br/>");
                self.text.push(' ');
            }
            "a" => match node.attr("href").and_then(|href| link_target(&href)) {
                Some(href) if !inner.text.trim().is_empty() => self.xhtml.push_str(&format!(
                    "<a href=\"{}\">{}</a>",
                    escape(&href),
                    inner.xhtml
                )),
                _ => self.xhtml.push_str(&inner.xhtml),
            },
            tag if INLINES.contains(&tag) => self
                .xhtml
                .push_str(&format!("<{tag}>{}</{tag}>", inner.xhtml)),
            tag => {
                self.xhtml.push_str(&inner.xhtml);
                if BLOCKS.contains(&tag) {
                    self.xhtml.push(' ');
                    self.text.push(' ');
                }
            }
        }
    }
}

fn link_target(href: &str) -> Option<String> {
    Url::parse(href)
        .ok()
        .filter(|url| matches!(url.scheme(), "http" | "https" | "mailto"))
        .map(String::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn produces_strict_xhtml_and_plain_text() {
        let out = convert(
            "Loose &amp; <b>bold</b><h1>Head</h1><p>One<br>two&nbsp;three\u{1}</p>\
             <span>wrapped<div>inner</div></span>\
             <ol>stray<li>First</li><li><p>Second</p></li><li> </li></ol>\
             <p><a href=\"https://e.com/?a=1&amp;b=2\">link</a> <a href=\"javascript:x\">bad</a></p>",
        );
        assert_eq!(
            out.xhtml,
            "<p>Loose &amp; <b>bold</b></p>\n<h2>Head</h2>\n<p>One<br/>two\u{a0}three</p>\n\
             <p>wrapped</p>\n<p>inner</p>\n\
             <ol><li><p>stray</p>\n</li>\n<li><p>First</p>\n</li>\n<li><p>Second</p>\n</li>\n</ol>\n\
             <p><a href=\"https://e.com/?a=1&amp;b=2\">link</a> bad</p>\n"
        );
        assert!(
            out.text
                .starts_with("Loose & bold\n\nHead\n\nOne two three")
        );
        assert!(
            out.text
                .contains("1. stray\n\n2. First\n\n3. Second\n\nlink bad")
        );
        assert!(
            !out.text.contains("https://"),
            "addresses are not read aloud"
        );
    }

    #[test]
    fn keeps_tables_and_drops_empty_blocks() {
        let out = convert(
            "<table><tr><th>City</th><th>Temp</th></tr><tr><td>Oslo</td><td>3</td></tr></table>\
             <p> </p><ul></ul><blockquote></blockquote>",
        );
        assert_eq!(out.text, "City, Temp\n\nOslo, 3\n\n");
        assert_eq!(out.xhtml.matches("<tr>").count(), 2);
        assert!(!out.xhtml.contains("<ul>") && !out.xhtml.contains("<blockquote>"));
    }

    #[test]
    fn survives_extreme_nesting() {
        let html = format!("{}deep{}", "<div>".repeat(5000), "</div>".repeat(5000));
        assert_eq!(convert(&html).text, "deep\n\n");
    }
}
