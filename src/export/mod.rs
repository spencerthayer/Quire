//! Writes a composed publication as EPUB 3 and plain text. Knows nothing about SQLite.

pub mod markup;

use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::Write as _;
use std::path::Path;

use chrono::{DateTime, Utc};
use epub_builder::{EpubBuilder, EpubContent, EpubVersion, ReferenceType, ZipLibrary};
use url::Url;

use crate::ai::BriefingContent;
use crate::articles::sanitizer::sanitize_article_html;
use markup::{Markup, escape, is_xml_char};

const STYLESHEET: &str = "body { line-height: 1.5; }
h1, h2, h3 { line-height: 1.25; }
.byline { font-style: italic; }
blockquote { margin: 1em 1.5em; }
pre { white-space: pre-wrap; }
th, td { padding: 0.25em 0.5em; text-align: left; vertical-align: top; }
";

pub struct Publication {
    pub title: String,
    pub published: DateTime<Utc>,
    pub briefing: Option<(String, BriefingContent)>,
    pub articles: Vec<PublicationArticle>,
}

pub struct PublicationArticle {
    pub title: String,
    pub source: String,
    pub author: Option<String>,
    /// Already formatted for display.
    pub date: Option<String>,
    pub url: String,
    pub summary: Option<String>,
    pub html: String,
}

impl PublicationArticle {
    fn byline(&self) -> String {
        [
            Some(self.source.as_str()),
            self.author.as_deref(),
            self.date.as_deref(),
        ]
        .into_iter()
        .flatten()
        .filter(|part| !part.trim().is_empty())
        .collect::<Vec<_>>()
        .join(", ")
    }
}

/// Write `{stem}.epub` and `{stem}.txt` in `dir`, replacing earlier versions.
pub fn write_files(dir: &Path, stem: &str, publication: &Publication) -> anyhow::Result<()> {
    let bodies: Vec<Markup> = publication
        .articles
        .iter()
        .map(|a| {
            let base = Url::parse(&a.url).ok();
            markup::convert(&sanitize_article_html(&a.html, base.as_ref()))
        })
        .collect();
    fs::create_dir_all(dir)?;
    write_file(dir, &format!("{stem}.epub"), &epub(publication, &bodies)?)?;
    write_file(
        dir,
        &format!("{stem}.txt"),
        plain_text(publication, &bodies).as_bytes(),
    )
}

/// Write to a temporary name first, so a crash cannot leave a partial file.
fn write_file(dir: &Path, name: &str, bytes: &[u8]) -> anyhow::Result<()> {
    let partial = dir.join(format!("{name}.part"));
    let mut file = File::create(&partial)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(partial, dir.join(name))?;
    Ok(())
}

fn page(title: &str, body: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<!DOCTYPE html>\n\
         <html xmlns=\"http://www.w3.org/1999/xhtml\">\n<head>\n<title>{}</title>\n\
         <link rel=\"stylesheet\" type=\"text/css\" href=\"stylesheet.css\"/>\n</head>\n\
         <body>\n{body}</body>\n</html>\n",
        escape(title)
    )
}

fn epub(publication: &Publication, bodies: &[Markup]) -> epub_builder::Result<Vec<u8>> {
    let xml_text = |text: &str| -> String { text.chars().filter(|c| is_xml_char(*c)).collect() };

    let mut book = EpubBuilder::new(ZipLibrary::new()?)?;
    book.epub_version(EpubVersion::V33);
    // No author: epub-builder 0.8 gives authors and languages the same XML id.
    // adderall: one fixed language. Store each feed's language if hyphenation or the
    // reading voice is wrong for non-English feeds.
    book.add_language("en");
    book.set_title(xml_text(&publication.title));
    book.set_generator("Quire");
    book.set_toc_name("Contents");
    book.set_publication_date(publication.published);
    book.stylesheet(STYLESHEET.as_bytes())?;

    let skim = page("Quick Skim", &quick_skim(publication));
    book.add_content(
        EpubContent::new("skim.xhtml", skim.as_bytes())
            .title("Quick Skim")
            .reftype(ReferenceType::Text),
    )?;
    if let Some((title, content)) = &publication.briefing {
        let html = page(title, &briefing(title, content));
        book.add_content(
            EpubContent::new("briefing.xhtml", html.as_bytes()).title(xml_text(title)),
        )?;
    }
    for (index, (article, body)) in publication.articles.iter().zip(bodies).enumerate() {
        let number = index + 1;
        let html = page(
            &article.title,
            &format!(
                "<h1 id=\"article-{number}\">{}</h1>\n<p class=\"byline\">{}</p>\n{}\
                 <p><a href=\"{}\">Read the original</a></p>\n",
                escape(&article.title),
                escape(&article.byline()),
                body.xhtml,
                escape(&article.url),
            ),
        );
        book.add_content(
            EpubContent::new(format!("article-{number}.xhtml"), html.as_bytes())
                .title(xml_text(&article.title)),
        )?;
    }
    let mut bytes = Vec::new();
    book.generate(&mut bytes)?;
    Ok(bytes)
}

fn quick_skim(publication: &Publication) -> String {
    let mut out = format!(
        "<h1>{}</h1>\n<h2>Quick Skim</h2>\n",
        escape(&publication.title)
    );
    if let Some((title, _)) = &publication.briefing {
        let _ = writeln!(
            out,
            "<p><a href=\"briefing.xhtml\">Briefing: {}</a></p>",
            escape(title)
        );
    }
    out.push_str("<ol>\n");
    for (index, article) in publication.articles.iter().enumerate() {
        let number = index + 1;
        let _ = write!(
            out,
            "<li><p><a href=\"article-{number}.xhtml#article-{number}\">{}</a></p>\n\
             <p class=\"byline\">{} (<a href=\"{}\">original</a>)</p>",
            escape(&article.title),
            escape(&article.source),
            escape(&article.url),
        );
        if let Some(summary) = &article.summary {
            let _ = write!(out, "\n<p>{}</p>", escape(summary));
        }
        out.push_str("</li>\n");
    }
    out.push_str("</ol>\n");
    out
}

fn briefing(title: &str, content: &BriefingContent) -> String {
    let mut out = format!("<h1>{}</h1>\n", escape(title));
    if !content.introduction.is_empty() {
        let _ = writeln!(out, "<p>{}</p>", escape(&content.introduction));
    }
    for section in &content.sections {
        let _ = write!(
            out,
            "<h2>{}</h2>\n<p>{}</p>\n<ul>\n",
            escape(&section.heading),
            escape(&section.text)
        );
        for source in &section.sources {
            let _ = writeln!(
                out,
                "<li><a href=\"{}\">{}</a></li>",
                escape(&source.url),
                escape(&source.title)
            );
        }
        out.push_str("</ul>\n");
    }
    out
}

/// Meant to be read aloud: no web addresses, markup, or decoration.
fn plain_text(publication: &Publication, bodies: &[Markup]) -> String {
    let mut out = format!("{}\n\nQuick Skim\n\n", publication.title);
    for (index, article) in publication.articles.iter().enumerate() {
        let _ = writeln!(out, "{}. {} ({})", index + 1, article.title, article.source);
    }
    out.push('\n');
    if let Some((title, content)) = &publication.briefing {
        let _ = write!(out, "\nBriefing: {title}\n\n");
        if !content.introduction.is_empty() {
            let _ = write!(out, "{}\n\n", content.introduction);
        }
        for section in &content.sections {
            let _ = write!(out, "{}\n\n{}\n\n", section.heading, section.text);
        }
    }
    for (article, body) in publication.articles.iter().zip(bodies) {
        let _ = write!(
            out,
            "\n{}\n\n{}\n\n{}",
            article.title,
            article.byline(),
            body.text
        );
    }
    out.truncate(out.trim_end().len());
    out.push('\n');
    out
}
