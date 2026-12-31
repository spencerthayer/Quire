//! Per-feed rules: which entries are stored, and how their full text is obtained.

use serde::{Deserialize, Serialize};
use sqlx::{FromRow, SqlitePool};

use crate::articles::normalizer::html_to_normalized_text;
use crate::error::{AppError, AppResult};
use crate::feeds::parser::NormalizedFeedEntry;

pub const MAX_MIN_WORDS: i64 = 100_000;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, FromRow)]
pub struct FeedRules {
    /// Comma-separated. When set, an entry must contain at least one of them.
    pub allow_keywords: String,
    /// Comma-separated. An entry that contains one of them is not stored.
    pub block_keywords: String,
    /// Shorter articles are stored but left out of editions and automatic AI analysis.
    pub min_words: i64,
    /// Use the text in the feed instead of downloading the article page.
    pub use_feed_text: bool,
    /// CSS selector of the article text. Empty means automatic detection.
    pub content_selector: String,
}

impl FeedRules {
    /// Validate user input and return its stored form.
    pub fn normalized(&self) -> AppResult<Self> {
        let selector = self.content_selector.trim();
        if selector.chars().count() > 500
            || (!selector.is_empty() && dom_query::Matcher::new(selector).is_err())
        {
            return Err(AppError::Validation(
                "Article text selector must be a valid CSS selector of at most 500 characters."
                    .to_string(),
            ));
        }
        Ok(Self {
            allow_keywords: normalize_keywords(&self.allow_keywords, "Required keywords")?,
            block_keywords: normalize_keywords(&self.block_keywords, "Blocked keywords")?,
            min_words: validate_min_words(self.min_words)?,
            use_feed_text: self.use_feed_text,
            content_selector: selector.to_string(),
        })
    }

    pub fn has_keywords(&self) -> bool {
        !self.allow_keywords.is_empty() || !self.block_keywords.is_empty()
    }

    /// Whether an entry passes the keyword rules, judged by its title and feed text.
    pub fn accepts(&self, entry: &NormalizedFeedEntry) -> bool {
        let summary = html_to_normalized_text(entry.summary.as_deref().unwrap_or_default());
        let text = format!("{}\n{summary}", entry.title).to_lowercase();
        let any = |keywords: &str| {
            keywords
                .split(", ")
                .filter(|k| !k.is_empty())
                .any(|k| contains_term(&text, &k.to_lowercase()))
        };
        !any(&self.block_keywords) && (self.allow_keywords.is_empty() || any(&self.allow_keywords))
    }
}

pub fn validate_min_words(words: i64) -> AppResult<i64> {
    if !(0..=MAX_MIN_WORDS).contains(&words) {
        return Err(AppError::Validation(format!(
            "Minimum length must be between 0 and {MAX_MIN_WORDS} words."
        )));
    }
    Ok(words)
}

fn normalize_keywords(raw: &str, label: &str) -> AppResult<String> {
    if raw.chars().count() > 2000 {
        return Err(AppError::Validation(format!(
            "{label} must not exceed 2000 characters."
        )));
    }
    Ok(raw
        .split([',', '\n'])
        .map(|k| k.split_whitespace().collect::<Vec<_>>().join(" "))
        .filter(|k| !k.is_empty())
        .collect::<Vec<_>>()
        .join(", "))
}

/// Find `term` as a whole word or phrase, so "ai" does not match "said". Scripts without
/// upper and lower case, such as Chinese, do not separate words and match anywhere.
fn contains_term(text: &str, term: &str) -> bool {
    let is_word =
        |c: Option<char>| c.is_some_and(|c| c.is_lowercase() || c.is_uppercase() || c.is_numeric());
    let starts_word = is_word(term.chars().next());
    let ends_word = is_word(term.chars().next_back());
    text.match_indices(term).any(|(at, _)| {
        let before = text[..at].chars().next_back();
        let after = text[at + term.len()..].chars().next();
        !(starts_word && is_word(before)) && !(ends_word && is_word(after))
    })
}

/// How to obtain the full text of an article: the rules of its primary feed.
pub async fn extraction_rules(
    pool: &SqlitePool,
    article_id: i64,
) -> AppResult<(bool, Option<String>)> {
    let row: Option<(bool, String)> = sqlx::query_as(
        "SELECT f.use_feed_text, f.content_selector
         FROM articles a INNER JOIN feeds f ON f.id = a.feed_id
         WHERE a.id = ?",
    )
    .bind(article_id)
    .fetch_optional(pool)
    .await?;
    let (use_feed_text, selector) = row.unwrap_or_default();
    Ok((
        use_feed_text,
        Some(selector).filter(|selector| !selector.is_empty()),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn accepts(allow: &str, block: &str, title: &str, summary: &str) -> bool {
        FeedRules {
            allow_keywords: allow.to_string(),
            block_keywords: block.to_string(),
            ..Default::default()
        }
        .normalized()
        .unwrap()
        .accepts(&NormalizedFeedEntry {
            external_guid: None,
            canonical_url: String::new(),
            original_source_url: String::new(),
            title: title.to_string(),
            author: None,
            summary: Some(summary.to_string()),
            published_at: None,
            entry_updated_at: None,
        })
    }

    #[test]
    fn keywords_match_whole_words_in_title_and_text() {
        assert!(accepts("", "", "Anything", ""));
        assert!(!accepts("AI", "", "She said so", "<p>Rain</p>"));
        assert!(accepts("AI", "", "New (AI) model", ""));
        assert!(accepts(
            "rust\nopen source",
            "",
            "News",
            "<p>An <b>Open</b> source tool</p>"
        ));
        assert!(!accepts("rust", "sponsored", "Rust 2", "Sponsored post"));
        assert!(!accepts("", "C++", "Why C++ wins", ""));
        assert!(!accepts("", "人工", "关于人工智能", ""));
        assert!(accepts("", "Élan", "An élans story", ""));
        assert!(!accepts("", "Élan", "ÉLAN returns", ""));
    }

    #[test]
    fn rejects_unusable_rules() {
        for rules in [
            FeedRules {
                content_selector: "div[".to_string(),
                ..Default::default()
            },
            FeedRules {
                min_words: -1,
                ..Default::default()
            },
        ] {
            assert!(rules.normalized().is_err());
        }
    }
}
