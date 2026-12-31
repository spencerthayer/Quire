//! Publication profiles: what goes into an edition and when it is built.

use chrono::{NaiveTime, Weekday};
use sqlx::{FromRow, SqlitePool};

use crate::error::{AppError, AppResult};
use crate::feeds::normalize_tags;
use crate::feeds::rules::validate_min_words;

/// Stored day names with their labels, in display order.
pub const DAYS: [(&str, &str); 7] = [
    ("mon", "Monday"),
    ("tue", "Tuesday"),
    ("wed", "Wednesday"),
    ("thu", "Thursday"),
    ("fri", "Friday"),
    ("sat", "Saturday"),
    ("sun", "Sunday"),
];

#[derive(Debug, Clone, FromRow)]
pub struct Profile {
    /// 0 for a profile that is not stored.
    pub id: i64,
    pub name: String,
    pub enabled: bool,
    pub days: String,
    pub time: String,
    pub tags: String,
    pub max_articles: i64,
    pub max_per_feed: i64,
    pub min_relevance: i64,
    pub min_words: i64,
    /// Add a briefing to scheduled editions when automatic AI analysis is on.
    pub briefing: bool,
    /// Send scheduled editions to ElevenReader.
    pub deliver: bool,
}

/// Used for on-demand editions without a profile, and to prefill the form for a new one.
impl Default for Profile {
    fn default() -> Self {
        Self {
            id: 0,
            name: "Edition".to_string(),
            enabled: true,
            days: DAYS.map(|(day, _)| day).join(","),
            time: "06:00".to_string(),
            tags: String::new(),
            max_articles: 20,
            max_per_feed: 5,
            min_relevance: 0,
            min_words: 0,
            briefing: true,
            deliver: false,
        }
    }
}

impl Profile {
    pub fn runs_on(&self, day: &str) -> bool {
        self.days.split(',').any(|d| d == day)
    }

    pub fn weekdays(&self) -> Vec<Weekday> {
        self.days
            .split(',')
            .filter_map(|d| d.parse().ok())
            .collect()
    }

    pub fn build_time(&self) -> NaiveTime {
        // Only validated times are stored, so the fallback is never used.
        NaiveTime::parse_from_str(&self.time, "%H:%M").unwrap_or_default()
    }

    pub fn schedule(&self) -> String {
        if !self.enabled {
            return "Paused".to_string();
        }
        let days: Vec<&str> = DAYS
            .iter()
            .filter(|(day, _)| self.runs_on(day))
            .map(|(_, label)| *label)
            .collect();
        match days.len() {
            7 => format!("Every day at {}", self.time),
            _ => format!("{} at {}", days.join(", "), self.time),
        }
    }

    /// Lowercase JSON array of the tags, for `articles::tagged_sql`.
    pub fn tags_json(&self) -> String {
        tags_json(&self.tags)
    }

    fn normalized(&self) -> AppResult<Self> {
        let invalid = |message: &str| Err(AppError::Validation(message.to_string()));
        let name = self.name.trim();
        if name.is_empty() || name.chars().count() > 100 || name.chars().any(char::is_control) {
            return invalid("Profile name must have 1 to 100 characters.");
        }
        let days: Vec<&str> = DAYS
            .iter()
            .map(|(day, _)| *day)
            .filter(|day| self.runs_on(day))
            .collect();
        if days.is_empty() {
            return invalid("Choose at least one day. To stop building, pause the profile.");
        }
        let Ok(time) = NaiveTime::parse_from_str(self.time.trim(), "%H:%M") else {
            return invalid("Time must be a 24-hour time such as 06:00.");
        };
        if !(1..=100).contains(&self.max_articles) || !(1..=100).contains(&self.max_per_feed) {
            return invalid("Article limits must be between 1 and 100.");
        }
        if !(0..=100).contains(&self.min_relevance) {
            return invalid("Minimum relevance must be between 0 and 100.");
        }
        Ok(Self {
            name: name.to_string(),
            days: days.join(","),
            time: time.format("%H:%M").to_string(),
            tags: normalize_tags(&self.tags)?,
            min_words: validate_min_words(self.min_words)?,
            ..self.clone()
        })
    }
}

/// SQLite's `lower` only changes ASCII letters, so this does the same.
pub fn tags_json(tags: &str) -> String {
    let tags: Vec<String> = tags
        .split(',')
        .map(|tag| tag.trim().to_ascii_lowercase())
        .filter(|tag| !tag.is_empty())
        .collect();
    serde_json::json!(tags).to_string()
}

const PROFILE_SQL: &str = "
    SELECT id, name, enabled, days, time, tags, max_articles, max_per_feed, min_relevance,
           min_words, briefing, deliver
    FROM edition_profiles";

pub async fn list_profiles(pool: &SqlitePool) -> AppResult<Vec<Profile>> {
    Ok(sqlx::query_as(&format!("{PROFILE_SQL} ORDER BY name, id"))
        .fetch_all(pool)
        .await?)
}

pub async fn find_profile(pool: &SqlitePool, id: i64) -> AppResult<Option<Profile>> {
    Ok(sqlx::query_as(&format!("{PROFILE_SQL} WHERE id = ?"))
        .bind(id)
        .fetch_optional(pool)
        .await?)
}

fn not_found(id: i64) -> AppError {
    AppError::NotFound(format!("Profile with ID {id} was not found."))
}

pub async fn get_profile(pool: &SqlitePool, id: i64) -> AppResult<Profile> {
    find_profile(pool, id).await?.ok_or_else(|| not_found(id))
}

/// Create the profile, or update it when it has an ID. Returns the ID.
pub async fn save_profile(pool: &SqlitePool, profile: &Profile) -> AppResult<i64> {
    let p = profile.normalized()?;
    let sql = if p.id == 0 {
        "INSERT INTO edition_profiles
             (name, enabled, days, time, tags, max_articles, max_per_feed, min_relevance,
              min_words, briefing, deliver)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)"
    } else {
        "UPDATE edition_profiles
         SET name = ?1, enabled = ?2, days = ?3, time = ?4, tags = ?5, max_articles = ?6,
             max_per_feed = ?7, min_relevance = ?8, min_words = ?9, briefing = ?10, deliver = ?11
         WHERE id = ?12"
    };
    let mut query = sqlx::query(sql)
        .bind(&p.name)
        .bind(p.enabled)
        .bind(&p.days)
        .bind(&p.time)
        .bind(&p.tags)
        .bind(p.max_articles)
        .bind(p.max_per_feed)
        .bind(p.min_relevance)
        .bind(p.min_words)
        .bind(p.briefing)
        .bind(p.deliver);
    if p.id != 0 {
        query = query.bind(p.id);
    }
    let result = query.execute(pool).await.map_err(|err| match err {
        sqlx::Error::Database(e) if e.is_unique_violation() => {
            AppError::Conflict(format!("A profile named \"{}\" already exists.", p.name))
        }
        other => AppError::Database(other),
    })?;
    if p.id == 0 {
        Ok(result.last_insert_rowid())
    } else if result.rows_affected() == 0 {
        Err(not_found(p.id))
    } else {
        Ok(p.id)
    }
}

/// Its editions are kept.
pub async fn delete_profile(pool: &SqlitePool, id: i64) -> AppResult<()> {
    let result = sqlx::query("DELETE FROM edition_profiles WHERE id = ?")
        .bind(id)
        .execute(pool)
        .await?;
    if result.rows_affected() == 0 {
        return Err(not_found(id));
    }
    Ok(())
}
