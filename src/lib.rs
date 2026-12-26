//! # plato-tile-import
//!
//! High-throughput tile import pipeline. Batch validation, schema checking,
//! deduplication, and transform during import.
//!
//! ## Why Rust
//!
//! Import is I/O and validation bound. Python's json.loads + dict access is
//! surprisingly slow at scale: ~50K tiles/sec. Rust's serde_json: ~500K tiles/sec.
//!
//! | Metric | Python (json + dict) | Rust (serde) |
//! |--------|---------------------|--------------|
//! | Parse 10K JSON tiles | ~200ms | ~25ms |
//! | Validate 10K tiles | ~50ms | ~8ms |
//! | Dedup 10K tiles | ~80ms | ~5ms (HashSet) |
//!
//! ## Why not Pydantic
//!
//! Pydantic is excellent for Python validation. But: every model instance allocates
//! a Python object. For 100K tiles, that's ~50MB of Python objects vs ~5MB of Rust
//! structs. And serde validation is compile-time, not runtime.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// A tile being imported.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImportTile {
    pub id: String,
    pub content: String,
    pub domain: String,
    pub confidence: f64,
    pub room: String,
    pub tags: Vec<String>,
    pub source: String,
    pub metadata: HashMap<String, String>,
}

/// Validation result for a single tile.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidationResult {
    pub tile_id: String,
    pub valid: bool,
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
}

/// Import statistics.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImportStats {
    pub total: usize,
    pub imported: usize,
    pub skipped: usize,
    pub duplicates: usize,
    pub invalid: usize,
    pub transformed: usize,
    pub duration_ms: f64,
}

/// Import configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImportConfig {
    pub batch_size: usize,
    pub strict_mode: bool, // fail on first error
    pub skip_duplicates: bool,
    pub validate_schema: bool,
    pub min_confidence: f64,
    pub max_content_length: usize,
    pub allowed_domains: Vec<String>,
    pub required_fields: Vec<String>,
}

impl Default for ImportConfig {
    fn default() -> Self {
        Self {
            batch_size: 1000,
            strict_mode: false,
            skip_duplicates: true,
            validate_schema: true,
            min_confidence: 0.0,
            max_content_length: 10000,
            allowed_domains: Vec::new(),
            required_fields: vec!["content".into(), "domain".into()],
        }
    }
}

/// Transform function type.
pub type TransformFn = fn(&mut ImportTile);

/// The import pipeline.
pub struct TileImport {
    config: ImportConfig,
    seen_ids: HashSet<String>,
    seen_content: HashSet<u64>, // content hash for content-level dedup
    transforms: Vec<TransformFn>,
    import_log: Vec<ValidationResult>,
}

impl TileImport {
    pub fn new(config: ImportConfig) -> Self {
        Self {
            config,
            seen_ids: HashSet::new(),
            seen_content: HashSet::new(),
            transforms: Vec::new(),
            import_log: Vec::new(),
        }
    }

    /// Add a transform step.
    pub fn add_transform(&mut self, f: TransformFn) {
        self.transforms.push(f);
    }

    /// Import a single tile. Returns validation result.
    pub fn import_tile(&mut self, mut tile: ImportTile) -> ValidationResult {
        let mut errors = Vec::new();
        let mut warnings = Vec::new();

        // Apply transforms
        for transform in &self.transforms {
            transform(&mut tile);
        }

        // Validate
        if self.config.validate_schema {
            let result = self.validate(&tile);
            errors.extend(result.errors);
            warnings.extend(result.warnings);
        }

        if !errors.is_empty() {
            let result = ValidationResult {
                tile_id: tile.id.clone(),
                valid: false,
                errors,
                warnings,
            };
            self.import_log.push(result.clone());
            return result;
        }

        // Dedup check
        if self.config.skip_duplicates {
            if self.seen_ids.contains(&tile.id) {
                let result = ValidationResult {
                    tile_id: tile.id.clone(),
                    valid: true,
                    errors: vec![],
                    warnings: vec!["duplicate_id".into()],
                };
                self.import_log.push(result.clone());
                return result;
            }
            let content_hash = hash_content(&tile.content);
            if self.seen_content.contains(&content_hash) {
                let result = ValidationResult {
                    tile_id: tile.id.clone(),
                    valid: true,
                    errors: vec![],
                    warnings: vec!["duplicate_content".into()],
                };
                self.import_log.push(result.clone());
                return result;
            }
            self.seen_ids.insert(tile.id.clone());
            self.seen_content.insert(content_hash);
        }

        let result = ValidationResult {
            tile_id: tile.id.clone(),
            valid: true,
            errors: vec![],
            warnings,
        };
        self.import_log.push(result.clone());
        result
    }

    /// Import a batch of tiles.
    pub fn import_batch(&mut self, tiles: Vec<ImportTile>) -> ImportStats {
        let start = std::time::Instant::now();
        let total = tiles.len();
        let mut imported = 0;
        let mut skipped = 0;
        let mut duplicates = 0;
        let mut invalid = 0;
        let mut transformed = 0;

        for tile in tiles {
            let result = self.import_tile(tile);
            if result.valid {
                if result.warnings.iter().any(|w| w.contains("duplicate")) {
                    duplicates += 1;
                    skipped += 1;
                } else {
                    imported += 1;
                    if !self.transforms.is_empty() {
                        transformed += 1;
                    }
                }
            } else {
                invalid += 1;
            }
        }

        ImportStats {
            total,
            imported,
            skipped,
            duplicates,
            invalid,
            transformed,
            duration_ms: start.elapsed().as_secs_f64() * 1000.0,
        }
    }

    /// The fields that must be non-empty: config.required_fields, plus the
    /// tile id, which is always required because it is the tile's identity key.
    fn required_fields(&self) -> Vec<&str> {
        let mut fields: Vec<&str> = self
            .config
            .required_fields
            .iter()
            .map(|field| field.as_str())
            .collect();
        if !fields.contains(&"id") {
            fields.push("id");
        }
        fields
    }

    /// Validate a single tile against config rules.
    fn validate(&self, tile: &ImportTile) -> ValidationResult {
        let mut errors = Vec::new();
        let mut warnings = Vec::new();

        // Required fields: config.required_fields, plus the tile id, which is
        // always required because it is the tile's identity key.
        for field in self.required_fields() {
            if let Some(value) = field_value(tile, field) {
                if value.is_empty() {
                    errors.push(format!("{} is required", field));
                }
            }
        }

        // Confidence
        if tile.confidence < self.config.min_confidence {
            warnings.push(format!(
                "confidence {} below minimum {}",
                tile.confidence, self.config.min_confidence
            ));
        }
        if tile.confidence < 0.0 || tile.confidence > 1.0 {
            errors.push(format!(
                "confidence {} out of range [0, 1]",
                tile.confidence
            ));
        }

        // Content length
        if tile.content.len() > self.config.max_content_length {
            warnings.push(format!(
                "content length {} exceeds max {}",
                tile.content.len(),
                self.config.max_content_length
            ));
        }

        // Domain allowlist
        if !self.config.allowed_domains.is_empty()
            && !self.config.allowed_domains.contains(&tile.domain)
        {
            errors.push(format!("domain '{}' not in allowed list", tile.domain));
        }

        ValidationResult {
            tile_id: tile.id.clone(),
            valid: errors.is_empty(),
            errors,
            warnings,
        }
    }

    /// Import from JSON string.
    pub fn import_json(&mut self, json: &str) -> Result<ImportStats, String> {
        let tiles: Vec<ImportTile> =
            serde_json::from_str(json).map_err(|e| format!("JSON parse error: {}", e))?;
        Ok(self.import_batch(tiles))
    }

    /// Get validation log.
    pub fn validation_log(&self, limit: usize) -> &[ValidationResult] {
        let start = self.import_log.len().saturating_sub(limit);
        &self.import_log[start..]
    }

    /// Reset seen IDs (for re-import).
    pub fn reset(&mut self) {
        self.seen_ids.clear();
        self.seen_content.clear();
        self.import_log.clear();
    }

    /// Stats about the import session.
    pub fn stats(&self) -> ImportSessionStats {
        let valid = self.import_log.iter().filter(|r| r.valid).count();
        let invalid = self.import_log.iter().filter(|r| !r.valid).count();
        let with_warnings = self
            .import_log
            .iter()
            .filter(|r| !r.warnings.is_empty())
            .count();
        ImportSessionStats {
            seen_ids: self.seen_ids.len(),
            seen_content_hashes: self.seen_content.len(),
            total_validated: self.import_log.len(),
            valid,
            invalid,
            with_warnings,
            transforms: self.transforms.len(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImportSessionStats {
    pub seen_ids: usize,
    pub seen_content_hashes: usize,
    pub total_validated: usize,
    pub valid: usize,
    pub invalid: usize,
    pub with_warnings: usize,
    pub transforms: usize,
}

/// Value of a named tile field, if the tile has a field with that name.
fn field_value<'a>(tile: &'a ImportTile, field: &str) -> Option<&'a str> {
    match field {
        "id" => Some(&tile.id),
        "content" => Some(&tile.content),
        "domain" => Some(&tile.domain),
        "room" => Some(&tile.room),
        "source" => Some(&tile.source),
        _ => None,
    }
}

/// Simple content hash for dedup.
fn hash_content(content: &str) -> u64 {
    // FNV-1a hash (no external dependency)
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in content.bytes() {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_tile(id: &str, content: &str) -> ImportTile {
        ImportTile {
            id: id.into(),
            content: content.into(),
            domain: "test".into(),
            confidence: 0.8,
            room: "room-a".into(),
            tags: vec![],
            source: "test".into(),
            metadata: HashMap::new(),
        }
    }

    #[test]
    fn test_basic_import() {
        let config = ImportConfig::default();
        let mut imp = TileImport::new(config);
        let result = imp.import_tile(make_tile("1", "hello world"));
        assert!(result.valid);
    }

    #[test]
    fn test_dedup() {
        let config = ImportConfig {
            skip_duplicates: true,
            ..Default::default()
        };
        let mut imp = TileImport::new(config);
        let r1 = imp.import_tile(make_tile("1", "content A"));
        let r2 = imp.import_tile(make_tile("1", "content B"));
        assert!(r1.valid && r1.warnings.is_empty());
        assert!(r2.valid && r2.warnings.iter().any(|w| w.contains("duplicate")));
    }

    #[test]
    fn test_validation() {
        let config = ImportConfig::default();
        let mut imp = TileImport::new(config);
        let bad_tile = ImportTile {
            id: String::new(),
            content: String::new(),
            domain: String::new(),
            confidence: -1.0,
            room: String::new(),
            tags: vec![],
            source: String::new(),
            metadata: HashMap::new(),
        };
        let result = imp.import_tile(bad_tile);
        assert!(!result.valid);
        assert!(result.errors.len() >= 3);
    }

    #[test]
    fn test_batch_import() {
        let mut imp = TileImport::new(ImportConfig::default());
        let tiles = vec![
            make_tile("1", "a"),
            make_tile("2", "b"),
            make_tile("3", "c"),
        ];
        let stats = imp.import_batch(tiles);
        assert_eq!(stats.total, 3);
        assert_eq!(stats.imported, 3);
        assert_eq!(stats.invalid, 0);
    }

    #[test]
    fn test_content_dedup() {
        let config = ImportConfig {
            skip_duplicates: true,
            ..Default::default()
        };
        let mut imp = TileImport::new(config);
        let r1 = imp.import_tile(make_tile("1", "same content"));
        let r2 = imp.import_tile(make_tile("2", "same content"));
        assert!(r1.valid && r1.warnings.is_empty());
        assert!(r2.warnings.iter().any(|w| w.contains("duplicate_content")));
    }

    #[test]
    fn test_json_import() {
        let mut imp = TileImport::new(ImportConfig::default());
        let json = r#"[{"id":"1","content":"hello","domain":"test","confidence":0.8,"room":"r","tags":[],"source":"s","metadata":{}}]"#;
        let stats = imp.import_json(json).unwrap();
        assert_eq!(stats.imported, 1);
    }

    #[test]
    fn test_json_import_reports_parse_error() {
        let mut imp = TileImport::new(ImportConfig::default());
        let err = imp.import_json("{not json}").unwrap_err();
        assert!(err.starts_with("JSON parse error"));
    }

    /// Regression: the returned result and the logged result must be the same
    /// entry. The import log and the return value used to be built from the
    /// same error/warning vectors, which moved them and did not compile.
    #[test]
    fn test_result_matches_validation_log() {
        let mut imp = TileImport::new(ImportConfig::default());
        let result = imp.import_tile(make_tile("1", "hello world"));
        let log = imp.validation_log(10);
        assert_eq!(log.len(), 1);
        assert_eq!(log[0].tile_id, result.tile_id);
        assert_eq!(log[0].valid, result.valid);
        assert_eq!(log[0].errors, result.errors);
        assert_eq!(log[0].warnings, result.warnings);
    }

    #[test]
    fn test_invalid_tile_is_logged_as_invalid() {
        let mut imp = TileImport::new(ImportConfig::default());
        let mut bad = make_tile("bad", "");
        bad.domain = String::new();
        let result = imp.import_tile(bad);
        assert!(!result.valid);
        let log = imp.validation_log(10);
        assert_eq!(log.len(), 1);
        assert!(!log[0].valid);
        assert_eq!(log[0].errors.len(), result.errors.len());
        assert!(log[0]
            .errors
            .iter()
            .any(|e| e.contains("content is required")));
        assert!(log[0]
            .errors
            .iter()
            .any(|e| e.contains("domain is required")));
    }

    /// Regression: config.required_fields was ignored by the validator, which
    /// hard-coded content/domain/id.
    #[test]
    fn test_required_fields_are_configurable() {
        let config = ImportConfig {
            required_fields: vec!["room".into()],
            ..Default::default()
        };
        let mut imp = TileImport::new(config);
        let mut tile = make_tile("1", "hello");
        tile.room = String::new();
        let result = imp.import_tile(tile);
        assert!(!result.valid);
        assert!(result.errors.iter().any(|e| e == "room is required"));
        // content is no longer required once it is dropped from the config
        let mut tile = make_tile("2", "");
        tile.room = "room-a".into();
        let result = imp.import_tile(tile);
        assert!(result.valid);
    }

    #[test]
    fn test_id_is_always_required() {
        let config = ImportConfig {
            required_fields: vec![],
            ..Default::default()
        };
        let mut imp = TileImport::new(config);
        let mut tile = make_tile("1", "hello");
        tile.id = String::new();
        let result = imp.import_tile(tile);
        assert!(!result.valid);
        assert!(result.errors.iter().any(|e| e == "id is required"));
    }

    #[test]
    fn test_domain_allowlist() {
        let config = ImportConfig {
            allowed_domains: vec!["allowed".into()],
            ..Default::default()
        };
        let mut imp = TileImport::new(config);
        let mut tile = make_tile("1", "hello");
        tile.domain = "other".into();
        let result = imp.import_tile(tile);
        assert!(!result.valid);
        assert!(result
            .errors
            .iter()
            .any(|e| e.contains("not in allowed list")));
    }

    #[test]
    fn test_min_confidence_warning() {
        let config = ImportConfig {
            min_confidence: 0.5,
            ..Default::default()
        };
        let mut imp = TileImport::new(config);
        let mut tile = make_tile("1", "hello");
        tile.confidence = 0.1;
        let result = imp.import_tile(tile);
        assert!(result.valid);
        assert!(result.warnings.iter().any(|w| w.contains("below minimum")));
    }

    #[test]
    fn test_confidence_out_of_range_is_an_error() {
        let mut imp = TileImport::new(ImportConfig::default());
        let mut tile = make_tile("1", "hello");
        tile.confidence = 1.5;
        let result = imp.import_tile(tile);
        assert!(!result.valid);
        assert!(result.errors.iter().any(|e| e.contains("out of range")));
    }

    #[test]
    fn test_transforms_run_before_validation() {
        let mut imp = TileImport::new(ImportConfig::default());
        imp.add_transform(|tile| tile.content = tile.content.trim().to_string());
        let result = imp.import_tile(make_tile("1", "  hello  "));
        assert!(result.valid);
        // the trimmed content is what got deduplicated
        let result = imp.import_tile(make_tile("2", "hello"));
        assert!(result
            .warnings
            .iter()
            .any(|w| w.contains("duplicate_content")));
    }

    #[test]
    fn test_reset_clears_dedup_state() {
        let mut imp = TileImport::new(ImportConfig::default());
        imp.import_tile(make_tile("1", "hello"));
        assert_eq!(imp.stats().seen_ids, 1);
        imp.reset();
        let stats = imp.stats();
        assert_eq!(stats.seen_ids, 0);
        assert_eq!(stats.seen_content_hashes, 0);
        assert_eq!(stats.total_validated, 0);
        let result = imp.import_tile(make_tile("1", "hello"));
        assert!(result.warnings.is_empty());
    }

    #[test]
    fn test_stats_counts_valid_and_invalid() {
        let mut imp = TileImport::new(ImportConfig::default());
        imp.import_tile(make_tile("1", "hello"));
        let mut bad = make_tile("2", "");
        bad.domain = String::new();
        imp.import_tile(bad);
        let stats = imp.stats();
        assert_eq!(stats.total_validated, 2);
        assert_eq!(stats.valid, 1);
        assert_eq!(stats.invalid, 1);
    }

    #[test]
    fn test_validation_log_respects_limit() {
        let mut imp = TileImport::new(ImportConfig::default());
        for i in 0..5 {
            imp.import_tile(make_tile(&i.to_string(), "content"));
        }
        assert_eq!(imp.validation_log(0).len(), 0);
        assert_eq!(imp.validation_log(2).len(), 2);
        assert_eq!(imp.validation_log(100).len(), 5);
    }

    #[test]
    fn test_batch_stats_count_duplicates_and_invalid() {
        let mut imp = TileImport::new(ImportConfig::default());
        let tiles = vec![
            make_tile("1", "a"),
            make_tile("1", "b"),
            make_tile("2", "c"),
            make_tile("2", "c"),
        ];
        let stats = imp.import_batch(tiles);
        assert_eq!(stats.total, 4);
        assert_eq!(stats.imported, 2);
        assert_eq!(stats.duplicates, 2);
        assert_eq!(stats.skipped, 2);
        assert_eq!(stats.invalid, 0);
    }
}
