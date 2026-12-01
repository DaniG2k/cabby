//! Logging settings (upstream `logger/config.go`).

/// Logging settings (upstream `logger.Config`, TOML table `[logging]`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Config {
    /// `level`
    pub log_level: String,
    /// `format`
    pub log_format: String,
    /// `debug`
    pub debug: bool,
}

/// A TOML decoding failure.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct TomlError(pub String);

// The `[logging]` table of the configuration file (upstream `logger.Config` tags).
crate::toml_section!(Config, "logger.Config" {
    "level" => log_level,
    "format" => log_format,
    "debug" => debug,
});

impl Config {
    /// Defaults (upstream `logger.NewConfig`).
    pub fn new() -> Self {
        Config { log_level: "info".into(), log_format: "text".into(), debug: false }
    }

    /// Renders the annotated TOML section (upstream `Config.ToToml`).
    pub fn to_toml(&self) -> String {
        let mut out = String::new();
        out.push_str("# Logging level (debug, info, warn, error)\n");
        out.push_str(&format!("level = {}\n", crate::toml_config::toml_quote(&self.log_level)));
        out.push_str("# Logs formatting (e.g., 'text' or 'json')\n");
        out.push_str(&format!("format = {}\n", crate::toml_config::toml_quote(&self.log_format)));
        out.push_str("# Enable debug (verbose) logging\n");
        out.push_str(if self.debug { "debug = true\n" } else { "# debug = true\n" });
        out.push('\n');
        out
    }

    /// Decodes TOML over the current values (upstream `toml.Decode(s, &conf)`),
    /// as the configuration file's `[logging]` table is decoded.
    pub fn decode_toml(&mut self, toml: &str) -> Result<(), TomlError> {
        crate::toml_config::decode(self, toml).map_err(|e| TomlError(e.0))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `[logging]` decodes as the configuration file decodes it: keys match
    /// case-insensitively, unknown keys are ignored, and a value of the wrong
    /// type fails with the file decoder's text. Before, this method had a
    /// decoder of its own, which matched keys exactly.
    #[test]
    fn decode_toml_decodes_like_the_configuration_file() {
        let mut c = Config::new();
        c.decode_toml("Level = \"debug\"\nFORMAT = \"json\"\nother = 1\n").expect("decoded");
        assert_eq!(Config { log_level: "debug".into(), log_format: "json".into(), debug: false }, c);

        let file_error = crate::toml_config::decode(&mut Config::new(), "debug = \"yes\"").expect_err("a string").0;
        assert_eq!(Err(TomlError(file_error)), Config::new().decode_toml("debug = \"yes\""));
    }
}
