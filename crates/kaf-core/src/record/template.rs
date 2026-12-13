//! `kaf produce --template`: MiniJinja instead of kaf 0.2's Go templates
//! (RFC 0002). Variables: `i` (repeat index, from 0), `line` (input line
//! number). Functions: `uuid()`, `now()` (RFC 3339 UTC), `now_ms()`,
//! `rand_int(a, b)` (inclusive), `env(name)`; plus MiniJinja's filters.

use minijinja::{Environment, UndefinedBehavior, context};

use super::RecordError;
use crate::time::{format_utc, now_ms};

/// A template engine with kaf's functions registered.
pub struct Templates {
    env: Environment<'static>,
}

impl Default for Templates {
    fn default() -> Self {
        Self::new()
    }
}

impl Templates {
    pub fn new() -> Self {
        let mut env = Environment::new();
        // Typos in variable names are errors, not silent empty strings.
        env.set_undefined_behavior(UndefinedBehavior::Strict);
        env.add_function("uuid", || uuid::Uuid::new_v4().to_string());
        env.add_function("now", || format_utc(now_ms()));
        env.add_function("now_ms", now_ms);
        env.add_function(
            "rand_int",
            |a: i64, b: i64| -> Result<i64, minijinja::Error> {
                if a > b {
                    return Err(minijinja::Error::new(
                        minijinja::ErrorKind::InvalidOperation,
                        format!("rand_int({a}, {b}): first argument must not exceed the second"),
                    ));
                }
                Ok(fastrand::i64(a..=b))
            },
        );
        env.add_function("env", |name: String| -> Result<String, minijinja::Error> {
            std::env::var(&name).map_err(|_| {
                minijinja::Error::new(
                    minijinja::ErrorKind::InvalidOperation,
                    format!("environment variable {name} is not set"),
                )
            })
        });
        Self { env }
    }

    /// Renders `source` with `i` and `line`.
    pub fn render(&self, source: &str, i: u64, line: u64) -> Result<String, RecordError> {
        self.env
            .render_str(source, context! { i => i, line => line })
            .map_err(|e| {
                let hint = if looks_like_go_template(source) {
                    "\nhint: this is a kaf 0.2 (Go) template. kaf 1.0 uses MiniJinja: write `{{ i }}` \
                     for `{{ .i }}`, `uuid()` for `uuidv4`, `now()` for `now`"
                } else {
                    ""
                };
                RecordError::Template(format!("line {line}: {e:#}{hint}"))
            })
    }
}

/// kaf 0.2 templates referenced variables as `{{ .i }}`.
fn looks_like_go_template(source: &str) -> bool {
    source.contains("{{.") || source.contains("{{ .") || source.contains("{{-")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_variables_and_functions() {
        let t = Templates::new();
        assert_eq!(t.render("n={{ i }} l={{ line }}", 3, 7).unwrap(), "n=3 l=7");
        assert_eq!(t.render("{{ uuid() | length }}", 0, 1).unwrap(), "36");
        let n: i64 = t
            .render("{{ rand_int(5, 6) }}", 0, 1)
            .unwrap()
            .parse()
            .unwrap();
        assert!((5..=6).contains(&n));
        assert!(t.render("{{ now() }}", 0, 1).unwrap().ends_with('Z'));
        assert_eq!(
            t.render("{% if env(\"PATH\") %}ok{% endif %}", 0, 1)
                .unwrap(),
            "ok"
        );
        assert!(t.render("{{ nope }}", 0, 1).is_err());
        let go = t.render("{{ .i }}", 0, 1).unwrap_err().to_string();
        assert!(go.contains("MiniJinja") && go.contains("{{ i }}"), "{go}");
        assert!(
            !t.render("{{ nope }}", 0, 1)
                .unwrap_err()
                .to_string()
                .contains("hint")
        );
        assert!(
            t.render("{{ env(\"KAF_SURELY_UNSET_123\") }}", 0, 1)
                .is_err()
        );
        assert!(t.render("{{ rand_int(2, 1) }}", 0, 1).is_err());
        assert!(
            t.render("{% if %}", 0, 2)
                .unwrap_err()
                .to_string()
                .contains("line 2")
        );
    }
}
