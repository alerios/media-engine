use std::str::FromStr;

/// Read `key` from the environment and parse it; fall back to `default`
/// when the variable is unset or does not parse.
pub fn env_or<T: FromStr>(key: &str, default: T) -> T {
    match std::env::var(key) {
        Err(_) => default,
        Ok(v) => match v.trim().parse() {
            Ok(t) => t,
            Err(_) => {
                // Never log the value: it may be a secret.
                tracing::warn!(key, "environment variable invalid, using default");
                default
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::env_or;

    #[test]
    fn falls_back_when_unset_or_invalid() {
        assert_eq!(env_or("ENGINE_TEST_UNSET_KEY", 42u16), 42);
        assert_eq!(env_or("PATH_NOT_A_NUMBER_HOPEFULLY_UNSET", 7u32), 7);
    }
}
