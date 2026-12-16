//! Closures queued with `dispatch(function () { ... })`, as `laravel/serializable-closure`
//! stores them.

use crate::{Encrypter, Error, Result, php};

/// The command class of a queued closure.
pub const CALL_QUEUED_CLOSURE: &str = "Illuminate\\Queue\\CallQueuedClosure";

const SERIALIZABLE_CLOSURE: &str = "Laravel\\SerializableClosure\\SerializableClosure";
const SIGNED: &str = "Laravel\\SerializableClosure\\Serializers\\Signed";
const NATIVE: &str = "Laravel\\SerializableClosure\\Serializers\\Native";

/// A queued PHP closure. Rust can't run its code. It's here so a handler can tell closures
/// apart and read what they captured.
#[derive(Debug, Clone, PartialEq)]
pub struct Closure {
    /// What `->name()` set in PHP.
    pub name: Option<String>,
    /// The closure's PHP source.
    pub code: String,
    /// The `use (...)` variables, an array keyed by name.
    pub uses: php::Value,
    /// The class the closure is bound to.
    pub scope: Option<String>,
    /// The object bound as `$this`.
    pub this: Option<php::Value>,
}

impl Closure {
    /// Reads the closure of a `CallQueuedClosure` command. Like Laravel it checks a signed
    /// closure against the current key of `encrypter` (the `APP_KEY`) and refuses an unsigned
    /// one when there is a key.
    pub fn from_command(command: &php::Value, encrypter: Option<&Encrypter>) -> Result<Self> {
        let not_closure = || Error::Invalid("the job is not a queued closure".into());
        // Laravel's InvalidSignatureException and MissingSecretKeyException.
        let invalid_signature = || {
            Error::Invalid(
                "Your serialized closure might have been modified or it's unsafe to be unserialized."
                    .into(),
            )
        };
        if command.class() != Some(CALL_QUEUED_CLOSURE) {
            return Err(not_closure());
        }
        let wrapper = command.get("closure").ok_or_else(not_closure)?;
        let inner = wrapper.get("serializable").ok_or_else(not_closure)?;
        let signed;
        let native = if inner.class() == Some(SIGNED) {
            let encrypter = encrypter.ok_or_else(|| {
                Error::Invalid("No serializable closure secret key has been specified.".into())
            })?;
            let bytes = |name| match inner.get(name) {
                Some(php::Value::String(s)) => s.as_slice(),
                _ => &[],
            };
            if !encrypter.signs(bytes("serializable"), bytes("hash")) {
                return Err(invalid_signature());
            }
            signed = php::unserialize(bytes("serializable"))?;
            &signed
        } else if encrypter.is_some() && wrapper.class() == Some(SERIALIZABLE_CLOSURE) {
            return Err(invalid_signature());
        } else {
            inner
        };
        if native.class() != Some(NATIVE) {
            return Err(not_closure());
        }
        let string =
            |v: &php::Value, name| v.get(name).and_then(php::Value::as_str).map(String::from);
        Ok(Self {
            name: string(command, "name").filter(|n| !n.is_empty()),
            code: string(native, "function").unwrap_or_default(),
            uses: native
                .get("use")
                .cloned()
                .unwrap_or(php::Value::Array(Vec::new())),
            scope: string(native, "scope"),
            this: native
                .get("this")
                .filter(|v| **v != php::Value::Null)
                .cloned(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Payload;

    fn fixtures() -> (Encrypter, serde_json::Value) {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/queued_closures.json")).unwrap();
        let key = fixtures["key"].as_str().unwrap();
        let encrypter = Encrypter::from_app_key(key, "aes-256-cbc").unwrap();
        (encrypter, fixtures)
    }

    fn command(payload: &serde_json::Value) -> php::Value {
        let payload: Payload = serde_json::from_value(payload.clone()).unwrap();
        payload.command(None).unwrap()
    }

    #[test]
    fn reads_signed_laravel_closures() {
        let (e, f) = fixtures();
        let c = Closure::from_command(&command(&f["plain"]), Some(&e)).unwrap();
        assert_eq!(c.name, None);
        assert_eq!(c.code, "function () {\n    \\logger()->info('plain');\n}");
        assert_eq!(c.uses, php::Value::Array(Vec::new()));
        assert_eq!(c.this, None);

        let c = Closure::from_command(&command(&f["use"]), Some(&e)).unwrap();
        assert_eq!(c.name.as_deref(), Some("ship-order"));
        assert_eq!(
            c.uses.get("order").and_then(php::Value::as_str),
            Some("A-1001")
        );
        assert_eq!(c.uses.get("qty"), Some(&php::Value::Int(3)));
        let vip = c.uses.get("tags").and_then(|t| t.get("vip"));
        assert_eq!(vip, Some(&php::Value::Bool(true)));

        let c = Closure::from_command(&command(&f["this"]), Some(&e)).unwrap();
        assert_eq!(c.name.as_deref(), Some("team-report"));
        assert_eq!(c.scope.as_deref(), Some("App\\Support\\Reporter"));
        let this = c.this.unwrap();
        assert_eq!(
            this.get("team").and_then(php::Value::as_str),
            Some("billing")
        );
        assert_eq!(this.get("limit"), Some(&php::Value::Int(7)));
    }

    #[test]
    fn checks_signatures_like_laravel() {
        let (e, f) = fixtures();
        let tampered: serde_json::Value =
            serde_json::from_str(&f["use"].to_string().replace("A-1001", "A-9999")).unwrap();
        assert!(Closure::from_command(&command(&tampered), Some(&e)).is_err());

        let other = Encrypter::new(&[0; 32], "aes-256-cbc")
            .unwrap()
            .with_previous_keys([f["key"].as_str().unwrap()])
            .unwrap();
        let only_current = Closure::from_command(&command(&f["use"]), Some(&other));
        assert!(only_current.unwrap_err().to_string().contains("modified"));

        let missing = Closure::from_command(&command(&f["use"]), None);
        assert!(missing.unwrap_err().to_string().contains("secret key"));

        let unsigned = command(&f["unsigned"]);
        assert!(Closure::from_command(&unsigned, Some(&e)).is_err());
        let c = Closure::from_command(&unsigned, None).unwrap();
        assert_eq!(
            c.uses.get("order").and_then(php::Value::as_str),
            Some("A-1001")
        );

        let class = php::Value::object("stdClass", [("closure", php::Value::Null)]);
        assert!(Closure::from_command(&class, None).is_err());
    }
}
