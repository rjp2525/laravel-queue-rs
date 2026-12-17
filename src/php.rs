//! PHP's `serialize()` and `unserialize()`, byte for byte.
//!
//! [`Value`] mirrors what PHP writes: strings are bytes, arrays and objects keep their order,
//! and `r:`/`R:` references stay as slot numbers so a decoded value serializes back to the same
//! bytes. Use [`Value::slot`] to follow one.

/// The nesting depth [`unserialize`] accepts. PHP's default `unserialize_max_depth` is 4096.
/// `Value`'s derived `Clone`, `Debug` and `PartialEq` recurse though. 512 levels of them fit
/// in half of a 2 MiB thread stack in a debug build. No real job nests that deep.
pub const MAX_DEPTH: usize = 512;

/// How many `C:` payloads deep [`unserialize`] decodes. Each level recurses on the thread's
/// stack. Deeper payloads are kept as bytes and take no slots.
const MAX_PAYLOAD_DEPTH: usize = 32;

/// The class Laravel's `SerializesModels` stores models as.
pub const MODEL_IDENTIFIER: &str = "Illuminate\\Contracts\\Database\\ModelIdentifier";

/// A PHP value as `serialize()` writes it.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// `N;`
    Null,
    /// `b:1;`
    Bool(bool),
    /// `i:42;`
    Int(i64),
    /// `d:0.5;`
    Float(f64),
    /// `s:5:"hello";`, any bytes.
    String(Vec<u8>),
    /// `a:1:{...}`, in insertion order.
    Array(Vec<(Key, Value)>),
    /// `O:8:"stdClass":1:{...}`. Property keys of protected and private properties are mangled,
    /// see [`Key::protected`] and [`Key::private`].
    Object {
        class: String,
        properties: Vec<(Key, Value)>,
    },
    /// `E:11:"Suit:Hearts";`, a PHP 8.1 enum case.
    Enum { class: String, case: String },
    /// `C:3:"Foo":4:{data}`, an object implementing `Serializable`. `data` is the payload as
    /// PHP wrote it, which [`serialize`] writes back. `value` is that payload decoded when it is
    /// one serialized value, as it is for classes that call `serialize()` inside `serialize()`.
    Custom {
        class: String,
        data: Vec<u8>,
        value: Option<Box<Value>>,
    },
    /// `R:n;`, a PHP reference (`&$x`) to slot `n`.
    Ref(usize),
    /// `r:n;`, the same object instance as slot `n`.
    ObjectRef(usize),
}

/// An array key or property name.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Key {
    Int(i64),
    String(Vec<u8>),
}

/// A property's visibility, read from its mangled name by [`Key::visibility`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Visibility<'a> {
    Public,
    Protected,
    /// Private to the named class.
    Private(&'a [u8]),
}

/// Why [`unserialize`] rejected its input.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("unserialize: {message} at offset {offset}")]
pub struct Error {
    pub offset: usize,
    pub message: &'static str,
}

impl Key {
    /// The mangled name of a protected property: `"\0*\0name"`.
    pub fn protected(name: &str) -> Self {
        Self::String([b"\0*\0", name.as_bytes()].concat())
    }

    /// The mangled name of a property private to `class`: `"\0Class\0name"`.
    pub fn private(class: &str, name: &str) -> Self {
        Self::String([b"\0", class.as_bytes(), b"\0", name.as_bytes()].concat())
    }

    /// The property name without its visibility mangling, with the visibility.
    pub fn visibility(&self) -> (Visibility<'_>, &[u8]) {
        let Self::String(raw) = self else {
            return (Visibility::Public, &[]);
        };
        let Some(rest) = raw.strip_prefix(b"\0") else {
            return (Visibility::Public, raw);
        };
        match rest.iter().position(|&b| b == 0) {
            Some(1) if rest[0] == b'*' => (Visibility::Protected, &rest[2..]),
            Some(end) => (Visibility::Private(&rest[..end]), &rest[end + 1..]),
            None => (Visibility::Public, raw),
        }
    }
}

impl From<i64> for Key {
    fn from(key: i64) -> Self {
        Self::Int(key)
    }
}

impl From<&str> for Key {
    fn from(key: &str) -> Self {
        Self::String(key.into())
    }
}

impl From<String> for Key {
    fn from(key: String) -> Self {
        Self::String(key.into())
    }
}

impl From<bool> for Value {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}

impl From<i64> for Value {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}

impl From<f64> for Value {
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}

impl From<&str> for Value {
    fn from(v: &str) -> Self {
        Self::String(v.into())
    }
}

impl From<String> for Value {
    fn from(v: String) -> Self {
        Self::String(v.into())
    }
}

impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(v: Option<T>) -> Self {
        v.map_or(Self::Null, Into::into)
    }
}

impl Value {
    /// An object with the given properties, in order.
    pub fn object<K: Into<Key>>(
        class: &str,
        properties: impl IntoIterator<Item = (K, Value)>,
    ) -> Self {
        Self::Object {
            class: class.into(),
            properties: properties.into_iter().map(|(k, v)| (k.into(), v)).collect(),
        }
    }

    /// A list: an array keyed 0, 1, 2...
    pub fn list(items: impl IntoIterator<Item = Value>) -> Self {
        Self::Array((0..).map(Key::Int).zip(items).collect())
    }

    /// A property by its unmangled name or an array entry by its key.
    pub fn get(&self, name: &str) -> Option<&Value> {
        match self {
            Self::Object { properties, .. } => properties
                .iter()
                .find(|(k, _)| k.visibility().1 == name.as_bytes())
                .map(|(_, v)| v),
            Self::Array(items) => {
                let key = int_key(name.as_bytes()).map_or_else(|| Key::from(name), Key::Int);
                items.iter().find(|(k, _)| *k == key).map(|(_, v)| v)
            }
            _ => None,
        }
    }

    /// The string, when it is valid UTF-8.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(s) => std::str::from_utf8(s).ok(),
            _ => None,
        }
    }

    /// The integer, for ints only.
    pub fn as_int(&self) -> Option<i64> {
        match self {
            Self::Int(i) => Some(*i),
            _ => None,
        }
    }

    /// The number, for floats and ints.
    pub fn as_float(&self) -> Option<f64> {
        match self {
            Self::Float(f) => Some(*f),
            Self::Int(i) => Some(*i as f64),
            _ => None,
        }
    }

    /// The bool, for bools only.
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            _ => None,
        }
    }

    /// The class of an object, enum or custom object.
    pub fn class(&self) -> Option<&str> {
        match self {
            Self::Object { class, .. } | Self::Enum { class, .. } | Self::Custom { class, .. } => {
                Some(class)
            }
            _ => None,
        }
    }

    /// The value that `r:n;` or `R:n;` points at, counting slots from this root value the way
    /// `unserialize()` does.
    pub fn slot(&self, n: usize) -> Option<&Value> {
        fn walk<'a>(v: &'a Value, n: &mut usize) -> Option<&'a Value> {
            if !matches!(v, Value::Ref(_)) {
                *n -= 1;
                if *n == 0 {
                    return Some(v);
                }
            }
            match v {
                Value::Array(items)
                | Value::Object {
                    properties: items, ..
                } => items.iter().find_map(|(_, v)| walk(v, n)),
                Value::Custom {
                    value: Some(inner), ..
                } => walk(inner, n),
                _ => None,
            }
        }
        if n == 0 {
            return None;
        }
        walk(self, &mut { n })
    }
}

/// `serialize($value)`.
pub fn serialize(value: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    // An explicit stack rather than recursion, so depth costs heap, not thread stack.
    let mut open: Vec<(std::slice::Iter<'_, (Key, Value)>, bool)> = Vec::new();
    let mut next = Some(value);
    loop {
        match next.take() {
            Some(Value::Array(items)) => {
                out.extend_from_slice(format!("a:{}:{{", items.len()).as_bytes());
                open.push((items.iter(), true));
            }
            Some(Value::Object { class, properties }) => {
                out.extend_from_slice(
                    format!("O:{}:\"{class}\":{}:{{", class.len(), properties.len()).as_bytes(),
                );
                open.push((properties.iter(), false));
            }
            Some(leaf) => write_leaf(&mut out, leaf),
            None => {}
        }
        let Some((items, array)) = open.last_mut() else {
            return out;
        };
        match items.next() {
            Some((key, value)) => {
                match key {
                    Key::Int(i) => out.extend_from_slice(format!("i:{i};").as_bytes()),
                    // PHP arrays never hold "7" as a string key: it becomes 7 on insert.
                    Key::String(s) => match int_key(s).filter(|_| *array) {
                        Some(i) => out.extend_from_slice(format!("i:{i};").as_bytes()),
                        None => write_string(&mut out, s),
                    },
                }
                next = Some(value);
            }
            None => {
                out.push(b'}');
                open.pop();
            }
        }
    }
}

fn write_leaf(out: &mut Vec<u8>, value: &Value) {
    match value {
        Value::Null => out.extend_from_slice(b"N;"),
        Value::Bool(b) => out.extend_from_slice(if *b { b"b:1;" } else { b"b:0;" }),
        Value::Int(i) => out.extend_from_slice(format!("i:{i};").as_bytes()),
        Value::Float(f) => out.extend_from_slice(format!("d:{};", double(*f)).as_bytes()),
        Value::String(s) => write_string(out, s),
        Value::Enum { class, case } => {
            let name = format!("{class}:{case}");
            out.extend_from_slice(format!("E:{}:\"{name}\";", name.len()).as_bytes());
        }
        Value::Custom { class, data, .. } => {
            out.extend_from_slice(
                format!("C:{}:\"{class}\":{}:{{", class.len(), data.len()).as_bytes(),
            );
            out.extend_from_slice(data);
            out.push(b'}');
        }
        Value::Ref(n) => out.extend_from_slice(format!("R:{n};").as_bytes()),
        Value::ObjectRef(n) => out.extend_from_slice(format!("r:{n};").as_bytes()),
        Value::Array(_) | Value::Object { .. } => unreachable!("serialize handles containers"),
    }
}

fn write_string(out: &mut Vec<u8>, s: &[u8]) {
    out.extend_from_slice(format!("s:{}:\"", s.len()).as_bytes());
    out.extend_from_slice(s);
    out.extend_from_slice(b"\";");
}

/// A double as `zend_gcvt` writes it with `serialize_precision = -1`: the shortest digits that
/// round-trip, in E-style when the decimal point is more than 17 digits right or 3 digits left.
fn double(f: f64) -> String {
    if f.is_nan() {
        return "NAN".into();
    }
    if f.is_infinite() {
        return if f > 0.0 { "INF" } else { "-INF" }.into();
    }
    let sign = if f.is_sign_negative() { "-" } else { "" };
    if f == 0.0 {
        return format!("{sign}0");
    }
    let sci = format!("{:e}", f.abs());
    let (mantissa, exp) = sci.split_once('e').expect("LowerExp writes an exponent");
    let digits = mantissa.replace('.', "");
    let decpt = exp
        .parse::<i32>()
        .expect("LowerExp writes an integer exponent")
        + 1;
    if !(-3..=17).contains(&decpt) {
        let (first, rest) = digits.split_at(1);
        let rest = if rest.is_empty() { "0" } else { rest };
        let e = decpt - 1;
        return format!(
            "{sign}{first}.{rest}E{}{}",
            if e < 0 { '-' } else { '+' },
            e.abs()
        );
    }
    if decpt <= 0 {
        return format!(
            "{sign}0.{}{digits}",
            "0".repeat(decpt.unsigned_abs() as usize)
        );
    }
    let point = decpt as usize;
    if digits.len() <= point {
        format!("{sign}{digits}{}", "0".repeat(point - digits.len()))
    } else {
        format!("{sign}{}.{}", &digits[..point], &digits[point..])
    }
}

/// The integer PHP turns a string array key into, if any: `"7"` and `"-7"`, not `"07"`, `"-0"`
/// or anything outside `i64`.
fn int_key(s: &[u8]) -> Option<i64> {
    let digits = s.strip_prefix(b"-").unwrap_or(s);
    let canonical = match digits {
        [b'0'] => s.len() == 1,
        [b'1'..=b'9', rest @ ..] => rest.iter().all(u8::is_ascii_digit),
        _ => false,
    };
    canonical
        .then(|| std::str::from_utf8(s).ok()?.parse().ok())
        .flatten()
}

/// `unserialize($data)` with PHP's own validation and limits: lengths and counts must fit the
/// input, `r:` must point at an object and nesting stops at [`MAX_DEPTH`]. As in PHP, integers
/// out of range clamp and bytes after the value are ignored.
pub fn unserialize(data: &[u8]) -> Result<Value, Error> {
    Parser {
        data,
        pos: 0,
        slots: Vec::new(),
        depth: 0,
        payloads: 0,
    }
    .value()
}

/// An array (no class) or object being parsed.
struct Open {
    class: Option<String>,
    items: Vec<(Key, Value)>,
    left: usize,
    key: Option<Key>,
}

struct Parser<'a> {
    data: &'a [u8],
    pos: usize,
    /// One entry per `unserialize()` slot, true when it holds an object (what `r:` may point at).
    slots: Vec<bool>,
    /// How deep the `C:` payload being parsed sits, in containers.
    depth: usize,
    /// How many `C:` payloads deep it sits.
    payloads: usize,
}

impl Parser<'_> {
    fn fail<T>(&self, message: &'static str) -> Result<T, Error> {
        Err(Error {
            offset: self.pos,
            message,
        })
    }

    fn eat(&mut self, s: &[u8]) -> Result<(), Error> {
        if self.data[self.pos..].starts_with(s) {
            self.pos += s.len();
            return Ok(());
        }
        self.fail("unexpected byte")
    }

    /// Bytes up to (not including) `end`, which is consumed.
    fn until(&mut self, end: u8) -> Result<&[u8], Error> {
        let rest = &self.data[self.pos..];
        let Some(len) = rest.iter().position(|&b| b == end) else {
            return self.fail("unterminated value");
        };
        self.pos += len + 1;
        Ok(&rest[..len])
    }

    fn uint(&mut self, end: u8) -> Result<usize, Error> {
        let start = self.pos;
        let digits = self.until(end)?;
        if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
            self.pos = start;
            return self.fail("expected an unsigned integer");
        }
        // Anything too long to parse is longer than any input, which the length checks reject.
        Ok(std::str::from_utf8(digits)
            .ok()
            .and_then(|d| d.parse().ok())
            .unwrap_or(usize::MAX))
    }

    fn bytes(&mut self, len: usize) -> Result<&[u8], Error> {
        if self.data.len() - self.pos < len {
            return self.fail("length exceeds the input");
        }
        self.pos += len;
        Ok(&self.data[self.pos - len..self.pos])
    }

    fn class(&mut self) -> Result<String, Error> {
        let len = self.uint(b':')?;
        self.eat(b"\"")?;
        let name = self.bytes(len)?;
        if name.is_empty() || name[0] == 0 || name[0] == b'\\' {
            return self.fail("invalid class name");
        }
        let Ok(name) = String::from_utf8(name.to_vec()) else {
            return self.fail("class name is not UTF-8");
        };
        self.eat(b"\":")?;
        Ok(name)
    }

    fn string(&mut self) -> Result<Vec<u8>, Error> {
        self.eat(b"s:")?;
        let len = self.uint(b':')?;
        self.eat(b"\"")?;
        let s = self.bytes(len)?.to_vec();
        self.eat(b"\";")?;
        Ok(s)
    }

    fn key(&mut self, array: bool) -> Result<Key, Error> {
        match self.data.get(self.pos) {
            Some(b'i') => {
                self.eat(b"i:")?;
                Ok(Key::Int(self.int()?))
            }
            Some(b's') => {
                let s = self.string()?;
                Ok(match int_key(&s).filter(|_| array) {
                    Some(i) => Key::Int(i),
                    None => Key::String(s),
                })
            }
            _ => self.fail("array keys must be ints or strings"),
        }
    }

    fn int(&mut self) -> Result<i64, Error> {
        let start = self.pos;
        let raw = self.until(b';')?;
        let (negative, digits) = match raw.first() {
            Some(b'-') => (true, &raw[1..]),
            Some(b'+') => (false, &raw[1..]),
            _ => (false, raw),
        };
        if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
            self.pos = start;
            return self.fail("invalid integer");
        }
        let digits = std::str::from_utf8(digits).expect("ASCII digits");
        let magnitude = digits.parse::<i128>().unwrap_or(i128::MAX);
        let value = if negative { -magnitude } else { magnitude };
        Ok(value.clamp(i64::MIN.into(), i64::MAX.into()) as i64)
    }

    fn float(&mut self) -> Result<f64, Error> {
        let start = self.pos;
        let raw = self.until(b';')?;
        match raw {
            b"NAN" => return Ok(f64::NAN),
            b"INF" => return Ok(f64::INFINITY),
            b"-INF" => return Ok(f64::NEG_INFINITY),
            _ => {}
        }
        // PHP's grammar: [+-]? (digits | digits? "." digits | digits "." digits?) ([eE] [+-]? digits)?
        let unsigned = raw
            .strip_prefix(b"+")
            .or_else(|| raw.strip_prefix(b"-"))
            .unwrap_or(raw);
        let (mantissa, exponent) = match unsigned.iter().position(|&b| b == b'e' || b == b'E') {
            Some(e) => (&unsigned[..e], Some(&unsigned[e + 1..])),
            None => (unsigned, None),
        };
        let digits = |s: &[u8]| s.iter().all(u8::is_ascii_digit);
        let mantissa_ok = match mantissa.iter().position(|&b| b == b'.') {
            Some(dot) => {
                digits(&mantissa[..dot]) && digits(&mantissa[dot + 1..]) && mantissa.len() > 1
            }
            None => !mantissa.is_empty() && digits(mantissa),
        };
        let exponent_ok = exponent.is_none_or(|e| {
            let e = e
                .strip_prefix(b"+")
                .or_else(|| e.strip_prefix(b"-"))
                .unwrap_or(e);
            !e.is_empty() && digits(e)
        });
        let parsed = std::str::from_utf8(raw).ok().and_then(|s| s.parse().ok());
        match parsed {
            Some(f) if mantissa_ok && exponent_ok => Ok(f),
            _ => {
                self.pos = start;
                self.fail("invalid float")
            }
        }
    }

    /// The `C:` payload that ends here, decoded the way `unserialize()` inside
    /// `Serializable::unserialize()` reads it: it shares the slot table, so `r:` can point outside
    /// the payload. A payload that isn't exactly one value takes no slots.
    fn nested(&mut self, start: usize, depth: usize) -> Option<Value> {
        let before = self.slots.len();
        let mut sub = Parser {
            data: &self.data[..self.pos],
            pos: start,
            slots: std::mem::take(&mut self.slots),
            depth,
            payloads: self.payloads + 1,
        };
        let value = sub.value().ok().filter(|_| sub.pos == sub.data.len());
        self.slots = sub.slots;
        if value.is_none() {
            self.slots.truncate(before);
        }
        value
    }

    /// Parses one value. Containers go on an explicit stack rather than the thread's, so
    /// MAX_DEPTH levels cost heap.
    fn value(&mut self) -> Result<Value, Error> {
        let mut open: Vec<Open> = Vec::new();
        loop {
            let mut value = self.token(&mut open)?;
            loop {
                let Some(top) = open.last_mut() else {
                    return Ok(value.expect("a token is a value or opens a container"));
                };
                if let Some(value) = value.take() {
                    top.left -= 1;
                    let key = top.key.take().expect("read before its value");
                    // A repeated key replaces the earlier value in its place.
                    match top.items.iter_mut().find(|(k, _)| *k == key) {
                        Some(slot) if top.class.is_none() => slot.1 = value,
                        _ => top.items.push((key, value)),
                    }
                }
                if top.left > 0 {
                    top.key = Some(self.key(top.class.is_none())?);
                    break;
                }
                self.eat(b"}")?;
                let done = open.pop().expect("checked above");
                value = Some(match done.class {
                    Some(class) => Value::Object {
                        class,
                        properties: done.items,
                    },
                    None => Value::Array(done.items),
                });
            }
        }
    }

    /// A value or `None` after opening an array or object.
    fn token(&mut self, open: &mut Vec<Open>) -> Result<Option<Value>, Error> {
        let Some(&tag) = self.data.get(self.pos) else {
            return self.fail("unexpected end of input");
        };
        if tag == b'R' {
            self.eat(b"R:")?;
            let n = self.uint(b';')?;
            if n == 0 || n > self.slots.len() {
                return self.fail("reference out of range");
            }
            return Ok(Some(Value::Ref(n)));
        }
        let slot = self.slots.len();
        self.slots.push(false);
        let class = match tag {
            b'a' => {
                self.eat(b"a:")?;
                None
            }
            b'O' => {
                self.eat(b"O:")?;
                self.slots[slot] = true;
                Some(self.class()?)
            }
            _ => return self.leaf(tag, slot, self.depth + open.len()).map(Some),
        };
        let count = self.uint(b':')?;
        self.eat(b"{")?;
        // Every entry takes at least two bytes, so a larger count is a lie that would otherwise
        // size a huge allocation.
        if count > (self.data.len() - self.pos) / 2 {
            return self.fail("count exceeds the input");
        }
        // PHP skips the depth check for an empty array, not for an empty object.
        if (count > 0 || class.is_some()) && self.depth + open.len() >= MAX_DEPTH {
            return self.fail("maximum depth exceeded");
        }
        open.push(Open {
            class,
            items: Vec::with_capacity(count),
            left: count,
            key: None,
        });
        Ok(None)
    }

    fn leaf(&mut self, tag: u8, slot: usize, depth: usize) -> Result<Value, Error> {
        self.slots[slot] = matches!(tag, b'C' | b'E' | b'r');
        Ok(match tag {
            b'N' => {
                self.eat(b"N;")?;
                Value::Null
            }
            b'b' => match self.data.get(self.pos..self.pos + 4) {
                Some(b"b:0;" | b"b:1;") => {
                    self.pos += 4;
                    Value::Bool(self.data[self.pos - 2] == b'1')
                }
                _ => return self.fail("invalid bool"),
            },
            b'i' => {
                self.eat(b"i:")?;
                Value::Int(self.int()?)
            }
            b'd' => {
                self.eat(b"d:")?;
                Value::Float(self.float()?)
            }
            b's' => Value::String(self.string()?),
            b'C' => {
                self.eat(b"C:")?;
                let class = self.class()?;
                let len = self.uint(b':')?;
                self.eat(b"{")?;
                let start = self.pos;
                let data = self.bytes(len)?.to_vec();
                let value = (depth + 1 < MAX_DEPTH && self.payloads < MAX_PAYLOAD_DEPTH)
                    .then(|| self.nested(start, depth + 1))
                    .flatten()
                    .map(Box::new);
                self.eat(b"}")?;
                Value::Custom { class, data, value }
            }
            b'E' => {
                self.eat(b"E:")?;
                let len = self.uint(b':')?;
                self.eat(b"\"")?;
                let name = self.bytes(len)?;
                let Some(colon) = name.iter().position(|&b| b == b':') else {
                    return self.fail("enum without a case");
                };
                let (Ok(class), Ok(case)) = (
                    String::from_utf8(name[..colon].to_vec()),
                    String::from_utf8(name[colon + 1..].to_vec()),
                ) else {
                    return self.fail("enum name is not UTF-8");
                };
                if class.is_empty() {
                    return self.fail("invalid class name");
                }
                self.eat(b"\";")?;
                Value::Enum { class, case }
            }
            b'r' => {
                self.eat(b"r:")?;
                let n = self.uint(b';')?;
                if n == 0 || n > slot || !self.slots[n - 1] {
                    return self.fail("object reference out of range");
                }
                Value::ObjectRef(n)
            }
            _ => return self.fail("unknown type"),
        })
    }
}

/// Laravel's `ModelIdentifier`, what `SerializesModels` stores an Eloquent model (or a
/// collection of them) as.
#[derive(Debug, Clone, PartialEq)]
pub struct ModelIdentifier {
    /// The model class, `None` for an empty collection.
    pub class: Option<String>,
    /// The key. For a collection it's an array of keys.
    pub id: Value,
    pub relations: Vec<String>,
    pub connection: Option<String>,
    /// The collection class when it is not Eloquent's own.
    pub collection_class: Option<String>,
}

impl ModelIdentifier {
    /// Reads a `ModelIdentifier` object.
    pub fn from_value(value: &Value) -> Option<Self> {
        if value.class() != Some(MODEL_IDENTIFIER) {
            return None;
        }
        let string = |name| value.get(name).and_then(Value::as_str).map(String::from);
        let relations = match value.get("relations") {
            Some(Value::Array(items)) => items
                .iter()
                .filter_map(|(_, v)| v.as_str().map(String::from))
                .collect(),
            _ => Vec::new(),
        };
        Some(Self {
            class: string("class"),
            id: value.get("id").cloned().unwrap_or(Value::Null),
            relations,
            connection: string("connection"),
            collection_class: string("collectionClass"),
        })
    }

    /// The object PHP serializes, properties in declaration order.
    pub fn to_value(&self) -> Value {
        Value::object(
            MODEL_IDENTIFIER,
            [
                ("class", self.class.as_deref().into()),
                ("id", self.id.clone()),
                (
                    "relations",
                    Value::list(self.relations.iter().map(|r| r.as_str().into())),
                ),
                ("connection", self.connection.as_deref().into()),
                ("collectionClass", self.collection_class.as_deref().into()),
            ],
        )
    }
}

/// A PHP `DateTime`, `DateTimeImmutable` or Carbon object in the parts PHP serializes it with.
/// Rust's standard library has no time zones, so the zone stays as PHP wrote it.
/// [`system_time`](Self::system_time) converts when the zone is a fixed offset or UTC.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DateTime {
    /// Such as `Carbon\Carbon` or `DateTimeImmutable`.
    pub class: String,
    pub year: i32,
    pub month: u8,
    pub day: u8,
    pub hour: u8,
    pub minute: u8,
    pub second: u8,
    pub microsecond: u32,
    /// 1 for an offset like `+05:30`, 2 for an abbreviation like `EST`, 3 for an identifier
    /// like `Europe/Paris`.
    pub timezone_type: i64,
    pub timezone: String,
}

impl DateTime {
    /// Reads any object PHP serialized with `date`, `timezone_type` and `timezone`.
    pub fn from_value(value: &Value) -> Option<Self> {
        let Value::Object { class, .. } = value else {
            return None;
        };
        // "2026-12-15 10:30:45.123456", with a leading "-" for years before 1.
        let date = value.get("date")?.as_str()?;
        let (negative, date) = match date.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, date),
        };
        let mut parts = date.split(['-', ' ', ':', '.']).map(str::parse::<u32>);
        let mut next = || parts.next()?.ok();
        let year = i32::try_from(next()?).ok()?;
        let parsed = Self {
            class: class.clone(),
            year: if negative { -year } else { year },
            month: next()?.try_into().ok()?,
            day: next()?.try_into().ok()?,
            hour: next()?.try_into().ok()?,
            minute: next()?.try_into().ok()?,
            second: next()?.try_into().ok()?,
            microsecond: next()?,
            timezone_type: value.get("timezone_type")?.as_int()?,
            timezone: value.get("timezone")?.as_str()?.into(),
        };
        next().is_none().then_some(parsed)
    }

    /// The object PHP serializes, with its date written the way PHP writes it.
    pub fn to_value(&self) -> Value {
        let sign = if self.year < 0 { "-" } else { "" };
        let date = format!(
            "{sign}{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:06}",
            self.year.unsigned_abs(),
            self.month,
            self.day,
            self.hour,
            self.minute,
            self.second,
            self.microsecond
        );
        Value::object(
            &self.class,
            [
                ("date", date.into()),
                ("timezone_type", Value::Int(self.timezone_type)),
                ("timezone", self.timezone.as_str().into()),
            ],
        )
    }

    /// The offset from UTC in seconds, when the zone is an offset or UTC. Other zones need a
    /// time zone database.
    pub fn utc_offset(&self) -> Option<i32> {
        let zone = self.timezone.as_str();
        if self.timezone_type != 1 {
            return matches!(zone, "UTC" | "Z" | "GMT" | "utc" | "z").then_some(0);
        }
        let (sign, rest) = match zone.as_bytes().first()? {
            b'+' => (1, &zone[1..]),
            b'-' => (-1, &zone[1..]),
            _ => return None,
        };
        let (hours, minutes) = rest.split_once(':')?;
        Some(sign * (hours.parse::<i32>().ok()? * 3600 + minutes.parse::<i32>().ok()? * 60))
    }

    /// The instant, when [`utc_offset`](Self::utc_offset) knows the zone.
    pub fn system_time(&self) -> Option<std::time::SystemTime> {
        // Days since 1970-01-01 in the proleptic Gregorian calendar (Howard Hinnant's algorithm).
        let (y, m, d) = (
            i64::from(self.year) - i64::from(self.month <= 2),
            i64::from(self.month),
            i64::from(self.day),
        );
        let era = y.div_euclid(400);
        let yoe = y - era * 400;
        let doy = (153 * ((m + 9) % 12) + 2) / 5 + d - 1;
        let days = era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468;
        let seconds = days * 86_400
            + i64::from(self.hour) * 3600
            + i64::from(self.minute) * 60
            + i64::from(self.second)
            - i64::from(self.utc_offset()?);
        let whole = std::time::Duration::from_secs(seconds.unsigned_abs());
        let at = if seconds >= 0 {
            std::time::UNIX_EPOCH.checked_add(whole)?
        } else {
            std::time::UNIX_EPOCH.checked_sub(whole)?
        };
        at.checked_add(std::time::Duration::from_micros(self.microsecond.into()))
    }
}

/// The class of Laravel's base collection.
pub const COLLECTION: &str = "Illuminate\\Support\\Collection";
/// The class of Eloquent's collection.
pub const ELOQUENT_COLLECTION: &str = "Illuminate\\Database\\Eloquent\\Collection";

impl Value {
    /// The items of an `Illuminate\Support\Collection` or an Eloquent collection. A job that uses
    /// `SerializesModels` stores Eloquent collections as a [`ModelIdentifier`] instead.
    pub fn collection_items(&self) -> Option<&[(Key, Value)]> {
        match self.class()? {
            COLLECTION | ELOQUENT_COLLECTION => match self.get("items")? {
                Value::Array(items) => Some(items),
                _ => None,
            },
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(s: &str) -> Value {
        let v = unserialize(s.as_bytes()).unwrap_or_else(|e| panic!("{s}: {e}"));
        assert_eq!(String::from_utf8_lossy(&serialize(&v)), s);
        v
    }

    #[test]
    fn doubles_match_zend_gcvt() {
        for (f, s) in [
            (0.0, "0"),
            (-0.0, "-0"),
            (1.0, "1"),
            (0.1, "0.1"),
            (-1.5, "-1.5"),
            (0.0001, "0.0001"),
            (1e-5, "1.0E-5"),
            (1e25, "1.0E+25"),
            (1e17, "1.0E+17"),
            (1e16, "10000000000000000"),
            (123456789012345680.0, "1.2345678901234568E+17"),
            (1.5e-7, "1.5E-7"),
            (0.30000000000000004, "0.30000000000000004"),
            (f64::MAX, "1.7976931348623157E+308"),
            (5e-324, "5.0E-324"),
        ] {
            assert_eq!(double(f), s, "{f:?}");
        }
        assert_eq!(serialize(&Value::Float(f64::NEG_INFINITY)), b"d:-INF;");
    }

    #[test]
    fn int_like_string_keys_become_ints_in_arrays_only() {
        let v =
            unserialize(br#"a:4:{s:1:"7";i:1;s:2:"07";i:2;s:2:"-0";i:3;s:2:"-7";i:4;}"#).unwrap();
        let Value::Array(items) = &v else { panic!() };
        let keys: Vec<_> = items.iter().map(|(k, _)| k.clone()).collect();
        assert_eq!(keys, [Key::Int(7), "07".into(), "-0".into(), Key::Int(-7)]);
        assert_eq!(
            serialize(&Value::Array(vec![("12".into(), Value::Null)])),
            b"a:1:{i:12;N;}"
        );
        round_trip(r#"O:8:"stdClass":1:{s:1:"7";i:1;}"#);
    }

    #[test]
    fn references_keep_their_slots() {
        let v = round_trip(r#"a:3:{i:0;O:8:"stdClass":0:{}i:1;r:2;i:2;R:3;}"#);
        assert_eq!(v.slot(2).and_then(Value::class), Some("stdClass"));
        assert_eq!(v.slot(3), Some(&Value::ObjectRef(2)));
        let cyclic = round_trip(r#"O:1:"A":1:{s:4:"self";r:1;}"#);
        assert_eq!(cyclic.get("self"), Some(&Value::ObjectRef(1)));
    }

    #[test]
    fn property_mangling() {
        let v = Value::object(
            "App\\Job",
            [
                (Key::from("a"), Value::Int(1)),
                (Key::protected("b"), Value::Int(2)),
                (Key::private("App\\Job", "c"), Value::Int(3)),
            ],
        );
        let s = serialize(&v);
        assert_eq!(
            s,
            b"O:7:\"App\\Job\":3:{s:1:\"a\";i:1;s:4:\"\0*\0b\";i:2;s:10:\"\0App\\Job\0c\";i:3;}"
        );
        let back = unserialize(&s).unwrap();
        assert_eq!(back.get("c"), Some(&Value::Int(3)));
        let Value::Object { properties, .. } = back else {
            panic!()
        };
        assert_eq!(properties[1].0.visibility().0, Visibility::Protected);
        assert_eq!(
            properties[2].0.visibility(),
            (Visibility::Private(b"App\\Job"), &b"c"[..])
        );
    }

    #[test]
    fn rejects_what_php_rejects() {
        for bad in [
            "s:-1:\"\";",
            "s:5:\"abc\";",
            "a:999999999999:{}",
            "a:2:{i:0;N;}",
            "b:2;",
            "i:;",
            "i:1",
            "i:1x;",
            "d:1e;",
            "d:inf;",
            "d:.;",
            "r:1;",
            "a:1:{i:0;r:1;}",
            "a:1:{i:0;R:5;}",
            "a:1:{N;i:1;}",
            "a:1:{d:1.5;i:1;}",
            "O:0:\"\":0:{}",
            "O:4:\"\\Foo\":0:{}",
            "E:3:\"Foo\";",
            "x:1;",
            "",
        ] {
            assert!(unserialize(bad.as_bytes()).is_err(), "{bad} was accepted");
        }
    }

    #[test]
    fn php_leniencies() {
        assert_eq!(unserialize(b"i:+007;").unwrap(), Value::Int(7));
        assert_eq!(
            unserialize(b"i:99999999999999999999;").unwrap(),
            Value::Int(i64::MAX)
        );
        assert_eq!(unserialize(b"d:1.;").unwrap(), Value::Float(1.0));
        assert_eq!(unserialize(b"d:-.5E+2;").unwrap(), Value::Float(-50.0));
        assert_eq!(unserialize(b"N;trailing").unwrap(), Value::Null);
        let dup = unserialize(br#"a:2:{i:0;i:1;i:0;i:2;}"#).unwrap();
        assert_eq!(dup, Value::Array(vec![(Key::Int(0), Value::Int(2))]));
    }

    #[test]
    fn depth_limit() {
        let deep = |n: usize| format!("{}N;{}", "a:1:{i:0;".repeat(n), "}".repeat(n));
        assert!(unserialize(deep(MAX_DEPTH).as_bytes()).is_ok());
        assert_eq!(
            unserialize(deep(MAX_DEPTH + 1).as_bytes())
                .unwrap_err()
                .message,
            "maximum depth exceeded"
        );
    }

    fn fixture(name: &str) -> (String, Value) {
        let fixtures: std::collections::HashMap<String, String> =
            serde_json::from_str(include_str!("../tests/fixtures/php_objects.json")).unwrap();
        let s = fixtures[name].clone();
        let v = unserialize(s.as_bytes()).unwrap();
        assert_eq!(String::from_utf8_lossy(&serialize(&v)), s, "{name}");
        (s, v)
    }

    #[test]
    fn serializable_objects_keep_and_decode_their_payload() {
        let (_, raw) = fixture("serializable_raw");
        let Value::Custom { class, data, value } = raw else {
            panic!()
        };
        assert_eq!(
            (class.as_str(), data.as_slice()),
            ("Token", &br#"v1|abc{}""#[..])
        );
        assert_eq!(value, None);

        let (_, nested) = fixture("serializable_nested");
        let Value::Custom {
            value: Some(inner), ..
        } = nested
        else {
            panic!()
        };
        assert_eq!(inner.get("k").and_then(Value::as_str), Some("v"));
        let when = DateTime::from_value(inner.get("when").unwrap()).unwrap();
        assert_eq!((when.year, when.month, when.day), (2026, 12, 15));

        // PHP shares the slot table with the payload, so r:2 is the stdClass.
        let (_, shared) = fixture("serializable_shared_ref");
        assert_eq!(shared.slot(2).and_then(Value::class), Some("stdClass"));
        assert_eq!(shared.slot(4).and_then(Value::class), Some("Box"));
        assert_eq!(shared.slot(5), Some(&Value::ObjectRef(2)));
        assert_eq!(shared.slot(8), Some(&Value::from("deep")));
    }

    #[test]
    fn serializable_payload_slots_match_php() {
        // Checked against PHP 8.5: a bad payload takes no slot, so r:4 is the second object.
        let v = unserialize(br#"a:3:{i:0;C:1:"A":4:{i:1;}i:1;C:1:"A":3:{i:1}i:2;r:4;}"#).unwrap();
        assert!(matches!(v.slot(4), Some(Value::Custom { value: None, .. })));
        let v = unserialize(br#"a:2:{i:0;C:1:"A":14:{a:1:{i:0;r:2;}}i:1;r:3;}"#);
        assert_eq!(v.unwrap_err().message, "object reference out of range");
        // A payload can't reach past its own end.
        let v = unserialize(br#"a:1:{i:0;C:1:"A":5:{s:9:"}}xxxxxxxxx"#).unwrap();
        assert!(matches!(
            v.get("0"),
            Some(Value::Custom { value: None, .. })
        ));

        let deep = (0..MAX_DEPTH + 100).fold("N;".to_owned(), |inner, _| {
            format!("C:1:\"A\":{}:{{{inner}}}", inner.len())
        });
        let v = unserialize(deep.as_bytes()).unwrap();
        assert_eq!(serialize(&v), deep.as_bytes());
    }

    #[test]
    fn dates() {
        let utc = |name| DateTime::from_value(&fixture(name).1).unwrap();
        let at = |secs: u64, micros: u32| {
            std::time::UNIX_EPOCH + std::time::Duration::new(secs, micros * 1000)
        };
        let c = utc("carbon_utc");
        assert_eq!(c.class, "Carbon\\Carbon");
        assert_eq!(c.system_time(), Some(at(1_797_330_645, 123_456)));
        assert_eq!(utc("datetime_offset").utc_offset(), Some(19_800));
        assert_eq!(
            utc("datetime_offset").system_time(),
            Some(at(1_772_346_600, 0))
        );
        let ny = utc("carbon_ny");
        assert_eq!((ny.hour, ny.timezone.as_str()), (9, "America/New_York"));
        assert_eq!(ny.system_time(), None);
        assert_eq!(utc("datetime_immutable_abbr").timezone_type, 2);
        assert_eq!(utc("carbon_immutable_tokyo").microsecond, 500_000);
        for name in [
            "carbon_utc",
            "carbon_ny",
            "datetime_offset",
            "datetime_immutable_abbr",
        ] {
            let (s, v) = fixture(name);
            assert_eq!(
                serialize(&DateTime::from_value(&v).unwrap().to_value()),
                s.as_bytes()
            );
        }
        let before = DateTime {
            year: 1969,
            month: 12,
            day: 31,
            hour: 23,
            minute: 59,
            second: 59,
            microsecond: 500_000,
            ..c
        };
        let half = std::time::Duration::from_millis(500);
        assert_eq!(before.system_time(), Some(std::time::UNIX_EPOCH - half));
        assert_eq!(DateTime::from_value(&fixture("collection").1), None);
    }

    #[test]
    fn collections() {
        let (_, c) = fixture("collection");
        let items = c.collection_items().unwrap();
        assert_eq!(items[0], (Key::from("a"), Value::Int(1)));
        let (_, e) = fixture("eloquent_collection");
        assert_eq!(e.collection_items().unwrap().len(), 3);
        assert_eq!(fixture("carbon_utc").1.collection_items(), None);
    }

    #[test]
    fn model_identifier() {
        let s = r#"O:45:"Illuminate\Contracts\Database\ModelIdentifier":5:{s:5:"class";s:15:"App\Models\User";s:2:"id";i:42;s:9:"relations";a:1:{i:0;s:5:"posts";}s:10:"connection";s:5:"mysql";s:15:"collectionClass";N;}"#;
        let mid = ModelIdentifier::from_value(&unserialize(s.as_bytes()).unwrap()).unwrap();
        assert_eq!(mid.class.as_deref(), Some("App\\Models\\User"));
        assert_eq!(mid.id, Value::Int(42));
        assert_eq!(mid.relations, ["posts"]);
        assert_eq!(serialize(&mid.to_value()), s.as_bytes());
    }
}
