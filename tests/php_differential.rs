//! Serializes a corpus with the real PHP and checks the Rust encoder writes the same bytes and
//! the decoder reads them back. Skipped when `php` (or `$PHP`) can't be run.

use std::io::Write;
use std::process::{Command, Stdio};

use laravel_queue::php::{Key, ModelIdentifier, Value, serialize, unserialize};

const PRELUDE: &str = r#"<?php
namespace App\Jobs {
    class Podcast { public $title = 'Episode'; protected $plays = 3; private $secret = "s\0x"; }
    class Child extends Podcast { private $secret = 'child'; public $tags = ['a', 'b']; }
    class Pair { public function __serialize(): array { return [1, 'x' => 2]; } public function __unserialize(array $a): void {} }
    enum Suit: string { case Hearts = 'H'; case Spades = 'S'; }
    enum Status { case Active; }
}
namespace Illuminate\Contracts\Database {
    class ModelIdentifier {
        public $class; public $id; public $relations; public $connection; public $collectionClass;
        public function __construct($class, $id, array $relations, $connection) {
            $this->class = $class; $this->id = $id; $this->relations = $relations; $this->connection = $connection;
        }
    }
}
namespace {
foreach (["#;

fn php() -> Option<String> {
    let php = std::env::var("PHP").unwrap_or_else(|_| "php".into());
    Command::new(&php)
        .arg("-v")
        .output()
        .ok()?
        .status
        .success()
        .then_some(php)
}

/// A PHP expression that evaluates to the exact double.
fn php_float(f: f64) -> String {
    format!("unpack('E', hex2bin('{:016x}'))[1]", f.to_bits())
}

fn php_bytes(b: &[u8]) -> String {
    let hex: String = b.iter().map(|b| format!("{b:02x}")).collect();
    format!("hex2bin('{hex}')")
}

/// xorshift64, so the corpus is the same on every run.
fn random(seed: &mut u64) -> u64 {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;
    *seed
}

fn corpus() -> Vec<(String, Value)> {
    let s = |v: &str| Value::from(v);
    let mut cases: Vec<(String, Value)> = vec![
        ("null".into(), Value::Null),
        ("true".into(), Value::Bool(true)),
        ("false".into(), Value::Bool(false)),
        ("0".into(), Value::Int(0)),
        ("-1".into(), Value::Int(-1)),
        ("PHP_INT_MAX".into(), Value::Int(i64::MAX)),
        ("PHP_INT_MIN".into(), Value::Int(i64::MIN)),
        ("''".into(), s("")),
        ("'hello'".into(), s("hello")),
        ("'héllo wörld ✓ 日本語 🎉'".into(), s("héllo wörld ✓ 日本語 🎉")),
        (r#""quote \" and ; and } and \\""#.into(), s("quote \" and ; and } and \\")),
        ("[]".into(), Value::Array(vec![])),
        ("[1, 2, 3]".into(), Value::list([1i64, 2, 3].map(Value::Int))),
        (
            "['a' => 1, 7 => 'x', '8' => 'y', '07' => 'z', '-3' => true, '-0' => null, '9223372036854775808' => 1]".into(),
            Value::Array(vec![
                ("a".into(), Value::Int(1)),
                (Key::Int(7), s("x")),
                (Key::Int(8), s("y")),
                ("07".into(), s("z")),
                (Key::Int(-3), Value::Bool(true)),
                ("-0".into(), Value::Null),
                ("9223372036854775808".into(), Value::Int(1)),
            ]),
        ),
        ("[[[[['deep']]]]]".into(), (0..4).fold(Value::list([s("deep")]), |v, _| Value::list([v]))),
        ("['list' => [1, [2, ['k' => 3.5]]], 'empty' => []]".into(), {
            let inner = Value::Array(vec![("k".into(), Value::Float(3.5))]);
            Value::Array(vec![
                ("list".into(), Value::list([Value::Int(1), Value::list([Value::Int(2), inner])])),
                ("empty".into(), Value::Array(vec![])),
            ])
        }),
        ("new stdClass".into(), Value::object::<Key>("stdClass", [])),
        ("(object) ['7' => 1, 'a' => 2]".into(), Value::object("stdClass", [("7", Value::Int(1)), ("a", Value::Int(2))])),
        (
            "new App\\Jobs\\Podcast".into(),
            Value::object(
                "App\\Jobs\\Podcast",
                [
                    (Key::from("title"), s("Episode")),
                    (Key::protected("plays"), Value::Int(3)),
                    (Key::private("App\\Jobs\\Podcast", "secret"), Value::String(b"s\0x".to_vec())),
                ],
            ),
        ),
        (
            "new App\\Jobs\\Child".into(),
            Value::object(
                "App\\Jobs\\Child",
                [
                    // Inherited properties come first.
                    (Key::from("title"), s("Episode")),
                    (Key::protected("plays"), Value::Int(3)),
                    (Key::private("App\\Jobs\\Podcast", "secret"), Value::String(b"s\0x".to_vec())),
                    (Key::private("App\\Jobs\\Child", "secret"), s("child")),
                    (Key::from("tags"), Value::list([s("a"), s("b")])),
                ],
            ),
        ),
        (
            "new App\\Jobs\\Pair".into(),
            Value::object("App\\Jobs\\Pair", [(Key::Int(0), Value::Int(1)), (Key::from("x"), Value::Int(2))]),
        ),
        ("App\\Jobs\\Suit::Hearts".into(), Value::Enum { class: "App\\Jobs\\Suit".into(), case: "Hearts".into() }),
        ("App\\Jobs\\Status::Active".into(), Value::Enum { class: "App\\Jobs\\Status".into(), case: "Active".into() }),
        (
            "[App\\Jobs\\Suit::Spades, App\\Jobs\\Suit::Spades]".into(),
            Value::list([
                Value::Enum { class: "App\\Jobs\\Suit".into(), case: "Spades".into() },
                Value::ObjectRef(2),
            ]),
        ),
        (
            "(function () { $o = new stdClass; return [$o, $o, 'n' => $o]; })()".into(),
            Value::Array(vec![
                (Key::Int(0), Value::object::<Key>("stdClass", [])),
                (Key::Int(1), Value::ObjectRef(2)),
                ("n".into(), Value::ObjectRef(2)),
            ]),
        ),
        (
            "(function () { $x = 'shared'; return [&$x, &$x, 'k' => 1]; })()".into(),
            Value::Array(vec![
                (Key::Int(0), s("shared")),
                (Key::Int(1), Value::Ref(2)),
                ("k".into(), Value::Int(1)),
            ]),
        ),
        (
            "(function () { $o = new stdClass; $o->self = $o; $o->list = [$o]; return $o; })()".into(),
            Value::object(
                "stdClass",
                [("self", Value::ObjectRef(1)), ("list", Value::list([Value::ObjectRef(1)]))],
            ),
        ),
        (
            "(function () { $a = [1]; $a[] = &$a[0]; $o = new stdClass; return [$a, $o, $o]; })()".into(),
            Value::list([
                Value::list([Value::Int(1), Value::Ref(3)]),
                Value::object::<Key>("stdClass", []),
                // R: takes no slot of its own, so the object is slot 4.
                Value::ObjectRef(4),
            ]),
        ),
        (
            "new Illuminate\\Contracts\\Database\\ModelIdentifier('App\\Models\\User', 42, ['posts', 'posts.comments'], 'mysql')"
                .into(),
            ModelIdentifier {
                class: Some("App\\Models\\User".into()),
                id: Value::Int(42),
                relations: vec!["posts".into(), "posts.comments".into()],
                connection: Some("mysql".into()),
                collection_class: None,
            }
            .to_value(),
        ),
        (
            "new Illuminate\\Contracts\\Database\\ModelIdentifier(null, [1, 'b'], [], null)".into(),
            ModelIdentifier {
                class: None,
                id: Value::list([Value::Int(1), s("b")]),
                relations: vec![],
                connection: None,
                collection_class: None,
            }
            .to_value(),
        ),
    ];

    for f in [
        0.0,
        -0.0,
        1.0,
        -1.0,
        0.1,
        0.5,
        1.5,
        0.2 + 0.1,
        1.0 / 3.0,
        2.0 / 3.0,
        100.0,
        1e15,
        1e16,
        1e17,
        1e18,
        1.5e17,
        123456789012345678.0,
        1e21,
        1e22,
        1e25,
        1e100,
        1e308,
        f64::MAX,
        f64::MIN,
        f64::EPSILON,
        f64::MIN_POSITIVE,
        5e-324,
        1e-3,
        1e-4,
        1.5e-4,
        0.00012345,
        1e-5,
        1.2345e-5,
        9.999e-5,
        1e-7,
        1e-300,
        123.456,
        -123.456e10,
        std::f64::consts::PI,
        std::f64::consts::E,
        4.35,
        0.07,
        1234567.0,
        9007199254740993.0,
        9007199254740992.0,
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::NAN,
    ] {
        cases.push((php_float(f), Value::Float(f)));
    }
    let mut seed = 0x9e37_79b9_7f4a_7c15;
    for _ in 0..2000 {
        let f = f64::from_bits(random(&mut seed));
        if !f.is_nan() {
            cases.push((php_float(f), Value::Float(f)));
        }
    }
    for i in 0..300 {
        let f = (random(&mut seed) % 1_000_000) as f64 / 10f64.powi(i % 12);
        cases.push((php_float(f), Value::Float(f)));
    }
    for len in [1, 2, 7, 16, 64, 255, 1000] {
        let bytes: Vec<u8> = (0..len).map(|_| random(&mut seed) as u8).collect();
        cases.push((php_bytes(&bytes), Value::String(bytes)));
    }
    cases.push((
        php_bytes(b"\0\xff\xfe\"\n;}"),
        Value::String(b"\0\xff\xfe\"\n;}".to_vec()),
    ));
    cases
}

#[test]
fn rust_writes_what_php_writes() {
    let Some(php) = php() else {
        eprintln!("skipped: php not found");
        return;
    };
    let cases = corpus();
    let mut script = PRELUDE.to_string();
    for (expr, _) in &cases {
        script.push_str(&format!("fn () => {expr},\n"));
    }
    script.push_str("] as $f) { echo bin2hex(serialize($f())), \"\\n\"; }\n}\n");

    let mut child = Command::new(php)
        .args([
            "-n",
            "-d",
            "serialize_precision=-1",
            "-d",
            "error_reporting=-1",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(script.as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let lines: Vec<&str> = std::str::from_utf8(&output.stdout)
        .unwrap()
        .lines()
        .collect();
    assert_eq!(lines.len(), cases.len());
    for ((expr, value), hex) in cases.iter().zip(lines) {
        let expected: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        let shown = String::from_utf8_lossy(&expected);
        assert_eq!(String::from_utf8_lossy(&serialize(value)), shown, "{expr}");

        let decoded = unserialize(&expected).unwrap_or_else(|e| panic!("{expr}: {e}"));
        assert_eq!(serialize(&decoded), expected, "round trip of {expr}");
        if !matches!(value, Value::Float(f) if f.is_nan()) {
            assert_eq!(&decoded, value, "{expr}");
        }
    }
    eprintln!("{} values match PHP", cases.len());
}

/// PHP's own unserialize() reads what the Rust encoder writes and serializes it back unchanged.
#[test]
fn php_reads_what_rust_writes() {
    let Some(php) = php() else {
        eprintln!("skipped: php not found");
        return;
    };
    let job = Value::object(
        "App\\Jobs\\Podcast",
        [
            (Key::from("title"), Value::from("Ünïcode")),
            (Key::protected("plays"), Value::Float(0.1)),
            (
                Key::private("App\\Jobs\\Podcast", "secret"),
                Value::list([Value::Null, Value::Float(-0.0)]),
            ),
        ],
    );
    let hex: String = serialize(&job).iter().map(|b| format!("{b:02x}")).collect();
    let script = format!(
        "{}] as $f) {{}}\n$v = unserialize(hex2bin('{hex}'));\necho bin2hex(serialize($v));\n}}\n",
        PRELUDE
    );
    let mut child = Command::new(php)
        .args(["-n", "-d", "serialize_precision=-1"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(script.as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert_eq!(String::from_utf8(output.stdout).unwrap(), hex);
}
