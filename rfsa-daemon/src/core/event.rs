//! Content-addressed causal event. id = hex of the first 16 bytes of
//! SHA-256(json.dumps([author, seq, height, parents, payload], sort_keys=True)), byte-identical to
//! rfsa_sim/core/node.py.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

pub const HASH: usize = 16; // bytes per event id
pub const REF: usize = 12; // bytes for a reference's (author, seq, height), next to its id

/// What a reference to an event carries besides its id: (author, seq, height). Enough to tell
/// whether the event is settled (folded or void for good) without holding it.
pub type Ref = (usize, u64, u64);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CausalEvent {
    pub id: String,
    pub author: usize,
    pub seq: u64,
    pub height: u64,
    pub parents: Vec<String>, // sorted by the emitter
    pub payload: Value,
    #[serde(default)] // refs[k] belongs to parents[k]; not part of the id
    pub refs: Vec<Ref>,
}

impl CausalEvent {
    pub fn new(author: usize, seq: u64, height: u64, parents: Vec<String>, payload: Value) -> Self {
        let raw = Value::Array(vec![author.into(), seq.into(), height.into(), parents.clone().into(), payload.clone()]);
        let digest = Sha256::digest(canonical_json(&raw).as_bytes());
        let id = digest[..HASH].iter().map(|b| format!("{b:02x}")).collect();
        CausalEvent { id, author, seq, height, parents, payload, refs: vec![] }
    }

    pub fn r(&self) -> Ref {
        (self.author, self.seq, self.height)
    }

    /// The id really is the hash of the content (peers can send anything).
    pub fn id_matches(&self) -> bool {
        Self::new(self.author, self.seq, self.height, self.parents.clone(), self.payload.clone()).id == self.id
    }

    /// id + author/seq/height + parent references + payload
    pub fn size(&self) -> usize {
        HASH + 16 + (HASH + REF) * self.parents.len() + 32
    }
}

/// Python's `json.dumps(v, sort_keys=True)`: ", " / ": " separators, ensure_ascii, float repr.
pub fn canonical_json(v: &Value) -> String {
    let mut out = String::new();
    write(v, &mut out);
    out
}

fn write(v: &Value, out: &mut String) {
    match v {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => match n.as_f64() {
            Some(f) if n.is_f64() => out.push_str(&py_float(f)),
            _ => out.push_str(&n.to_string()),
        },
        Value::String(s) => write_str(s, out),
        Value::Array(a) => {
            out.push('[');
            for (i, x) in a.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write(x, out);
            }
            out.push(']');
        }
        Value::Object(m) => {
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort(); // UTF-8 byte order == code point order == Python's str order
            out.push('{');
            for (i, k) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_str(k, out);
                out.push_str(": ");
                write(&m[k], out);
            }
            out.push('}');
        }
    }
}

fn write_str(s: &str, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            ' '..='~' => out.push(c),
            _ => {
                // non-printable or non-ASCII: \\uXXXX, UTF-16 surrogate pairs above the BMP
                let mut buf = [0u16; 2];
                for u in c.encode_utf16(&mut buf) {
                    out.push_str(&format!("\\{}{u:04x}", 'u'));
                }
            }
        }
    }
    out.push('"');
}

/// Python float repr: shortest round-trip digits, exponent form when exp < -4 or exp >= 16.
fn py_float(f: f64) -> String {
    if f == 0.0 {
        return if f.is_sign_negative() { "-0.0" } else { "0.0" }.into();
    }
    let sci = format!("{:e}", f.abs()); // shortest digits, e.g. "1.5e-7"
    let (mant, exp) = sci.split_once('e').unwrap();
    let exp: i32 = exp.parse().unwrap();
    let digits = mant.replace('.', "");
    let sign = if f < 0.0 { "-" } else { "" };
    let body = if !(-4..16).contains(&exp) {
        let m = if digits.len() > 1 { format!("{}.{}", &digits[..1], &digits[1..]) } else { digits };
        format!("{m}e{}{:02}", if exp < 0 { '-' } else { '+' }, exp.abs())
    } else if exp < 0 {
        format!("0.{}{digits}", "0".repeat((-exp - 1) as usize))
    } else {
        let p = exp as usize + 1;
        if digits.len() <= p {
            format!("{digits}{}.0", "0".repeat(p - digits.len()))
        } else {
            format!("{}.{}", &digits[..p], &digits[p..])
        }
    };
    format!("{sign}{body}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn matches_python_json_dumps() {
        // expected bytes and id produced by CPython json.dumps(..., sort_keys=True);
        // {b} is one backslash, kept out of the literal so no tool decodes the escapes
        let a = String::from_utf8(vec![0xc3, 0xa9, b'\n', 0x7f, b'"', 0xf0, 0x9f, 0x98, 0x80]).unwrap();
        let v = json!([0, 1, 1, ["ab"], {"z": 1.5e-7, "a": a,
            "m": [true, null, 1e16, 100.0, -0.0, 123456789.125, 1e-4]}]);
        let b = '\\';
        let want = format!(
            r#"[0, 1, 1, ["ab"], {{"a": "{b}u00e9{b}n{b}u007f{b}"{b}ud83d{b}ude00", "m": [true, null, 1e+16, 100.0, -0.0, 123456789.125, 0.0001], "z": 1.5e-07}}]"#
        );
        assert_eq!(canonical_json(&v), want);
        let ev = CausalEvent::new(0, 1, 1, vec!["ab".into()], v[4].clone());
        assert_eq!(ev.id, "f0a94bef3865058b29030fa47260507e");
        assert!(ev.id_matches());
        let forged = CausalEvent { seq: 2, ..ev };
        assert!(!forged.id_matches());
    }
}
