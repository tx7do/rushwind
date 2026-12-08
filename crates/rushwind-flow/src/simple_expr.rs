//! The built-in zero-dependency expression evaluator.
//!
//! Covers the shapes gateway guards and dynamic approvers actually use:
//!
//! ```text
//! days > 3 && urgent == 'true'
//! amount >= 1000 || vip
//! status in ['A', 'B']
//! !(dept == 'IT')
//! ```
//!
//! Semantics, deliberately narrow so a guard never silently means something
//! else:
//!
//! - identifiers are dotted paths into the variable environment; a missing
//!   path is null (and compares equal only to null);
//! - `&&`/`||`/`!` demand booleans — no implicit truthiness;
//! - equality allows numbers across integer/float, everything else is false
//!   across categories;
//! - syntax and type errors are errors, which the engine fails closed on.
//!
//! A host wanting a full language swaps in its own
//! [`ExpressionEvaluator`](crate::spi::ExpressionEvaluator); this one stays as
//! the dependency-free baseline.

use serde_json::Value;

use crate::error::{FlowError, Result};
use crate::runtime::Vars;

/// The built-in evaluator.
#[derive(Debug, Clone, Copy, Default)]
pub struct SimpleEvaluator;

impl SimpleEvaluator {
    /// A new evaluator.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

fn err(message: impl Into<String>) -> FlowError {
    FlowError::Expression(message.into())
}

impl crate::spi::ExpressionEvaluator for SimpleEvaluator {
    fn eval_bool(&self, expression: &str, env: &Vars) -> Result<bool> {
        match self.eval_any(expression, env)? {
            Value::Bool(b) => Ok(b),
            other => Err(err(format!("expression result is {other:?}, want bool"))),
        }
    }

    fn eval_any(&self, expression: &str, env: &Vars) -> Result<Value> {
        let trimmed = expression.trim();
        if trimmed.is_empty() {
            return Err(err("empty expression"));
        }
        let toks = tokenize(trimmed)?;
        let mut parser = Parser { toks, idx: 0 };
        let node = parser.parse_expr()?;
        if parser.cur().kind != TokKind::Eof {
            return Err(err(format!(
                "unexpected token {:?} at {}",
                parser.cur().text,
                parser.cur().pos
            )));
        }
        eval(&node, env)
    }
}

// ============================ lexer ============================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TokKind {
    Eof,
    Num,
    Str,
    Ident,
    Op,
}

#[derive(Debug, Clone)]
struct Tok {
    kind: TokKind,
    text: String,
    val: Option<Value>,
    pos: usize,
}

#[allow(clippy::too_many_lines)]
fn tokenize(src: &str) -> Result<Vec<Tok>> {
    let bytes = src.as_bytes();
    let n = bytes.len();
    let mut toks = Vec::new();
    let mut i = 0;
    while i < n {
        let c = bytes[i];
        if c == b' ' || c == b'\t' || c == b'\r' || c == b'\n' {
            i += 1;
            continue;
        }
        if c.is_ascii_digit() {
            let start = i;
            while i < n && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                i += 1;
            }
            let text = &src[start..i];
            let f: f64 = text
                .parse()
                .map_err(|_| err(format!("bad number {text:?} at {start}")))?;
            toks.push(Tok {
                kind: TokKind::Num,
                text: text.to_owned(),
                val: Some(Value::from(f)),
                pos: start,
            });
            continue;
        }
        if c == b'\'' || c == b'"' {
            let quote = c;
            let start = i;
            let mut buf = String::new();
            let mut j = i + 1;
            while j < n {
                if bytes[j] == b'\\' && j + 1 < n {
                    buf.push(bytes[j + 1] as char);
                    j += 2;
                    continue;
                }
                if bytes[j] == quote {
                    break;
                }
                buf.push(bytes[j] as char);
                j += 1;
            }
            if j >= n {
                return Err(err(format!("unterminated string at {start}")));
            }
            toks.push(Tok {
                kind: TokKind::Str,
                text: src[start..=j].to_owned(),
                val: Some(Value::from(buf)),
                pos: start,
            });
            i = j + 1;
            continue;
        }
        if is_ident_start(c) {
            let start = i;
            while i < n && is_ident_part(bytes[i]) {
                i += 1;
            }
            toks.push(Tok {
                kind: TokKind::Ident,
                text: src[start..i].to_owned(),
                val: None,
                pos: start,
            });
            continue;
        }
        if i + 1 < n {
            let two = &src[i..i + 2];
            if matches!(two, "==" | "!=" | "<=" | ">=" | "&&" | "||") {
                toks.push(Tok {
                    kind: TokKind::Op,
                    text: two.to_owned(),
                    val: None,
                    pos: i,
                });
                i += 2;
                continue;
            }
        }
        if matches!(
            c,
            b'<' | b'>'
                | b'+'
                | b'-'
                | b'*'
                | b'/'
                | b'%'
                | b'!'
                | b'('
                | b')'
                | b'['
                | b']'
                | b','
                | b'.'
        ) {
            toks.push(Tok {
                kind: TokKind::Op,
                text: (c as char).to_string(),
                val: None,
                pos: i,
            });
            i += 1;
            continue;
        }
        return Err(err(format!("unexpected character {:?} at {i}", c as char)));
    }
    toks.push(Tok {
        kind: TokKind::Eof,
        text: String::new(),
        val: None,
        pos: n,
    });
    Ok(toks)
}

fn is_ident_start(c: u8) -> bool {
    c == b'_' || c.is_ascii_alphabetic() || c >= 0x80
}

fn is_ident_part(c: u8) -> bool {
    is_ident_start(c) || c.is_ascii_digit()
}

// ============================ AST ============================

#[derive(Debug)]
enum Node {
    Lit(Value),
    Path(Vec<String>),
    Unary(&'static str, Box<Node>),
    Bin(&'static str, Box<Node>, Box<Node>),
    Array(Vec<Node>),
}

// ============================ parser ============================

struct Parser {
    toks: Vec<Tok>,
    idx: usize,
}

impl Parser {
    fn cur(&self) -> &Tok {
        &self.toks[self.idx]
    }

    fn accept_op(&mut self, ops: &[&'static str]) -> Option<&'static str> {
        let t = self.cur();
        if t.kind != TokKind::Op {
            return None;
        }
        let hit = ops.iter().copied().find(|op| *op == t.text)?;
        self.idx += 1;
        Some(hit)
    }

    fn parse_expr(&mut self) -> Result<Node> {
        self.parse_or()
    }

    fn parse_or(&mut self) -> Result<Node> {
        let mut l = self.parse_and()?;
        while self.accept_op(&["||"]).is_some() {
            let r = self.parse_and()?;
            l = Node::Bin("||", Box::new(l), Box::new(r));
        }
        Ok(l)
    }

    fn parse_and(&mut self) -> Result<Node> {
        let mut l = self.parse_eq()?;
        while self.accept_op(&["&&"]).is_some() {
            let r = self.parse_eq()?;
            l = Node::Bin("&&", Box::new(l), Box::new(r));
        }
        Ok(l)
    }

    fn parse_eq(&mut self) -> Result<Node> {
        let mut l = self.parse_cmp()?;
        while let Some(op) = self.accept_op(&["==", "!="]) {
            let r = self.parse_cmp()?;
            l = Node::Bin(op, Box::new(l), Box::new(r));
        }
        Ok(l)
    }

    fn parse_cmp(&mut self) -> Result<Node> {
        let l = self.parse_add()?;
        if let Some(op) = self.accept_op(&["<", "<=", ">", ">="]) {
            let r = self.parse_add()?;
            return Ok(Node::Bin(op, Box::new(l), Box::new(r)));
        }
        let t = self.cur();
        if t.kind == TokKind::Ident && t.text == "in" {
            self.idx += 1;
            let r = self.parse_add()?;
            return Ok(Node::Bin("in", Box::new(l), Box::new(r)));
        }
        Ok(l)
    }

    fn parse_add(&mut self) -> Result<Node> {
        let mut l = self.parse_mul()?;
        while let Some(op) = self.accept_op(&["+", "-"]) {
            let r = self.parse_mul()?;
            l = Node::Bin(op, Box::new(l), Box::new(r));
        }
        Ok(l)
    }

    fn parse_mul(&mut self) -> Result<Node> {
        let mut l = self.parse_unary()?;
        while let Some(op) = self.accept_op(&["*", "/", "%"]) {
            let r = self.parse_unary()?;
            l = Node::Bin(op, Box::new(l), Box::new(r));
        }
        Ok(l)
    }

    fn parse_unary(&mut self) -> Result<Node> {
        if let Some(op) = self.accept_op(&["!", "-"]) {
            let x = self.parse_unary()?;
            return Ok(Node::Unary(op, Box::new(x)));
        }
        self.parse_primary()
    }

    fn parse_primary(&mut self) -> Result<Node> {
        let t = self.cur().clone();
        match t.kind {
            TokKind::Num | TokKind::Str => {
                self.idx += 1;
                Ok(Node::Lit(t.val.unwrap_or(Value::Null)))
            }
            TokKind::Ident => {
                match t.text.as_str() {
                    "true" => {
                        self.idx += 1;
                        return Ok(Node::Lit(Value::Bool(true)));
                    }
                    "false" => {
                        self.idx += 1;
                        return Ok(Node::Lit(Value::Bool(false)));
                    }
                    "nil" | "null" => {
                        self.idx += 1;
                        return Ok(Node::Lit(Value::Null));
                    }
                    _ => {}
                }
                self.idx += 1;
                let mut path = vec![t.text];
                while self.accept_op(&["."]).is_some() {
                    let dot = self.cur().clone();
                    if dot.kind != TokKind::Ident {
                        return Err(err(format!("expected identifier after '.' at {}", dot.pos)));
                    }
                    self.idx += 1;
                    path.push(dot.text);
                }
                Ok(Node::Path(path))
            }
            TokKind::Op if t.text == "(" => {
                self.idx += 1;
                let x = self.parse_or()?;
                if self.accept_op(&[")"]).is_none() {
                    return Err(err(format!("missing ')' at {}", self.cur().pos)));
                }
                Ok(x)
            }
            TokKind::Op if t.text == "[" => {
                self.idx += 1;
                let mut items = Vec::new();
                if self.accept_op(&["]"]).is_some() {
                    return Ok(Node::Array(items));
                }
                loop {
                    items.push(self.parse_or()?);
                    if self.accept_op(&[","]).is_none() {
                        break;
                    }
                }
                if self.accept_op(&["]"]).is_none() {
                    return Err(err(format!("missing ']' at {}", self.cur().pos)));
                }
                Ok(Node::Array(items))
            }
            _ => Err(err(format!("unexpected token {:?} at {}", t.text, t.pos))),
        }
    }
}

// ============================ eval ============================

fn eval(node: &Node, env: &Vars) -> Result<Value> {
    match node {
        Node::Lit(v) => Ok(v.clone()),
        Node::Path(path) => Ok(lookup_path(env, path)),
        Node::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for it in items {
                out.push(eval(it, env)?);
            }
            Ok(Value::Array(out))
        }
        Node::Unary(op, x) => {
            let v = eval(x, env)?;
            match *op {
                "!" => match v {
                    Value::Bool(b) => Ok(Value::Bool(!b)),
                    other => Err(err(format!("'!' requires bool operand, got {other:?}"))),
                },
                _ => match to_number(&v) {
                    Some(f) => Ok(num_value(-f)),
                    None => Err(err(format!("'-' requires number operand, got {v:?}"))),
                },
            }
        }
        Node::Bin(op, l, r) => eval_bin(op, l, r, env),
    }
}

fn eval_bin(op: &str, ln: &Node, rn: &Node, env: &Vars) -> Result<Value> {
    // Short-circuit: the logical operators live in the boolean domain only.
    if op == "&&" || op == "||" {
        let l = eval(ln, env)?;
        let Value::Bool(lb) = l else {
            return Err(err(format!("'{op}' requires bool operands, got {l:?}")));
        };
        if op == "&&" && !lb {
            return Ok(Value::Bool(false));
        }
        if op == "||" && lb {
            return Ok(Value::Bool(true));
        }
        let r = eval(rn, env)?;
        return match r {
            Value::Bool(rb) => Ok(Value::Bool(rb)),
            other => Err(err(format!("'{op}' requires bool operands, got {other:?}"))),
        };
    }

    let l = eval(ln, env)?;
    let r = eval(rn, env)?;

    match op {
        "==" => return Ok(Value::Bool(value_equal(&l, &r))),
        "!=" => return Ok(Value::Bool(!value_equal(&l, &r))),
        "in" => {
            let Value::Array(arr) = r else {
                return Err(err(format!("'in' requires array on right, got {r:?}")));
            };
            return Ok(Value::Bool(arr.iter().any(|item| value_equal(&l, item))));
        }
        _ => {}
    }

    let lnum = to_number(&l);
    let rnum = to_number(&r);
    match op {
        "<" | "<=" | ">" | ">=" => {
            if let (Some(a), Some(b)) = (lnum, rnum) {
                return Ok(Value::Bool(compare_ordered(a, b, op)));
            }
            if let (Value::String(a), Value::String(b)) = (&l, &r) {
                return Ok(Value::Bool(compare_ordered_str(a, b, op)));
            }
            Err(err(format!("cannot compare {l:?} and {r:?}")))
        }
        "+" => {
            if let (Some(a), Some(b)) = (lnum, rnum) {
                return Ok(num_value(a + b));
            }
            if let (Value::String(a), Value::String(b)) = (&l, &r) {
                return Ok(Value::String(format!("{a}{b}")));
            }
            Err(err(format!("cannot add {l:?} and {r:?}")))
        }
        "-" | "*" | "/" | "%" => {
            let (Some(a), Some(b)) = (lnum, rnum) else {
                return Err(err(format!(
                    "'{op}' requires number operands, got {l:?} and {r:?}"
                )));
            };
            match op {
                "-" => Ok(num_value(a - b)),
                "*" => Ok(num_value(a * b)),
                "/" => {
                    if b == 0.0 {
                        return Err(err("division by zero"));
                    }
                    Ok(num_value(a / b))
                }
                _ => {
                    #[allow(clippy::cast_possible_truncation)]
                    let ib = b as i64;
                    if ib == 0 {
                        return Err(err("modulo by zero"));
                    }
                    #[allow(clippy::cast_possible_truncation)]
                    let ia = a as i64;
                    #[allow(clippy::cast_precision_loss)]
                    Ok(num_value((ia % ib) as f64))
                }
            }
        }
        other => Err(err(format!("unsupported operator {other:?}"))),
    }
}

/// Integral floats render as integers, so a guard result echoes the way the
/// definition wrote it.
fn num_value(f: f64) -> Value {
    #[allow(clippy::cast_possible_truncation)]
    if f.fract() == 0.0 && f.abs() < 9.007_199_254_740_992e15 {
        Value::from(f as i64)
    } else {
        Value::from(f)
    }
}

fn compare_ordered(l: f64, r: f64, op: &str) -> bool {
    match op {
        "<" => l < r,
        "<=" => l <= r,
        ">" => l > r,
        _ => l >= r,
    }
}

fn compare_ordered_str(l: &str, r: &str, op: &str) -> bool {
    match op {
        "<" => l < r,
        "<=" => l <= r,
        ">" => l > r,
        _ => l >= r,
    }
}

fn to_number(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        _ => None,
    }
}

fn value_equal(l: &Value, r: &Value) -> bool {
    match (l, r) {
        (Value::Null, Value::Null) => true,
        (Value::Null, _) | (_, Value::Null) => false,
        (Value::Bool(a), Value::Bool(b)) => a == b,
        (Value::String(a), Value::String(b)) => a == b,
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(x, y)| value_equal(x, y))
        }
        _ => match (to_number(l), to_number(r)) {
            #[allow(clippy::float_cmp)]
            (Some(a), Some(b)) => a == b,
            _ => false,
        },
    }
}

fn lookup_path(env: &Vars, path: &[String]) -> Value {
    let mut cur: Option<&Value> = None;
    for (i, seg) in path.iter().enumerate() {
        let next = if i == 0 {
            env.get(seg)
        } else {
            cur.and_then(|v| match v {
                Value::Object(m) => m.get(seg),
                _ => None,
            })
        };
        let Some(n) = next else {
            return Value::Null;
        };
        cur = Some(n);
    }
    cur.cloned().unwrap_or(Value::Null)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spi::ExpressionEvaluator;
    use serde_json::json;

    fn env() -> Vars {
        let mut v = Vars::new();
        v.insert("days".into(), json!(5));
        v.insert("amount".into(), json!(1000));
        v.insert("vip".into(), json!(true));
        v.insert("dept".into(), json!("IT"));
        v.insert("status".into(), json!("B"));
        v.insert("form".into(), json!({"urgent": true}));
        v
    }

    #[test]
    fn comparison_and_logic() {
        let e = SimpleEvaluator::new();
        assert!(e.eval_bool("days > 3 && amount >= 1000", &env()).unwrap());
        assert!(!e.eval_bool("days > 3 && !vip", &env()).unwrap());
        assert!(e.eval_bool("vip || days > 100", &env()).unwrap());
        assert!(e.eval_bool("!(dept == 'HR')", &env()).unwrap());
    }

    #[test]
    fn membership_and_paths() {
        let e = SimpleEvaluator::new();
        assert!(e.eval_bool("status in ['A', 'B']", &env()).unwrap());
        assert!(!e.eval_bool("status in ['A', 'C']", &env()).unwrap());
        assert!(e.eval_bool("form.urgent == true", &env()).unwrap());
    }

    #[test]
    fn missing_path_is_null() {
        let e = SimpleEvaluator::new();
        assert!(e.eval_bool("nope == null", &env()).unwrap());
        assert!(!e.eval_bool("nope == 1", &env()).unwrap());
    }

    #[test]
    fn arithmetic_and_division_by_zero() {
        let e = SimpleEvaluator::new();
        assert_eq!(e.eval_any("days * 2 + 1", &env()).unwrap(), json!(11));
        assert_eq!(e.eval_any("days % 2", &env()).unwrap(), json!(1));
        assert!(e.eval_any("days / 0", &env()).is_err());
    }

    #[test]
    fn type_errors_fail_closed() {
        let e = SimpleEvaluator::new();
        assert!(e.eval_bool("days && vip", &env()).is_err());
        assert!(e.eval_bool("days >", &env()).is_err());
        assert!(e.eval_bool("", &env()).is_err());
        assert!(e.eval_bool("days in 5", &env()).is_err());
    }

    #[test]
    fn string_ops() {
        let e = SimpleEvaluator::new();
        assert_eq!(e.eval_any("dept + '-x'", &env()).unwrap(), json!("IT-x"));
        assert!(e.eval_bool("dept < 'ZZ'", &env()).unwrap());
    }
}
