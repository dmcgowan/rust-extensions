/*
   Copyright The containerd Authors.

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

//! containerd's filter syntax, ported from `pkg/filters`.
//!
//! A filter is a comma-separated list of selectors, all of which must match:
//!
//! ```text
//! selectors := selector ("," selector)*
//! selector  := fieldpath (operator value)
//! fieldpath := field ('.' field)*
//! field     := quoted | [A-Za-z0-9_]+
//! operator  := "==" | "!=" | "~="
//! value     := quoted | [^\s,]+
//! quoted    := <Go string syntax, and /…/ or |…| after ~=>
//! ```
//!
//! A selector without an operator tests that the field is present. Of
//! several filters, any may match. The scanner and parser follow containerd's
//! token for token, so the same input parses, or fails, the same way.
//!
//! Two differences remain. A quoted string must decode to UTF-8, which every
//! label already is. Regular expressions use the `regex` crate, whose syntax
//! is close to Go's RE2, and like Go's they run in linear time; an expression
//! that does not compile matches nothing, as in containerd.

use std::borrow::Cow;

use regex::Regex;

use crate::store::{Error, Result};

/// The largest compiled regular expression a filter may use.
const REGEX_SIZE_LIMIT: usize = 1 << 20;

/// Looks up a field of an object by its path, for matching.
pub(crate) trait Fields {
    /// The value of the field, or None when it is not present.
    fn field(&self, path: &[String]) -> Option<Cow<'_, str>>;
}

/// A parsed filter. It matches when any of its alternatives does, or
/// always when it has none.
#[derive(Debug)]
pub(crate) struct Filter {
    alternatives: Vec<Vec<Selector>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Operator {
    Present,
    Equal,
    NotEqual,
    Matches,
}

#[derive(Debug)]
struct Selector {
    fieldpath: Vec<String>,
    operator: Operator,
    value: String,
    re: Option<Regex>,
}

impl Selector {
    fn matches(&self, object: &dyn Fields) -> bool {
        let value = object.field(&self.fieldpath);
        match self.operator {
            Operator::Present => value.is_some(),
            Operator::Equal => value.is_some_and(|v| v == self.value),
            Operator::NotEqual => value.as_deref().unwrap_or("") != self.value,
            Operator::Matches => self
                .re
                .as_ref()
                .is_some_and(|re| re.is_match(value.as_deref().unwrap_or(""))),
        }
    }
}

impl Filter {
    /// Parses filters of which any may match. No filters match everything.
    pub(crate) fn parse_all(filters: &[String]) -> Result<Filter> {
        let alternatives = filters
            .iter()
            .map(|f| parse(f).map_err(Error::InvalidArgument))
            .collect::<Result<_>>()?;
        Ok(Filter { alternatives })
    }

    /// Whether the filter matches everything.
    pub(crate) fn is_always(&self) -> bool {
        self.alternatives.is_empty()
    }

    pub(crate) fn matches(&self, object: &dyn Fields) -> bool {
        self.alternatives.is_empty()
            || self
                .alternatives
                .iter()
                .any(|all| all.iter().all(|s| s.matches(object)))
    }
}

/// Parses one filter into the selectors it requires.
fn parse(input: &str) -> std::result::Result<Vec<Selector>, String> {
    if input.is_empty() {
        return Ok(Vec::new());
    }
    let mut p = Parser {
        input,
        scanner: Scanner::new(input),
    };
    p.selectors().map_err(|e| format!("filters: {e}"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ch {
    Eof,
    Illegal,
    C(char),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Token {
    Eof,
    Quoted,
    Value,
    Field,
    Separator,
    Operator,
    Illegal,
    Other(char),
}

struct Scanner<'a> {
    input: &'a str,
    /// Where the current character starts.
    pos: usize,
    /// Where the next character starts.
    ppos: usize,
    /// Set after an operator, when a value comes next.
    value: bool,
    err: Option<&'static str>,
}

impl<'a> Scanner<'a> {
    fn new(input: &'a str) -> Self {
        Scanner {
            input,
            pos: 0,
            ppos: 0,
            value: false,
            err: None,
        }
    }

    fn next(&mut self) -> Ch {
        if self.pos >= self.input.len() {
            return Ch::Eof;
        }
        self.pos = self.ppos;
        let Some(c) = self.input[self.ppos..].chars().next() else {
            return Ch::Eof;
        };
        self.ppos += c.len_utf8();
        if c == '\0' {
            self.error("unexpected null");
            return Ch::Illegal;
        }
        Ch::C(c)
    }

    fn peek(&mut self) -> Ch {
        let (pos, ppos) = (self.pos, self.ppos);
        let ch = self.next();
        (self.pos, self.ppos) = (pos, ppos);
        ch
    }

    fn scan(&mut self) -> (usize, Token, &'a str) {
        let mut ch = self.next();
        let mut pos = self.pos;
        loop {
            let c = match ch {
                Ch::Eof => return (self.pos, Token::Eof, ""),
                Ch::Illegal => return (self.pos, Token::Illegal, ""),
                Ch::C(c) => c,
            };
            if is_quote(c) {
                let tok = if self.scan_quoted(c) {
                    Token::Quoted
                } else {
                    Token::Illegal
                };
                return (pos, tok, &self.input[pos..self.ppos]);
            }
            if is_separator(c) {
                self.value = false;
                return (pos, Token::Separator, &self.input[pos..self.ppos]);
            }
            if is_operator(c) {
                while matches!(self.peek(), Ch::C(c) if is_operator(c)) {
                    self.next();
                }
                self.value = true;
                return (pos, Token::Operator, &self.input[pos..self.ppos]);
            }
            if c.is_whitespace() {
                ch = self.next();
                pos = self.pos;
                continue;
            }
            if self.value {
                while matches!(self.peek(), Ch::C(c) if is_value(c)) {
                    self.next();
                }
                self.value = false;
                return (pos, Token::Value, &self.input[pos..self.ppos]);
            }
            if is_field(c) {
                while matches!(self.peek(), Ch::C(c) if is_field(c)) {
                    self.next();
                }
                return (pos, Token::Field, &self.input[pos..self.ppos]);
            }
            return (self.pos, Token::Other(c), "");
        }
    }

    fn scan_quoted(&mut self, quote: char) -> bool {
        let mut illegal = false;
        let mut ch = self.next();
        while ch != Ch::C(quote) {
            if matches!(ch, Ch::C('\n') | Ch::Eof | Ch::Illegal) {
                self.error("quoted literal not terminated");
                return false;
            }
            if ch == Ch::C('\\') {
                let legal;
                (ch, legal) = self.scan_escape(quote);
                illegal |= !legal;
            } else {
                ch = self.next();
            }
        }
        !illegal
    }

    fn scan_escape(&mut self, quote: char) -> (Ch, bool) {
        let ch = self.next();
        match ch {
            Ch::C('a' | 'b' | 'f' | 'n' | 'r' | 't' | 'v' | '\\') => (self.next(), true),
            Ch::C(c) if c == quote => (self.next(), true),
            Ch::C('0'..='7') => self.scan_digits(ch, 8, 3),
            Ch::C('x') => {
                let ch = self.next();
                self.scan_digits(ch, 16, 2)
            }
            Ch::C('u') => {
                let ch = self.next();
                self.scan_digits(ch, 16, 4)
            }
            Ch::C('U') => {
                let ch = self.next();
                self.scan_digits(ch, 16, 8)
            }
            _ => {
                self.error("illegal escape sequence");
                (ch, false)
            }
        }
    }

    fn scan_digits(&mut self, mut ch: Ch, base: u32, mut n: u32) -> (Ch, bool) {
        while n > 0 && digit_val(ch) < base {
            ch = self.next();
            n -= 1;
        }
        if n > 0 {
            self.error("illegal numeric escape sequence");
            return (ch, false);
        }
        (ch, true)
    }

    fn error(&mut self, msg: &'static str) {
        self.err.get_or_insert(msg);
    }
}

fn digit_val(ch: Ch) -> u32 {
    match ch {
        Ch::C(c) => c.to_digit(16).unwrap_or(16),
        _ => 16,
    }
}

fn is_field(c: char) -> bool {
    c == '_' || c.is_ascii_alphanumeric()
}

fn is_operator(c: char) -> bool {
    matches!(c, '=' | '!' | '~')
}

fn is_quote(c: char) -> bool {
    matches!(c, '/' | '|' | '"')
}

fn is_separator(c: char) -> bool {
    matches!(c, ',' | '.')
}

/// Go accepts graphic characters; control characters are the ones a
/// printable string is likely to hold that are not.
fn is_value(c: char) -> bool {
    c != ',' && !c.is_whitespace() && !c.is_control()
}

struct Parser<'a> {
    input: &'a str,
    scanner: Scanner<'a>,
}

type ParseResult<T> = std::result::Result<T, String>;

impl Parser<'_> {
    fn selectors(&mut self) -> ParseResult<Vec<Selector>> {
        let mut all = vec![self.selector()?];
        loop {
            match self.scanner.peek() {
                Ch::C(',') => {
                    let (pos, tok, _) = self.scanner.scan();
                    if tok != Token::Separator {
                        return Err(self.error(pos, "expected a separator"));
                    }
                    all.push(self.selector()?);
                }
                Ch::Eof => return Ok(all),
                ch => {
                    let c = match ch {
                        Ch::C(c) => c,
                        _ => char::REPLACEMENT_CHARACTER,
                    };
                    return Err(self.error(self.scanner.ppos, &format!("unexpected input: {c}")));
                }
            }
        }
    }

    fn selector(&mut self) -> ParseResult<Selector> {
        let fieldpath = self.fieldpath()?;
        if matches!(self.scanner.peek(), Ch::C(',') | Ch::Eof) {
            return Ok(Selector {
                fieldpath,
                operator: Operator::Present,
                value: String::new(),
                re: None,
            });
        }
        let operator = self.operator()?;
        let value = self.value(operator == Operator::Matches)?;
        let re = (operator == Operator::Matches)
            .then(|| {
                regex::RegexBuilder::new(&value)
                    .size_limit(REGEX_SIZE_LIMIT)
                    .build()
                    .inspect_err(|e| log::warn!("filter regular expression {value:?}: {e}"))
                    .ok()
            })
            .flatten();
        Ok(Selector {
            fieldpath,
            operator,
            value,
            re,
        })
    }

    fn fieldpath(&mut self) -> ParseResult<Vec<String>> {
        let mut path = vec![self.field()?];
        while self.scanner.peek() == Ch::C('.') {
            let (pos, tok, _) = self.scanner.scan();
            if tok != Token::Separator {
                return Err(self.error(pos, "expected a field separator (`.`)"));
            }
            path.push(self.field()?);
        }
        Ok(path)
    }

    fn field(&mut self) -> ParseResult<String> {
        let (pos, tok, s) = self.scanner.scan();
        match tok {
            Token::Field => Ok(s.to_string()),
            Token::Quoted => self.unquote(pos, s, false),
            Token::Illegal => Err(self.scanner_error(pos)),
            _ => Err(self.error(pos, "expected field or quoted")),
        }
    }

    fn operator(&mut self) -> ParseResult<Operator> {
        let (pos, tok, s) = self.scanner.scan();
        match tok {
            Token::Operator => match s {
                "==" => Ok(Operator::Equal),
                "!=" => Ok(Operator::NotEqual),
                "~=" => Ok(Operator::Matches),
                _ => Err(self.error(pos, &format!("unsupported operator {s:?}"))),
            },
            Token::Illegal => Err(self.scanner_error(pos)),
            _ => Err(self.error(pos, r#"expected an operator ("=="|"!="|"~=")"#)),
        }
    }

    fn value(&mut self, alt_quotes: bool) -> ParseResult<String> {
        let (pos, tok, s) = self.scanner.scan();
        match tok {
            Token::Value | Token::Field => Ok(s.to_string()),
            Token::Quoted => self.unquote(pos, s, alt_quotes),
            Token::Illegal => Err(self.scanner_error(pos)),
            _ => Err(self.error(pos, "expected value or quoted")),
        }
    }

    fn unquote(&self, pos: usize, s: &str, alt_quotes: bool) -> ParseResult<String> {
        if !alt_quotes && !s.starts_with(['\'', '"']) {
            return Err(self.error(pos, "invalid quote encountered"));
        }
        unquote(s).map_err(|e| self.error(pos, &format!("unquoting failed: {e}")))
    }

    fn scanner_error(&self, pos: usize) -> String {
        self.error(pos, self.scanner.err.unwrap_or(""))
    }

    fn error(&self, pos: usize, msg: &str) -> String {
        let input = self.input;
        match input[pos.min(input.len())..].chars().next() {
            Some(c) => format!(
                "parse error: [{} >|{c}|< {}]: {msg}",
                &input[..pos],
                &input[pos + c.len_utf8()..]
            ),
            None => format!("parse error: [{input}]: {msg}"),
        }
    }
}

const QUOTE_SYNTAX: &str = "quote syntax error";

/// Decodes a quoted string as Go's `strconv.Unquote` does, also accepting
/// `/` and `|` as double quotes.
fn unquote(s: &str) -> std::result::Result<String, &'static str> {
    let quote = match s.as_bytes() {
        [q, .., last] if q == last => *q,
        _ => return Err(QUOTE_SYNTAX),
    };
    if !matches!(quote, b'"' | b'\'' | b'|' | b'/') {
        return Err(QUOTE_SYNTAX);
    }
    let mut s = &s[1..s.len() - 1];
    if s.contains('\n') {
        return Err(QUOTE_SYNTAX);
    }
    if !s.contains('\\') && !s.as_bytes().contains(&quote) {
        if quote != b'\'' {
            return Ok(s.to_string());
        }
        if s.chars().count() == 1 {
            return Ok(s.to_string());
        }
    }
    let mut buf = Vec::with_capacity(s.len());
    while !s.is_empty() {
        let (value, multibyte, tail) = unquote_char(s, quote)?;
        s = tail;
        if value < 0x80 || !multibyte {
            buf.push(value as u8);
        } else {
            let c = char::from_u32(value).unwrap_or(char::REPLACEMENT_CHARACTER);
            buf.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes());
        }
        if quote == b'\'' && !s.is_empty() {
            return Err(QUOTE_SYNTAX);
        }
    }
    String::from_utf8(buf).map_err(|_| "quoted string is not UTF-8")
}

/// Decodes the first character of an escaped string: its value, whether it
/// is a code point rather than a byte, and the rest.
fn unquote_char(s: &str, quote: u8) -> std::result::Result<(u32, bool, &str), &'static str> {
    let bytes = s.as_bytes();
    let c = bytes[0];
    if c == quote {
        return Err(QUOTE_SYNTAX);
    }
    if c >= 0x80 {
        let ch = s.chars().next().expect("not empty");
        return Ok((ch as u32, true, &s[ch.len_utf8()..]));
    }
    if c != b'\\' {
        return Ok((c as u32, false, &s[1..]));
    }
    if bytes.len() <= 1 {
        return Err(QUOTE_SYNTAX);
    }
    let c = bytes[1];
    let s = &s[2..];
    let simple = |v: u8| Ok((v as u32, false, s));
    match c {
        b'a' => simple(0x07),
        b'b' => simple(0x08),
        b'f' => simple(0x0c),
        b'n' => simple(b'\n'),
        b'r' => simple(b'\r'),
        b't' => simple(b'\t'),
        b'v' => simple(0x0b),
        b'\\' => simple(b'\\'),
        b'x' | b'u' | b'U' => {
            let n = match c {
                b'x' => 2,
                b'u' => 4,
                _ => 8,
            };
            let digits = s.get(..n).ok_or(QUOTE_SYNTAX)?;
            if !digits.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(QUOTE_SYNTAX);
            }
            let v = u32::from_str_radix(digits, 16).map_err(|_| QUOTE_SYNTAX)?;
            if c == b'x' {
                return Ok((v, false, &s[n..]));
            }
            if v > char::MAX as u32 {
                return Err(QUOTE_SYNTAX);
            }
            Ok((v, true, &s[n..]))
        }
        b'0'..=b'7' => {
            let digits = s.get(..2).ok_or(QUOTE_SYNTAX)?;
            let mut v = (c - b'0') as u32;
            for d in digits.bytes() {
                if !(b'0'..=b'7').contains(&d) {
                    return Err(QUOTE_SYNTAX);
                }
                v = (v << 3) | (d - b'0') as u32;
            }
            if v > 255 {
                return Err(QUOTE_SYNTAX);
            }
            Ok((v, false, &s[2..]))
        }
        b'\'' | b'"' | b'|' | b'/' if c == quote => Ok((c as u32, false, s)),
        _ => Err(QUOTE_SYNTAX),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    /// containerd's test corpus.
    struct Entry {
        name: &'static str,
        other: &'static str,
        labels: HashMap<&'static str, &'static str>,
    }

    impl Fields for Entry {
        fn field(&self, path: &[String]) -> Option<Cow<'_, str>> {
            let present = |v: &'static str| (!v.is_empty()).then_some(Cow::Borrowed(v));
            match path[0].as_str() {
                "name" => present(self.name),
                "other" => present(self.other),
                "labels" => self
                    .labels
                    .get(path[1..].join(".").as_str())
                    .map(|v| Cow::Borrowed(*v)),
                _ => None,
            }
        }
    }

    fn corpus() -> Vec<Entry> {
        let e = |name, other, labels: &[(&'static str, &'static str)]| Entry {
            name,
            other,
            labels: labels.iter().copied().collect(),
        };
        vec![
            e("foo", "", &[("foo", "true")]),
            e("bar", "", &[]),
            e(
                "foo",
                "",
                &[("foo", "present"), ("more complex label", "present")],
            ),
            e("bar", "", &[("bar", "true")]),
            e(
                "fooer",
                "",
                &[("more complex label with \\ and \"", "present")],
            ),
            e(
                "fooer",
                "",
                &[("more complex label with \\ and \".post", "present")],
            ),
            e("baz", "too complex, yo", &[]),
            e("bazo", "abc", &[]),
            e("compound", "", &[("foo", "omg_asdf.asdf-qwer")]),
        ]
    }

    /// containerd's `TestFilters`, with the same inputs, results and errors.
    #[test]
    fn matches_as_containerd_does() {
        /// The matching entries, or the parse error.
        type Want = std::result::Result<Vec<usize>, &'static str>;
        let all: Vec<usize> = (0..9).collect();
        let cases: &[(&str, &str, Want)] = &[
            ("Empty", "", Ok(all.clone())),
            ("Present", "name", Ok(all.clone())),
            ("LabelPresent", "labels.foo", Ok(vec![0, 2, 8])),
            ("NameAndLabelPresent", "labels.foo,name", Ok(vec![0, 2, 8])),
            ("LabelValue", "labels.foo==true", Ok(vec![0])),
            (
                "LabelValuePunctuated",
                "labels.foo==omg_asdf.asdf-qwer",
                Ok(vec![8]),
            ),
            (
                "LabelValueNoAltQuoting",
                "labels.|foo|==omg_asdf.asdf-qwer",
                Err("filters: parse error: [labels. >|||< foo|==omg_asdf.asdf-qwer]: invalid quote encountered"),
            ),
            ("Name", "name==bar", Ok(vec![1, 3])),
            ("NameNotEqual", "name!=bar", Ok(vec![0, 2, 4, 5, 6, 7, 8])),
            ("NameAndLabelPresent", "name==bar,labels.bar", Ok(vec![3])),
            ("QuotedValue", "other==\"too complex, yo\"", Ok(vec![6])),
            ("RegexpValue", "other~=[abc]+,name!=foo", Ok(vec![6, 7])),
            ("RegexpQuotedValue", "other~=/[abc]+/,name!=foo", Ok(vec![6, 7])),
            (
                "RegexpQuotedValue",
                "other~=/[abc]{1,2}/,name!=foo",
                Ok(vec![6, 7]),
            ),
            (
                "RegexpQuotedValueGarbage",
                "other~=/[abc]{0,1}\"\\//,name!=foo",
                Ok(vec![]),
            ),
            (
                "NameAndLabelValue",
                "name==bar,labels.bar==true",
                Ok(vec![3]),
            ),
            (
                "NameAndLabelValueNoMatch",
                "name==bar,labels.bar==wrong",
                Ok(vec![]),
            ),
            (
                "LabelQuotedFieldPathPresent",
                r#"name==foo,labels."more complex label""#,
                Ok(vec![2]),
            ),
            (
                "LabelQuotedFieldPathPresentWithQuoted",
                r#"labels."more complex label with \\ and \""==present"#,
                Ok(vec![4]),
            ),
            (
                "LabelQuotedFieldPathPresentWithQuotedEmbed",
                r#"labels."more complex label with \\ and \"".post==present"#,
                Ok(vec![5]),
            ),
            (
                "LabelQuotedFieldPathPresentWithQuotedEmbedInvalid",
                r#"labels.?"more complex label with \\ and \"".post==present"#,
                Err(r#"filters: parse error: [labels. >|?|< "more complex label with \\ and \"".post==present]: expected field or quoted"#),
            ),
            (
                "TrailingComma",
                "name==foo,",
                Err("filters: parse error: [name==foo,]: expected field or quoted"),
            ),
            (
                "TrailingFieldSeparator",
                "labels.",
                Err("filters: parse error: [labels.]: expected field or quoted"),
            ),
            (
                "MissingValue",
                "image~=,id?=?fbaq",
                Err("filters: parse error: [image~= >|,|< id?=?fbaq]: expected value or quoted"),
            ),
            (
                "FieldQuotedLiteralNotTerminated",
                "labels.ns/key==value",
                Err("filters: parse error: [labels.ns >|/|< key==value]: quoted literal not terminated"),
            ),
            (
                "ValueQuotedLiteralNotTerminated",
                "labels.key==/value",
                Err("filters: parse error: [labels.key== >|/|< value]: quoted literal not terminated"),
            ),
        ];
        let corpus = corpus();
        for (name, input, want) in cases {
            let got = parse(input).map(|selectors| {
                let filter = Filter {
                    alternatives: vec![selectors],
                };
                (0..corpus.len())
                    .filter(|&i| filter.matches(&corpus[i]))
                    .collect::<Vec<_>>()
            });
            match want {
                Ok(want) => assert_eq!(got.as_ref(), Ok(want), "{name}: {input:?}"),
                Err(want) => assert_eq!(got.unwrap_err(), *want, "{name}: {input:?}"),
            }
        }
    }

    #[test]
    fn any_filter_may_match() {
        let corpus = corpus();
        let filter = Filter::parse_all(&["name==bar".into(), "labels.foo==true".into()]).unwrap();
        let got: Vec<_> = (0..corpus.len())
            .filter(|&i| filter.matches(&corpus[i]))
            .collect();
        assert_eq!(got, [0, 1, 3]);
        assert!(Filter::parse_all(&[]).unwrap().is_always());
        let err = Filter::parse_all(&["name==bar".into(), "name==".into()]).unwrap_err();
        assert!(matches!(err, Error::InvalidArgument(_)), "{err}");
    }

    #[test]
    fn unquotes_go_escapes() {
        for (quoted, want) in [
            (r#""plain""#, "plain"),
            (r#""a\tb\\c\"d""#, "a\tb\\c\"d"),
            (r#""\x41\101\u00e9\U0001F600""#, "AAé😀"),
            (r"/a\/b/", "a/b"),
            (r"|a\|b|", "a|b"),
        ] {
            assert_eq!(unquote(quoted), Ok(want.to_string()), "{quoted}");
        }
        for quoted in [r#""\q""#, r#""\x4""#, r#""\777""#, r#""\/""#, r#""\xff""#] {
            assert!(unquote(quoted).is_err(), "{quoted}");
        }
    }

    #[test]
    fn a_regular_expression_which_does_not_compile_matches_nothing() {
        let corpus = corpus();
        let filter = Filter::parse_all(&["name~=(".into()]).unwrap();
        assert!(!corpus.iter().any(|e| filter.matches(e)));
    }
}
