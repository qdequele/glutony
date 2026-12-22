//! `switch` on a value that holds functions.
//!
//! Rhai hashes the value of a `switch` on the stack, through everything the functions in
//! it read. A script can chain those ([`crate::cells`]) deeper than any stack, and rhai
//! has no hook in between. Yet a value with a function that reads variables always goes to
//! the default case: the other cases are constants, which hold no such function.
//!
//! So `switch value {` is compiled as `switch MARK ^ value {`, where `^` is a function of
//! this module that puts something rhai does not hash in place of such a value. No operator
//! binds less than `^`; those that bind as little group to the left, and what
//! `MARK ^ a || b` leaves to `switch` is a boolean. The text keeps its length, so errors
//! keep their position.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, PoisonError};

use rhai::{AST, Array, Dynamic, Engine, EvalAltResult, FnPtr, Map, ParseError, Position, Token};

use crate::cells;

const KEYWORD: &str = "switch";
/// What [`KEYWORD`] becomes: a name read as `switch`, a name read as [`MARK`], and `^`.
const MARKED: &str = "a a ^ ";
/// Where the second name is in [`MARKED`].
const MARK_AT: u16 = 2;
/// Not a character. A script that has it as a constant gets the other side of its `^`.
const MARK: char = '\u{10ffff}';

/// The last line and the last position on a line rhai tells: it repeats them from there on.
const LAST: usize = u16::MAX as usize;

/// How many times more operations a script may need once marked: `^`, its left side and
/// its call come on top of the two operations a `switch` takes at least.
const OPERATIONS: u64 = 3;

/// What rhai does not hash: a value with it goes to the default case.
#[derive(Debug, Clone)]
struct Unmatched;

/// Compile `script`, which compiles, with the `switch`es that start `at` marked. `None`
/// when they are too far into the script for rhai to tell where.
pub(crate) fn compile_marked(
    engine: &mut Engine,
    script: &str,
    at: HashSet<Position>,
) -> Option<Result<AST, ParseError>> {
    let (marked, at) = if let Some(marked) = mark(script, &at) {
        (marked, at)
    } else {
        let script = break_lines(engine, script);
        let at = cells::captured(&engine.compile(&script).ok()?)?.switches;
        (mark(&script, &at)?, at)
    };
    let marks: HashSet<_> = at.iter().filter_map(|at| after(*at, MARK_AT)).collect();

    // How deep its expressions go is checked already, and the marks add to it.
    let (depth, in_functions) = (engine.max_expr_depth(), engine.max_function_expr_depth());
    engine.set_max_expr_depths(0, 0);
    // Deprecated in name only: rhai marks what it may still change that way.
    #[allow(deprecated)]
    engine.on_parse_token(move |token, position, _| match token {
        Token::Identifier(_) if at.contains(&position) => Token::Switch,
        Token::Identifier(_) if marks.contains(&position) => Token::CharConstant(MARK),
        token => token,
    });
    let ast = engine.compile(marked);
    // `parse_json` reads tokens too.
    #[allow(deprecated)]
    engine.on_parse_token(|token, _, _| token);
    engine.set_max_expr_depths(depth, in_functions);
    engine.set_max_operations(engine.max_operations().saturating_mul(OPERATIONS));

    engine.register_fn("^", |mark: char, value: Dynamic| {
        if mark != MARK {
            let what = format!("^ (char, {})", value.type_name());
            return Err(EvalAltResult::ErrorFunctionNotFound(what, Position::NONE).into());
        }
        Ok::<_, Box<EvalAltResult>>(if reads_variables(&value) {
            // An error calls it a function.
            let mut unmatched = FnPtr::new("switch_value")?;
            unmatched.add_curry(Dynamic::from(Unmatched));
            unmatched.into()
        } else {
            value
        })
    });
    Some(ast)
}

/// The position `chars` further on the same line.
fn after(at: Position, chars: u16) -> Option<Position> {
    let line = u16::try_from(at.line()?).ok()?;
    let position = u16::try_from(at.position()?).ok()?;
    Some(Position::new(line, position.checked_add(chars)?))
}

/// `script` with the [`KEYWORD`] at each of `at` replaced by [`MARKED`].
fn mark(script: &str, at: &HashSet<Position>) -> Option<String> {
    let mut lines: Vec<_> = script.split('\n').map(String::from).collect();
    for at in at {
        let (line, position) = (at.line()?, at.position()?);
        if line >= LAST || position >= LAST {
            return None;
        }
        let text = lines.get_mut(line - 1)?;
        let (start, _) = text.char_indices().nth(position - 1)?;
        if !text.get(start..)?.starts_with(KEYWORD) {
            return None;
        }
        text.replace_range(start..start + KEYWORD.len(), MARKED);
    }
    Some(lines.join("\n"))
}

/// `script` with the lines that go past [`LAST`] broken between two tokens, where it
/// changes nothing. A line stays as it is from a single text that long on.
fn break_lines(engine: &mut Engine, script: &str) -> String {
    let mut lines: Vec<_> = script.split('\n').map(String::from).collect();
    let mut line = 0;
    while line < lines.len() {
        let place = Arc::new(Mutex::new(None));
        if lines[line].chars().nth(LAST - 1).is_some() {
            let found = Arc::clone(&place);
            #[allow(deprecated)]
            engine.on_parse_token(move |token, at, _| {
                // Not a text: it may start in the middle of one, after a `${..}`.
                if matches!(
                    token,
                    Token::Identifier(_) | Token::SemiColon | Token::Comma
                ) && at.line() == Some(line + 1)
                    && let Some(position) = at.position()
                    && (2..LAST).contains(&position)
                {
                    *found.lock().unwrap_or_else(PoisonError::into_inner) = Some(position);
                }
                token
            });
            engine.compile(lines.join("\n")).ok();
        }
        let position = *place.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((start, _)) = position.and_then(|p| lines[line].char_indices().nth(p - 1)) {
            let rest = lines[line].split_off(start);
            lines.insert(line + 1, rest);
        }
        line += 1;
    }
    #[allow(deprecated)]
    engine.on_parse_token(|token, _, _| token);
    lines.join("\n")
}

/// Whether a function in `value` reads variables. Does not look into those.
fn reads_variables(value: &Dynamic) -> bool {
    if let Some(function) = value.read_lock::<FnPtr>() {
        !function.curry().is_empty()
    } else if let Some(array) = value.read_lock::<Array>() {
        array.iter().any(reads_variables)
    } else if let Some(map) = value.read_lock::<Map>() {
        map.values().any(reads_variables)
    } else {
        false
    }
}
