//! Which anonymous functions may read the variables around them.
//!
//! Rhai turns a variable an anonymous function reads into a reference-counted cell, for
//! good, and hands the cell to the function. A cell that ends up inside itself, directly
//! or through a function kept in it, is never freed: every document would leave some of
//! the worker's memory behind.
//!
//! So nothing a script keeps may hold a cell. Rhai copies the value out of a cell
//! wherever it stores one, with two exceptions:
//!
//! - a function that reads variables holds their cells. [`check`] only accepts one as a
//!   direct argument of a built-in that calls it and forgets it;
//! - `map` and `zip` store what their function returns as it is. [`crate::bounded`]
//!   replaces them.
//!
//! A script could still get hold of such a function by putting one of its own under the
//! name of a built-in (`m.filter = |f| ...; m.filter(|| m)`). A script with functions
//! that read variables therefore may not keep any function in an array or a map.

use std::collections::HashSet;

use rhai::{AST, ASTNode, Dynamic, Expr, Position, Stmt};

/// Built-ins that call the function they are given, and keep nothing of it.
const CALLBACKS: [&str; 18] = [
    "all",
    "dedup",
    "drain",
    "filter",
    "find",
    "find_map",
    "for_each",
    "index_of",
    "map",
    "order",
    "order_by",
    "reduce",
    "reduce_rev",
    "retain",
    "some",
    "sort",
    "sort_by",
    "zip",
];

/// Refuse a script that could keep a function that reads variables. The error says how
/// to write it instead.
pub(crate) fn check(ast: &AST) -> Result<(), String> {
    let mut names = Names::default();
    names.functions.extend(
        ast.iter_functions()
            .map(|f| f.name.to_string())
            .filter(|name| !name.starts_with("anon$")),
    );
    let mut captures = false;
    walk(ast, &mut |path| {
        match path {
            [.., ASTNode::Stmt(Stmt::Share(_))] => captures = true,
            [.., ASTNode::Stmt(Stmt::Var(var, ..)), ASTNode::Expr(value)] if is_function(value) => {
                names.variables.insert(var.0.name.to_string());
            }
            _ => {}
        }
        Ok(())
    })?;
    if !captures {
        return Ok(());
    }
    walk(ast, &mut |path| names.check(path))
}

/// Names a script gives to functions.
#[derive(Default)]
struct Names {
    /// Of its `fn`s.
    functions: HashSet<String>,
    /// Of the variables it puts a function in.
    variables: HashSet<String>,
}

impl Names {
    fn check(&self, path: &[ASTNode]) -> Result<(), String> {
        match path {
            // The parser puts one in front of every function that reads variables.
            [before @ .., ASTNode::Stmt(Stmt::Share(variables))] => {
                if let [before @ .., ASTNode::Expr(Expr::Stmt(_))] = before
                    && self.is_callback(before)
                {
                    return Ok(());
                }
                let variable = &variables[0].0;
                Err(format!(
                    "the anonymous function that reads the variable `{}`{} must be written \
                     directly as the argument of a built-in such as `filter` or `map`, which \
                     does not keep it: `tags.filter(|t| t != skip)`. To use it elsewhere, \
                     define `fn name(..)` and pass it the variable, or use a `for` loop",
                    variable.name,
                    at(variable.pos)
                ))
            }
            [before @ .., ASTNode::Expr(value)] => {
                let named = match value {
                    Expr::Variable(v, ..) => {
                        let name = v.1.as_str();
                        self.variables.contains(name) || self.functions.contains(name)
                    }
                    _ => false,
                };
                let declared = matches!(before, [.., ASTNode::Stmt(Stmt::Var(..))]);
                let kept = match value {
                    _ if is_function(value) => !declared,
                    Expr::DynamicConstant(v, _) => holds_function(v),
                    _ => named,
                };
                if !kept || self.is_callback(before) || is_called(before, value) {
                    return Ok(());
                }
                Err(format!(
                    "the script has anonymous functions that read variables, so it may not \
                     also keep or pass a function as a value{}. Define `fn name(..)` and call \
                     it by its name, or keep it in a variable of its own and only use it as \
                     `variable.call(..)`",
                    at(value.start_position())
                ))
            }
            _ => Ok(()),
        }
    }

    /// Whether the innermost node of `path` is a call of one of [`CALLBACKS`], which the
    /// script does not define itself.
    fn is_callback(&self, path: &[ASTNode]) -> bool {
        call_name(path)
            .is_some_and(|name| CALLBACKS.contains(&name) && !self.functions.contains(name))
    }
}

fn call_name<'a>(path: &[ASTNode<'a>]) -> Option<&'a str> {
    match path.last()? {
        ASTNode::Expr(Expr::FnCall(call, _) | Expr::MethodCall(call, _))
        | ASTNode::Stmt(Stmt::FnCall(call, _)) => Some(call.name.as_str()),
        _ => None,
    }
}

/// Whether `value`, below `path`, is only called there: `value.call(..)`. The parser
/// attaches the variables to a function that reads them with a call of `curry`, which a
/// script cannot write.
fn is_called(path: &[ASTNode], value: &Expr) -> bool {
    match path.last() {
        Some(ASTNode::Expr(Expr::Dot(dot, ..))) => {
            let mut next = &dot.rhs;
            while let Expr::Dot(dot, ..) | Expr::Index(dot, ..) = next {
                next = &dot.lhs;
            }
            std::ptr::eq(&dot.lhs, value)
                && matches!(next, Expr::MethodCall(call, _) if call.name == "call")
        }
        _ => call_name(path) == Some("curry"),
    }
}

/// Whether an expression makes a function, reading no variable.
fn is_function(value: &Expr) -> bool {
    match value {
        Expr::DynamicConstant(v, _) => v.is_fnptr(),
        Expr::FnCall(call, _) => call.name == "Fn",
        _ => false,
    }
}

/// Whether a constant array or map has a function in it.
fn holds_function(value: &Dynamic) -> bool {
    if let Ok(array) = value.as_array_ref() {
        array.iter().any(holds_function)
    } else if let Ok(map) = value.as_map_ref() {
        map.values().any(holds_function)
    } else {
        value.is_fnptr()
    }
}

fn at(position: Position) -> String {
    match (position.line(), position.position()) {
        (Some(line), Some(column)) => format!(" (line {line}, position {column})"),
        _ => String::new(),
    }
}

type Visit<'v> = dyn FnMut(&[ASTNode]) -> Result<(), String> + 'v;

/// [`AST::walk`], which leaves out the value of a `break`.
fn walk(ast: &AST, visit: &mut Visit) -> Result<(), String> {
    let mut out = Ok(());
    ast.walk(&mut |path: &[ASTNode]| step(path, visit, &mut out));
    out
}

fn step(path: &[ASTNode], visit: &mut Visit, out: &mut Result<(), String>) -> bool {
    *out = visit(path);
    if out.is_ok()
        && let Some(ASTNode::Stmt(Stmt::BreakLoop(Some(value), ..))) = path.last()
    {
        value.walk(&mut Vec::new(), &mut |path: &[ASTNode]| {
            step(path, visit, out)
        });
    }
    out.is_ok()
}
