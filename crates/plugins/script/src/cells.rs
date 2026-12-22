//! The variables anonymous functions read.
//!
//! Rhai moves a variable an anonymous function reads into a reference-counted cell, for
//! good, and hands the cell to the function. Left to rhai, a script can lose memory with
//! it and take the worker down:
//!
//! - a cell that ends up inside itself (`m.f = || m`) is never freed, so every document
//!   leaves some of the worker's memory behind;
//! - a function in a cell of another function, and so on, is freed one inside the other,
//!   on the stack. Rhai's size limits do not look inside a function, so a script can
//!   chain more of them than any stack holds.
//!
//! Rhai makes a cell in one place, right before the function that reads the variable is
//! made, and asks the engine's variable resolver about every variable read in between.
//! The resolver swaps rhai's cell for one of [`Cells`], which keeps a reference to it.
//! So no cell is ever freed by another one, and [`Cells::clear`] empties them all once the
//! document is done, which breaks every cycle, wherever the script kept its functions.
//!
//! Freed or not, nothing goes through a chain of them but `switch`: see [`crate::switch`].

use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, TryLockError};

use rhai::{AST, ASTNode, Dynamic, Engine, Position, Scope, Stmt};

use crate::meter::Meter;

type Cell = Arc<RwLock<Dynamic>>;

/// Tag of a value that is one of our cells. A cell rhai made has none.
const OURS: i32 = 0x6d65_696c;

/// Fewest cells worth looking for the ones nothing uses any more.
const SWEEP_FROM: usize = 64;

/// Most parts of a script [`captured`] goes through, about a second of them. One without
/// cases that have several values has fewer than it has bytes.
#[cfg(not(test))]
const MAX_NODES: usize = 100_000_000;
#[cfg(test)]
const MAX_NODES: usize = 2_000_000;

/// The cells of the running script.
#[derive(Debug)]
pub(crate) struct Cells {
    /// Oldest first.
    cells: Mutex<Vec<Cell>>,
    /// How many there are when unused ones are looked for next.
    sweep_at: AtomicUsize,
}

impl Default for Cells {
    fn default() -> Self {
        Self {
            cells: Mutex::default(),
            sweep_at: AtomicUsize::new(SWEEP_FROM),
        }
    }
}

impl Drop for Cells {
    fn drop(&mut self) {
        self.clear();
    }
}

impl Cells {
    fn lock(&self) -> MutexGuard<'_, Vec<Cell>> {
        self.cells.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A cell with `value` in it.
    fn add(&self, value: Dynamic) -> Dynamic {
        let cell = Arc::new(RwLock::new(value));
        let mut cells = self.lock();
        // Those of a loop's last turn, or of a function that returned.
        while cells.last().is_some_and(is_unused) {
            cells.pop();
        }
        if cells.len() >= self.sweep_at.load(Ordering::Relaxed) {
            sweep(&mut cells);
            self.sweep_at
                .store((cells.len() * 2).max(SWEEP_FROM), Ordering::Relaxed);
        }
        cells.push(Arc::clone(&cell));
        let mut shared = Dynamic::from(cell);
        shared.set_tag(OURS);
        shared
    }

    /// Free the cells only kept here.
    pub(crate) fn sweep(&self) {
        sweep(&mut self.lock());
    }

    /// Empty every cell, whoever still holds it, once the script is over.
    pub(crate) fn clear(&self) {
        let mut cells = self.lock();
        for cell in cells.iter().rev() {
            let value = match cell.try_write() {
                Ok(mut value) => value.take(),
                // The script was left while it wrote to it.
                Err(TryLockError::Poisoned(value)) => value.into_inner().take(),
                Err(TryLockError::WouldBlock) => continue,
            };
            drop(value);
        }
        cells.clear();
        self.sweep_at.store(SWEEP_FROM, Ordering::Relaxed);
    }
}

fn is_unused(cell: &Cell) -> bool {
    Arc::strong_count(cell) == 1
}

fn sweep(cells: &mut Vec<Cell>) {
    // Newest first: once empty, a cell no longer uses the older ones.
    for cell in cells.iter_mut().rev().filter_map(Arc::get_mut) {
        let value = cell.get_mut().unwrap_or_else(PoisonError::into_inner);
        drop(value.take());
    }
    cells.retain(|cell| !is_unused(cell));
}

/// Keep the cells of the functions that read the variables `captured` in `meter`.
pub(crate) fn install(engine: &mut Engine, captured: Vec<String>, meter: &Arc<Meter>) {
    let meter = Arc::clone(meter);
    // Deprecated in name only: rhai marks what it may still change that way.
    #[allow(deprecated)]
    engine.on_var(move |name, _, mut context| {
        if captured.iter().any(|c| c == name) {
            adopt(context.scope_mut(), name, &meter.cells);
        }
        Ok(None)
    });
}

/// Names of the variables anonymous functions read, and where each `switch` is.
#[derive(Default)]
pub(crate) struct Captured {
    pub(crate) names: Vec<String>,
    pub(crate) switches: HashSet<Position>,
    nodes: usize,
}

impl Captured {
    /// Note the last node of `path`. False to go no further.
    fn visit(&mut self, path: &[ASTNode]) -> bool {
        self.nodes += 1;
        if self.nodes > MAX_NODES {
            return false;
        }
        match path.last() {
            Some(ASTNode::Stmt(Stmt::Share(variables))) => {
                for (variable, _) in variables.iter() {
                    if !self.names.iter().any(|n| n == variable.name.as_str()) {
                        self.names.push(variable.name.to_string());
                    }
                }
            }
            // `AST::walk` goes through a case once per value it has.
            Some(ASTNode::Stmt(Stmt::Switch(_, at))) => {
                self.switches.insert(*at);
            }
            // `AST::walk` leaves this one out.
            Some(ASTNode::Stmt(Stmt::BreakLoop(Some(value), ..))) => {
                let node: &mut dyn FnMut(&[ASTNode]) -> bool = &mut |path| self.visit(path);
                return value.walk(&mut Vec::new(), node);
            }
            _ => {}
        }
        true
    }
}

/// What `ast` captures. `None` when it takes too long to tell: `AST::walk` goes through a
/// case once per value, so `switch`es in such cases of each other multiply.
pub(crate) fn captured(ast: &AST) -> Option<Captured> {
    let mut found = Captured::default();
    ast.walk(&mut |path| found.visit(path)).then_some(found)
}

/// Swap the cell rhai just made for the variable `name`, if it did, for one of `cells`.
fn adopt(scope: &mut Scope, name: &str, cells: &Cells) {
    if !scope
        .get(name)
        .is_some_and(|value| value.is_shared() && value.tag() != OURS)
    {
        return;
    }
    if let Some(value) = scope.get_mut(name) {
        *value = cells.add(value.take().flatten());
        return;
    }
    // A constant can only be replaced by removing it, and what was declared since. The
    // number of variables stays the same: rhai finds most of them by their position.
    // `iter_raw` starts from the last one.
    let since: Vec<_> = scope
        .iter_raw()
        .map(|(name, constant, _)| (name.to_string(), constant))
        .take_while(|(declared, _)| declared != name)
        .collect();
    let mut after = Vec::with_capacity(since.len());
    for (name, constant) in since {
        // `remove` copies the value out of a cell.
        let value = match scope.get(&name).filter(|v| v.is_shared()).cloned() {
            Some(cell) => {
                scope.pop();
                cell
            }
            None => scope.remove(&name).unwrap_or_default(),
        };
        after.push((name, constant, value));
    }
    let cell = cells.add(scope.remove(name).unwrap_or_default());
    scope.push_constant_dynamic(name, cell);
    for (name, constant, value) in after.into_iter().rev() {
        if constant {
            scope.push_constant_dynamic(name, value);
        } else {
            scope.push_dynamic(name, value);
        }
    }
}
