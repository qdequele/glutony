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

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, TryLockError};

use rhai::{AST, ASTNode, Dynamic, Engine, EvalAltResult, Position, Scope, Stmt};

use crate::meter::{Meter, Stop};

type Cell = Arc<RwLock<Dynamic>>;

/// Tag of a value that is one of our cells. A cell rhai made has none.
const OURS: i32 = 0x6d65_696c;

/// Captured variables a script with a `switch` may hold at once.
///
/// `switch` hashes its value on the stack, through the cells of the functions in it, and
/// nothing can be put in its way. Between two cells a script can nest arrays 30,000 deep
/// in the longest time it may ask for, and twice as deep takes four times as long: with
/// this many cells, 500,000 levels in all, which the stack holds
/// ([`crate::SCRIPT_STACK`]).
const MAX_WITH_SWITCH: usize = 256;

/// Fewest cells worth looking for the ones nothing uses any more.
const SWEEP_FROM: usize = 64;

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

    /// A cell with `value` in it, and how many are in use at most.
    fn add(&self, value: Dynamic) -> (Dynamic, usize) {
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
        (shared, cells.len())
    }

    /// Free the cells only kept here. Returns how many are left.
    pub(crate) fn sweep(&self) -> usize {
        let mut cells = self.lock();
        sweep(&mut cells);
        cells.len()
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

/// Keep the cells of `ast`'s functions in `meter`. Does nothing to a script whose
/// functions read no variable.
pub(crate) fn install(engine: &mut Engine, ast: &AST, meter: &Arc<Meter>) {
    let (captured, switches) = captured(ast);
    if captured.is_empty() {
        return;
    }
    let max = if switches {
        MAX_WITH_SWITCH
    } else {
        usize::MAX
    };
    let meter = Arc::clone(meter);
    // Deprecated in name only: rhai marks what it may still change that way.
    #[allow(deprecated)]
    engine.on_var(move |name, _, mut context| {
        if captured.iter().any(|c| c == name)
            && let Some(cells) = adopt(context.scope_mut(), name, &meter.cells)
            && cells > max
            && meter.cells.sweep() > max
        {
            let why = format!(
                "a script with a `switch` may keep at most {max} variables that anonymous \
                 functions read; keep fewer of these functions, or use `if` instead of `switch`"
            );
            meter.stop(Stop::Document(why.clone()));
            return Err(EvalAltResult::ErrorRuntime(why.into(), Position::NONE).into());
        }
        Ok(None)
    });
}

/// Names of the variables anonymous functions read, and whether there is a `switch`.
fn captured(ast: &AST) -> (Vec<String>, bool) {
    let (mut names, mut switches) = (Vec::new(), false);
    fn visit(path: &[ASTNode], names: &mut Vec<String>, switches: &mut bool) -> bool {
        match path.last() {
            Some(ASTNode::Stmt(Stmt::Share(variables))) => {
                for (variable, _) in variables.iter() {
                    if !names.iter().any(|n| n == variable.name.as_str()) {
                        names.push(variable.name.to_string());
                    }
                }
            }
            Some(ASTNode::Stmt(Stmt::Switch(..))) => *switches = true,
            // `AST::walk` leaves this one out.
            Some(ASTNode::Stmt(Stmt::BreakLoop(Some(value), ..))) => {
                value.walk(&mut Vec::new(), &mut |path| visit(path, names, switches));
            }
            _ => {}
        }
        true
    }
    ast.walk(&mut |path| visit(path, &mut names, &mut switches));
    (names, switches)
}

/// Swap the cell rhai just made for the variable `name` for one of `cells`. Returns how
/// many there are then, or nothing when the variable was not in a new cell.
fn adopt(scope: &mut Scope, name: &str, cells: &Cells) -> Option<usize> {
    let value = scope.get(name)?;
    if !value.is_shared() || value.tag() == OURS {
        return None;
    }
    if let Some(value) = scope.get_mut(name) {
        let (cell, count) = cells.add(value.take().flatten());
        *value = cell;
        return Some(count);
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
    let (cell, count) = cells.add(scope.remove(name).unwrap_or_default());
    scope.push_constant_dynamic(name, cell);
    for (name, constant, value) in after.into_iter().rev() {
        if constant {
            scope.push_constant_dynamic(name, value);
        } else {
            scope.push_dynamic(name, value);
        }
    }
    Some(count)
}
